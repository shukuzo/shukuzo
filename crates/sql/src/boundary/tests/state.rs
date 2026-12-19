use core::sync::atomic::{AtomicUsize, Ordering};
use std::io::{Read as _, Write as _};
use std::os::fd::AsFd as _;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Barrier};
use std::time::Instant;

use parity_scale_codec::Encode as _;
use rustix::net::{self, SendAncillaryBuffer, SendAncillaryMessage, SendFlags};
use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_core::memory::Budget;
use shukuzo_store::{Store, testing};
use shukuzo_test_support::{generated, history, runtime, spec};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, InMemoryBackend, IterArgs};
use sp_storage::{ChildInfo, StateVersion, well_known_keys};

use crate::boundary::{
    self, Calls, Client, Failure, Frames, Handle, Node, ReadGate, Request, StateGet, StateNode,
    StateOpen, StatePage, Wire, tests,
};
use crate::probe::tests::Watch;

fn child() -> ChildInfo {
    ChildInfo::new_default(b"child")
}

fn with_child(count: u32) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>) {
    let code = generated::code();
    let mut pairs = vec![(b"a".to_vec(), vec![1]), (b"b".to_vec(), vec![2; 64])];
    pairs.extend((0..count).map(|index| (index.to_be_bytes().to_vec(), vec![42; 256])));
    let storage = generated::storage(
        [(well_known_keys::CODE.to_vec(), code.clone()), (tests::key(), vec![9; 72])],
        [(child(), pairs)],
    );
    let sdk = InMemoryBackend::<BlakeTwo256>::from((storage, StateVersion::V1));
    let headers = history::chain(4092, sp_core::H256::zero(), [*sdk.root(); 4]);
    let forks: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
        .collect();
    let document = serde_json::to_vec(&spec::document(
        "generated",
        [(well_known_keys::CODE.to_vec(), code)],
        &forks,
    ))
    .unwrap();
    let (chain, _) = shukuzo_store::chain::Request::try_new(
        &document,
        &runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = testing::open(
        directory.path(),
        chain,
        Some(shukuzo_store::pruning::Pruning::default()),
        shukuzo_store::sync::testing::observed,
    );
    let mut authority = store.authority_set();
    let at = authority.advance(&headers[..1], None).unwrap().unwrap();
    let rows: Vec<Result<_, shukuzo_store::StoreError>> =
        shukuzo_test_support::rows!(shukuzo_store, &sdk, [child()], StateVersion::V1);
    testing::bootstrap(&store, rows.into_iter().map(Result::unwrap), &at);
    assert!(store.close().unwrap().is_some());
    for header in &headers[1..] {
        let at = authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
        testing::commit_empty(&store, &at).unwrap();
        store.close_all().unwrap();
    }
    drop(store);
    let store = crate::history::tests::reopen_uncached(directory.path(), &document);
    (directory, store)
}

#[test]
fn the_worker_reads_and_updates_both_tries_at_the_head_and_in_history() {
    let (_directory, store) = with_child(0);
    let view = store.read_view();
    let (socket, server) = tests::socket_pair(tests::publication(view.clone()));
    let requests = Watch::requests(&socket);
    let client = Arc::new(Client::connect(socket).unwrap().unwrap());
    let mut calls = Calls::new(client);
    let mut remote = calls.begin(tests::LAST, None).unwrap();
    let hash = remote.opened().hash;
    let mut file = remote.take_form().unwrap();
    let mut bytes = String::new();
    let _ = file.read_to_string(&mut bytes).unwrap();
    assert_eq!(bytes, include_str!("../../../Cargo.toml"));
    assert!(
        !rustix::fs::fcntl_getfl(&file)
            .unwrap()
            .intersects(rustix::fs::OFlags::WRONLY | rustix::fs::OFlags::RDWR)
    );
    let child = child();
    let _ = remote.storage(&tests::key()).unwrap();
    drop(remote);
    for block in [tests::LAST, 4092] {
        let previous = requests.passes();
        let remote = calls.begin(block, Some(&hash)).unwrap();
        assert_eq!(requests.passes(), previous + usize::from(block != tests::LAST));
        assert!(remote.opened().form.is_none());
        let at =
            view.finalized(Some(&sp_runtime::generic::BlockId::Number(block))).unwrap().unwrap();
        let direct = store.state_at(at.hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(remote.opened().root, *direct.root());
        assert_eq!(remote.opened().version.0, direct.runtime_version().unwrap());
        let before = requests.passes();
        for key in [tests::key(), Vec::new()] {
            assert_eq!(remote.storage(&key).unwrap(), direct.storage(&key).unwrap());
            assert_eq!(remote.exists_storage(&key).unwrap(), direct.exists_storage(&key).unwrap());
            assert_eq!(remote.storage_hash(&key).unwrap(), direct.storage_hash(&key).unwrap());
        }
        for key in [b"b", b"x"] {
            assert_eq!(
                remote.child_storage(&child, key).unwrap(),
                direct.child_storage(&child, key).unwrap()
            );
            assert_eq!(
                remote.exists_child_storage(&child, key).unwrap(),
                direct.exists_child_storage(&child, key).unwrap()
            );
            assert_eq!(
                remote.child_storage_hash(&child, key).unwrap(),
                direct.child_storage_hash(&child, key).unwrap()
            );
        }
        assert_eq!(requests.passes(), before + 4);
        assert_eq!(remote.next_child_storage_key(&child, b"a").unwrap(), Some(b"b".to_vec()));
        for version in [StateVersion::V0, StateVersion::V1] {
            let before = requests.passes();
            let empty = core::iter::empty;
            assert_eq!(
                remote.full_storage_root(empty(), [(&child, empty())].into_iter(), version).0,
                *direct.root()
            );
            assert_eq!(requests.passes(), before);
            let write = || [(b"b".as_slice(), Some(b"changed".as_slice()))].into_iter();
            let children = || [(&child, write())].into_iter();
            assert_eq!(
                remote.full_storage_root(empty(), children(), version).0,
                direct.full_storage_root(empty(), children(), version).0
            );
            assert!(requests.passes() > before);
            assert_eq!(
                remote.full_storage_root(write(), children(), version).0,
                direct.full_storage_root(write(), children(), version).0
            );
        }
    }
    drop(calls);
    server.join().unwrap().unwrap();
}

#[test]
fn pages_deliver_each_key_and_value_once_across_frames() {
    let (_directory, store, _, _) = crate::history::tests::store(4000, None);
    let view = store.read_view();
    let (socket, server) = tests::socket_pair(tests::publication(view.clone()));
    let requests = Watch::requests(&socket);
    let client = Arc::new(Client::connect(socket).unwrap().unwrap());
    let mut calls = Calls::new(client);
    let remote = calls.begin(tests::FIRST, None).unwrap();
    let at =
        view.finalized(Some(&sp_runtime::generic::BlockId::Number(tests::FIRST))).unwrap().unwrap();
    let direct = store.state_at(at.hash(), TrieCacheContext::Untrusted).unwrap();
    let prefix = tests::prefix();
    let args = || {
        let mut args = IterArgs::default();
        args.prefix = Some(&prefix);
        args
    };
    let expected: Vec<_> = direct.pairs(args()).unwrap().map(Result::unwrap).collect();
    let actual: Vec<_> = remote.pairs(args()).unwrap().map(Result::unwrap).collect();
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 4000);
    assert_eq!(requests.passes(), 10);
    let mut previous = prefix;
    for (key, value) in expected {
        assert_eq!(remote.next_storage_key(&previous).unwrap().as_ref(), Some(&key));
        assert_eq!(remote.storage(&key).unwrap(), Some(value));
        previous = key;
    }
    assert_eq!(requests.passes(), 10);
    drop(remote);
    drop(calls);
    server.join().unwrap().unwrap();
}

#[test]
fn a_call_grows_pages_on_use_and_returns_to_points_after_a_sparse_read() {
    let (_directory, store, _, _) = crate::history::tests::store(4000, None);
    let (socket, server) = tests::pair(store.read_view());
    let requests = Watch::requests(&socket);
    let mut calls = Calls::new(Arc::new(Client::connect(socket).unwrap().unwrap()));
    let remote = calls.begin(tests::FIRST, None).unwrap();
    // Little-endian u32 suffixes sort in steps of 256. Each pair carries 40 bytes.
    let key = |index: u32| [tests::prefix(), index.to_le_bytes().to_vec()].concat();
    let read = |index| {
        assert_eq!(
            remote.storage(&key(index)).unwrap(),
            Some((4000_u32 + index).to_le_bytes().to_vec())
        )
    };
    read(0);
    read(256);
    assert_eq!(requests.passes(), 3);
    let mut gap = key(256);
    gap.push(0);
    assert!(!remote.exists_storage(&gap).unwrap());
    assert_eq!(remote.next_storage_key(&gap).unwrap(), Some(key(512)));
    for _ in 0..20 {
        read(512);
    }
    assert_eq!(requests.passes(), 3);
    read(2);
    read(258);
    assert_eq!(requests.passes(), 5);
    for index in 1..=13 {
        read(2 + 256 * index);
    }
    assert_eq!(requests.passes(), 5);
    read(4);
    read(6);
    assert_eq!(requests.passes(), 6);
    drop(remote);
    let remote = calls.begin(tests::FIRST, None).unwrap();
    assert!(remote.exists_storage(&key(4)).unwrap());
    assert!(remote.exists_storage(&key(6)).unwrap());
    assert_eq!(requests.passes(), 8);
    drop(remote);
    drop(calls);
    server.join().unwrap().unwrap();
}

#[test]
fn requests_accept_arbitrary_bytes_or_return_a_refusal() {
    let (_directory, store) = with_child(0);
    for block in [4092, tests::LAST] {
        let (socket, server) = tests::socket_pair(tests::publication(store.read_view()));
        let client = Client::connect(socket).unwrap().unwrap();
        for invalid in [0, tests::LAST + 1, u32::MAX] {
            let _ = client.state_open(invalid, None).unwrap_err();
        }
        let opened = client.state_open(block, None).unwrap();
        let handle = opened.handle;
        let child_root = client
            .state_get(handle, None, child().prefixed_storage_key().to_vec())
            .unwrap()
            .unwrap();
        let hashes = [
            opened.root,
            sp_core::H256::from_slice(&child_root),
            sp_core::H256::from(sp_core::hashing::blake2_256(&[9; 72])),
            sp_core::H256::zero(),
        ];
        for child in [None, Some(Vec::new()), Some(b"child".to_vec()), Some(vec![255; 192])] {
            for key in [
                Vec::new(),
                tests::key(),
                vec![255; 33],
                vec![0; 65537],
                well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX.to_vec(),
            ] {
                let _ = client.state_get(handle, child.clone(), key.clone());
                let _ = client.state_page(handle, child.clone(), key.clone(), vec![255], u32::MAX);
                for hash in hashes {
                    for odd in [None, Some(0), Some(240), Some(255)] {
                        let _ = client.state_node(handle, child.clone(), hash, (key.clone(), odd));
                    }
                }
            }
        }
        for seed in 0..64_u8 {
            let bytes = sp_core::hashing::blake2_256(&[seed]);
            let handle = client.state_open(block, Some(bytes)).unwrap().handle;
            let key = bytes.repeat(usize::from(seed % 4));
            let child = (seed % 2 == 0).then(|| bytes.to_vec());
            let _ = client.state_get(handle, child.clone(), key.clone());
            let _ = client.state_page(
                handle,
                child.clone(),
                key.clone(),
                bytes.to_vec(),
                u32::from(seed) * 7000,
            );
            let _ = client.state_node(handle, child, opened.root, (key, Some(bytes[0])));
        }
        let _ = client.state_open(block, None).unwrap();
        drop(client);
        server.join().unwrap().unwrap();
    }
    for kind in 0..3 {
        let (socket, server) = tests::socket_pair(tests::publication(store.read_view()));
        let client = Client::connect(socket).unwrap().unwrap();
        let handle = Handle(u32::MAX);
        match kind {
            0 => {
                let _ = client.state_get(handle, None, tests::key()).unwrap_err();
            }
            1 => {
                let _ =
                    client.state_page(handle, None, tests::prefix(), tests::key(), 0).unwrap_err();
            }
            _ => {
                let _ = client
                    .state_node(handle, None, sp_core::H256::zero(), tests::root())
                    .unwrap_err();
            }
        }
        assert_eq!(server.join().unwrap(), Err(Failure::InvalidHandle));
    }
}

#[test]
fn malformed_state_bodies_end_the_connection() {
    let (_directory, store) = with_child(0);
    let handle = Handle(1);
    for request in [
        Request::StateOpen(StateOpen { block: 4092, have: Some([1; 32]) }),
        Request::StateGet(StateGet { handle, child: None, key: tests::key() }),
        Request::StatePage(StatePage {
            handle,
            child: Some(vec![7]),
            prefix: tests::prefix(),
            start: tests::key(),
            bytes: 1,
        }),
        Request::StateNode(StateNode {
            handle,
            child: None,
            hash: sp_core::H256::zero(),
            prefix: tests::root(),
        }),
    ] {
        let bytes = request.encode();
        let truncated = [1, bytes.len() / 2, bytes.len() - 1, bytes.len() + 1].map(|length| {
            let mut body = bytes.clone();
            body.resize(length, 255);
            body
        });
        let arbitrary = (0..16_u8).map(|seed| {
            let mut body = sp_core::hashing::blake2_256(&[bytes[0], seed]);
            body[0] = bytes[0];
            body[5] |= 2; // Every state request starts with a u32 and an option.
            body.to_vec()
        });
        for body in truncated.into_iter().chain(arbitrary) {
            let (mut socket, server) = tests::socket_pair(tests::publication(store.read_view()));
            let _client = Client::connect(socket.try_clone().unwrap()).unwrap().unwrap();
            socket.write_all(&u32::try_from(body.len()).unwrap().to_le_bytes()).unwrap();
            socket.write_all(&body).unwrap();
            assert_eq!(server.join().unwrap(), Err(Failure::Malformed));
        }
    }
}

#[test]
fn capture_and_passes_refuse_growth_before_filling_the_call() {
    for operation in 0..3 {
        let mut limit = boundary::CALL_BYTES;
        for success in [true, false] {
            let (_directory, store) = with_child(8);
            let peak = Arc::new(AtomicUsize::new(0));
            let observed = peak.clone();
            let budget = Budget::with_reservation(limit, move |bytes| {
                let _ = observed.fetch_max(bytes, Ordering::Relaxed);
                Ok(())
            })
            .unwrap();
            let mut node = Node::<Vec<u8>>::try_new(
                tests::publication(store.read_view()),
                budget,
                Arc::default(),
                Arc::default(),
            )
            .unwrap();
            let baseline = node.budget.remaining();
            let mut charge = node.budget.charge(0).unwrap();
            let open = StateOpen { block: 4092, have: None };
            let opened = node.state_open(open, &mut charge);
            let result = if operation == 0 {
                assert!(baseline > size_of::<shukuzo_store::BlockTrie>());
                assert_eq!(node.state.is_some(), success);
                opened.map(drop)
            } else {
                let opened = opened.unwrap();
                let handle = opened.handle;
                drop(charge);
                charge = node.budget.charge(0).unwrap();
                peak.store(0, Ordering::Relaxed);
                if operation == 1 {
                    let page = StatePage {
                        handle,
                        child: None,
                        prefix: tests::prefix(),
                        start: Vec::new(),
                        bytes: u32::MAX,
                    };
                    let sent = node.state_page(page, &mut charge);
                    assert_eq!(node.output.lock().is_empty(), !success);
                    sent.map(drop)
                } else {
                    let root =
                        StateNode { handle, child: None, hash: opened.root, prefix: tests::root() };
                    node.state_node(root, &mut charge).map(|node| assert!(node.is_some()))
                }
            };
            drop(charge);
            let measured = peak.load(Ordering::Relaxed);
            if success {
                result.unwrap();
                assert!(measured > limit - node.budget.remaining());
                limit = measured - 1;
            } else {
                assert_eq!(result, Err(Failure::Limit));
                assert_eq!(measured, limit + 1);
            }
            node.state = None;
            assert_eq!(node.budget.remaining(), baseline);
        }
    }
}

#[test]
fn streaming_a_large_row_returns_the_permit_for_every_write() {
    let (_directory, mut publication) = tests::populated();
    let gate = ReadGate::new(core::num::NonZeroUsize::MIN);
    publication.reads = gate.clone();
    let (worker, socket) = UnixStream::pair().unwrap();
    let frames = Frames::new(Arc::new((socket, Arc::clone(gate.enter().semaphore()))), |pair| {
        assert_eq!(pair.1.available_permits(), 1);
        &pair.0
    });
    let pass = frames.pass();
    let mut node = Node::try_new(
        publication,
        Budget::try_new(boundary::CALL_BYTES).unwrap(),
        Arc::new(parking_lot::Mutex::new(frames)),
        pass,
    )
    .unwrap();
    let mut charge = node.budget.charge(0).unwrap();
    let handle =
        node.state_open(StateOpen { block: tests::LAST, have: None }, &mut charge).unwrap().handle;
    let reader = std::thread::spawn(move || {
        let mut wire = Wire::new(worker);
        assert_eq!(wire.answer::<Option<Vec<u8>>>().unwrap(), Some(tests::large()));
        let (rows, complete) = wire.answer::<(boundary::Page, bool)>().unwrap();
        assert_eq!(rows.0, [(b"large".to_vec(), tests::large())]);
        assert!(complete);
    });
    let key = b"large".to_vec();
    Request::StateGet(StateGet { handle, child: None, key: key.clone() })
        .dispatch(&mut node, &mut charge)
        .unwrap();
    Request::StatePage(StatePage { handle, child: None, prefix: key, start: Vec::new(), bytes: 0 })
        .dispatch(&mut node, &mut charge)
        .unwrap();
    reader.join().unwrap();
}

#[test]
fn a_rebuild_serves_a_point_on_the_same_permit_between_frames() {
    let (_directory, store) = with_child(4096);
    let mut publication = tests::publication(store.read_view());
    let gate = ReadGate::new(core::num::NonZeroUsize::MIN);
    publication.reads = gate.clone();
    let (socket, server) = tests::socket_pair(publication.clone());
    let point = Client::connect(socket).unwrap().unwrap();
    let handle = point.state_open(4092, None).unwrap().handle;
    let root =
        point.state_get(handle, None, child().prefixed_storage_key().to_vec()).unwrap().unwrap();
    let (worker, socket) = UnixStream::pair().unwrap();
    let permits = Arc::clone(gate.enter().semaphore());
    let frames = Frames::new(Arc::new((socket, permits.clone())), |pair| {
        assert_eq!(pair.1.available_permits(), 1);
        &pair.0
    });
    let turns = Arc::new(AtomicUsize::new(0));
    let seen = turns.clone();
    let held = permits.clone();
    let budget = Budget::with_reservation(boundary::CALL_BYTES, move |bytes| {
        if bytes > 0 {
            assert_eq!(held.available_permits(), 0);
        }
        Ok(())
    })
    .unwrap();
    let budget = Arc::new(frames.budget(budget, move || {
        assert_eq!(permits.available_permits(), 1);
        assert_eq!(point.state_get(handle, None, tests::key()).unwrap(), Some(vec![9; 72]));
        let _ = seen.fetch_add(1, Ordering::Relaxed);
        true
    }));
    let pass = frames.pass();
    let mut node = Node::try_new(
        publication,
        Budget::try_new(boundary::CALL_BYTES).unwrap(),
        Arc::new(parking_lot::Mutex::new(frames)),
        pass,
    )
    .unwrap();
    let mut charge = node.budget.charge(0).unwrap();
    let handle =
        node.state_open(StateOpen { block: 4092, have: None }, &mut charge).unwrap().handle;
    let request = StateNode {
        handle,
        child: Some(child().storage_key().to_vec()),
        hash: sp_core::H256::from_slice(&root),
        prefix: tests::root(),
    };
    Request::StateNode(request).dispatch(&mut node, &mut budget.charge(0).unwrap()).unwrap();
    assert!(Wire::new(worker).answer::<Option<Vec<u8>>>().unwrap().is_some());
    assert!(turns.load(Ordering::Relaxed) >= 4096 * 256 / boundary::FRAME_BYTES);
    drop(budget);
    server.join().unwrap().unwrap();
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "measure real point-read latency while the reads gate is saturated"
)]
fn a_point_read_gets_a_turn_during_concurrent_historical_roots() {
    let (_directory, store) = with_child(4096);
    let publication = tests::publication(store.read_view());
    let at = store
        .read_view()
        .finalized(Some(&sp_runtime::generic::BlockId::Number(4092)))
        .unwrap()
        .unwrap();
    let direct = store.state_at(at.hash(), TrieCacheContext::Untrusted).unwrap();
    let cores = std::thread::available_parallelism().unwrap().get();
    let barrier = Barrier::new(cores + 1);
    let (socket, server) = tests::socket_pair(publication.clone());
    let point = Client::connect(socket).unwrap().unwrap();
    let handle = point.state_open(4092, None).unwrap().handle;
    std::thread::scope(|scope| {
        let mut readers = Vec::new();
        for _ in 0..cores {
            let (socket, server) = tests::socket_pair(publication.clone());
            let client = Arc::new(Client::connect(socket).unwrap().unwrap());
            let mut calls = Calls::new(client);
            let _ = calls.begin(4092, None).unwrap();
            let child = child();
            let barrier = &barrier;
            readers.push(scope.spawn(move || {
                let remote = calls.begin(4092, None).unwrap();
                let _ = remote.storage(&child.prefixed_storage_key()).unwrap();
                let _ = barrier.wait();
                let (root, _, _) = remote.child_storage_root(
                    &child,
                    [(b"a".as_slice(), Some(b"write".as_slice()))].into_iter(),
                    StateVersion::V1,
                );
                drop(remote);
                drop(calls);
                server.join().unwrap().unwrap();
                root
            }));
        }
        let _ = barrier.wait();
        let mut times = Vec::new();
        while readers.iter().any(|reader| !reader.is_finished()) {
            let start = Instant::now();
            assert_eq!(point.state_get(handle, None, tests::key()).unwrap(), Some(vec![9; 72]));
            times.push(start.elapsed());
        }
        eprintln!("{cores} roots, {} point reads, slowest {:?}", times.len(), times.iter().max());
        let roots: Vec<_> = readers.into_iter().map(|thread| thread.join().unwrap()).collect();
        let expected = direct
            .child_storage_root(
                &child(),
                [(b"a".as_slice(), Some(b"write".as_slice()))].into_iter(),
                StateVersion::V1,
            )
            .0;
        assert!(roots.iter().all(|root| *root == expected));
        assert_ne!(times.len(), 0);
    });
    drop(point);
    server.join().unwrap().unwrap();
}

#[test]
fn a_cancelled_rebuild_stops_between_frames() {
    let (_directory, store) = with_child(1024);
    let budget = Budget::try_new(boundary::CALL_BYTES).unwrap();
    let mut node = Node::<Vec<u8>>::try_new(
        tests::publication(store.read_view()),
        budget,
        Arc::default(),
        Arc::default(),
    )
    .unwrap();
    let open = StateOpen { block: 4092, have: None };
    let mut charge = node.budget.charge(0).unwrap();
    let opened = node.state_open(open, &mut charge).unwrap();
    let visits = Arc::new(AtomicUsize::new(0));
    let checks = visits.clone();
    let budget = Budget::try_new(boundary::CALL_BYTES)
        .unwrap()
        .while_active(move || checks.fetch_add(1, Ordering::Relaxed) == 0);
    let mut charge = Arc::new(budget).charge(0).unwrap();
    let request = StateNode {
        handle: opened.handle,
        child: Some(child().storage_key().to_vec()),
        hash: sp_core::H256::zero(),
        prefix: tests::root(),
    };
    assert!(matches!(node.state_node(request, &mut charge), Err(Failure::Closed)));
    assert_eq!(visits.load(Ordering::Relaxed), 2);
}

#[test]
fn a_truncated_form_transfer_is_refused() {
    let (_directory, publication) = tests::populated();
    let (socket, server) = tests::socket_pair(publication);
    let client = Client::connect(socket).unwrap().unwrap();
    let opened = client.state_open(tests::FIRST, None).unwrap();
    drop(client);
    server.join().unwrap().unwrap();

    let (socket, sender) = UnixStream::pair().unwrap();
    let sender = Arc::new(sender);
    Frames::new(sender.clone(), |socket| socket).reply(&Ok(&opened)).unwrap();
    let rights = [opened.form.as_ref().unwrap().as_fd(); 8];
    #[expect(clippy::disallowed_types, reason = "rustix takes uninitialized ancillary storage")]
    let mut space = [core::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(8))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    assert!(control.push(SendAncillaryMessage::ScmRights(&rights)));
    assert_eq!(
        net::sendmsg(
            sender.as_ref(),
            &[std::io::IoSlice::new(&[0])],
            &mut control,
            SendFlags::empty()
        )
        .unwrap(),
        1
    );
    let request = StateOpen { block: tests::FIRST, have: None };
    assert!(matches!(Wire::new(socket).open(request), Err(Failure::Malformed)));
}
