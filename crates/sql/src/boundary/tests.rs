use std::io::Write as _;
use std::sync::{Mutex, Weak};

use shukuzo_test_support::runtime;

use super::*;
use crate::history::tests::runtimes;

const FIRST: u32 = 4094;
const LAST: u32 = 4095;

static LOOPBACKS: Mutex<Vec<(Weak<Client>, std::thread::JoinHandle<()>)>> = Mutex::new(Vec::new());

pub(crate) fn drain() {
    let mut active = LOOPBACKS.lock().unwrap();
    let mut keep = Vec::with_capacity(active.len());
    let mut join = Vec::new();
    for (client, handle) in active.drain(..) {
        if client.strong_count() == 0 {
            join.push(handle);
        } else {
            keep.push((client, handle));
        }
    }
    *active = keep;
    drop(active);
    for handle in join {
        let _ = handle.join();
    }
}

impl Client {
    pub(crate) fn connect(socket: UnixStream) -> Result<Option<Self>, Failure> {
        Ok(Self::connect_declaration(socket)?.client)
    }
}

fn serve(
    socket: UnixStream,
    publication: Option<Publication>,
    forms: impl FnOnce(&Arc<DontWaitSocket>) -> Arc<Forms>,
) -> Result<(), Failure> {
    let rt = tokio::runtime::Builder::new_current_thread().enable_io().build()?;
    let _entered = rt.enter();
    let socket = Arc::new(DontWaitSocket::try_new(socket)?);
    let forms = forms(&socket);
    let mut frames = Frames::new(Arc::clone(&socket), DontWaitSocket::blocking);
    let open = publication.as_ref().map(|publication| &*publication.open);
    send_reply(&mut frames, &Ok(Init { ss58_format: None, open }))?;
    let Some(publication) = publication else { return Ok(()) };
    let reader = Arc::clone(&socket);
    let budget =
        frames.budget(Budget::try_new(CALL_BYTES)?, move || import::waiting(reader.blocking()));
    let node = Node::try_new(publication, forms, budget, frames.pass())?;
    match rt.block_on(serve_loop(node, frames, &socket, rt.handle())) {
        Err(Failure::Closed) => Ok(()),
        outcome => outcome,
    }
}

fn loopback_view(
    view: ReadView,
    at: Option<&BlockId<Block>>,
    reads: ReadGate,
) -> Result<Option<Arc<Client>>, DataFusionError> {
    let (client, server) = UnixStream::pair().map_err(|error| Failure::from(error).into_error())?;
    let store = Arc::clone(view.store());
    let publication = Publication::capture(view, at, reads).map_err(Failure::into_error)?;
    let handle = std::thread::Builder::new()
        .name(String::from("shukuzo-boundary-test"))
        .spawn(move || {
            let _ = serve(server, publication, |socket| forms_for(&store, socket));
        })
        .map_err(|error| Failure::from(error).into_error())?;
    let connected =
        Client::connect(client).map(|client| client.map(Arc::new)).map_err(Failure::into_error)?;
    if let Some(ref client) = connected {
        LOOPBACKS.lock().unwrap().push((Arc::downgrade(client), handle));
    } else {
        let _ = handle.join();
    }
    Ok(connected)
}

pub(crate) fn loopback(
    store: &Arc<Store>,
    at: Option<&BlockId<Block>>,
    reads: ReadGate,
) -> Result<Option<Arc<Client>>, DataFusionError> {
    loopback_view(store.read_view(), at, reads)
}

pub(crate) fn connect(view: ReadView, head: &Finalized) -> Result<Arc<Client>, DataFusionError> {
    Ok(loopback_view(
        view,
        Some(&BlockId::Hash(head.hash())),
        ReadGate::new(core::num::NonZeroUsize::MIN),
    )?
    .expect("connecting to a known finalized head captures a publication"))
}

fn entry() -> Entry {
    Entry::Main(shukuzo_core::merkle::Key::Prefix([7; 32]))
}

fn name() -> declared::StorageName {
    declared::StorageName {
        pallet: String::from("Test"),
        name: String::from("Item"),
        prefix: frame_decode::storage::encode_storage_key_prefix("Test", "Item"),
    }
}

fn key() -> Vec<u8> {
    [[7; 32].as_slice(), &0_u32.encode()].concat()
}

fn history() -> Vec<Requested> {
    vec![Requested { entries: BTreeSet::from([entry(), Entry::Extrinsics]), blocks: FIRST..=LAST }]
}

/// The first delivery, of at most `rows` rows, of the writes under `prefixes`.
fn scan(client: &Client, prefixes: Vec<Vec<u8>>, rows: NonZeroU32) -> Result<Delivery, Failure> {
    let storage = file::Storage::Changes(entry());
    let blocks = BlockSet::from(FIRST..=LAST);
    let sought = Sought::Prefixes(prefixes);
    Ok(client.scan(storage, blocks, Direction::Forward, sought, Wanted::Rows, rows)?.1)
}

fn root() -> (Vec<u8>, Option<u8>) {
    (Vec::new(), None)
}

pub(crate) fn pair(view: ReadView) -> (UnixStream, std::thread::JoinHandle<Result<(), Failure>>) {
    socket_pair(publication(view))
}

fn socket_pair(
    publication: Publication,
) -> (UnixStream, std::thread::JoinHandle<Result<(), Failure>>) {
    let (client, server) = UnixStream::pair().unwrap();
    (client, std::thread::spawn(move || serve(server, Some(publication), |_| forms())))
}

fn extrinsic() -> Vec<u8> {
    vec![4_u8, 1, 2, 3].encode()
}

fn large() -> Vec<u8> {
    vec![42; FRAME_BYTES + 1]
}

fn populated() -> (shukuzo_test_utils::directory::Scratch, Publication) {
    let metadata = runtime::storage_metadata(
        ("Test", 1),
        "Test",
        "Item",
        frame_metadata::v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    );
    let version =
        runtime::version("generated", 1, 1, &[("Core", 4), ("Metadata", 1), ("AuraApi", 1)]);
    let code = runtime::module(&[
        ("Core_version", version.encode()),
        ("Metadata_metadata", metadata.encode().encode()),
        ("AuraApi_slot_duration", 1000_u64.encode()),
    ]);
    let states = (0..3_u32)
        .map(|block| {
            BTreeMap::from([
                (Vec::from(sp_storage::well_known_keys::CODE), code.clone()),
                (key(), block.encode()),
                (Vec::from(b"large"), large()),
                (name().prefix.to_vec(), block.encode()),
            ])
        })
        .collect();
    let body = sp_runtime::OpaqueExtrinsic::from_bytes(&extrinsic()).unwrap();
    let (directory, store, _, _) =
        crate::history::tests::closed(states, [Vec::new(), vec![body], Vec::new()], Some(42), &[]);
    (directory, publication(store.read_view()))
}

fn forms() -> Arc<Forms> {
    Arc::new(|_, _| Ok(std::fs::File::open("Cargo.toml")?))
}

fn publication(view: ReadView) -> Publication {
    Publication::capture(view, None, ReadGate::new(std::thread::available_parallelism().unwrap()))
        .unwrap()
        .unwrap()
}

#[test]
fn a_state_page_can_span_frames() {
    let (_directory, store) = populated();
    let (socket, server) = socket_pair(store);
    let client = Client::connect(socket).unwrap().unwrap();
    let _ = client.state_open(LAST + 1, None).unwrap_err();
    let opened = client.state_open(LAST, None).unwrap();
    assert!(opened.form.is_some());
    let (rows, complete) =
        client.state_page(opened.handle, None, Vec::from(b"large"), Vec::new(), 1).unwrap();
    assert_eq!(rows, [(Vec::from(b"large"), large())]);
    assert!(complete);
    drop(client);
    server.join().unwrap().unwrap();
}

#[test]
fn malformed_requests_release_all_captures() {
    let (_directory, store, _, _) = crate::history::tests::store(8, None);
    let baseline = Arc::strong_count(&store);
    for (invalid, expected) in [
        ((0_u8, vec![0_u8; MAX_REQUEST_BYTES]), Failure::Oversized),
        ((255, Vec::new()), Failure::Malformed),
        ((0, vec![255]), Failure::Malformed),
    ] {
        let (socket, server) = pair(store.read_view());
        let client = Client::connect(socket).unwrap().unwrap();
        let _ = client.history(history()).unwrap();
        assert!(Arc::strong_count(&store) > baseline);
        let encoded = invalid.encode();
        let size = u32::try_from(encoded.len()).unwrap();
        let mut wire = client.wire.lock();
        let _ = wire.socket().write_all(&size.to_le_bytes());
        let _ = wire.socket().write_all(&encoded);
        let _ = read_answer::<()>(&mut wire).unwrap_err();
        drop(wire);
        assert_eq!(server.join().unwrap(), Err(expected));
        assert_eq!(Arc::strong_count(&store), baseline);
    }
}

#[test]
fn a_short_prefix_and_a_broken_pipe_both_end_the_call() {
    let (mut worker, server) = UnixStream::pair().unwrap();
    worker.write_all(&[0]).unwrap();
    drop(worker);
    assert_eq!(
        frame::read_request::<u8>(&server, MAX_REQUEST_BYTES, &mut Charge::default())
            .map_err(Failure::from),
        Err(Failure::Closed)
    );
    let mut frames = Frames::new(Arc::new(server), |socket| socket);
    assert_eq!(send_reply(&mut frames, &Ok(())), Err(Failure::Closed));
}

#[test]
fn the_decoded_request_fits_the_same_account_as_its_frame() {
    let (_directory, store, _, _) = crate::history::tests::store(8, None);
    let baseline = Arc::strong_count(&store);
    let captured = publication(store.read_view());
    let (socket, worker) = UnixStream::pair().unwrap();
    let (peer, answer) = UnixStream::pair().unwrap();
    let server = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_io().build().unwrap();
        let _entered = rt.enter();
        let worker = Arc::new(DontWaitSocket::try_new(worker).unwrap());
        rt.block_on(serve_flight_call(worker, answer, captured, rt.handle().clone()))
    });
    let mut flight = Wire::new(peer);
    send_sized(
        &mut flight,
        &Task::Prepare { sql: String::from("SELECT 1") }.encode(),
        MAX_TASK_FRAME_BYTES,
    )
    .unwrap();
    let (client, ..) = Client::connect_work(socket).unwrap();
    let mut wide_prefix = prefix();
    wide_prefix.resize(1 << 20, 0xFF);
    for _ in 0..16 {
        let Delivery { rest, .. } =
            scan(&client, vec![key(), wide_prefix.clone()], NonZeroU32::MIN).unwrap();
        assert!(rest.is_some());
    }
    let request = Request::Pairs(Pairs {
        entry: entry(),
        pairs: vec![(None, FIRST); 800_000],
        whole: false,
        provenance: Provenance::Applied,
    });
    // The trailing byte would be malformed if the decoder ever reached it.
    let request = (request, 0_u8);
    assert!(request.encoded_size() < MAX_REQUEST_BYTES);
    assert_eq!(call_wire::<(), _>(&mut client.wire.lock(), &request), Err(Failure::Limit));
    assert_eq!(server.join().unwrap(), Err(Failure::Limit));
    assert_eq!(Arc::strong_count(&store), baseline);
}

#[test]
fn point_batches_preserve_order_across_the_frame_limit() {
    let (_directory, store) = populated();
    let (socket, server) = socket_pair(store);
    let requests = crate::probe::tests::Watch::requests(&socket);
    let client = Client::connect(socket).unwrap().unwrap();
    let wide = Bytes::from(vec![7; MAX_REQUEST_BYTES / 2]);
    let pairs = [wide.clone(), wide, Bytes::from(key())].map(|key| (Some(key), LAST));
    let (rows, _) = client.rows_at(&entry(), &pairs, Provenance::Applied).unwrap();
    let [None, None, Some(row)] = rows.as_slice() else { panic!("out of order: {rows:?}") };
    assert_eq!(row.key(), key());
    assert_eq!(requests.passes(), 3);
    drop(client);
    server.join().unwrap().unwrap();
}

#[test]
fn a_selection_is_asked_once_for_its_span() {
    let (_directory, store) = populated();
    let (socket, server) = socket_pair(store);
    let requests = crate::probe::tests::Watch::requests(&socket);
    let client = Client::connect(socket).unwrap().unwrap();
    let before = requests.passes();
    let selected = client.selection(FIRST).unwrap();
    assert!(selected.0.contains(&LAST));
    assert_eq!(client.selection(LAST).unwrap(), selected);
    assert_eq!(requests.passes(), before + 1);
    // A block above the head stays refused by the node.
    let refused = client.selection(LAST + 1).unwrap_err();
    assert_eq!(refused, client.selection(LAST + 1).unwrap_err());
    assert_eq!(requests.passes(), before + 3);
    drop(client);
    server.join().unwrap().unwrap();
}

#[test]
fn a_scan_takes_one_round_trip_per_batch() {
    let (_directory, store, _, _) = crate::history::tests::store(64, None);
    let (socket, server) = pair(store.read_view());
    let requests = crate::probe::tests::Watch::requests(&socket);
    let client = Client::connect(socket).unwrap().unwrap();
    let before = requests.passes();
    let limit = NonZeroU32::new(8).unwrap();
    let mut batches = 0;
    let mut rows = 0;
    let mut next = Some(scan(&client, vec![prefix()], limit).unwrap());
    while let Some(Delivery { versions, rest, .. }) = next {
        batches += 1;
        rows += versions.iter().count();
        next = rest.map(|id| client.visit(id, limit).unwrap());
    }
    assert_eq!(rows, 128);
    assert!(batches > 1);
    assert_eq!(requests.passes(), before + batches);
    drop(client);
    server.join().unwrap().unwrap();
}

#[test]
fn a_scan_of_one_key_is_answered_at_once() {
    let (_directory, store) = populated();
    let (socket, server) = socket_pair(store);
    let client = Client::connect(socket).unwrap().unwrap();
    let absent = [prefix(), vec![0xFF; 4]].concat();
    let limit = NonZeroU32::new(8).unwrap();
    for (key, written) in [(key(), vec![LAST, FIRST]), (absent, Vec::new())] {
        let scan = |blocks| {
            let storage = file::Storage::Changes(entry());
            let sought = Sought::Keys(vec![key.clone()]);
            client.scan(
                storage,
                BlockSet::from(blocks),
                Direction::Reverse,
                sought,
                Wanted::Rows,
                limit,
            )
        };
        let (covered, Delivery { versions, reads, rest, .. }) = scan(FIRST..=LAST).unwrap();
        assert_eq!(covered, FIRST..=LAST);
        assert_eq!(versions.iter().map(|version| version.block).collect::<Vec<_>>(), written);
        // A key the store holds no write of opens no file.
        assert_eq!(reads.is_empty(), written.is_empty());
        assert!(rest.is_none());
        let refused = scan(FIRST..=LAST + 1).unwrap_err();
        assert!(matches!(refused, Failure::MissingHistory(_)), "{refused:?}");
    }
    drop(client);
    server.join().unwrap().unwrap();
}

fn prefix() -> Vec<u8> {
    vec![7; 32]
}

#[test]
fn a_refused_first_delivery_leaves_its_call_usable() {
    let (directory, publication) = populated();
    let kind = file::Kind::Storage(file::Storage::Changes(entry()));
    let file = publication.store.pin(&kind, FIRST - 1).unwrap().file();
    let damaged =
        std::fs::OpenOptions::new().write(true).open(directory.path().join(file.name())).unwrap();
    std::os::unix::fs::FileExt::write_all_at(&damaged, &[0; 4], file.bytes() - 4).unwrap();
    publication.store.uncheck_test(&file);
    let (socket, server) = socket_pair(publication);
    let client = Client::connect(socket).unwrap().unwrap();
    for _ in 0..2 {
        let refused = scan(&client, vec![key()], NonZeroU32::MIN).unwrap_err();
        assert!(matches!(refused, Failure::Status { code: _, message: _ }), "{refused:?}");
    }
    let _ = client.history(history()).unwrap();
    drop(client);
    server.join().unwrap().unwrap();
}

#[test]
fn scans_exhaust_only_their_own_call() {
    let (_directory, store, _, _) = crate::history::tests::store(8, None);
    let (other_socket, other_server) = pair(store.read_view());
    let other = Client::connect(other_socket).unwrap().unwrap();
    let baseline = Arc::strong_count(&store);
    let (socket, server) = pair(store.read_view());
    let client = Client::connect(socket).unwrap().unwrap();
    let error = (0..10_000)
        .try_for_each(|_| scan(&client, vec![key(), vec![7; 1 << 16]], NonZeroU32::MIN).map(|_| ()))
        .unwrap_err();
    assert_eq!(error, Failure::Limit);
    let status = Status::from(crate::error::wording(&error.into_error()));
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert!(status.message().contains("node call memory exceeds"), "{status}");
    assert_eq!(server.join().unwrap(), Err(Failure::Limit));
    assert_eq!(Arc::strong_count(&store), baseline);
    let _ = other.history(history()).unwrap();
    drop(other);
    other_server.join().unwrap().unwrap();
}

#[test]
fn a_body_larger_than_a_frame_arrives_whole() {
    let code = runtime::metadata_code(1, 1, runtime::empty_metadata());
    let state = BTreeMap::from([(Vec::from(sp_storage::well_known_keys::CODE), code)]);
    let bytes = vec![4_u8; 10 << 20].encode();
    let body = sp_runtime::OpaqueExtrinsic::from_bytes(&bytes).unwrap();
    let (_directory, store, _, _) = crate::history::tests::imported(
        vec![state; 3],
        [Vec::new(), vec![body], Vec::new()],
        None,
        &[],
        false,
    );
    let (socket, server) = pair(store.read_view());
    let client = Client::connect(socket).unwrap().unwrap();
    let error = client.extrinsics(vec![(LAST + 1, 0)]).unwrap_err();
    assert!(matches!(error, Failure::MissingHistory(_) | Failure::Status { code: _, message: _ }));
    let (lengths, values, _) = client.extrinsics(vec![(FIRST, 0), (FIRST, 1)]).unwrap();
    assert_eq!(lengths, [Some(u32::try_from(bytes.len()).unwrap()), None]);
    assert_eq!(values, bytes);
    drop(client);
    server.join().unwrap().unwrap();
}

#[test]
fn rows_that_fill_a_batch_fit_the_call() {
    let code = runtime::metadata_code(1, 1, runtime::empty_metadata());
    let columns = import::Columns { keys: true, blocks: Provenance::Reported, values: true };
    let limit = NonZeroU32::new(8192).unwrap();
    for (count, bytes) in [(1_u32, 8 << 20), (4500, 1990)] {
        for close in [false, true] {
            let state = |block: u8| {
                let rows = (0..count).map(|key| [prefix(), key.encode()].concat());
                let mut state: BTreeMap<_, _> = rows.map(|key| (key, vec![block; bytes])).collect();
                let _ = state.insert(sp_storage::well_known_keys::CODE.to_vec(), code.clone());
                state
            };
            let states = vec![state(0), state(1), state(2)];
            let (_directory, store, _, _) =
                crate::history::tests::imported(states, Default::default(), None, &[], close);
            let (socket, server) = pair(store.read_view());
            let client = Client::connect(socket).unwrap().unwrap();
            let (mut read, mut after) = (0, None);
            loop {
                let prefixes = vec![prefix()];
                let (page, _) =
                    client.as_of_rows(entry(), LAST, prefixes, after, columns, limit).unwrap();
                read += page.rows;
                after = page.after;
                if after.is_none() {
                    break;
                }
            }
            assert_eq!(read, count);

            let mut writes = 0;
            let mut next = Some(scan(&client, vec![prefix()], limit).unwrap());
            while let Some(Delivery { versions, rest, .. }) = next {
                writes += versions.iter().count();
                next = rest.map(|id| client.visit(id, limit).unwrap());
            }
            assert_eq!(writes, 2 * usize::try_from(count).unwrap());
            drop(client);
            server.join().unwrap().unwrap();
        }
    }
}

#[test]
fn stateless_scan_and_state_drop_views_between_requests() {
    let (_directory, store, _, _) = crate::history::tests::store(32, None);
    let view = store.read_view();
    let (socket, server) = pair(view);
    let client = Client::connect(socket).unwrap().unwrap();
    let after_connect = Arc::strong_count(&store);
    let limit = NonZeroU32::new(7).unwrap();
    let mut next = Some(scan(&client, vec![prefix()], limit).unwrap());
    let opened = client.state_open(LAST, None).unwrap();
    let mut rows = Vec::new();
    let mut pages = 0_usize;
    while let Some(Delivery { versions: batch, rest, .. }) = next {
        assert_eq!(Arc::strong_count(&store), after_connect);
        pages += 1;
        rows.extend(batch.iter().map(|version| (version.block, Vec::from(version.key))));
        let code = client
            .state_get(opened.handle, None, sp_storage::well_known_keys::CODE.to_vec())
            .unwrap();
        assert!(code.is_some());
        next = rest.map(|id| client.visit(id, limit).unwrap());
    }
    assert!(pages > 4, "scan must span multiple stateless pages");
    assert_eq!(rows.len(), 64);
    drop(client);
    server.join().unwrap().unwrap();
}

mod state;

#[test]
fn concurrent_flight_calls_do_not_pin_blocking_threads() {
    let (_directory, store, _, _) = crate::history::tests::store(8, None);
    let baseline = Arc::strong_count(&store);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let _entered = rt.enter();
    let blocking = rt.handle().clone();
    let mut servers = Vec::new();
    let mut pairs = Vec::new();
    for _ in 0..4 {
        let captured = publication(store.read_view());
        let (worker_client, worker_server) = UnixStream::pair().unwrap();
        let (flight_client, flight_server) = UnixStream::pair().unwrap();
        let handle = blocking.clone();
        servers.push(rt.spawn(serve_flight_call(
            Arc::new(DontWaitSocket::try_new(worker_server).unwrap()),
            flight_server,
            captured,
            handle,
        )));
        pairs.push((Wire::new(flight_client), worker_client));
    }
    let barrier = Arc::new(std::sync::Barrier::new(4));
    let drivers: Vec<_> = pairs
        .into_iter()
        .map(|(mut flight, socket)| {
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                send_sized(
                    &mut flight,
                    &Task::Prepare { sql: String::from("SELECT 1") }.encode(),
                    MAX_TASK_FRAME_BYTES,
                )
                .unwrap();
                let (client, _, mut results) = Client::connect_work(socket).unwrap();
                // Hold all four leases open together, then dispatch store reads simultaneously
                // against the single-thread blocking pool.
                let _ = barrier.wait();
                assert!(client.selection(FIRST).unwrap().0.contains(&FIRST));
                let _ = barrier.wait();
                results.send_terminal(Terminal::Done).unwrap();
                let answer: Option<AnswerFrame> = frame::read_request(
                    flight.socket(),
                    MAX_ANSWER_FRAME_BYTES,
                    &mut Charge::default(),
                )
                .unwrap();
                assert!(matches!(answer, Some(AnswerFrame::End(Terminal::Done))));
            })
        })
        .collect();
    rt.block_on(async {
        tokio::time::timeout(core::time::Duration::from_secs(15), async {
            for server in servers {
                assert_eq!(server.await.unwrap(), Err(Failure::Closed));
            }
        })
        .await
        .expect("concurrent Flight calls must not exhaust a single blocking thread");
    });
    for driver in drivers {
        driver.join().unwrap();
    }
    assert_eq!(Arc::strong_count(&store), baseline);
}

#[test]
fn raw_frame_charge_stays_counted_until_buffer_drops() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_io().build().unwrap();
    rt.block_on(async {
        let (mut writer, mut reader) = tokio::net::UnixStream::pair().unwrap();
        let payload = vec![0x5A_u8; 4096];
        let mut wire = Vec::with_capacity(4 + payload.len());
        wire.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
        wire.extend_from_slice(&payload);
        tokio::io::AsyncWriteExt::write_all(&mut writer, &wire).await.unwrap();

        let budget = Arc::new(Budget::try_new(payload.len() + 256).unwrap());
        let mut charge = budget.charge(0).unwrap();
        let (bytes, frame_charge) =
            frame::read_raw_request_async(&mut reader, MAX_REQUEST_BYTES, &mut charge)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(bytes, payload);
        assert!(frame_charge.bytes() >= payload.len());
        assert!(budget.remaining() <= 256);
        let _ = budget.charge(512).unwrap_err();
        drop(bytes);
        drop(frame_charge);
        assert_eq!(budget.remaining(), budget.limit());
    });
}

#[test]
fn the_head_is_captured_once_for_each_commit() {
    let code = crate::history::tests::code(Vec::new());
    let states: Vec<_> = (0..3_u32)
        .map(|block| {
            BTreeMap::from([
                (Vec::from(sp_storage::well_known_keys::CODE), code.clone()),
                (key(), block.encode()),
            ])
        })
        .collect();
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    let limits = shukuzo_workers::pool::Limits {
        query_memory: 1 << 30,
        query_bytes: crate::flight::QUERY_BYTES,
        stack_bytes: crate::flight::STACK_BYTES,
        call_bytes: CALL_BYTES,
        cpus: core::num::NonZeroUsize::MIN,
        pre_fork: 1,
    };
    let (pool, _supervisor) = shukuzo_workers::pool::channel(&limits, None).unwrap();
    let reads = ReadGate::new(core::num::NonZeroUsize::MIN);
    let publications = Publications::new(Arc::clone(&store), pool, reads);
    let mut held = Vec::new();
    for block in 1..3 {
        runtimes::append(
            &store,
            &mut authority,
            &headers[block],
            &states[block - 1],
            &states[block],
        );
        assert!(publications.kept(None).is_none());
        let captured = publications.capture(None).unwrap().unwrap();
        assert_eq!(captured.head(), (headers[block].number, headers[block].hash()));
        let old = BlockId::Number(headers[block].number - 1);
        assert!(publications.capture(Some(&old)).unwrap().is_some());
        assert!(publications.kept(Some(&old)).is_none());
        for at in [
            None,
            Some(BlockId::Number(headers[block].number)),
            Some(BlockId::Hash(headers[block].hash())),
        ] {
            let kept = publications.kept(at.as_ref()).unwrap();
            assert!(Arc::ptr_eq(&kept.open, &captured.open));
        }
        held.push(captured);
    }
    assert!(!Arc::ptr_eq(&held[0].open, &held[1].open));
}
