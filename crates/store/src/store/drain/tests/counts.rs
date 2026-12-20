use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::io::Write as _;
use std::sync::Arc;

use redb::ReadableDatabase as _;
use sc_client_api::backend::NewBlockState;
use shukuzo_core::block::Header;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, InMemoryBackend, IterArgs};
use sp_storage::StateVersion;

use crate::store::backend::tests::{self, Signed};
use crate::{Store, limits};

struct Held {
    store: Arc<Store>,
    states: Vec<(Header, InMemoryBackend<BlakeTwo256>)>,
    #[expect(dead_code, reason = "keeps the store directory until the held states drop")]
    directory: shukuzo_test_utils::directory::Scratch,
}

fn key(index: u8) -> Vec<u8> {
    [[0x42; 32].as_slice(), &[index]].concat()
}

fn held(blocks: u32, first: u32, blocks_per_file: u32, cache_bytes: u64) -> Held {
    held_with(
        blocks,
        first,
        blocks_per_file,
        cache_bytes,
        (0..4).map(|index| (key(index), Some(vec![0; 64]))).collect(),
    )
}

fn held_with(
    blocks: u32,
    first: u32,
    blocks_per_file: u32,
    cache_bytes: u64,
    writes: sp_state_machine::StorageCollection,
) -> Held {
    let mut chain = Signed::bootstrapped(vec![(None, writes)]);
    chain.blocks_per_file = blocks_per_file;
    chain.headers[0].number = first;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open_within(directory.path(), cache_bytes);
    store.close_all().unwrap();
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(
        vec![(
            None,
            chain.storage().top.into_iter().map(|(key, value)| (key, Some(value))).collect(),
        )],
        StateVersion::V1,
    );
    let mut parent = chain.headers[0].clone();
    let mut states = Vec::new();
    for number in 1..=blocks {
        let (header, changes) =
            chain.child(&store, &parent, (&key(0), number.to_le_bytes().repeat(16)), &[]);
        sdk.insert(vec![(None, changes.clone())], StateVersion::V1);
        assert_eq!(header.state_root, *sdk.root());
        tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        parent = header.clone();
        states.push((header, sdk.clone()));
    }
    let held = Held { store, states, directory };
    verify(&held);
    let commit = held.store.core.published.load().commit;
    let route: Vec<_> = held.states.iter().map(|(header, _)| header).collect();
    tests::finalize(&held.store, &route, chain.justify(route.last().unwrap()), Vec::new()).unwrap();
    assert_eq!(held.store.core.published.load().commit, commit + 1);
    let held_blocks: usize = held
        .store
        .overlay
        .read()
        .generations
        .iter()
        .map(|crate::store::LiveGeneration { ordinal: _, blocks: _, generation }| {
            generation.handles().len()
        })
        .sum();
    assert_eq!(held_blocks, usize::try_from(blocks).unwrap());
    verify(&held);
    held
}

struct Workspace {
    rows: usize,
    peak: usize,
}

fn padded_write(index: u32) -> (Vec<u8>, Option<Vec<u8>>) {
    let key = [index.to_be_bytes().repeat(8), vec![0]].concat();
    (key, Some(vec![0; 64]))
}

#[expect(
    clippy::disallowed_methods,
    reason = "the test prints its measurements for whoever reads the run"
)]
fn workspace_measurement(entries: u32) -> Workspace {
    let writes = core::iter::once((key(0), Some(vec![0; 64])))
        .chain((1..entries).map(padded_write))
        .collect();
    let held = held_with(limits::SEGMENT_BLOCKS, 31, 4096, 64 << 20, writes);
    let parent = crate::store::drain::tests::merkle::inventory(&held.store);
    let inventory_rows = parent.len();
    assert_eq!(inventory_rows, usize::try_from(entries).unwrap() + 1);
    let crate::store::LiveGeneration { ordinal: _, blocks: _, generation } =
        held.store.overlay.read().frozen().next().unwrap();
    let payloads = generation.source().unwrap().payloads();
    let expected = crate::store::drain::tests::merkle::successor(&parent, &payloads);
    let changes = payloads
        .iter()
        .flat_map(|changes| changes.merkle_rows())
        .map(|crate::changes::MerkleRow { key, value: _ }| key)
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    let closing = held.store.closing.lock();
    let (drained, peak) = crate::tests::allocated(|| held.store.drain(&closing, None).unwrap());
    let live = crate::tests::live();
    writeln!(
        std::io::stdout().lock(),
        "merkle inventory_rows={inventory_rows} changed_blocks={} changed_entries={changes} call_peak={peak} live_delta={live}",
        limits::SEGMENT_BLOCKS,
    ).unwrap();
    assert!(drained);
    assert_eq!(crate::store::drain::tests::merkle::inventory(&held.store), expected);
    assert_eq!(held.store.core.published.load().published.drained(), 63);
    assert_eq!(
        held.store.core.published.load().published.drained_merkle.elements().len(),
        inventory_rows
    );
    verify(&held);
    Workspace { rows: inventory_rows, peak }
}

#[test]
fn merkle_inventory_drain_workspace_is_bounded() {
    let measurements = [16_u32, 64, 256].map(workspace_measurement);
    let control = measurements[0].peak;
    for Workspace { rows, peak } in measurements {
        assert!(
            peak <= control + crate::file::raw::paged::write::tests::WORKSPACE,
            "{rows} rows: {peak}"
        );
    }
}

fn verify(held: &Held) {
    let keys = [key(0), key(1), key(3), key(4)];
    for (header, sdk) in &held.states {
        let state = held.store.state_of(&header.hash()).unwrap().unwrap();
        assert_eq!(
            state.pairs(IterArgs::default()).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
            sdk.pairs(IterArgs::default()).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
        );
        let proof =
            sp_state_machine::prove_read_on_trie_backend(state.as_trie_backend(), &keys).unwrap();
        let values =
            sp_state_machine::read_proof_check::<BlakeTwo256, _>(header.state_root, proof, &keys)
                .unwrap();
        for key in &keys {
            let expected = sdk.storage(key).unwrap();
            assert_eq!(state.storage(key).unwrap(), expected);
            assert_eq!(values.get(key), Some(&expected));
        }
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "the test prints its measurements for whoever reads the run"
)]
fn measure(held: &Held, cache_bytes: u64) -> Vec<usize> {
    let store = &held.store;
    let closing = store.closing.lock();
    let mut samples = Vec::new();
    loop {
        let frozen: Vec<_> = store.overlay.read().frozen().collect();
        let Some(crate::store::LiveGeneration { ordinal, blocks: _, generation: _ }) =
            frozen.first()
        else {
            break;
        };
        let payloads: Vec<_> = frozen
            .iter()
            .flat_map(|live| live.generation.blocks())
            .map(|payload| Arc::downgrade(&payload))
            .collect();
        let commit = store.core.published.load().commit;
        let mut changed = store.changed().unwrap();
        let mut context = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut changed).poll(&mut context).is_pending());
        let (drained, peak) = crate::tests::allocated(|| store.drain(&closing, None).unwrap());
        assert!(drained);
        writeln!(
            std::io::stdout().lock(),
            "drain blocks={} cache_bytes={cache_bytes} ordinal={ordinal} call_peak={peak}",
            held.states.len(),
        )
        .unwrap();
        assert_eq!(store.core.published.load().commit, commit + 1);
        assert!(frozen.iter().all(|live| live.generation.source().is_none()));
        assert!(payloads.iter().all(|payload| payload.upgrade().is_none()));
        let Poll::Ready(woken) = Pin::new(&mut changed).poll(&mut context) else {
            panic!("a recorded segment did not wake progress");
        };
        woken.unwrap();
        verify(held);
        samples.push(peak);
    }
    samples
}

fn segment_samples(cache_bytes: u64) -> (usize, Vec<(u32, Vec<usize>)>) {
    let control = held(limits::SEGMENT_BLOCKS, limits::SEGMENT_BLOCKS - 1, 4096, cache_bytes);
    let control = measure(&control, cache_bytes);
    assert_eq!(control.len(), 1);
    let control = control[0];
    let mut runs = Vec::new();
    for blocks in [16_u32, 64, 96] {
        let held = held(blocks, 15, 4096, cache_bytes);
        let samples = measure(&held, cache_bytes);
        let published = held.store.core.published.load();
        assert_eq!(
            published.published.drained(),
            (16 + blocks) / limits::SEGMENT_BLOCKS * limits::SEGMENT_BLOCKS - 1
        );
        assert_eq!(held.store.overlay.read().undrained().0, if blocks == 16 { 0 } else { 16 });
        runs.push((blocks, samples));
    }
    (control, runs)
}

#[test]
fn drain_workspace_is_one_segment_after_finality() {
    let measurements = [0_u64, 64 << 20_i32].map(segment_samples);
    for (control, runs) in measurements {
        for (blocks, samples) in runs {
            assert_eq!(samples.len(), 1);
            for call_peak in samples {
                let workspace = crate::file::raw::paged::write::tests::WORKSPACE;
                assert!(call_peak <= control + workspace, "{blocks} blocks: {call_peak}");
            }
        }
    }
}

/// Three generations finalized at once drain in one record: one commit, the drained row of the
/// last, no generation left, the Merkle values the generations lead to one after another, and
/// every read as before.
#[test]
fn a_finality_jump_drains_in_one_record() {
    let held = held(3 * limits::SEGMENT_BLOCKS, limits::SEGMENT_BLOCKS - 1, 4096, 64 << 20);
    let store = &held.store;
    let frozen: Vec<_> = store.overlay.read().frozen().collect();
    assert_eq!(frozen.len(), 3);
    let mut expected = crate::store::drain::tests::merkle::inventory(store);
    for live in &frozen {
        expected = crate::store::drain::tests::merkle::successor(
            &expected,
            live.generation.source().unwrap().changes(),
        );
    }
    let crate::store::LiveGeneration { ordinal, blocks, generation: _ } = frozen.last().unwrap();
    let commit = store.core.published.load().commit;
    let closing = store.closing.lock();
    assert!(store.drain(&closing, None).unwrap());
    assert_eq!(store.core.published.load().commit, commit + 1);
    let read = store.core.db.begin_read().unwrap();
    let drained = read.open_table(crate::store::DRAINED).unwrap().get(()).unwrap().unwrap().value();
    assert_eq!(drained, (*blocks.end(), ordinal + 1));
    assert!(store.overlay.read().generations.is_empty());
    assert!(store.core.published.load().published.generations.is_empty());
    assert_eq!(crate::store::drain::tests::merkle::inventory(store), expected);
    assert!(!store.drain(&closing, None).unwrap());
    assert_eq!(store.core.published.load().commit, commit + 1);
    drop(closing);
    verify(&held);
}

#[test]
fn close_drains_every_eligible_segment_before_marking_the_head() {
    for blocks_per_file in [64, 256, 4096] {
        let held = held(256, 15, blocks_per_file, 64 << 20);
        let head = held.store.head();
        let mut ends = Vec::new();
        while let Some(closed) = held.store.close().unwrap() {
            if held.store.chain().is_file_range_end(*closed.end()) {
                assert_eq!(held.store.core.published.load().published.drained(), *closed.end());
                ends.push(*closed.end());
            }
        }
        assert_eq!(
            ends,
            (16..=271)
                .filter(|number| held.store.chain().is_file_range_end(*number))
                .collect::<Vec<_>>()
        );
        assert_eq!(held.store.head(), head);
        assert_eq!(held.store.core.published.load().published.drained(), 255);
        assert_eq!(held.store.overlay.read().statuses(), (1, 0, 0));
        assert_eq!(held.store.close().unwrap(), None);
        verify(&held);
    }
}
