use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::io::Write as _;
use std::sync::Arc;

use sc_client_api::backend::NewBlockState;
use shukuzo_core::block::Header;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, InMemoryBackend, IterArgs};
use sp_storage::StateVersion;

use crate::Store;
use crate::store::SEGMENT_BLOCKS;
use crate::store::backend::tests::{Signed, finalize, import};

#[derive(Debug, Clone, Copy, Default)]
struct Counts {
    generations: usize,
    blocks: usize,
    journals: usize,
    reloads: usize,
    reload_bytes: usize,
    outputs: usize,
    preparation_peak: usize,
    prepared_bytes: usize,
    call_peak: usize,
}

#[expect(
    clippy::disallowed_types,
    reason = "the counters are plain Copy data written by one test thread"
)]
use core::cell::Cell;

thread_local! {
    #[expect(
        clippy::disallowed_types,
        reason = "the counts are plain Copy data written by one test thread"
    )]
    static COUNTS: Cell<Counts> = const { Cell::new(Counts {
        generations: 0,
        blocks: 0,
        journals: 0,
        reloads: 0,
        reload_bytes: 0,
        outputs: 0,
        preparation_peak: 0,
        prepared_bytes: 0,
        call_peak: 0,
    }) };
}

pub(crate) fn selected(generations: usize) {
    let mut counts = COUNTS.get();
    counts.generations = counts.generations.max(generations);
    COUNTS.set(counts);
}

pub(crate) fn loaded(journals: usize) {
    let mut counts = COUNTS.get();
    counts.journals = counts.journals.max(journals);
    COUNTS.set(counts);
}

pub(crate) fn prepared(blocks: usize, outputs: usize) {
    let mut counts = COUNTS.get();
    counts.blocks = counts.blocks.max(blocks);
    counts.outputs = counts.outputs.max(outputs);
    COUNTS.set(counts);
}

pub(crate) fn preparing() {
    let mut counts = COUNTS.get();
    counts.preparation_peak = counts.preparation_peak.max(crate::tests::peak());
    counts.prepared_bytes = counts.prepared_bytes.max(crate::tests::live().max(0).cast_unsigned());
    COUNTS.set(counts);
}

struct Held {
    store: Arc<Store>,
    states: Vec<(Header, InMemoryBackend<BlakeTwo256>)>,
    _directory: shukuzo_test_utils::directory::Scratch,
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
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        parent = header.clone();
        states.push((header, sdk.clone()));
    }
    let held = Held { store, states, _directory: directory };
    verify(&held);
    let commit = held.store.core.published.load().commit;
    let route: Vec<_> = held.states.iter().map(|(header, _)| header).collect();
    finalize(&held.store, &route, chain.justify(route.last().unwrap()), Vec::new()).unwrap();
    assert_eq!(held.store.core.published.load().commit, commit + 1);
    let handles: Vec<_> = held
        .store
        .overlay
        .read()
        .generations
        .iter()
        .flat_map(|crate::store::LiveGeneration { ordinal: _, blocks: _, generation }| {
            generation.handles()
        })
        .collect();
    assert_eq!(handles.len(), usize::try_from(blocks).unwrap());
    assert!(handles.iter().all(|handle| handle.spilled() == (cache_bytes == 0)));
    verify(&held);
    held
}

struct Workspace {
    rows: usize,
    peak: usize,
    arrays: [usize; 2],
    rows_peak: usize,
}

fn segment() -> usize {
    usize::try_from(SEGMENT_BLOCKS).unwrap()
}

fn padded_write(index: u32) -> (Vec<u8>, Option<Vec<u8>>) {
    let key = [index.to_be_bytes().repeat(8), vec![0]].concat();
    (key, Some(vec![0; 64]))
}

#[expect(
    clippy::disallowed_methods,
    clippy::use_debug,
    reason = "the test prints its measurements for whoever reads the run"
)]
fn workspace_measurement(entries: u32) -> Workspace {
    use redb::{ReadableTable as _, ReadableTableMetadata as _};
    use shukuzo_core::merkle::Element;
    let writes = core::iter::once((key(0), Some(vec![0; 64])))
        .chain((1..entries).map(padded_write))
        .collect();
    let held = held_with(SEGMENT_BLOCKS, 31, 4096, 64 << 20, writes);
    let parent = super::merkle::inventory(&held.store);
    let inventory_rows = {
        let published = held.store.core.published.load();
        usize::try_from(published.read.open_table(crate::store::MERKLE).unwrap().len().unwrap())
            .unwrap()
    };
    assert_eq!(inventory_rows, usize::try_from(entries).unwrap() + 1);
    let crate::store::LiveGeneration { ordinal: _, blocks: _, generation } =
        held.store.overlay.read().frozen().unwrap();
    let payloads = generation.payloads().unwrap();
    let expected = super::merkle::successor(&parent, &payloads);
    let changes = payloads
        .iter()
        .flat_map(|changes| changes.merkle_rows())
        .map(|crate::changes::MerkleRow { key, value: _ }| key)
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    let sizes = [inventory_rows, inventory_rows + changes].map(|rows| rows * size_of::<Element>());
    COUNTS.set(Counts::default());
    let closing = held.store.closing.lock();
    let window = crate::tests::merkle::Window::new();
    let reading = crate::tests::journals::Reading::new();
    let (drained, peak, arrays) =
        crate::tests::allocated_sizes(sizes, || held.store.drain(&closing, None).unwrap());
    let journals = reading.counts();
    drop(reading);
    let (rows_live, rows_peak) = window.counts();
    drop(window);
    let live = crate::tests::live();
    let prepared = COUNTS.get();
    writeln!(
        std::io::stdout().lock(),
        "merkle inventory_rows={inventory_rows} changed_blocks={SEGMENT_BLOCKS} changed_entries={changes} array_sizes={sizes:?} inventory_arrays={arrays:?} parent_rows_peak={rows_peak} preparation_peak={} prepared_bytes={} call_peak={peak} live_delta={live} reloads={} reload_bytes={} cursor_peak={} record_peak={} record_bytes_peak={} output_bytes={} writer_buffer_peak={} reader_buffer_peak={}",
        prepared.preparation_peak, prepared.prepared_bytes, journals.peak, journals.peak_bytes,
        journals.peak_cursors, journals.peak_records, journals.peak_record_bytes, journals.encoded_bytes,
        journals.peak_writer_bytes, journals.peak_reader_bytes,
    ).unwrap();
    assert_eq!((journals.live, journals.live_bytes, journals.peak), (0, 0, 0));
    assert_eq!(
        (journals.live_cursors, journals.live_records, journals.live_record_bytes),
        (0, 0, 0)
    );
    assert_eq!((journals.live_writer_bytes, journals.live_reader_bytes), (0, 0));
    assert!(journals.peak_cursors <= segment());
    assert!(journals.peak_records <= 2 * segment());
    assert_eq!(rows_live, 0);
    assert!(drained);
    assert_eq!(super::merkle::inventory(&held.store), expected);
    assert_eq!(held.store.core.published.load().published.drained(), 63);
    assert_eq!(
        held.store
            .core
            .published
            .load()
            .read
            .open_table(crate::store::MERKLE)
            .unwrap()
            .iter()
            .unwrap()
            .count(),
        inventory_rows
    );
    verify(&held);
    Workspace { rows: inventory_rows, peak, arrays, rows_peak }
}

#[test]
fn merkle_inventory_drain_workspace_is_bounded() {
    let measurements = [16_u32, 64, 256].map(workspace_measurement);
    let control = measurements[0].peak;
    for Workspace { rows, peak, arrays, rows_peak } in measurements {
        assert!((1..=3).contains(&rows_peak), "{rows} rows: {rows_peak}");
        assert_eq!(arrays, [0; 2], "{rows} rows allocated a complete Merkle inventory");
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
fn measure(held: &Held, cache_bytes: u64) -> Vec<Counts> {
    let store = &held.store;
    let closing = store.closing.lock();
    let mut samples = Vec::new();
    loop {
        let frozen = store.overlay.read().frozen();
        let Some(crate::store::LiveGeneration { ordinal, blocks: _, generation }) = frozen else {
            break;
        };
        let payloads: Vec<_> = generation.blocks().iter().map(Arc::downgrade).collect();
        let commit = store.core.published.load().commit;
        let mut changed = store.changed().unwrap();
        let mut context = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut changed).poll(&mut context).is_pending());
        COUNTS.set(Counts::default());
        let reading = crate::tests::journals::Reading::new();
        let (drained, peak) = crate::tests::allocated(|| store.drain(&closing, None).unwrap());
        let reads = reading.counts();
        drop(reading);
        assert_eq!(reads.live, 0, "{reads:?}");
        assert_eq!(reads.live_bytes, 0, "{reads:?}");
        assert!(drained);
        let mut counts = COUNTS.get();
        counts.reloads = reads.peak;
        counts.reload_bytes = reads.peak_bytes;
        counts.call_peak = peak;
        writeln!(
            std::io::stdout().lock(),
            "drain blocks={} cache_bytes={cache_bytes} ordinal={ordinal} generations={} held_blocks={} journals={} reloads={} reload_bytes={} outputs={} preparation_peak={} prepared_bytes={} call_peak={peak}",
            held.states.len(),
            counts.generations,
            counts.blocks,
            counts.journals,
            counts.reloads,
            counts.reload_bytes,
            counts.outputs,
            counts.preparation_peak,
            counts.prepared_bytes,
        )
        .unwrap();
        assert_eq!(store.core.published.load().commit, commit + 1);
        assert!(generation.payloads().is_none());
        assert!(payloads.iter().all(|payload| payload.upgrade().is_none()));
        let Poll::Ready(woken) = Pin::new(&mut changed).poll(&mut context) else {
            panic!("a recorded segment did not wake progress");
        };
        woken.unwrap();
        verify(held);
        samples.push(counts);
    }
    samples
}

fn segment_samples(cache_bytes: u64) -> (Counts, Vec<(u32, Vec<Counts>)>) {
    let control = held(SEGMENT_BLOCKS, SEGMENT_BLOCKS - 1, 4096, cache_bytes);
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
            (16 + blocks) / SEGMENT_BLOCKS * SEGMENT_BLOCKS - 1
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
            assert_eq!(
                samples.len(),
                if blocks == 16 { 1 } else { usize::try_from(blocks).unwrap() / segment() }
            );
            for sample in samples {
                assert_eq!(sample.generations, 1, "{blocks} blocks: {sample:?}");
                assert!(sample.blocks <= segment(), "{sample:?}");
                assert!(sample.journals <= segment(), "{sample:?}");
                assert!(sample.reloads <= segment(), "{sample:?}");
                assert!(sample.reload_bytes <= control.reload_bytes, "{sample:?}");
                assert!(sample.outputs <= control.outputs, "{sample:?}");
                // A writer's fixed workspace also covers initialization beside a segment's
                // retained output; neither allowance depends on the finalized route length.
                let workspace = crate::file::raw::paged::write::tests::WORKSPACE;
                assert!(
                    sample.preparation_peak <= control.preparation_peak + workspace,
                    "{sample:?}"
                );
                assert!(sample.prepared_bytes <= control.prepared_bytes + workspace, "{sample:?}");
                assert!(sample.call_peak <= control.call_peak + workspace, "{sample:?}");
            }
        }
    }
}

#[test]
fn journal_buffers_loaded_after_preparation_are_counted() {
    let held = held(256, 15, 4096, 0);
    let reading = crate::tests::journals::Reading::new();
    preparing();
    let handles: Vec<_> = held
        .store
        .overlay
        .read()
        .generations
        .iter()
        .flat_map(|crate::store::LiveGeneration { ordinal: _, blocks: _, generation }| {
            generation.handles()
        })
        .collect();
    let journals: Result<Vec<_>, _> = handles.into_iter().map(|handle| handle.journal()).collect();
    let journals = journals.unwrap();
    let bytes = journals.iter().map(|journal| journal.bytes().len()).sum::<usize>();
    let counts = reading.counts();
    assert_eq!(counts.live, 256);
    assert_eq!(counts.peak, 256);
    assert!(counts.peak > segment());
    assert_eq!(counts.live_bytes, bytes);
    assert_eq!(counts.peak_bytes, bytes);
    drop(journals);
    let released = reading.counts();
    assert_eq!(released.live, 0);
    assert_eq!(released.live_bytes, 0);
    assert_eq!(released.peak, 256);
    assert_eq!(released.peak_bytes, bytes);
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test moves a loaded journal to another thread to observe its drop in the original count"
)]
fn journal_drop_on_another_thread_returns_its_count() {
    let held = held(1, 15, 4096, 0);
    let mut handles = held.store.overlay.read().generations.front().unwrap().generation.handles();
    let handle = handles.pop().unwrap();
    let reading = crate::tests::journals::Reading::new();
    let journal = handle.journal().unwrap();
    let bytes = journal.bytes().len();
    assert_eq!(reading.counts().live, 1);
    assert_eq!(reading.counts().live_bytes, bytes);
    std::thread::scope(|scope| scope.spawn(move || drop(journal)).join().unwrap());
    let counts = reading.counts();
    assert_eq!(counts.live, 0);
    assert_eq!(counts.live_bytes, 0);
    assert_eq!(counts.peak, 1);
    assert_eq!(counts.peak_bytes, bytes);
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

#[test]
fn closing_refuses_a_linked_spilled_journal() {
    let key = key(0);
    let mut history = super::History::new(32, Vec::new());
    history.store.core.held.limit(0);
    for number in 32..64_u32 {
        let _ = history
            .commit(vec![(key.clone(), Some(vec![u8::try_from(number).unwrap(); 64]))], Vec::new());
    }
    let scratch = history.store.core.directory.join("pending");
    let named = std::fs::read_dir(scratch).unwrap().next().unwrap().unwrap().path();
    let outside = shukuzo_test_utils::directory::scratch();
    let (target, bytes) = crate::store::tests::link_outside(&named, outside.path());
    let refused = crate::store::backend::tests::settle(&history.store);
    let Err(crate::StoreError::ProgressClosed(failure)) = refused else {
        panic!("{refused:?}");
    };
    assert!(
        matches!(failure.as_ref(), crate::StoreError::MistypedEntry { name } if std::path::Path::new(name) == named),
        "{failure:?}"
    );
    crate::store::tests::restore_link(&named, &target, &bytes);
    let history = history.reopened();
    crate::store::backend::tests::settle(&history.store).unwrap();
    history.verify(core::slice::from_ref(&key), &[]);
}

#[test]
fn changed_spilled_journal_records_no_drain_and_reopens_held() {
    use std::os::unix::fs::FileExt as _;
    let key = key(0);
    let mut history = super::History::new(32, Vec::new());
    history.store.core.held.limit(0);
    for number in 32..64_u32 {
        let _ = history
            .commit(vec![(key.clone(), Some(vec![u8::try_from(number).unwrap(); 64]))], Vec::new());
    }
    let crate::store::LiveGeneration { ordinal: _, blocks: _, generation } =
        history.store.overlay.read().frozen().unwrap();
    let handles = generation.handles();
    let scratch = handles[0].scratch().unwrap();
    let length = scratch.metadata().unwrap().len();
    assert!(length > u64::try_from(crate::changes::NODE_HEADER).unwrap());
    let before = history.store.core.published.load_full();
    for at in [0, length / 2, length - 1] {
        let mut byte = [0];
        scratch.read_exact_at(&mut byte, at).unwrap();
        scratch.write_all_at(&[byte[0] ^ 0x5A], at).unwrap();
        {
            let closing = history.store.closing.lock();
            let error = history.store.drain(&closing, None).unwrap_err();
            assert_eq!(error.kind(), crate::ErrorKind::Backend);
            assert!(matches!(error, crate::StoreError::MalformedJournal), "{error:?}");
        }
        assert!(Arc::ptr_eq(&before, &history.store.core.published.load_full()));
        scratch.write_all_at(&byte, at).unwrap();
    }
    let mut last = [0];
    scratch.read_exact_at(&mut last, length - 1).unwrap();
    for changed in [length - 1, length + 1] {
        scratch.set_len(changed).unwrap();
        let closing = history.store.closing.lock();
        let error = history.store.drain(&closing, None).unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Backend);
        assert!(matches!(error, crate::StoreError::MalformedJournal), "{error:?}");
        assert!(Arc::ptr_eq(&before, &history.store.core.published.load_full()));
        scratch.set_len(length).unwrap();
        scratch.write_all_at(&last, length - 1).unwrap();
    }
    scratch.write_all_at(&[last[0] ^ 0x5A], length - 1).unwrap();
    assert_eq!(before.published.drained(), 31);
    drop(scratch);
    drop(handles);
    drop(generation);
    drop(before);
    let history = history.reopened();
    assert_eq!(history.store.core.published.load().published.drained(), 31);
    history.verify(core::slice::from_ref(&key), &[]);
    {
        let closing = history.store.closing.lock();
        assert!(history.store.drain(&closing, None).unwrap());
    }
    assert_eq!(history.store.core.published.load().published.drained(), 63);
    history.verify(core::slice::from_ref(&key), &[]);
}
