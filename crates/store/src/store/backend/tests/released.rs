//! Captured States and cursors own their selected transitions independently of writer retirement.
//! Finality and drain preserve their base, payloads, lookup entries and journals until release.

use core::ops::{Bound, ControlFlow};
use core::time::Duration;
use shukuzo_core::merkle::StorageBytes;
use std::sync::{Arc, Weak};

use sc_client_api::backend::{Backend, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, StorageCollection};
use sp_storage::StateVersion;

use crate::Store;
use crate::state::{BlockTrie, FlatStorage, OverlayEvent};
use crate::store::backend::tests::Signed;

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// How long a reader may take to answer before the test reports it blocked.
const ANSWER: Duration = Duration::from_secs(30);

fn key(tag: u8) -> Vec<u8> {
    vec![0x51, tag]
}

/// The child of `parent` writing `main`, imported as the SDK client imports it.
fn child(store: &Store, parent: &Header, main: StorageCollection, leaf: NewBlockState) -> Header {
    let root = opened(store, parent)
        .storage_root(
            main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            StateVersion::V1,
        )
        .0;
    let header = Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root: root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: sp_runtime::generic::Digest::default(),
    };
    super::import(store, &header, main, Vec::new(), leaf).unwrap();
    header
}

fn opened(store: &Store, header: &Header) -> BlockTrie<FlatStorage> {
    Backend::state_at(store, header.hash(), TrieCacheContext::Untrusted).unwrap()
}

/// Four held blocks over the bootstrap: the first writes keys 1 and 0, the second key 2, the
/// third overwrites key 0 and writes key 3, the fourth deletes key 2.
fn held(store: &Store, bootstrap: &Header) -> Vec<Header> {
    let mut headers = vec![bootstrap.clone()];
    for main in writes() {
        let header = child(store, headers.last().unwrap(), main, NewBlockState::Best);
        headers.push(header);
    }
    headers.into_iter().skip(1).collect()
}

/// Each held block's writes.
fn writes() -> [StorageCollection; 4] {
    [
        vec![(key(0), Some(vec![1; 40])), (key(1), Some(vec![1; 40]))],
        vec![(key(2), Some(vec![2; 40]))],
        vec![(key(0), Some(vec![3; 40])), (key(3), Some(vec![3; 40]))],
        vec![(key(2), None)],
    ]
}

/// Finalizes all but the last of `held`'s blocks, then imports the last again with its execution
/// changes as final, as the SDK client imports a block it already holds once it learns it final.
fn finalize_reimporting(store: &Store, chain: &Signed, headers: &[Header]) {
    let (last, route) = headers.split_last().unwrap();
    finalize(store, chain, route);
    let [.., changes] = writes();
    super::import(store, last, changes, Vec::new(), NewBlockState::Final).unwrap();
}

/// Every key the held blocks touch, and one none writes.
fn keys() -> Vec<Vec<u8>> {
    (0..=4).map(key).collect()
}

/// The State's values read from their sources, past the value cache.
fn values(state: &BlockTrie<FlatStorage>) -> Vec<Option<Vec<u8>>> {
    state.flat().core().values.clear();
    keys().iter().map(|key| state.storage(key).unwrap()).collect()
}

fn pairs(rows: impl Iterator<Item = crate::state::StoragePair>) -> Pairs {
    let mut collected = Vec::new();
    for row in rows {
        let (key, StorageBytes { hashed: _, bytes: value }) = row.unwrap();
        collected.push((key, value));
    }
    collected
}

/// Each version of key 0 the state's lineage wrote from block `from` on.
fn versions(state: &BlockTrie<FlatStorage>, from: u32) -> Vec<(u32, Option<Vec<u8>>)> {
    let key = key(0);
    let ControlFlow::Continue(Some(versions)) = state
        .storage_changes(None, &key, from..=state.flat().position().unwrap().number, || false)
        .unwrap()
    else {
        panic!("the state's transitions are known")
    };
    versions.map(Result::unwrap).collect()
}

/// The payloads of `headers`' held blocks, observed without owning them.
#[expect(
    clippy::disallowed_types,
    reason = "the tests observe whether a payload is freed without owning it"
)]
fn payloads(store: &Store, headers: &[Header]) -> Vec<Weak<crate::changes::Changes>> {
    let tree = store.tree.read();
    let mut observed = Vec::with_capacity(headers.len());
    for header in headers {
        let block = tree.get(&header.hash()).unwrap();
        let (materialized, _) = block.state.as_ref().unwrap();
        observed.push(Arc::downgrade(&materialized.overlay.payload().unwrap()));
    }
    observed
}

fn finalize(store: &Store, chain: &Signed, headers: &[Header]) {
    let last = headers.last().unwrap();
    super::finalize(store, &headers.iter().collect::<Vec<_>>(), chain.justify(last), Vec::new())
        .unwrap();
}

/// Drains every generation at or below `block`.
fn drain_through(store: &Store, block: u32) {
    while store.core.published.load().published.drained < block {
        crate::store::tests::drain(store);
    }
}

/// A writer paused at a point of its retirement, and the readers' classifications since.
struct Paused {
    /// Receives once the writer reaches the point.
    reached: std::sync::mpsc::Receiver<()>,
    /// Resumes the writer.
    resume: std::sync::mpsc::SyncSender<()>,
    /// Receives once a held State's point read has classified its chain while the writer is
    /// paused, before its lookup.
    classified: std::sync::mpsc::Receiver<()>,
}

/// Pauses the store's retiring writer at the `nth` (from 1) `point`.
fn pause(store: &Store, point: OverlayEvent, nth: usize) -> Paused {
    let (paused, reached) = std::sync::mpsc::sync_channel(1);
    let (resume, resumed) = std::sync::mpsc::sync_channel::<()>(1);
    let (classifying, classified) = std::sync::mpsc::sync_channel(1);
    let resumed = parking_lot::Mutex::new(resumed);
    let classifying = parking_lot::Mutex::new(classifying);
    #[expect(
        clippy::disallowed_types,
        reason = "the retiring writer and the reader's hook share the count of points reached"
    )]
    let seen = core::sync::atomic::AtomicUsize::new(0);
    #[expect(
        clippy::disallowed_types,
        reason = "the writer's pause tells the reader's hook that the writer waits"
    )]
    let waiting = core::sync::atomic::AtomicBool::new(false);
    store.core.held.set_points(Some(Arc::new(move |at| {
        // reason: the count is a statistic of this test; no other memory is published through it.
        if at == OverlayEvent::Classified {
            // reason: the flag is read after the writer's pause, which the channel send orders.
            if waiting.swap(false, core::sync::atomic::Ordering::AcqRel) {
                classifying.lock().send(()).unwrap();
            }
        } else if at == point && seen.fetch_add(1, core::sync::atomic::Ordering::Relaxed) + 1 == nth
        {
            // reason: the flag publishes that the writer waits; the hook that clears it acquires it.
            waiting.store(true, core::sync::atomic::Ordering::Release);
            paused.send(()).unwrap();
            resumed.lock().recv().unwrap();
        }
    })));
    Paused { reached, resume, classified }
}

/// Starts the lookup while the writer is paused at retirement, then resumes the writer before
/// joining the reader. Its selected index entries remain available through both steps.
fn read_across_removal<'scope>(
    scope: &'scope std::thread::Scope<'scope, '_>,
    state: &'scope BlockTrie<FlatStorage>,
    paused: &Paused,
) -> Vec<Option<Vec<u8>>> {
    let (send, answered) = std::sync::mpsc::sync_channel(1);
    let reader = std::thread::Builder::new()
        .spawn_scoped(scope, move || send.send(values(state)).unwrap())
        .unwrap();
    paused.classified.recv_timeout(ANSWER).unwrap();
    paused.resume.send(()).unwrap();
    let answer = answered.recv_timeout(ANSWER).unwrap();
    reader.join().unwrap();
    answer
}

/// The writer relinquishes its finalized payloads at drain; the State and cursor retain the
/// selected payloads until their last owner drops, without changing answers or moving the base.
#[test]
fn captured_payloads_outlive_drain_and_drop_with_the_last_reader() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held(&store, &chain.headers[0]);
    let top = headers.last().unwrap();
    let state = opened(&store, top);
    let expected = values(&state);
    let all = pairs(state.flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap());
    let expected_versions = versions(&state, headers[0].number);
    assert_eq!(
        expected_versions,
        [(headers[0].number, Some(vec![1; 40])), (headers[2].number, Some(vec![3; 40]))]
    );
    let mut cursor = state.flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap();
    let mut read = pairs(cursor.by_ref().take(2));
    let released = payloads(&store, &headers);
    finalize_reimporting(&store, &chain, &headers);
    drain_through(&store, top.number);
    assert!(
        released.iter().all(|payload| payload.upgrade().is_some()),
        "the capture owns every selected payload after writer retirement"
    );
    assert_eq!(values(&state), expected);
    read.extend(pairs(cursor));
    assert_eq!(read, all, "the cursor continues over its captured sources");
    assert_eq!(versions(&state, headers[0].number), expected_versions);
    assert_eq!(state.merkle().unwrap().root(), top.state_root);
    assert_eq!(values(&opened(&store, top)), expected);
    drop(state);
    assert!(
        released.iter().all(|payload| payload.upgrade().is_none()),
        "the last reader releases its payloads"
    );
    assert_eq!(store.core.held.len(), 0, "the last reader releases its storage index entries");
}

/// Dropping the last captured source removes exactly its retired storage-index entries.
#[test]
fn last_capture_drop_releases_held_index_entries() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held(&store, &chain.headers[0]);
    let top = headers.last().unwrap();
    let state = opened(&store, top);
    let selected = store.core.held.len();
    assert!(selected > 0);
    finalize_reimporting(&store, &chain, &headers);
    drain_through(&store, top.number);
    assert_eq!(store.core.held.len(), selected, "retirement preserves selected entries");
    drop(state);
    assert_eq!(store.core.held.len(), 0, "release removes the retired storage-index entries");
}

/// Point reads and a partly consumed cursor keep the same sources while the writer is paused
/// after taking a payload or retiring its index ownership, and after the whole drain completes.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the draining writer and the reader it interleaves"
)]
fn readers_keep_sources_at_each_release_step() {
    for step in [OverlayEvent::Taken, OverlayEvent::Retired] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let headers = held(&store, &chain.headers[0]);
        let top = headers.last().unwrap();
        let state = opened(&store, top);
        let expected = values(&state);
        let all =
            pairs(state.flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap());
        let mut cursor =
            state.flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap();
        let mut read = pairs(cursor.by_ref().take(1));
        finalize(&store, &chain, &headers);
        // reason: the third block overwrites key 0 that the first wrote.
        let paused = pause(&store, step, 3);
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| drain_through(&store, top.number));
            paused.reached.recv_timeout(ANSWER).unwrap();
            // The two pauses cover the writer taking its payload and retiring index ownership.
            let answer = if step == OverlayEvent::Retired {
                read_across_removal(scope, &state, &paused)
            } else {
                let answer = values(&state);
                read.extend(pairs(cursor.by_ref()));
                paused.resume.send(()).unwrap();
                answer
            };
            writer.join().unwrap();
            assert_eq!(answer, expected, "{step:?}");
        });
        read.extend(pairs(cursor));
        assert_eq!(read, all, "{step:?}");
        assert_eq!(values(&state), expected, "{step:?}");
    }
}

/// A State on a fork that finality displaces answers as before while the writer retires the
/// fork's versions from the index, then through the fork's final unpin and the drain of its
/// shared canonical prefix: point reads, a cursor, versions and transition keys.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the finalizing writer and the reader it interleaves"
)]
fn displaced_fork_reads_through_unpin_and_drain() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held(&store, &chain.headers[0]);
    let top = headers.last().unwrap();
    let fork = child(
        &store,
        &headers[0],
        vec![(key(0), Some(vec![9; 40])), (key(1), None), (key(4), Some(vec![9; 40]))],
        NewBlockState::Normal,
    );
    let state = opened(&store, &fork);
    let canonical = opened(&store, top);
    let expected = observe(&state, &canonical, &headers);
    assert_eq!(expected.changed, [key(0), key(1), key(3), key(4)]);
    Backend::pin_block(&*store, fork.hash()).unwrap();
    // Finality displaces the fork while its captured sources retain their index entries.
    let paused = pause(&store, OverlayEvent::Retired, 1);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| finalize(&store, &chain, &headers));
        paused.reached.recv_timeout(ANSWER).unwrap();
        let answer = read_across_removal(scope, &state, &paused);
        writer.join().unwrap();
        assert_eq!(answer, expected.values);
    });
    store.core.held.set_points(None);
    assert_eq!(observe(&state, &canonical, &headers), expected);
    Backend::unpin_block(&*store, fork.hash());
    assert_eq!(observe(&state, &canonical, &headers), expected);
    drain_through(&store, top.number);
    assert_eq!(observe(&state, &canonical, &headers), expected);
}

/// What reading a State shows.
#[derive(Debug, PartialEq)]
struct Observed {
    /// Its values, read from their sources.
    values: Vec<Option<Vec<u8>>>,
    /// Its rows.
    rows: Pairs,
    /// The versions of key 0 from the first held block on.
    versions: Vec<(u32, Option<Vec<u8>>)>,
    /// The keys whose values differ from the canonical State's.
    changed: Vec<Vec<u8>>,
}

/// What `state` shows, with the keys that differ from `canonical` after the first held block.
fn observe(
    state: &BlockTrie<FlatStorage>,
    canonical: &BlockTrie<FlatStorage>,
    headers: &[Header],
) -> Observed {
    let rows = pairs(state.flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap());
    let ControlFlow::Continue(Some(transitions)) =
        state.transition_keys(canonical, headers[0].number, &|| false).unwrap()
    else {
        panic!("both lineages' transitions are known")
    };
    let mut changed = Vec::new();
    let mut after = None;
    while let ControlFlow::Continue(Some(key)) =
        transitions.next(None, &[0x51], after.as_deref(), &|| false).unwrap()
    {
        if state.storage(&key).unwrap() != canonical.storage(&key).unwrap() {
            changed.push(key.clone());
        }
        after = Some(key);
    }
    Observed { values: values(state), rows, versions: versions(state, headers[0].number), changed }
}

/// A generation's point and version reads that loaded its root before the drain report stale,
/// without calling back, once the drain cleared it and removed the entries their lookups would
/// have found. A finalized State and a cursor opened before the drain answer the newest values,
/// deletions included, after it.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the generation readers it pauses across the drain"
)]
fn generation_readers_report_stale_before_calling_back() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held(&store, &chain.headers[0]);
    let top = headers.last().unwrap();
    let expected = values(&opened(&store, top));
    let all = pairs(
        opened(&store, top).flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap(),
    );
    finalize(&store, &chain, &headers);
    let state = opened(&store, top);
    let generation = Arc::clone(
        &store
            .core
            .published
            .load()
            .published
            .generations
            .iter()
            .find(|crate::store::LiveGeneration { ordinal: _, blocks: range, generation: _ }| {
                range.contains(&headers[2].number)
            })
            .unwrap()
            .generation,
    );
    let mut cursor = state.flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap();
    let mut read = pairs(cursor.by_ref().take(2));
    let (loading, loaded) = std::sync::mpsc::channel();
    let (resume, resumed) = std::sync::mpsc::channel::<()>();
    let loading = parking_lot::Mutex::new(loading);
    let resumed = parking_lot::Mutex::new(resumed);
    store.core.held.set_points(Some(Arc::new(move |at| {
        if at == OverlayEvent::Loaded {
            loading.lock().send(()).unwrap();
            resumed.lock().recv().unwrap();
        }
    })));
    std::thread::scope(|scope| {
        // reason: the third block overwrote key 0, and the fourth deleted key 2.
        let point = scope.spawn(|| {
            let mut called = false;
            let found = generation
                .get(None, key(0).as_slice(), top.number, |_, _, _| {
                    called = true;
                    Ok(())
                })
                .unwrap();
            (found == crate::generation::Lookup::Cleared, called)
        });
        loaded.recv_timeout(ANSWER).unwrap();
        let scan = scope.spawn(|| {
            let mut called = false;
            let found = generation
                .versions(None, key(2).as_slice(), 0..=top.number, |_, _| {
                    called = true;
                    Ok(ControlFlow::Continue(()))
                })
                .unwrap();
            (found.is_none(), called)
        });
        loaded.recv_timeout(ANSWER).unwrap();
        drain_through(&store, top.number);
        resume.send(()).unwrap();
        resume.send(()).unwrap();
        assert_eq!(point.join().unwrap(), (true, false), "a loaded root's point read");
        assert_eq!(scan.join().unwrap(), (true, false), "a loaded root's version read");
    });
    store.core.held.set_points(None);
    assert_eq!(values(&state), expected);
    read.extend(pairs(cursor));
    assert_eq!(read, all);
}

/// A removal can claim the transitions after a reader checked its captured lineage.
#[test]
fn transition_keys_release_their_client_lease_after_selection() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held(&store, &chain.headers[0]);
    finalize(&store, &chain, &headers);
    let (state, previous) = (opened(&store, &headers[3]), opened(&store, &headers[2]));
    let ancestor = headers[0].number;
    let core = Arc::clone(&store.core);
    let (claimed, claims) = std::sync::mpsc::sync_channel(1);
    crate::state::diff::tests::CHECKED.set(Some(Box::new(move || {
        claimed.send(core.claim_below(ancestor + 1).is_some()).unwrap();
    })));
    let ControlFlow::Continue(Some(_keys)) =
        state.transition_keys(&previous, ancestor, &|| false).unwrap()
    else {
        panic!("both endpoints' transitions are known")
    };
    assert_eq!(
        claims.try_recv(),
        Ok(true),
        "a removal can advance while the captured transitions are still readable"
    );
}

/// Every key transition keys of `previous` and `state` after `ancestor` return, none where their
/// transitions are not known.
fn transition_keys(
    state: &BlockTrie<FlatStorage>,
    previous: &BlockTrie<FlatStorage>,
    ancestor: u32,
) -> Result<Option<Vec<Vec<u8>>>, crate::StoreError> {
    let ControlFlow::Continue(keys) = state.transition_keys(previous, ancestor, &|| false)? else {
        panic!("an uncancelled read answers")
    };
    keys.map(|keys| read_keys(&keys)).transpose()
}

fn read_keys(keys: &crate::TransitionKeys<'_>) -> Result<Vec<Vec<u8>>, crate::StoreError> {
    let mut read = Vec::new();
    loop {
        match keys.next(None, &[0x51], read.last().map(Vec::as_slice), &|| false)? {
            ControlFlow::Continue(Some(key)) => read.push(key),
            ControlFlow::Continue(None) => return Ok(read),
            ControlFlow::Break(()) => panic!("an uncancelled read answers"),
        }
    }
}

/// A difference serves both endpoints and the transitions between them. In a store keeping its
/// last two blocks, the transitions from a State finality has moved the window past are not
/// known, so a reader compares the two States, which still serve; transition keys of the two
/// blocks the window keeps stay with the States that captured them. A fresh State at the
/// lower endpoint refuses once the first kept block passes it.
#[test]
fn transition_keys_below_the_kept_history_refuse() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(2));
    let headers = held(&store, &chain.headers[0]);
    finalize(&store, &chain, &headers[..3]);
    let passed = opened(&store, &headers[1]);
    let held_values = values(&passed);
    finalize(&store, &chain, &headers[3..]);
    let (state, previous) = (opened(&store, &headers[3]), opened(&store, &headers[2]));
    assert_eq!(transition_keys(&state, &passed, headers[1].number).unwrap(), None);
    assert_eq!(values(&passed), held_values);
    let expected = Some(vec![key(2)]);
    assert_eq!(transition_keys(&state, &previous, headers[2].number).unwrap(), expected);
    let ControlFlow::Continue(Some(keys)) =
        state.transition_keys(&previous, headers[2].number, &|| false).unwrap()
    else {
        panic!("both endpoints' transitions are known")
    };
    store.record_first_kept_test(headers[2].number).unwrap();
    assert_eq!(Some(read_keys(&keys).unwrap()), expected);
    assert_eq!(transition_keys(&state, &previous, headers[2].number).unwrap(), expected);
    store.record_first_kept_test(headers[3].number).unwrap();
    assert_eq!(Some(read_keys(&keys).unwrap()), expected);
    assert_eq!(transition_keys(&state, &previous, headers[2].number).unwrap(), expected);
    let first = headers[2].number;
    let Err(error) = Backend::state_at(&*store, headers[2].hash(), TrieCacheContext::Untrusted)
    else {
        panic!("a fresh State below the recorded floor refuses")
    };
    let refused = format!("{}", crate::StoreError::MissingHistory { block: first });
    assert!(format!("{error}").contains(&refused));
}

/// Whether `error` is the refusal of a read below the first kept block, which is `block`.
fn refuses(error: &crate::StoreError, block: u32) -> bool {
    matches!(error, crate::StoreError::MissingHistory { block: refused } if *refused == block)
}

/// The State's values as a read answers them, through the value cache.
fn cached(state: &BlockTrie<FlatStorage>) -> Vec<Option<Vec<u8>>> {
    keys().iter().map(|key| state.storage(key).unwrap()).collect()
}

/// A client's State serves its block from the publication it holds, whose files it keeps: once a
/// first kept block is recorded above that block, the State answers as before from the value
/// cache and from its sources, while a new State or value read at the block refuses though the
/// cache holds the answer. Draining preserves those captured sources without moving the State.
#[test]
fn a_state_serves_its_block_from_the_publication_it_holds() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held(&store, &chain.headers[0]);
    finalize(&store, &chain, &headers);
    let block = &headers[1];
    let commit = store.core.published.load().commit;
    let state = opened(&store, block);
    let read = values(&state);
    assert_eq!(cached(&state), read);
    store.record_first_kept_test(headers[2].number).unwrap();
    assert_eq!(cached(&state), read);
    assert_eq!(values(&state), read);
    assert_eq!(cached(&state), read);
    let refused = format!("{}", crate::StoreError::MissingHistory { block: block.number });
    let Err(error) = Backend::state_at(&*store, block.hash(), TrieCacheContext::Untrusted) else {
        panic!("a new State below the first kept block refuses")
    };
    assert!(format!("{error}").contains(&refused), "{error}");
    let value_error = sp_blockchain::Error::from(store.value(&block.hash(), &key(0)).unwrap_err());
    assert!(format!("{value_error}").contains(&refused), "{value_error}");
    drain_through(&store, headers[3].number);
    crate::state::kept::tests::ACQUIRED.set(None);
    assert_eq!(cached(&state), read);
    assert_eq!(values(&state), read);
    assert_eq!(cached(&state), read);
    assert_eq!(
        crate::state::kept::tests::ACQUIRED.get(),
        Some((commit, commit)),
        "the captured State never adopts the newer pruning boundary"
    );
    assert!(matches!(
        Backend::state_at(&*store, block.hash(), TrieCacheContext::Untrusted).unwrap_err(),
        sp_blockchain::Error::Backend(reason) if reason.contains(&refused)
    ));
    assert!(matches!(
        sp_blockchain::Error::from(store.value(&block.hash(), &key(0)).unwrap_err()),
        sp_blockchain::Error::Backend(reason) if reason.contains(&refused)
    ));
}

/// The held version scan continues through its original sources after removal advances the
/// floor. A new State refuses the old range.
#[test]
fn captured_versions_survive_the_kept_bound_advancing() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held(&store, &chain.headers[0]);
    finalize(&store, &chain, &headers);
    let state = opened(&store, &headers[3]);
    let blocks = headers[0].number..=headers[3].number;
    let written = key(0);
    let kept = versions(&state, headers[1].number);
    let expected = versions(&state, headers[0].number);
    let ControlFlow::Continue(Some(taken)) =
        state.storage_changes(None, &written, blocks.clone(), || false).unwrap()
    else {
        panic!("the state's transitions are known")
    };
    store.record_first_kept_test(headers[1].number).unwrap();
    assert_eq!(taken.collect::<Result<Vec<_>, _>>().unwrap(), expected);
    assert_eq!(versions(&state, headers[1].number), kept);
    let fresh = opened(&store, &headers[3]);
    let Err(error) = fresh.storage_changes(None, &written, blocks, || false) else {
        panic!("a read below the first kept block refuses")
    };
    assert!(refuses(&error, headers[0].number));
}

/// A drain during a read of captured transitions still returns every selected key exactly
/// once and in order.
#[test]
fn transition_keys_move_past_generations_a_drain_clears() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held(&store, &chain.headers[0]);
    finalize(&store, &chain, &headers);
    let top = headers.last().unwrap().number;
    let (state, previous) = (opened(&store, &headers[3]), opened(&store, &headers[0]));
    let ControlFlow::Continue(Some(keys)) =
        state.transition_keys(&previous, headers[0].number, &|| false).unwrap()
    else {
        panic!("both endpoints' transitions are known")
    };
    let mut undisturbed = Vec::new();
    while let Some(key) = next_key(&keys, undisturbed.last().map(Vec::as_slice)) {
        undisturbed.push(key);
    }
    // reason: after the first block, the second writes key 2, the third key 0 and key 3, and
    // the fourth deletes key 2.
    assert_eq!(undisturbed, [key(0), key(2), key(3)]);
    assert!(
        store
            .core
            .published
            .load()
            .published
            .generations
            .iter()
            .any(|crate::store::LiveGeneration { ordinal: _, blocks: range, generation: _ }| range
                .contains(&top)),
        "the finalized blocks are still held in a generation"
    );
    let mut read = vec![next_key(&keys, None).unwrap()];
    let drained = Arc::clone(&store);
    crate::state::diff::tests::LOADED.set(Some(Box::new(move || drain_through(&drained, top))));
    while let Some(key) = next_key(&keys, read.last().map(Vec::as_slice)) {
        read.push(key);
    }
    assert!(crate::state::diff::tests::LOADED.take().is_none(), "the drain ran");
    assert!(store.core.published.load().published.generations.is_empty());
    assert_eq!(read, undisturbed);
}

/// The key after `after` that `keys` return, or none at the end.
fn next_key(keys: &crate::TransitionKeys<'_>, after: Option<&[u8]>) -> Option<Vec<u8>> {
    match keys.next(None, &[0x51], after, &|| false) {
        Ok(ControlFlow::Continue(key)) => key,
        other => panic!("an uncancelled read answers: {other:?}"),
    }
}

#[test]
fn a_state_and_cursor_keep_their_block_through_drain_closing_and_pruning() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(2));
    let headers = held(&store, &chain.headers[0]);
    let block = &headers[1];
    let state = opened(&store, block);
    let expected = vec![(key(0), vec![1; 40]), (key(1), vec![1; 40]), (key(2), vec![2; 40])];
    let lower = key(0);
    let upper = key(5);
    let mut cursor =
        state.flat().owned_rows(None, &(Bound::Included(&lower), Bound::Excluded(&upper))).unwrap();
    let mut read = pairs(cursor.by_ref().take(1));
    assert_eq!(read, expected[..1]);
    finalize(&store, &chain, &headers);
    drain_through(&store, headers[3].number);
    assert_eq!(
        values(&state),
        [Some(vec![1; 40]), Some(vec![1; 40]), Some(vec![2; 40]), None, None]
    );
    read.extend(pairs(cursor.by_ref().take(1)));
    assert_eq!(read, expected[..2]);
    store.close_all().unwrap();
    assert_eq!(store.prune().unwrap(), Some(headers[2].number));
    refuse(&store, block);
    assert_eq!(state.merkle().unwrap().root(), block.state_root);
    assert_eq!(
        values(&state),
        [Some(vec![1; 40]), Some(vec![1; 40]), Some(vec![2; 40]), None, None]
    );
    assert_eq!(store.window().start, headers[2].number);
    drop(state);
    read.extend(pairs(cursor.by_ref()));
    assert_eq!(read, expected);
    drop(cursor);
    assert_eq!(store.prune().unwrap(), Some(headers[2].number));
    assert_eq!(store.window().start, headers[2].number);
    refuse(&store, block);
}

/// Asserts that a new State at `block` refuses as discarded.
fn refuse(store: &Store, block: &Header) {
    let Err(error) = Backend::state_at(store, block.hash(), TrieCacheContext::Untrusted) else {
        panic!("a new State below the kept history refuses")
    };
    assert!(matches!(&error, sp_blockchain::Error::UnknownBlock(cause)
        if *cause == format!("State already discarded for {:?}", block.hash())));
}
