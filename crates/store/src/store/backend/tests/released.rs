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
    while store.core.published.load().published.drained() < block {
        crate::store::tests::drain(store);
    }
}

/// A point and cursor serve the captured endpoints through drain and refuse the next block.
#[test]
fn narrow_history_respects_both_point_endpoints_across_drain() {
    use shukuzo_core::merkle::Entry;

    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let wanted = key(0);
    let mut parent = chain.headers[0].clone();
    let mut headers = Vec::new();
    for tag in 1..=4_u8 {
        parent = child(
            &store,
            &parent,
            vec![(wanted.clone(), Some(vec![tag; 40]))],
            NewBlockState::Best,
        );
        headers.push(parent.clone());
    }
    finalize(&store, &chain, &headers);
    let [first, last, outside, top] = headers.as_slice() else {
        panic!("the four imported blocks")
    };
    let entry = Entry::Main(Entry::of(&wanted).into_owned());
    let entries = std::collections::BTreeSet::from([entry.clone()]);
    let head = store.finalized(None).unwrap().unwrap();
    let history = store
        .history(
            &head,
            &[crate::import::Requested {
                entries: Some(entries.clone()),
                blocks: first.number..=last.number,
            }],
            None,
        )
        .unwrap();
    assert!(matches!(
        history.rows(&entries, outside.number..=outside.number, None),
        Err(crate::StoreError::MissingHistory { block }) if block == outside.number
    ));
    let endpoints = [(first.number, 1), (last.number, 2)];
    check_history_points(&history, &entry, &wanted, endpoints, outside.number);
    drain_through(&store, top.number);
    check_history_points(&history, &entry, &wanted, endpoints, outside.number);
}

fn check_history_points(
    history: &crate::import::History,
    entry: &shukuzo_core::merkle::Entry,
    key: &[u8],
    endpoints: [(u32, u8); 2],
    outside: u32,
) {
    use crate::availability::Provenance;
    use shukuzo_core::memory::Charge;

    let point = |block| {
        history.point_row(entry, block, key, Provenance::Reported, &mut Charge::default()).0
    };
    let scan = |block| -> Result<Vec<crate::file::Row>, crate::StoreError> {
        let rows = history.point_rows(
            entry.clone(),
            block,
            Vec::from(key),
            16,
            1 << 20,
            Provenance::Reported,
            Charge::default(),
        )?;
        let mut collected = Vec::new();
        for (batch, _) in rows {
            collected.extend(batch?);
        }
        Ok(collected)
    };
    for (block, tag) in endpoints {
        let row = point(block).unwrap().unwrap();
        assert_eq!(row.key(), key);
        assert_eq!(row.write_block(), Some(block));
        assert_eq!(
            crate::file::storage(row.payload()).unwrap(),
            Some(StorageBytes::hashed([tag; 40].as_slice()))
        );
        assert_eq!(scan(block).unwrap(), [row]);
    }
    assert!(matches!(
        point(outside),
        Err(crate::StoreError::MissingHistory { block }) if block == outside
    ));
    assert!(matches!(
        scan(outside),
        Err(crate::StoreError::MissingHistory { block }) if block == outside
    ));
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

/// The lookup finishes while the writer is paused after publication. The captured payloads
/// survive the handoff.
fn read_across_removal<'scope>(
    scope: &'scope std::thread::Scope<'scope, '_>,
    state: &'scope BlockTrie<FlatStorage>,
    paused: &Paused,
) -> Vec<Option<Vec<u8>>> {
    let (send, answered) = std::sync::mpsc::sync_channel(1);
    let reader = std::thread::Builder::new()
        .spawn_scoped(scope, move || send.send(values(state)).unwrap())
        .unwrap();
    let classified = paused.classified.recv_timeout(ANSWER);
    let answer = answered.recv_timeout(ANSWER);
    paused.resume.send(()).unwrap();
    reader.join().unwrap();
    classified.unwrap();
    answer.unwrap()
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
}

/// Point reads and a partly consumed cursor progress with the drain paused after taking a
/// payload, and keep the same sources after drain.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the draining writer and the reader it interleaves"
)]
fn readers_keep_sources_while_drain_takes_payload() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held(&store, &chain.headers[0]);
    let top = headers.last().unwrap();
    let state = opened(&store, top);
    let expected = values(&state);
    let all = pairs(state.flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap());
    let mut cursor = state.flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap();
    let mut read = pairs(cursor.by_ref().take(1));
    finalize(&store, &chain, &headers);
    // reason: the third block overwrites key 0 that the first wrote.
    let paused = pause(&store, OverlayEvent::Taken, 3);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| drain_through(&store, top.number));
        paused.reached.recv_timeout(ANSWER).unwrap();
        let (send, answered) = std::sync::mpsc::sync_channel(1);
        let captured = &state;
        let reading = &mut cursor;
        let reader = scope.spawn(move || {
            let answer = values(captured);
            let remaining = pairs(reading.by_ref());
            send.send((answer, remaining)).unwrap();
        });
        let progress = answered.recv_timeout(ANSWER);
        paused.resume.send(()).unwrap();
        reader.join().unwrap();
        writer.join().unwrap();
        let (answer, remaining) = progress.unwrap();
        assert_eq!(answer, expected);
        read.extend(remaining);
    });
    store.core.held.set_points(None);
    read.extend(pairs(cursor));
    assert_eq!(read, all);
    assert_eq!(values(&state), expected);
}

/// A State on a fork reads across displacement, final unpin and the drain of its shared
/// canonical prefix. It keeps point reads, cursor rows, versions and transition keys.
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
    let paused = pause(&store, OverlayEvent::Displaced, 1);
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

/// A finalized State and partly consumed cursor keep values and deletions through drain.
#[test]
fn finalized_state_and_cursor_survive_generation_clear() {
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
    let mut cursor = state.flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap();
    let mut read = pairs(cursor.by_ref().take(2));
    drain_through(&store, top.number);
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

/// A typed index needs the private execution parent and its membership when the public floor
/// falls on a deletion. A narrow capture keeps those inputs across drain.
#[test]
fn pruned_typed_history_holds_only_its_lookup_sources() {
    use crate::import::Requested;
    use crate::import::index::tests::{entry, metadata, path};
    use parity_scale_codec::Encode as _;
    use scale_info::TypeInfo as _;
    use shukuzo_core::merkle::Entry;
    use sp_core::crypto::AccountId32;

    let declared = metadata(false);
    let chain = typed_lookup_chain(&declared);
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = crate::pruning::Pruning { states: core::num::NonZeroU32::new(4), blocks: None };
    let store = chain.open_pruned(directory.path(), pruning);
    let alice = [3_u8; 32];
    let source = entry("First");
    let Entry::Main(prefix) = &source else { panic!("main storage source") };
    let member = [prefix.bytes(), &alice].concat();
    let index = Entry::Index(path(AccountId32::type_info()));

    let parent = child(
        &store,
        &chain.headers[0],
        vec![(member.clone(), Some(1_u32.encode()))],
        NewBlockState::Best,
    );
    let first = child(&store, &parent, vec![(member.clone(), None)], NewBlockState::Best);
    finalize(&store, &chain, &[parent.clone(), first.clone()]);
    drain_through(&store, first.number);
    store.close_all().unwrap();

    let last =
        child(&store, &first, vec![(member.clone(), Some(2_u32.encode()))], NewBlockState::Best);
    let younger = child(&store, &last, vec![(key(2), Some(vec![2; 40]))], NewBlockState::Best);
    let top = child(&store, &younger, vec![(key(3), Some(vec![3; 40]))], NewBlockState::Best);
    let mut observed = payloads(&store, &[last.clone(), younger.clone(), top.clone()]);
    finalize(&store, &chain, &[last.clone(), younger, top.clone()]);
    let fork = child(&store, &top, vec![(key(4), Some(vec![4; 40]))], NewBlockState::Normal);
    observed.extend(payloads(&store, core::slice::from_ref(&fork)));
    let live = || observed.iter().map(|payload| payload.strong_count() != 0).collect::<Vec<_>>();
    assert_eq!(store.prune().unwrap(), Some(first.number));
    let head = store.finalized(None).unwrap().unwrap();
    check_pruned_lookup_parent(&store, &first, &parent, &member);

    let blocks = first.number..=last.number;
    let budget = Arc::new(shukuzo_core::memory::Budget::new(64 << 20).unwrap());
    let history = store
        .history(
            &head,
            &[Requested {
                entries: Some(std::collections::BTreeSet::from([index.clone()])),
                blocks: blocks.clone(),
            }],
            Some(&budget),
        )
        .unwrap();
    let posting = (&alice[..], &source, &alice[..]).encode();
    let verify = || {
        check_typed_lookup(&history, &store, &index, &declared, &posting, &blocks, &budget);
    };
    verify();
    check_pruned_tail_lookups(&store, &head, &index);
    let retained = budget.limit() - budget.remaining_shared();
    assert!(retained > 0);
    Backend::remove_leaf_block(&*store, fork.hash()).unwrap();
    drain_through(&store, top.number);
    verify();
    let after_drain = live();
    let writer = store.overlay.read().statuses();
    drop(history);
    let after_drop = live();
    assert_eq!(budget.remaining_shared(), budget.limit());
    assert_eq!(writer, (0, 0, 0));
    assert_eq!(after_drop, [false; 4]);
    assert_eq!(after_drain, [true, false, false, false]);
}

/// Lookups of the store pruned to block 31, whose tail runs through block 34, refuse below the
/// floor, and wherever they refuse, as unavailable at a block the store names.
fn check_pruned_tail_lookups(
    store: &Arc<Store>,
    head: &crate::finality::Finalized,
    index: &shukuzo_core::merkle::Entry,
) {
    use crate::import::Occurrence::{Events, Keys, Signers};

    assert_eq!(store.core().published.load().published.first_kept, 31);
    let lookups = [
        (Keys, 31..=34),
        (Events, 31..=34),
        (Signers, 31..=34),
        (Keys, 32..=34),
        (Keys, 30..=34),
        (Events, 30..=34),
    ];
    assert_eq!(
        crate::import::index::tests::lookup_outcomes(store, head, index, &lookups),
        [
            "Keys 31..=34: 2 rows",
            "Events 31..=34: Unavailable MissingHistory { block: 31 }",
            "Signers 31..=34: 0 rows",
            "Keys 32..=34: 1 rows",
            "Keys 30..=34: Unavailable MissingParentState { block: 30 }",
            "Events 30..=34: Unavailable MissingCode { block: 29 }",
        ]
    );
}

/// A signed scratch chain with a runtime declaring the typed key index.
fn typed_lookup_chain(declared: &crate::runtime::Metadata) -> Signed {
    use parity_scale_codec::Encode as _;
    use sp_storage::well_known_keys::CODE;

    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_core::scale::decode_all(&declared.original().encode()).unwrap(),
    );
    Signed::bootstrapped(vec![(None, vec![(Vec::from(CODE), Some(code))])])
}

/// The public floor discards the ordinary State and keeps the authenticated replay parent.
fn check_pruned_lookup_parent(store: &Store, first: &Header, parent: &Header, key: &[u8]) {
    use parity_scale_codec::Encode as _;

    {
        let current = store.core().published.load_full();
        assert_eq!(current.published.first_kept, first.number);
        assert_eq!(current.published.drained(), first.number);
    }
    assert!(!store.have_state_at(parent.hash(), parent.number));

    let replay = store.replay_parent(first).unwrap().unwrap();
    assert_eq!(*replay.root(), parent.state_root);
    assert_eq!(replay.storage(key).unwrap(), Some(1_u32.encode()));
}

/// Reads the execution metadata and membership of the same scoped lookup.
fn check_typed_lookup(
    history: &crate::import::History,
    store: &Store,
    index: &shukuzo_core::merkle::Entry,
    declared: &crate::runtime::Metadata,
    posting: &[u8],
    blocks: &core::ops::RangeInclusive<u32>,
    budget: &Arc<shukuzo_core::memory::Budget>,
) {
    use crate::import::Occurrence;

    let (first, last) = (*blocks.start(), *blocks.end());
    // SQL key lookups resolve names starting at the predecessor of their first row.
    let typed = first - 1..=last;
    let (runs, _metadata_charge) = history.lookup_metadata(store, typed.clone()).unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].blocks, typed);
    assert_eq!(runs[0].metadata.as_ref().unwrap().identity(), declared.identity());
    let outside = last + 2;
    assert!(matches!(
        history.lookup_metadata(store, outside..=outside),
        Err(crate::StoreError::MissingHistory { block }) if block == last + 1
    ));
    let mut membership = Vec::new();
    history
        .stream_index(
            history.wanted(index, blocks.clone()).unwrap().kind(Occurrence::Keys),
            history.committed(),
            16,
            Some(budget),
            None,
            &mut |rows, _postings_charge| {
                for row in rows {
                    assert_eq!(row.key(), posting);
                    let present = crate::file::storage(row.payload())?.is_some();
                    membership.push((row.block, present));
                }
                Ok(true)
            },
        )
        .unwrap();
    assert_eq!(membership, [(first, false), (last, true)]);
}

/// Only a narrow History's selected payloads survive through its last point cursor.
#[test]
fn narrow_history_releases_unselected_payloads_and_writer_capacity() {
    use crate::availability::Provenance;
    use shukuzo_core::memory::Charge;
    use shukuzo_core::merkle::Entry;

    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held(&store, &chain.headers[0]);
    let selected = headers[1].number;
    let top = headers.last().unwrap();
    let mut observed = payloads(&store, &headers);
    finalize(&store, &chain, &headers);
    let fork = child(&store, top, vec![(key(4), Some(vec![8; 40]))], NewBlockState::Normal);
    observed.extend(payloads(&store, core::slice::from_ref(&fork)));
    let live = || observed.iter().map(|payload| payload.strong_count() != 0).collect::<Vec<_>>();
    let wanted = key(0);
    let entry = Entry::Main(Entry::of(&wanted).into_owned());
    let head = store.finalized(None).unwrap().unwrap();
    let requested = crate::import::Requested {
        entries: Some(std::collections::BTreeSet::from([entry.clone()])),
        blocks: selected..=selected,
    };
    let history = store.history(&head, &[requested], None).unwrap();
    let (row, _) =
        history.point_row(&entry, selected, &wanted, Provenance::Reported, &mut Charge::default());
    let row = row.unwrap().unwrap();
    assert_eq!(row.key(), &wanted);
    assert_eq!(row.write_block(), Some(headers[0].number));
    let mut cursor = history
        .point_rows(entry, selected, wanted, 16, 1 << 20, Provenance::Reported, Charge::default())
        .unwrap();

    Backend::remove_leaf_block(&*store, fork.hash()).unwrap();
    drain_through(&store, top.number);
    let after_drain = live();
    let writer = store.overlay.read().statuses();
    drop(history);
    let after_history = live();
    let (batch, _) = cursor.next().unwrap();
    assert_eq!(batch.unwrap(), [row]);
    assert!(cursor.next().is_none());
    drop(cursor);
    let after_cursor = live();

    assert_eq!(writer, (0, 0, 0));
    assert_eq!(after_drain, [true, true, false, false, false]);
    assert_eq!(after_history, after_drain);
    assert_eq!(after_cursor, [false; 5]);
}

/// The accepted depth does not add held searches, even across different main entries.
#[test]
fn held_read_work_does_not_scale_with_branch_depth() {
    let keys = [Vec::from(b"q"), Vec::from([0x72; 33]), Vec::from([0x73; 33]), Vec::from(b"z")];
    let chain = Signed::bootstrapped(vec![(None, vec![(keys[1].clone(), Some(vec![7]))])]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let mut header = chain.headers[0].clone();
    for depth in 1..=512_u32 {
        let stored = depth.to_le_bytes();
        let writes = vec![
            (keys[0].clone(), Some(Vec::from(stored))),
            (keys[1].clone(), None),
            (keys[2].clone(), Some(Vec::from(stored))),
        ];
        header = child(&store, &header, writes, NewBlockState::Best);
        if [1, 32, 128, 512].contains(&depth) {
            let state = opened(&store, &header);
            check_held_read_work(&state, &keys, &stored);
        }
    }
}

/// Reads after the point and successor cursors take the same three held writes.
fn check_held_read_work(state: &BlockTrie<FlatStorage>, keys: &[Vec<u8>; 4], stored: &[u8]) {
    use crate::state::backend::ValueSource as _;
    use crate::state::kept::reads::tests::measure;

    let (values, probes) = measure(|| {
        keys.each_ref().map(|key| {
            state
                .flat()
                .resolve(None, key, &mut |value| Ok(value.map(|value| value.bytes.into_owned())))
                .unwrap()
        })
    });
    let answer = Some(Vec::from(stored));
    assert_eq!(values, [answer.clone(), None, answer, None]);
    assert_eq!(probes.held_probes, 4);
    assert_eq!(probes.held_answers, 3);

    let (walk, steps) = measure(|| {
        let first = state.next_storage_key(b"p").unwrap().unwrap();
        let second = state.next_storage_key(&first).unwrap().unwrap();
        assert!(state.next_storage_key(&second).unwrap().is_none());
        [first, second]
    });
    assert_eq!(walk, [keys[0].clone(), keys[2].clone()]);
    assert_eq!(steps.held_seeks, 1);
    assert_eq!(steps.held_steps, 3);
    assert_eq!(steps.held_probes, 0);
}
