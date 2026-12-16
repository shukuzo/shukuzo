use core::ops::ControlFlow;
use std::collections::{BTreeMap, BTreeSet};

use shukuzo_core::block::Header;
use sp_state_machine::{Backend as _, IterArgs};
use sp_storage::ChildInfo;

use crate::state::diff::TransitionKeys;
use crate::state::versions::tests::{child, headers};
use crate::store::backend::tests::{self, Signed};
use crate::{BlockTrie, Store};

type Difference = Vec<(Vec<u8>, Option<Vec<u8>>)>;

fn pairs(
    state: &BlockTrie,
    child: Option<&ChildInfo>,
    prefix: &[u8],
) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut args = IterArgs::default();
    args.child_info = child.cloned();
    args.prefix = Some(prefix);
    state.pairs(args).unwrap().map(Result::unwrap).collect()
}

fn plain(
    state: &BlockTrie,
    previous: &BlockTrie,
    child: Option<&ChildInfo>,
    prefix: &[u8],
) -> Difference {
    let before = pairs(previous, child, prefix);
    let after = pairs(state, child, prefix);
    let keys: BTreeSet<_> = before.keys().chain(after.keys()).collect();
    keys.into_iter()
        .filter(|key| before.get(*key) != after.get(*key))
        .map(|key| (key.clone(), after.get(key).cloned()))
        .collect()
}

fn difference(
    state: &BlockTrie,
    previous: &BlockTrie,
    ancestor: u32,
    child: Option<&ChildInfo>,
    prefix: &[u8],
) -> Difference {
    let ControlFlow::Continue(Some(keys)) =
        state.transition_keys(previous, ancestor, &|| false).unwrap()
    else {
        panic!("the states have complete transitions")
    };
    let mut after = None;
    let mut actual = Vec::new();
    // Bound: each pass advances `after` strictly past the returned key until the finite key set is exhausted.
    while let ControlFlow::Continue(Some(key)) =
        keys.next(child, prefix, after.as_deref(), &|| false).unwrap()
    {
        assert!(after.as_ref().is_none_or(|after| after < &key));
        let (current, before) = match child {
            Some(child) => (
                state.child_storage(child, &key).unwrap(),
                previous.child_storage(child, &key).unwrap(),
            ),
            None => (state.storage(&key).unwrap(), previous.storage(&key).unwrap()),
        };
        if current != before {
            actual.push((key.clone(), current));
        }
        after = Some(key);
    }
    actual
}

fn rest(keys: &TransitionKeys<'_>, prefix: &[u8], first: Vec<u8>) -> Vec<Vec<u8>> {
    let mut after = Some(first.clone());
    let mut actual = vec![first];
    // Bound: each pass advances `after` strictly past the returned key until the finite key set is exhausted.
    while let ControlFlow::Continue(Some(key)) =
        keys.next(None, prefix, after.as_deref(), &|| false).unwrap()
    {
        actual.push(key.clone());
        after = Some(key);
    }
    actual
}

fn assert_differences(store: &Store, headers: &[Header], fork: &[Header]) {
    let compared = [
        (&headers[0], &headers[70], 29),
        (&headers[69], &headers[70], 98),
        (&headers[33], &headers[34], 62),
        (&headers[65], &headers[66], 94),
        (&headers[70], &fork[70], 97),
        (&fork[70], &headers[70], 97),
    ];
    for (from, to, ancestor) in compared
        .into_iter()
        .chain(headers.array_windows::<2>().map(|[from, to]| (from, to, from.number)))
    {
        let state = crate::state::versions::tests::opened(store, to);
        let previous = crate::state::versions::tests::opened(store, from);
        let info = ChildInfo::new_default(b"changes");
        for child in [None, Some(&info)] {
            for prefix in [b"".as_slice(), &[0x42; 32], b"missing"] {
                let expected = plain(&state, &previous, child, prefix);
                let actual = difference(&state, &previous, ancestor, child, prefix);
                assert_eq!(
                    actual, expected,
                    "blocks {}..={}, child {child:?}",
                    from.number, to.number
                );
            }
        }
    }
}

#[test]
fn differences_equal_state_comparisons_across_storage_and_forks() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 64;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = headers(&store, &chain.headers[0], 99);
    let mut fork = Vec::from(&headers[..=68]);
    for _ in 0_u8..2 {
        fork.push(child(&store, fork.last().unwrap(), 1));
    }
    assert_differences(&store, &headers, &fork);
    for (first, last) in [(1, 34), (35, 66)] {
        let route: Vec<_> = headers[first..=last].iter().collect();
        tests::finalize(&store, &route, chain.justify(&headers[last]), Vec::new()).unwrap();
        store.close_all().unwrap();
        assert_differences(&store, &headers, &fork);
    }
}

#[test]
fn transition_keys_restart_seeks_and_resume_after_cancellation() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 64;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = headers(&store, &chain.headers[0], 35);
    let route: Vec<_> = headers[1..].iter().collect();
    tests::finalize(&store, &route, chain.justify(&headers[6]), Vec::new()).unwrap();
    let state = crate::state::versions::tests::opened(&store, &headers[6]);
    let previous = crate::state::versions::tests::opened(&store, &headers[5]);
    for persisted in [false, true] {
        if persisted {
            let generations = store.overlay().read().generations.len();
            for _ in 0..generations {
                crate::store::tests::drain(&store);
            }
        }
        let keys = state
            .transition_keys(&previous, 34, &|| false)
            .unwrap()
            .continue_value()
            .unwrap()
            .unwrap();
        let prefix = [0x42; 32];
        #[expect(
            clippy::disallowed_types,
            reason = "the cancellation check is a shared `Fn` that counts its polls"
        )]
        let polls = core::cell::Cell::new(0_u32);
        assert_eq!(next_key(&keys, None, &prefix, None), Some(tagged(&prefix, 0)));
        assert!(matches!(
            keys.next(None, &prefix, Some(&tagged(&prefix, 0)), &|| {
                polls.set(polls.get() + 1);
                polls.get() >= 3
            })
            .unwrap(),
            ControlFlow::Break(())
        ));
        assert_eq!(
            next_key(&keys, None, &prefix, Some(&tagged(&prefix, 0))),
            Some(tagged(&prefix, 1))
        );
        let between = [tagged(&prefix, 0), vec![0xFF]].concat();
        assert_eq!(next_key(&keys, None, &prefix, Some(&between)), Some(tagged(&prefix, 1)));
        assert_eq!(next_key(&keys, None, &prefix, None), Some(tagged(&prefix, 0)));
        assert_eq!(next_key(&keys, None, b"missing", None), None);
        assert_eq!(next_key(&keys, None, &prefix, Some(b"!")), Some(tagged(&prefix, 0)));
        let absent = ChildInfo::new_default(b"absent");
        assert_eq!(next_key(&keys, Some(&absent), &prefix, None), None);
        let child = ChildInfo::new_default(b"changes");
        assert_eq!(next_key(&keys, Some(&child), &prefix, None), Some(tagged(&prefix, 0)));
        assert_eq!(
            next_key(&keys, None, &prefix, Some(&tagged(&prefix, 1))),
            Some(tagged(&prefix, 2))
        );
        assert_eq!(next_key(&keys, None, &prefix, Some(&tagged(&prefix, 2))), None);
        assert_eq!(next_key(&keys, None, &prefix, Some(&tagged(&prefix, 2))), None);
        assert_eq!(next_key(&keys, None, &prefix, None), Some(tagged(&prefix, 0)));
    }
}

fn tagged(prefix: &[u8], tag: u8) -> Vec<u8> {
    [prefix, &[tag]].concat()
}

fn next_key(
    keys: &TransitionKeys<'_>,
    child: Option<&ChildInfo>,
    prefix: &[u8],
    after: Option<&[u8]>,
) -> Option<Vec<u8>> {
    keys.next(child, prefix, after, &|| false).unwrap().continue_value().unwrap()
}

#[test]
fn paused_unfinalized_difference_keeps_payloads_without_writer_capacity() {
    for finalized in [true, false] {
        for (cache_mib, complete) in [(64, false), (64, true), (256, false), (256, true)] {
            let mut chain = Signed::new();
            chain.blocks_per_file = 64;
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open_within(directory.path(), cache_mib << 20);
            let headers = headers(&store, &chain.headers[0], 35);
            let route: Vec<_> = headers[1..].iter().collect();
            if finalized {
                tests::finalize(&store, &route, chain.justify(&headers[6]), Vec::new()).unwrap();
            }
            let state = crate::state::versions::tests::opened(&store, &headers[6]);
            let previous = crate::state::versions::tests::opened(&store, &headers[5]);
            let prefix = [0x42; 32];
            let expected = plain(&state, &previous, None, &prefix);
            assert_eq!(expected.len(), 3);
            let ControlFlow::Continue(Some(keys)) =
                state.transition_keys(&previous, 34, &|| false).unwrap()
            else {
                panic!("the states have complete transitions")
            };
            let after = next_key(&keys, None, &prefix, None).unwrap();
            assert_eq!(after, expected[0].0);
            if !finalized {
                tests::finalize(&store, &route, chain.justify(&headers[6]), Vec::new()).unwrap();
            }
            let overlay = store.overlay().read();
            let payloads: Vec<_> = overlay
                .generations
                .iter()
                .flat_map(|live| live.generation.source().unwrap().payloads())
                .map(|payload| std::sync::Arc::downgrade(&payload))
                .collect();
            let generations = overlay.generations.len();
            drop(overlay);
            assert!(!payloads.is_empty());
            for _ in 0..generations {
                crate::store::tests::drain(&store);
            }
            assert!(store.core().published.load().published.generations.is_empty());
            assert_eq!(
                store.overlay().read().statuses().2,
                0,
                "the paused difference borrows no writer capacity at {cache_mib} MiB, started finalized={finalized}"
            );
            assert!(payloads.iter().all(|payload| payload.upgrade().is_some()));
            if complete {
                let actual = rest(&keys, &prefix, after);
                let wanted: Vec<_> = expected.into_iter().map(|(key, _)| key).collect();
                assert_eq!(actual, wanted);
                assert_eq!(
                    store.overlay().read().statuses().2,
                    0,
                    "exhaustion borrows no writer capacity"
                );
            }
            drop(keys);
            assert_eq!(
                store.overlay().read().statuses().2,
                0,
                "dropping the difference borrows no writer capacity"
            );
            assert!(payloads.iter().all(|payload| payload.upgrade().is_some()));
            drop(state);
            drop(previous);
            assert!(payloads.iter().all(|payload| payload.upgrade().is_none()));
        }
    }
}
