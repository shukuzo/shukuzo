//! Key-order reads across closing and subtree changes.

use crate::state::BlockTrie;
use crate::state::flat::tests::reads::{N, Writes, commit, value};
use crate::state::tests::above;
use crate::store::drain::tests::{History, drain_frozen};
use sp_runtime::traits::Hash as _;
use sp_state_machine::Backend as _;
use sp_storage::ChildInfo;

/// The large map's keys.
const MAP: u16 = 1_500;
/// The steps a walk takes between two rounds of closing ranges.
const STEPS: u16 = 200;

fn map_key(index: u16) -> Vec<u8> {
    [[0x52; 32].as_slice(), &index.to_be_bytes()].concat()
}

/// A State's walk reads each key's value when it hands the key out, through the sources its
/// batch merged: ranges closing between steps, which replace the open range's sources and move
/// the publication, leave every handed value the block's.
#[test]
fn handed_values_are_the_blocks_while_ranges_close() {
    let child = ChildInfo::new_default(b"child");
    let mut history = History::new(
        N,
        vec![(None, (0..MAP).map(|index| (map_key(index), Some(vec![7; 40]))).collect())],
    );
    commit(&mut history, N..=4 * N - 1, rewrite_writes, &child);
    history.store.close_all().unwrap();
    commit(&mut history, 4 * N..=4 * N + 40, rewrite_writes, &child);
    let prefix = [0x52; 32];
    // The head range's generation, its drained segment, and a closed range.
    let blocks = [4 * N + 39, 4 * N + 10, 3 * N + 30];
    let states = blocks
        .map(|block| history.states.iter().find(|(header, _)| header.number == block).unwrap())
        .map(|(header, _)| {
            sc_client_api::backend::Backend::state_at(
                &*history.store,
                header.hash(),
                sc_client_api::TrieCacheContext::Untrusted,
            )
            .unwrap()
        });
    let expected = blocks.map(|block| handed(&history, &prefix, block));
    let mut ats = [Vec::from(prefix), Vec::from(prefix), Vec::from(prefix)];
    let mut found = [0, 0, 0];
    for round in 0..3 {
        for (index, block) in blocks.into_iter().enumerate() {
            for _ in 0..STEPS {
                let key = states[index].next_storage_key(&ats[index]).unwrap().unwrap();
                let value = states[index].storage(&key).unwrap();
                let (want, wanted) = &expected[index][found[index]];
                assert_eq!(&key, want, "key {} at {block}", found[index]);
                assert_eq!(&value, wanted, "the value of {key:?} at {block}");
                found[index] += 1;
                ats[index] = key;
            }
        }
        // The open range closes and later blocks join: the next steps resume after the
        // publication moved.
        let next = 4 * N + 41 + round * N;
        commit(&mut history, next..=next + N - 1, rewrite_writes, &child);
        history.store.close_all().unwrap();
    }
    assert_eq!(found, [600, 600, 600]);
}

/// A block's writes in the closing-ranges test: one map key rewritten and another deleted.
fn rewrite_writes(block: u32) -> Writes {
    let [written, deleted] = [block * 7, block * 13 + 1].map(|number| {
        u16::try_from(number % u32::from(MAP)).expect("a remainder below the map's size fits u16")
    });

    Writes {
        main: vec![(map_key(written), Some(value(block))), (map_key(deleted), None)],
        children: Vec::new(),
    }
}

/// The keys of `prefix` at `block` with the values the SDK state holds for them.
fn handed(history: &History, prefix: &[u8], block: u32) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let (_, sdk) = history.states.iter().find(|(header, _)| header.number == block).unwrap();
    let mut args = sp_state_machine::IterArgs::default();
    args.prefix = Some(prefix);
    let mut pairs = Vec::new();
    for key in sdk.keys(args).unwrap() {
        let key = key.unwrap();
        let value = sdk.storage(&key).unwrap();
        pairs.push((key, value));
    }
    pairs
}

/// The retired prefix in the head-trie differential fixture.
const RETIRED_PREFIX: [u8; 32] = [0x53; 32];

/// A 40-byte key under `prefix`.
fn prefixed_key(prefix: &[u8; 32], index: u32) -> Vec<u8> {
    [prefix.as_slice(), &u64::from(index).to_be_bytes()].concat()
}

/// Checks `next_storage_key` (or `next_child_storage_key`) against the SDK oracle for every probe
/// in `probes`, plus a full sequential walk from `[]` to `None`.
fn assert_matches_oracle(
    view: &BlockTrie,
    sdk: &sp_state_machine::InMemoryBackend<sp_runtime::traits::BlakeTwo256>,
    child: Option<&ChildInfo>,
    probes: &[Vec<u8>],
) {
    for probe in probes {
        let got = match child {
            None => view.next_storage_key(probe).unwrap(),
            Some(info) => view.next_child_storage_key(info, probe).unwrap(),
        };
        let expected = match child {
            None => sdk.next_storage_key(probe).unwrap(),
            Some(info) => sdk.next_child_storage_key(info, probe).unwrap(),
        };
        assert_eq!(got, expected, "sdk mismatch at probe {probe:?}");
    }
    let mut at = Vec::new();
    loop {
        let got = match child {
            None => view.next_storage_key(&at).unwrap(),
            Some(info) => view.next_child_storage_key(info, &at).unwrap(),
        };
        let expected = match child {
            None => sdk.next_storage_key(&at).unwrap(),
            Some(info) => sdk.next_child_storage_key(info, &at).unwrap(),
        };
        assert_eq!(got, expected, "walk mismatch after {at:?}");
        match got {
            Some(next) => at = next,
            None => break,
        }
    }
}

struct DifferentialFixture {
    history: History,
    head: u32,
    live_child: ChildInfo,
    dead_child: ChildInfo,
}

/// Builds the differential fixture: a retired main prefix and a retired child trie removed in an
/// unapplied segment, a live map with empty values and neighbouring removals, strict-prefix branch
/// values, high-byte keys, and a live child trie.
fn differential_fixture() -> DifferentialFixture {
    let live_child = ChildInfo::new_default(b"live");
    let dead_child = ChildInfo::new_default(b"dead");
    let mut main = vec![
        (Vec::from(b"br"), Some(vec![1; 4])),
        (Vec::from(b"br\x00"), Some(vec![2; 4])),
        (Vec::from(b"br\x10"), Some(vec![3; 40])),
        (Vec::from([0x56; 32]), Some(vec![4; 4])),
        (prefixed_key(&[0x56; 32], 1), Some(vec![5; 40])),
        (prefixed_key(&[0xFF; 32], 0xFE), Some(vec![6; 4])),
        (prefixed_key(&[0xFF; 32], 0xFF), Some(vec![7; 4])),
    ];
    main.extend((0_u32..64).map(|index| (prefixed_key(&RETIRED_PREFIX, index), Some(vec![7; 40]))));
    main.extend((0_u32..16).map(|index| (prefixed_key(&[0x55; 32], index), Some(vec![9; 40]))));
    let live_rows = vec![
        (Vec::from(b"a"), Some(vec![1])),
        (Vec::from(b"ab"), Some(vec![2])),
        (Vec::from(b"b"), Some(vec![3])),
        (Vec::from(b"c"), Some(Vec::new())),
    ];
    let dead_rows =
        (0_u32..16).map(|index| (format!("k{index:02}").into_bytes(), Some(vec![8; 40]))).collect();
    let mut history = History::new(
        N,
        vec![
            (None, main),
            (Some(live_child.clone()), live_rows),
            (Some(dead_child.clone()), dead_rows),
        ],
    );
    let dead_removals: Vec<_> =
        (0_u32..16).map(|index| (format!("k{index:02}").into_bytes(), None)).collect();
    for offset in 0..crate::store::SEGMENT_BLOCKS {
        let (writes, children) = if offset == 0 {
            let mut writes: Vec<_> =
                (0_u32..64).map(|index| (prefixed_key(&RETIRED_PREFIX, index), None)).collect();
            writes.push((prefixed_key(&[0x55; 32], 0), Some(Vec::new())));
            writes.push((prefixed_key(&[0x55; 32], 1), None));
            let children = vec![
                (live_child.clone(), vec![(Vec::from(b"b"), None)]),
                (dead_child.clone(), dead_removals.clone()),
            ];
            (writes, children)
        } else {
            (Vec::new(), Vec::new())
        };
        let _ = history.commit(writes, children);
    }
    drain_frozen(&history.store);
    let head = N + crate::store::SEGMENT_BLOCKS - 1;
    let published = history.store.core().published.load_full();
    assert_eq!(published.published.view.applied, N - 1);
    assert_eq!(published.published.drained(), head);
    assert!(crate::state::index::covering(&published.published.indexes, N).is_some());
    drop(published);
    DifferentialFixture { history, head, live_child, dead_child }
}

/// Probes covering empty start, retired prefix, strict-prefix branches, empty values, leaf-range
/// keys below/at/above the leaf key, and keys at or past the end.
fn main_probes() -> Vec<Vec<u8>> {
    vec![
        Vec::new(),
        Vec::from(RETIRED_PREFIX),
        prefixed_key(&RETIRED_PREFIX, 0),
        prefixed_key(&RETIRED_PREFIX, 31),
        prefixed_key(&RETIRED_PREFIX, 63),
        prefixed_key(&[0x55; 32], 0),
        prefixed_key(&[0x55; 32], 1),
        prefixed_key(&[0x55; 32], 2),
        [&[0x55; 32][..], &[0, 0, 0, 0, 0, 0, 0, 5, 0]].concat(),
        Vec::from([0x56; 32]),
        prefixed_key(&[0x56; 32], 0),
        prefixed_key(&[0x56; 32], 1),
        prefixed_key(&[0x56; 32], 2),
        Vec::from(b"b"),
        Vec::from(b"bq"),
        Vec::from(b"br"),
        Vec::from(b"br\x00"),
        Vec::from(b"br\x01"),
        Vec::from(b"br\x10"),
        Vec::from(b"br\x10\x00"),
        Vec::from(b"bs"),
        prefixed_key(&[0xFF; 32], 0xFD),
        prefixed_key(&[0xFF; 32], 0xFE),
        prefixed_key(&[0xFF; 32], 0xFF),
        vec![0xFF; 40],
    ]
}

fn child_probes() -> Vec<Vec<u8>> {
    vec![
        Vec::new(),
        Vec::from(b"a"),
        Vec::from(b"aa"),
        Vec::from(b"ab"),
        Vec::from(b"ac"),
        Vec::from(b"b"),
        Vec::from(b"c"),
        Vec::from(b"d"),
        Vec::from(b"k00"),
        Vec::from(b"k15"),
        vec![0xFF; 8],
    ]
}

/// Materializes one unfinalized child block over `(parent_header, parent_sdk)` and returns the
/// store state and matching SDK state.
fn materialize_over(
    parent_state: BlockTrie,
    parent_header: &shukuzo_core::block::Header,
    parent_sdk: &sp_state_machine::InMemoryBackend<sp_runtime::traits::BlakeTwo256>,
    writes: (
        sp_state_machine::StorageCollection,
        Vec<(ChildInfo, sp_state_machine::StorageCollection)>,
    ),
) -> (BlockTrie, sp_state_machine::InMemoryBackend<sp_runtime::traits::BlakeTwo256>) {
    let (main, children) = writes;
    let mut sdk = parent_sdk.clone();
    sdk.insert(
        core::iter::once((None, main.clone()))
            .chain(children.iter().map(|(child, rows)| (Some(child.clone()), rows.clone()))),
        sp_storage::StateVersion::V1,
    );
    let header = shukuzo_core::block::Header {
        number: parent_header.number + 1,
        parent_hash: parent_header.hash(),
        state_root: *sdk.root(),
        extrinsics_root: sp_runtime::traits::BlakeTwo256::ordered_trie_root(
            Vec::new(),
            sp_storage::StateVersion::V0,
        ),
        digest: sp_runtime::generic::Digest::default(),
    };
    let unfinalized = crate::Unfinalized::new(
        header,
        main,
        children.into_iter().map(|(child, rows)| (Vec::from(child.storage_key()), rows)).collect(),
        sp_storage::StateVersion::V1,
    );
    let materialized = crate::unfinalized::Materialized::new(&parent_state, unfinalized).unwrap();
    (above(parent_state, &[&materialized]).unwrap(), sdk)
}

/// Asserts that at a state with a head trie, a dead child trie with unapplied removals returns
/// `None` with zero Flat/Indexed reads and a retired main prefix skips all tombstones.
fn assert_head_skips_dead_subtrees(view: &BlockTrie, dead_child: &ChildInfo) {
    crate::probe::tests::clear(crate::probe::Site::MergeRowExamined);
    crate::probe::tests::clear(crate::probe::Site::FlatRowGot);
    crate::probe::tests::clear(crate::probe::Site::ReaderOpen);
    assert_eq!(view.next_child_storage_key(dead_child, b"").unwrap(), None);
    assert_eq!(view.next_child_storage_key(dead_child, b"k00").unwrap(), None);
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::MergeRowExamined), 0);
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::FlatRowGot), 0);
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::ReaderOpen), 0);

    crate::probe::tests::clear(crate::probe::Site::MergeValueRead);
    crate::probe::tests::clear(crate::probe::Site::ReaderOpen);
    crate::probe::tests::clear(crate::probe::Site::RangeRowVisited);
    assert_eq!(view.next_storage_key(&RETIRED_PREFIX).unwrap(), Some(prefixed_key(&[0x55; 32], 0)));
    assert_eq!(
        view.next_storage_key(&prefixed_key(&RETIRED_PREFIX, 31)).unwrap(),
        Some(prefixed_key(&[0x55; 32], 0))
    );
    // One value read per returned rewritten key `[0x55; 32] || 0` for cursor value reuse; zero
    // tombstones visited.
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::MergeValueRead), 2);
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::ReaderOpen), 0);
    assert!(crate::probe::tests::counted(crate::probe::Site::RangeRowVisited) <= 2);
    assert_eq!(view.storage(&prefixed_key(&[0x55; 32], 0)).unwrap(), Some(Vec::new()));
    assert_eq!(view.storage(&prefixed_key(&[0x55; 32], 1)).unwrap(), None);
}

#[test]
fn head_trie_next_key_matches_sdk_oracle() {
    let DifferentialFixture { history, head, live_child, dead_child } = differential_fixture();
    let probes = main_probes();
    let cprobes = child_probes();

    // 1. Drained head (with unapplied segment removals).
    let (head_header, head_sdk) =
        history.states.iter().find(|(header, _)| header.number == head).unwrap();
    let drained_state = sc_client_api::backend::Backend::state_at(
        &*history.store,
        head_header.hash(),
        sc_client_api::TrieCacheContext::Untrusted,
    )
    .unwrap();
    assert!(drained_state.flat().head().is_some());
    assert_matches_oracle(&drained_state, head_sdk, None, &probes);
    assert_matches_oracle(&drained_state, head_sdk, Some(&live_child), &cprobes);
    assert_matches_oracle(&drained_state, head_sdk, Some(&dead_child), &cprobes);
    assert_head_skips_dead_subtrees(&drained_state, &dead_child);

    // 2. Held block above drained (`head()` is `Some`).
    let (held_state, held_sdk) = materialize_over(
        drained_state,
        head_header,
        head_sdk,
        (
            vec![
                (prefixed_key(&[0x55; 32], 2), None),
                (prefixed_key(&[0x55; 32], 20), Some(vec![4; 8])),
                (Vec::from(b"br\x20"), Some(vec![5; 8])),
            ],
            vec![(live_child.clone(), vec![(Vec::from(b"d"), Some(vec![6]))])],
        ),
    );
    assert!(held_state.flat().head().is_some());
    assert_matches_oracle(&held_state, &held_sdk, None, &probes);
    assert_matches_oracle(&held_state, &held_sdk, Some(&live_child), &cprobes);
    assert_matches_oracle(&held_state, &held_sdk, Some(&dead_child), &cprobes);
    assert_head_skips_dead_subtrees(&held_state, &dead_child);

    // 3. Fork block materialized over a parent below drained (`head()` is `None`, merge path).
    let (old_header, old_sdk) =
        history.states.iter().find(|(header, _)| header.number == N).unwrap();
    let (fork_state, fork_sdk) = materialize_over(
        sc_client_api::backend::Backend::state_at(
            &*history.store,
            old_header.hash(),
            sc_client_api::TrieCacheContext::Untrusted,
        )
        .unwrap(),
        old_header,
        old_sdk,
        (
            vec![
                (prefixed_key(&[0x55; 32], 3), None),
                (prefixed_key(&[0x55; 32], 30), Some(vec![8; 8])),
            ],
            vec![(live_child.clone(), vec![(Vec::from(b"e"), Some(vec![9]))])],
        ),
    );
    assert!(fork_state.flat().head().is_none());
    assert_matches_oracle(&fork_state, &fork_sdk, None, &probes);
    assert_matches_oracle(&fork_state, &fork_sdk, Some(&live_child), &cprobes);
    assert_matches_oracle(&fork_state, &fork_sdk, Some(&dead_child), &cprobes);
}
