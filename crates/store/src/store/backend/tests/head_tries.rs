//! Blocks whose roots the head's tries compute in memory read as the SDK's trie does, under
//! either state version and across a runtime's change of version: through removals that take a
//! value across entries, a lost child, maps made and emptied, children killed and made again,
//! forks, a reorg, a revert, a leaf's removal, a displaced pinned fork, an abandoned root, the
//! drain and a reopen.

use std::collections::BTreeMap;

use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend, BlockImportOperation as _, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{
    Backend as _, ChildStorageCollection, InMemoryBackend, IterArgs, StorageCollection,
};
use sp_storage::{ChildInfo, StateVersion};

use crate::Store;
use crate::store::backend::tests::{self, Signed};

/// The SDK's state after each block, by hash.
type Sdk = BTreeMap<H256, InMemoryBackend<BlakeTwo256>>;

/// The children the blocks write. `a` is a prefix of the others' names, so the node at the slot
/// after `:ch` is the branch holding `a`'s root.
const CHILDREN: [&[u8]; 4] = [b"a", b"a0", b"ap", b"aq"];

/// A runtime declaring `version`.
pub(crate) fn code(version: StateVersion) -> Vec<u8> {
    let system = u8::from(version);
    let declared = shukuzo_test_support::runtime::version(
        "head",
        u32::from(system) + 1,
        system,
        &[("Core", 4)],
    );
    shukuzo_test_support::runtime::module(&[("Core_version", declared.encode())])
}

/// A key of the entry whose first 30 bytes are 0x42: with two more bytes it is a full entry's
/// key, with one a short key.
fn near(suffix: &[u8]) -> Vec<u8> {
    [&[0x42_u8; 30][..], suffix].concat()
}

/// Key `index` of the map at `entry`.
fn map(entry: u8, index: u8) -> Vec<u8> {
    [&[entry; 32][..], &[index]].concat()
}

/// A child's rows: one inline and one hashed under V1.
fn child(name: &[u8], tag: u8) -> (Vec<u8>, StorageCollection) {
    (
        Vec::from(name),
        vec![(Vec::from(b"key"), Some(vec![tag; 4])), (Vec::from(b"other"), Some(vec![tag; 40]))],
    )
}

/// A child's rows removed.
fn killed(name: &[u8]) -> (Vec<u8>, StorageCollection) {
    (Vec::from(name), vec![(Vec::from(b"key"), None), (Vec::from(b"other"), None)])
}

/// Imports the child of `parent` writing `main` and `children` under `version` as the SDK client
/// imports it, checking the root the store computes against the SDK's over the parent's state.
fn import(
    store: &Store,
    sdk: &mut Sdk,
    parent: &Header,
    writes: (StorageCollection, ChildStorageCollection),
    version: StateVersion,
    leaf: NewBlockState,
) -> Header {
    let (main, children) = writes;
    let infos: Vec<ChildInfo> =
        children.iter().map(|(name, _)| ChildInfo::new_default(name)).collect();
    let state = Backend::state_at(store, parent.hash(), TrieCacheContext::Untrusted).unwrap();
    assert!(state.flat().head().is_some(), "the parent at {} has tries", parent.number);
    let (root, _) = state.full_storage_root(delta(&main), child_deltas(&infos, &children), version);
    drop(state);
    let before = sdk.get(&parent.hash()).expect("the parent was imported");
    let (expected, transaction) =
        before.full_storage_root(delta(&main), child_deltas(&infos, &children), version);
    assert_eq!(root, expected, "root over {} under {version:?}", parent.number);
    let mut after = before.clone();
    after.apply_transaction(expected, transaction);
    let header = Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root: root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: shukuzo_test_support::history::digest(u64::from(parent.number) + 1),
    };
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    tests::update_storage(&mut operation, main, children, version).unwrap();
    operation.set_block_data(header.clone(), Some(Vec::new()), None, None, leaf).unwrap();
    store.commit_operation(operation).unwrap();
    let _ = sdk.insert(header.hash(), after);
    header
}

/// `rows` as the SDK reads a delta.
fn delta(rows: &StorageCollection) -> impl Iterator<Item = (&[u8], Option<&[u8]>)> {
    rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref()))
}

/// `children`'s rows as the SDK reads their deltas, each under its info in `infos`.
fn child_deltas<'rows>(
    infos: &'rows [ChildInfo],
    children: &'rows ChildStorageCollection,
) -> impl Iterator<Item = (&'rows ChildInfo, impl Iterator<Item = (&'rows [u8], Option<&'rows [u8]>)>)>
{
    // reason: `import` makes one info per child, in order.
    infos.iter().zip(children).map(|(info, (_, rows))| (info, delta(rows)))
}

/// The arguments iterating the main trie, or `child`'s.
fn arguments(child: Option<&ChildInfo>) -> IterArgs<'static> {
    let mut arguments = IterArgs::default();
    arguments.child_info = child.cloned();
    arguments
}

/// Asserts that the store's state at `header` has the SDK's root and pairs, main and of each
/// child the blocks write, read from its rows and from its tries, so a lost or killed child keeps
/// no row.
fn matches(store: &Store, sdk: &Sdk, header: &Header) {
    let expected = sdk.get(&header.hash()).expect("the block was imported");
    let state =
        Backend::state_at(store, header.hash(), TrieCacheContext::Untrusted).unwrap().uncached();
    let trie = state.as_trie_backend();
    assert_eq!(trie.root(), expected.root(), "root at {}", header.number);
    let infos: Vec<ChildInfo> = CHILDREN.iter().map(|name| ChildInfo::new_default(name)).collect();
    for child in core::iter::once(None).chain(infos.iter().map(Some)) {
        let wanted: Vec<_> =
            expected.pairs(arguments(child)).unwrap().map(Result::unwrap).collect();
        let rows: Vec<_> = state.pairs(arguments(child)).unwrap().map(Result::unwrap).collect();
        let nodes: Vec<_> = trie.pairs(arguments(child)).unwrap().map(Result::unwrap).collect();
        let name = child.map(ChildInfo::storage_key);
        assert_eq!(rows, wanted, "rows of {name:?} at {}", header.number);
        assert_eq!(nodes, wanted, "tries of {name:?} at {}", header.number);
        for (key, value) in &wanted {
            let read = match child {
                Some(child) => state.child_storage(child, key).unwrap(),
                None => state.storage(key).unwrap(),
            };
            assert_eq!(read.as_ref(), Some(value), "{key:?} of {name:?} at {}", header.number);
        }
    }
}

/// Drains every generation at or below `block`.
fn drain_through(store: &Store, block: u32) {
    // Bound: each pass drains one pending generation until `published.drained()` reaches `block`.
    while store.core.published.load().published.drained() < block {
        crate::store::tests::drain(store);
    }
}

#[test]
fn imports_match_the_sdk_under_each_version_and_its_change() {
    for base in [StateVersion::V0, StateVersion::V1] {
        for next in [StateVersion::V0, StateVersion::V1] {
            history(base, next);
        }
    }
}

/// The SDK's state at `genesis`, read from the store.
fn genesis_state(store: &Store, genesis: &Header) -> InMemoryBackend<BlakeTwo256> {
    let mut state = sp_state_machine::new_in_mem::<BlakeTwo256>();
    state.insert(
        vec![(
            None,
            Backend::state_at(store, genesis.hash(), TrieCacheContext::Untrusted)
                .unwrap()
                .pairs(IterArgs::default())
                .unwrap()
                .map(|pair| {
                    let (key, value) = pair.unwrap();
                    (key, Some(value))
                })
                .collect(),
        )],
        StateVersion::V1,
    );
    assert_eq!(*state.root(), genesis.state_root);
    state
}

/// A value over 32 bytes at the branch the absent `near(&[0x12])` reaches, maps, and children.
fn first_writes() -> (StorageCollection, ChildStorageCollection) {
    let mut written: StorageCollection = vec![
        (near(&[0x12, 0x34]), Some(vec![1; 40])),
        (near(&[0x12, 0x34, 0x56]), Some(vec![2; 4])),
        (near(&[0x12, 0x34, 0x78]), Some(vec![3; 4])),
        (near(&[0x15, 0x00]), Some(vec![4; 4])),
        (map(0x60, 0), Some(vec![5; 40])),
        (Vec::from(b"short"), Some(vec![6; 40])),
    ];
    written.extend((0..4).map(|index| (map(0x50, index), Some(vec![index; 40]))));
    let children = (1..).zip(CHILDREN).map(|(tag, name)| child(name, tag)).collect();
    (written, children)
}

/// The runtime declares `next`; a map loses its last key, one is made, an absent map's key is
/// removed, and one long row is written again.
fn second_writes(next: StateVersion) -> StorageCollection {
    let mut written: StorageCollection = vec![
        (Vec::from(sp_storage::well_known_keys::CODE), Some(code(next))),
        (map(0x60, 0), None),
        (map(0x80, 0), None),
        (map(0x50, 0), Some(vec![7; 40])),
    ];
    written.extend((0..2).map(|index| (map(0x70, index), Some(vec![8; 40]))));
    written
}

/// Imports the child of `second` under `next` where a short key's absent removal takes a full
/// entry's value, `:ch`'s takes `a`'s root, which loses `a`, and `aq` is killed.
fn taking(store: &Store, sdk: &mut Sdk, second: &Header, next: StateVersion) -> Header {
    let writes = (
        vec![(near(&[0x12]), None), (Vec::from(b":ch"), None), (map(0x50, 2), Some(vec![10; 40]))],
        vec![killed(b"aq")],
    );
    let third = import(store, sdk, second, writes, next, NewBlockState::Best);
    let lost = ChildInfo::new_default(b"a");
    let held = Backend::state_at(store, third.hash(), TrieCacheContext::Untrusted).unwrap();
    assert_eq!(held.storage(&near(&[0x12, 0x34])).unwrap(), None);
    assert_eq!(held.child_storage(&lost, b"key").unwrap(), None);
    third
}

/// Imports the fork's tip on `fork` under `base`, then its child, which makes the fork best.
fn fork_best(store: &Store, sdk: &mut Sdk, fork: &Header, base: StateVersion) -> (Header, Header) {
    let fork_tip = import(
        store,
        sdk,
        fork,
        (vec![(map(0x50, 3), None)], vec![child(b"ap", 11)]),
        base,
        NewBlockState::Normal,
    );
    let reorg = import(
        store,
        sdk,
        &fork_tip,
        (vec![(Vec::from(b"fork"), None)], Vec::new()),
        base,
        NewBlockState::Best,
    );
    (fork_tip, reorg)
}

/// Imports the child of `fourth` under `next` after a root computed over it and never imported,
/// which leaves the import's root and state alone.
fn after_abandoned_root(
    store: &Store,
    sdk: &mut Sdk,
    fourth: &Header,
    next: StateVersion,
) -> Header {
    let state = Backend::state_at(store, fourth.hash(), TrieCacheContext::Untrusted).unwrap();
    let _ = state.full_storage_root(
        [(map(0x50, 1).as_slice(), None), (b"short".as_slice(), Some([15_u8; 40].as_slice()))]
            .into_iter(),
        core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
        next,
    );
    drop(state);
    let fifth = import(
        store,
        sdk,
        fourth,
        (vec![(Vec::from(b"short"), Some(vec![16; 40]))], vec![killed(b"ap")]),
        next,
        NewBlockState::Best,
    );
    matches(store, sdk, &fifth);
    fifth
}

fn after_reopen(
    chain: &Signed,
    directory: &shukuzo_test_utils::directory::Scratch,
    sdk: &mut Sdk,
    fifth: &Header,
    next: StateVersion,
) {
    let reopened = tests::reopen(chain, directory);
    matches(&reopened, sdk, fifth);
    let sixth = import(
        &reopened,
        sdk,
        fifth,
        (vec![(near(&[0x12]), None), (map(0x70, 0), None)], vec![child(b"ap", 17)]),
        next,
        NewBlockState::Best,
    );
    tests::finalize(&reopened, &[fifth, &sixth], chain.justify(&sixth), Vec::new()).unwrap();
    drain_through(&reopened, sixth.number);
    matches(&reopened, sdk, &sixth);
}

/// Blocks under `base` whose second block declares `next`, the version of those after it.
fn history(base: StateVersion, next: StateVersion) {
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(Vec::from(sp_storage::well_known_keys::CODE), Some(code(base)))],
    )]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let genesis = chain.headers[0].clone();
    let mut sdk = Sdk::new();
    let _ = sdk.insert(genesis.hash(), genesis_state(&store, &genesis));
    let first = import(&store, &mut sdk, &genesis, first_writes(), base, NewBlockState::Best);
    let second = import(
        &store,
        &mut sdk,
        &first,
        (second_writes(next), Vec::new()),
        base,
        NewBlockState::Best,
    );
    let fork = import(
        &store,
        &mut sdk,
        &first,
        (vec![(map(0x50, 1), None), (Vec::from(b"fork"), Some(vec![9; 40]))], Vec::new()),
        base,
        NewBlockState::Normal,
    );
    let third = taking(&store, &mut sdk, &second, next);
    let (fork_tip, reorg) = fork_best(&store, &mut sdk, &fork, base);
    // The main chain becomes best again.
    let fourth_writes =
        (vec![(near(&[0x12, 0x34]), Some(vec![12; 40]))], vec![child(b"aq", 13), child(b"a", 14)]);
    let fourth = import(&store, &mut sdk, &third, fourth_writes.clone(), next, NewBlockState::Best);
    for header in [&first, &second, &fork, &third, &fork_tip, &reorg, &fourth] {
        matches(&store, &sdk, header);
    }

    // The removal of the fork's leaf, and a revert of the best block, imported again.
    Backend::remove_leaf_block(&*store, reorg.hash()).unwrap();
    assert_eq!(Backend::revert(&*store, 1, false).unwrap().0, 1);
    let again = import(&store, &mut sdk, &third, fourth_writes, next, NewBlockState::Best);
    assert_eq!(again.hash(), fourth.hash());
    matches(&store, &sdk, &fourth);
    matches(&store, &sdk, &fork_tip);
    let fifth = after_abandoned_root(&store, &mut sdk, &fourth, next);

    // Finality displaces the pinned fork, which keeps its state through the drain.
    Backend::pin_block(&*store, fork_tip.hash()).unwrap();
    tests::finalize(
        &store,
        &[&first, &second, &third, &fourth],
        chain.justify(&fourth),
        Vec::new(),
    )
    .unwrap();
    for header in [&fourth, &fifth, &fork_tip] {
        matches(&store, &sdk, header);
    }
    drain_through(&store, fourth.number);
    for header in [&fourth, &fifth, &fork_tip] {
        matches(&store, &sdk, header);
    }
    Backend::unpin_block(&*store, fork_tip.hash());
    drop(store);

    after_reopen(&chain, &directory, &mut sdk, &fifth, next);
}
