use core::num::{NonZeroI32, NonZeroU64};
use std::collections::BTreeMap;
use std::sync::Arc;

use hash_db::{EMPTY_PREFIX, Prefix};
use redb::{ReadableDatabase as _, ReadableTable as _, WriteTransaction};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, Key, MerkleValues, RawRow, StorageBytes};
use shukuzo_test_support::spec;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{
    Backend as _, prove_child_read_on_trie_backend, prove_read_on_trie_backend,
};
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::{LayoutV1, MemoryDB, TrieDBBuilder};
use trie_db::node::{Node, NodeHandle, decode_hash};
use trie_db::{NibbleSlice, NibbleVec, NodeCodec as _, TrieDBNodeIterator};

use crate::nodes::branches::{BRANCHES, Delta, apply, held};
use crate::state::STATE;
use crate::store::tests::{Signed, drain, finalize, import, open};
use crate::unfinalized::Materialized;
use crate::{Store, StoreError, Unfinalized};

/// A node position: the SDK prefix of its path from the main trie's root.
pub(crate) type Position = (Vec<u8>, Option<u8>);

/// The branch rows of `entry`'s trie whose top node is `top`, of hash `hash`: the top and every
/// branch node below it whose bytes `held` returns, each at its position with its hash. The walk
/// descends only into nodes `held` returns, so over a closing's new nodes it lists exactly the
/// rows that closing writes, including a node the trie rewrote unchanged after removing it. The
/// walk reads the nodes in place and copies only the rows it returns.
pub(crate) fn walk<'n>(
    entry: Prefix<'_>,
    hash: H256,
    top: &'n [u8],
    held: impl Fn(&H256) -> Option<&'n [u8]>,
) -> Result<Vec<(Position, H256, Vec<u8>)>, StoreError> {
    let (mut rows, mut stack) = (Vec::new(), Vec::new());
    // reason: each node is decoded once, where its parent finds it, and walked from that decode.
    let Node::NibbledBranch(partial, children, _) = decode(top)? else {
        return Ok(rows);
    };
    let mut position = NibbleVec::new();
    position.append_partial(NibbleSlice::new(entry.0).right());
    if let Some(nibble) = entry.1 {
        position.push(nibble >> 4);
    }
    stack.push((position, (hash, top), (partial, children)));
    while let Some((path, (hash, encoded), (partial, children))) = stack.pop() {
        let mut below = path.clone();
        below.append_partial(partial.right());
        for (index, child) in (0u8..).zip(children) {
            // reason: an inline node is shorter than a hash, so it references no hashed node.
            let Some(NodeHandle::Hash(child)) = child else {
                continue;
            };
            let child = decode_hash::<BlakeTwo256>(child)
                .ok_or(shukuzo_core::merkle::MerkleError::InvalidChildReference)?;
            if let Some(node) = held(&child)
                && let Node::NibbledBranch(child_partial, child_children, _) = decode(node)?
            {
                let mut position = below.clone();
                position.push(index);
                stack.push((position, (child, node), (child_partial, child_children)));
            }
        }
        let (bytes, nibble) = path.as_prefix();
        rows.push(((bytes.to_vec(), nibble), hash, encoded.to_vec()));
    }
    Ok(rows)
}

fn decode(encoded: &[u8]) -> Result<Node<'_>, StoreError> {
    Ok(sp_trie::NodeCodec::<BlakeTwo256>::decode(encoded)
        .map_err(shukuzo_core::merkle::MerkleError::from)?)
}

/// Writes the rows of every prefix entry into the empty table, walking its trie in `nodes`,
/// which hold every node of the main trie whose merkle values are `merkle`.
pub(crate) fn bootstrap(
    transaction: &WriteTransaction,
    merkle: &MerkleValues,
    nodes: &MemoryDB<BlakeTwo256>,
) -> Result<(), StoreError> {
    let mut table = transaction.open_table(BRANCHES)?;
    for (index, element) in merkle.elements().iter().enumerate() {
        if matches!(Entry::of(element.key()), Key::Short(_)) {
            continue;
        }
        let top = element.value().bytes;
        let depth = merkle.depth(index);
        if depth != 0 && top.len() < H256::len_bytes() {
            continue;
        }
        let mut position = NibbleVec::new();
        position.append_partial(NibbleSlice::new(element.key()).right());
        while position.len() > depth {
            let _ = position.pop();
        }
        for ((bytes, nibble), hash, node) in
            walk(position.as_prefix(), BlakeTwo256::hash(top), top, |hash| held(nodes, hash))?
        {
            if (bytes.as_slice(), nibble) == position.as_prefix() {
                continue;
            }
            let key = sp_trie::prefixed_key::<BlakeTwo256>(&hash, (&bytes, nibble));
            apply(&mut table, &key, &Delta::Positive { count: NonZeroU64::MIN, node: &node })?;
        }
    }
    frontier(&mut table, merkle)?;
    Ok(())
}
fn frontier(
    table: &mut redb::Table<'_, &'static [u8], (i32, &'static [u8])>,
    merkle: &MerkleValues,
) -> Result<(), StoreError> {
    let mut nodes = sp_trie::PrefixedMemoryDB::<BlakeTwo256>::default();
    let _ = merkle.materialize(&mut nodes);
    for (key, (node, count)) in nodes.drain() {
        if let Some(count) = NonZeroI32::new(count)
            && count.get() > 0
            && matches!(
                sp_trie::NodeCodec::<BlakeTwo256>::decode_plan(&node),
                Ok(trie_db::node::NodePlan::NibbledBranch { .. })
            )
        {
            let count = NonZeroU64::from(count.unsigned_abs());
            apply(table, &key, &Delta::Positive { count, node: &node })?;
        }
    }
    Ok(())
}

/// The same record family holds a child trie's branch records, in the SDK's keyspace.
pub(crate) fn child(
    transaction: &WriteTransaction,
    namespace: &[u8],
    root: H256,
    nodes: &MemoryDB<BlakeTwo256>,
) -> Result<(), StoreError> {
    // reason: the SDK rebuild that supplied root stores its encoding, including the empty root.
    let top = nodes.raw(&root, EMPTY_PREFIX).expect("SDK rebuilt child root").0.as_slice();
    let rows = walk((namespace, None), root, top, |hash| held(nodes, hash))?;
    let mut table = transaction.open_table(BRANCHES)?;
    for ((bytes, nibble), hash, node) in rows {
        let key = sp_trie::prefixed_key::<BlakeTwo256>(&hash, (&bytes, nibble));
        apply(&mut table, &key, &Delta::Positive { count: NonZeroU64::MIN, node: &node })?;
    }
    Ok(())
}

/// The rows of `entry`'s trie rebuilt alone from `rows`, its keys' suffixes after the entry with
/// their stored values in key order, as closing rebuilds an entry without rows: the trie is
/// built by the SDK's `trie_visit`.
pub(crate) fn entry(
    entry: &[u8; 32],
    rows: &[RawRow],
) -> Result<Vec<(Position, H256, Vec<u8>)>, StoreError> {
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let root = shukuzo_core::merkle::rebuild(&mut nodes, rows)?;
    // reason: rebuild stores the root it returns.
    let top = held(&nodes, &root).expect("rebuilt root");
    walk((entry, None), root, top, |hash| held(&nodes, hash))
}

#[test]
fn rebuild_refuses_malformed_child_namespaces() {
    let prefix = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
    let mut wrong_prefix = prefix.to_vec();
    wrong_prefix[0] ^= 1;
    wrong_prefix.extend_from_slice(b"child");
    let mut rejected = Vec::new();
    for namespace in [b"short".as_slice(), wrong_prefix.as_slice()] {
        let directory = shukuzo_test_utils::directory::scratch();
        let database = redb::Database::create(directory.path().join("state.redb")).unwrap();
        let source = database.begin_write().unwrap();
        let _ = source.open_table(STATE).unwrap();
        let _ = source.open_table(BRANCHES).unwrap();
        let _ = source
            .open_table(crate::state::CHILDREN)
            .unwrap()
            .insert(
                (namespace, b"key".as_slice()),
                crate::state::flat::Row::at(Some(StorageBytes::inline(b"value".as_slice())), 0),
            )
            .unwrap();
        source.commit().unwrap();
        let read = database.begin_read().unwrap();
        let write = database.begin_write().unwrap();
        let mut table = write.open_table(BRANCHES).unwrap();
        let outcome =
            std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| rebuild(&mut table, &read)));
        rejected.push(matches!(
            outcome,
            Ok(Err(error)) if error.kind() == crate::ErrorKind::Backend
        ));
    }
    assert_eq!(rejected, [true, true], "corrupt child namespaces are storage errors");
}

/// The visitor that bootstrap and the branch rebuild stream their rows through holds the rows
/// and nodes of one path only: its heap peak over 4096 keys stays within twice its peak over 64
/// keys, for keys under one entry and keys of many entries.
#[test]
fn streamed_rows_hold_one_path() {
    use std::io::Write as _;

    let peak = |key_count: u32, entries: bool| {
        let rows = (0..key_count).map(move |index| {
            let mut key = vec![0x70u8; 36];
            key[32..].copy_from_slice(&index.to_be_bytes());
            if entries {
                key[..4].copy_from_slice(&index.to_be_bytes());
            }
            Ok(crate::nodes::stored::StoredRow { key, value: StorageBytes::hashed(vec![7; 64]) })
        });
        crate::tests::allocated(|| {
            crate::nodes::read::rebuild(&H256::zero(), 0, rows, None).unwrap()
        })
        .1
    };
    for entries in [false, true] {
        let (few, many) = (peak(64, entries), peak(4096, entries));
        writeln!(
            std::io::stderr().lock(),
            "streamed entries={entries} peak 64 keys={few} 4096 keys={many}"
        )
        .unwrap();
        assert!(
            many <= 2 * few,
            "streaming holds more than one path: {few} for 64 keys, {many} for 4096"
        );
    }
}

#[test]
fn rebuild_matches_sdk_rows_counts_roots_and_proofs() {
    use parity_scale_codec::Encode as _;

    for layout in 0..3 {
        for size in 0..3 {
            let mut main = BTreeMap::new();
            if size >= 1 {
                let _ = main.insert(vec![0x10; 32], vec![1; 64]);
            }
            if size == 2 {
                main.extend([
                    (Vec::new(), vec![2; 80]),
                    (vec![0x10], vec![3; 96]),
                    ([vec![0x10; 32], vec![0]].concat(), vec![4; 8]),
                    ([vec![0x10; 32], vec![1]].concat(), vec![5; 80]),
                    ([vec![0x11; 31], vec![0x12]].concat(), vec![6; 32]),
                    (b"a0x0".to_vec(), vec![7; 64]),
                    (b"a0x1".to_vec(), vec![8; 64]),
                    (b"a0y0".to_vec(), vec![9; 64]),
                    (b"a0y1".to_vec(), vec![10; 64]),
                ]);
            }
            let children = if size == 2 {
                vec![
                    ChildInfo::new_default(b"a"),
                    ChildInfo::new_default(b"a0"),
                    ChildInfo::new_default(b"ab"),
                ]
            } else {
                Vec::new()
            };
            let mut changes = vec![(
                None,
                main.iter()
                    .map(|(key, value)| (key.clone(), Some(value.clone())))
                    .collect::<Vec<_>>(),
            )];
            for child in &children {
                let rows = if child.storage_key() == b"ab" {
                    Vec::new()
                } else {
                    main.range(b"a0".to_vec()..b"a1".to_vec())
                        .map(|(key, value)| {
                            (key[child.storage_key().len()..].to_vec(), Some(value.clone()))
                        })
                        .collect()
                };
                changes.push((Some(child.clone()), rows));
            }
            let version = if layout == 1 { StateVersion::V1 } else { StateVersion::V0 };
            let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
            sdk.insert(changes.clone(), version);
            if layout == 2 {
                for (_, rows) in &mut changes {
                    rows.retain(|(key, _)| key.last().is_some_and(|byte| byte % 2 == 0));
                    for (_, value) in rows {
                        if let Some(value) = value {
                            value[0] ^= 0x80;
                        }
                    }
                }
                sdk.insert(changes, StateVersion::V1);
            }
            if size == 2 {
                sdk.insert(
                    vec![(
                        None,
                        vec![(
                            children[2].prefixed_storage_key().to_vec(),
                            Some(shukuzo_core::merkle::EMPTY_TRIE_ROOT.as_bytes().to_vec()),
                        )],
                    )],
                    version,
                );
            }
            let mut expected = BTreeMap::<Vec<u8>, (i32, Vec<u8>)>::new();
            let mut append = |rows: Branches| {
                for ((bytes, nibble), (hash, node)) in rows {
                    let key = sp_trie::prefixed_key::<BlakeTwo256>(&hash, (&bytes, nibble));
                    let held = expected.entry(key).or_insert((0, node.clone()));
                    assert_eq!(held.1, node);
                    held.0 += 1;
                }
            };
            append(branches(sdk.backend_storage(), sdk.root(), &[]));
            for child in &children {
                let root = sdk.storage(child.prefixed_storage_key().as_slice()).unwrap().unwrap();
                let root = H256::from_slice(&root);
                let spaced = sp_trie::KeySpacedDB::new(sdk.backend_storage(), child.keyspace());
                append(branches(&spaced, &root, child.keyspace()));
            }
            if size == 2 {
                assert!(expected.values().any(|(count, _)| *count > 1));
            }
            let header = Header {
                number: 1,
                parent_hash: H256::zero(),
                state_root: *sdk.root(),
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            };
            let directory = shukuzo_test_utils::directory::scratch();
            let store = open(directory.path(), &[spec::fork(0, (header.hash(), 1))]);
            let finalized = store
                .chain()
                .authority_set()
                .advance(core::slice::from_ref(&header), None)
                .unwrap()
                .unwrap();
            let input = shukuzo_test_support::rows!(crate, &sdk, &children, StateVersion::V0)
                .into_iter()
                .map(|row: Result<crate::Row, StoreError>| {
                    let crate::Row { child, key, value: StorageBytes { hashed: _, bytes: value } } =
                        row?;
                    let hashed = value.len() >= 33
                        && (layout == 1
                            || layout == 2 && key.last().is_some_and(|byte| byte % 2 == 0));
                    Ok(crate::Row { child, key, value: StorageBytes { hashed, bytes: value } })
                });
            {
                let _import = store.import_lock().write();
                let _ = store.bootstrap(input, &finalized, None).unwrap();
            }
            let stored = || {
                store
                    .core()
                    .state
                    .begin_read()
                    .unwrap()
                    .open_table(BRANCHES)
                    .unwrap()
                    .iter()
                    .unwrap()
                    .map(|row| {
                        let (key, value) = row.unwrap();
                        let (count, node) = value.value();
                        (key.value().to_vec(), (count, node.to_vec()))
                    })
                    .collect::<BTreeMap<_, _>>()
            };
            assert_eq!(stored(), expected, "adoption layout={layout} size={size}");
            crate::store::tests::stated(&store, |write| {
                let _ = write
                    .open_table(STATE)
                    .unwrap()
                    .insert(&[1][..], crate::state::flat::Row::at(None, 1))
                    .unwrap();
                if size == 2 {
                    let mut table = write.open_table(crate::state::CHILDREN).unwrap();
                    for child in &children {
                        let _ = table
                            .insert(
                                (child.prefixed_storage_key().as_slice(), b"removed".as_slice()),
                                crate::state::flat::Row::at(None, 1),
                            )
                            .unwrap();
                    }
                }
            });
            crate::store::tests::stated(&store, |write| {
                let read = store.core().state.begin_read().unwrap();
                let mut table = write.open_table(BRANCHES).unwrap();
                table.retain(|_, _| false).unwrap();
                rebuild(&mut table, &read).unwrap();
            });
            assert_eq!(stored(), expected, "rebuild layout={layout} size={size}");
            let state = store.state().unwrap().uncached();
            assert_eq!(state.merkle().unwrap().root(), *sdk.root());
            let keys =
                main.keys().cloned().chain([vec![1], b"missing".to_vec()]).collect::<Vec<_>>();
            for key in &keys {
                assert_eq!(state.storage(key).unwrap(), sdk.storage(key).unwrap());
            }
            assert_eq!(
                prove_read_on_trie_backend(state.as_trie_backend(), &keys).unwrap().encode(),
                prove_read_on_trie_backend(&sdk, &keys).unwrap().encode(),
                "main layout={layout} size={size}",
            );
            for child in &children {
                let root_key = child.prefixed_storage_key();
                assert_eq!(
                    state.storage(root_key.as_slice()).unwrap(),
                    sdk.storage(root_key.as_slice()).unwrap()
                );
                let keys = [b"0x0".to_vec(), b"x0".to_vec(), b"removed".to_vec()];
                for key in &keys {
                    assert_eq!(
                        state.child_storage(child, key).unwrap(),
                        sdk.child_storage(child, key).unwrap()
                    );
                }
                assert_eq!(
                    prove_child_read_on_trie_backend(state.as_trie_backend(), child, &keys)
                        .unwrap()
                        .encode(),
                    prove_child_read_on_trie_backend(&sdk, child, &keys).unwrap().encode(),
                    "child {child:?} layout={layout}",
                );
            }
        }
    }
}

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

/// Hashed nodes by position, with hash.
type Branches = BTreeMap<Position, (H256, Vec<u8>)>;

/// Each hashed node of the trie at `root` that is a branch, or with `leaves` a leaf, at its
/// position after `entry`, listed by the SDK node iterator.
fn hashed(
    nodes: &dyn hash_db::HashDBRef<BlakeTwo256, Vec<u8>>,
    root: &H256,
    entry: &[u8],
    leaves: bool,
) -> Branches {
    let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(nodes, root).build();
    TrieDBNodeIterator::new(&trie)
        .unwrap()
        .map(Result::unwrap)
        .filter_map(|(path, hash, node)| {
            let kind = match node.node() {
                Node::Leaf(..) => true,
                Node::NibbledBranch(..) => false,
                Node::Empty | Node::Extension(..) | Node::Branch(..) => return None,
            };
            let (bytes, nibble) = path.as_prefix();
            (kind == leaves).then(|| {
                hash.map(|hash| (([entry, bytes].concat(), nibble), (hash, node.data().to_vec())))
            })?
        })
        .collect()
}

fn branches(
    nodes: &dyn hash_db::HashDBRef<BlakeTwo256, Vec<u8>>,
    root: &H256,
    entry: &[u8],
) -> Branches {
    hashed(nodes, root, entry, false)
}

/// The branch nodes of every prefix entry, over the entry's trie rebuilt from the flat state.
fn shapes(store: &Store) -> Branches {
    let read = store.core().state.begin_read().unwrap();
    let mut entries = BTreeMap::<[u8; 32], Vec<RawRow>>::new();
    for row in read.open_table(STATE).unwrap().iter().unwrap() {
        let (key, value) = row.unwrap();
        let key = key.value();
        if let (Key::Prefix(id), Some(StorageBytes { hashed, bytes: value })) =
            (Entry::of(key), value.value().value)
        {
            entries.entry(id).or_default().push(RawRow {
                key: key[32..].to_vec(),
                value: StorageBytes { hashed, bytes: value.to_vec() },
            });
        }
    }
    let mut shapes = Branches::new();
    for (id, rows) in entries {
        let mut nodes = MemoryDB::<BlakeTwo256>::default();
        let root = shukuzo_core::merkle::rebuild(&mut nodes, &rows).unwrap();
        shapes.extend(branches(&nodes, &root, &id));
    }
    shapes
}

/// Full-trie positions from the SDK iterator, independent of entry partitioning.
fn expected(store: &Store) -> Rows {
    let read = store.core().state.begin_read().unwrap();
    let rows = read
        .open_table(STATE)
        .unwrap()
        .iter()
        .unwrap()
        .filter_map(|row| {
            let (key, value) = row.unwrap();
            let StorageBytes { hashed, bytes: value } = value.value().value?;
            Some(RawRow {
                key: key.value().to_vec(),
                value: StorageBytes { hashed, bytes: value.to_vec() },
            })
        })
        .collect::<Vec<_>>();
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let root = shukuzo_core::merkle::rebuild(&mut nodes, &rows).unwrap();
    branches(&nodes, &root, &[])
        .into_iter()
        .map(|((bytes, nibble), (hash, node))| {
            (sp_trie::prefixed_key::<BlakeTwo256>(&hash, (&bytes, nibble)), node)
        })
        .collect()
}

fn table(store: &Store) -> Rows {
    let read = store.core().state.begin_read().unwrap();
    read.open_table(BRANCHES)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.value().to_vec(), value.value().1.to_vec())
        })
        .collect()
}

/// The branch rows at the drained block: the applied rows with the node files of the
/// generations drained after them applied, as their ranges' closes apply them, in a
/// transaction it aborts.
fn drained(store: &Store) -> Rows {
    let write = store.core().state.begin_write().unwrap();
    let rows = {
        let mut table = write.open_table(BRANCHES).unwrap();
        for range in store.core().published.load().published.nodes.values() {
            crate::nodes::file::apply(range, &mut table).unwrap();
        }
        table
            .iter()
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.value().to_vec(), value.value().1.to_vec())
            })
            .collect()
    };
    write.abort().unwrap();
    rows
}

type Mutations = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

fn key(entry: u8, index: u32) -> Vec<u8> {
    [&[entry; 32][..], &sp_crypto_hashing::blake2_128(&index.to_le_bytes()), &index.to_le_bytes()]
        .concat()
}

/// A value at or above the 33-byte threshold for every third index, so both encodings occur.
fn value(index: u32, version: u8) -> Vec<u8> {
    if (index + u32::from(version)).is_multiple_of(3) {
        vec![version; 40]
    } else {
        [&index.to_le_bytes()[..], &[version]].concat()
    }
}

/// Entry `0xa0` has a key at its prefix and a branch with a value, and is rewritten with
/// unchanged values; the first block creates `0xb0` and empties `0xc0`, and `0xd0` stays
/// small.
fn blocks() -> Vec<Mutations> {
    let entry = |entry: u8, indices: core::ops::Range<u32>, version: Option<u8>| {
        indices
            .map(move |index| (key(entry, index), version.map(|version| value(index, version))))
            .collect::<Vec<_>>()
    };
    let under_entry = |suffix: &[u8]| [&[0xA0; 32][..], suffix].concat();
    let mut genesis: Mutations =
        [entry(0xA0, 0..5000, Some(0)), entry(0xC0, 0..10, Some(0)), entry(0xD0, 0..10, Some(0))]
            .concat()
            .into_iter()
            .collect();
    let _ = genesis.insert(under_entry(&[]), Some(b"prefix".to_vec()));
    let _ = genesis.insert(under_entry(&[1]), Some(vec![1; 40]));
    let _ = genesis.insert(under_entry(&[1, 2]), Some(b"below".to_vec()));
    let mut first: Mutations = [
        entry(0xA0, 0..100, Some(1)),
        entry(0xA0, 100..150, None),
        entry(0xA0, 5000..5050, Some(1)),
        entry(0xB0, 4090..4100, Some(1)),
        entry(0xC0, 0..10, None),
    ]
    .concat()
    .into_iter()
    .collect();
    let _ = first.insert(under_entry(&[1]), None);
    let mut second: Mutations = [
        entry(0xA0, 150..250, Some(2)),
        entry(0xA0, 5050..5100, Some(2)),
        entry(0xA0, 600..900, Some(0)),
        entry(0xD0, 0..5, Some(2)),
    ]
    .concat()
    .into_iter()
    .collect();
    let _ = second.insert(under_entry(&[1]), Some(vec![2; 40]));
    let third = [entry(0xA0, 300..350, Some(3)), entry(0xA0, 5000..5010, None)]
        .concat()
        .into_iter()
        .collect();
    let mut fourth: Mutations = entry(0xA0, 400..450, Some(4)).into_iter().collect();
    let _ = fourth.insert(under_entry(&[]), None);
    let fifth = [entry(0xA0, 500..550, Some(5)), entry(0xA0, 5010..5020, None)]
        .concat()
        .into_iter()
        .collect();
    vec![genesis, first, second, third, fourth, fifth]
}

#[test]
fn branch_walk_lists_each_branch_with_its_hash() {
    let rows = (0u32..256)
        .map(|index| RawRow {
            key: index.to_be_bytes().to_vec(),
            value: StorageBytes::inline(vec![7; 128]),
        })
        .collect::<Vec<_>>();
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let root = shukuzo_core::merkle::rebuild(&mut nodes, &rows).unwrap();
    let top = &nodes.raw(&root, EMPTY_PREFIX).unwrap().0;
    let written = walk((&[7; 32], None), root, top, |hash| held(&nodes, hash)).unwrap();
    let expected = branches(&nodes, &root, &[7; 32])
        .into_iter()
        .map(|((bytes, nibble), (hash, node))| {
            (sp_trie::prefixed_key::<BlakeTwo256>(&hash, (&bytes, nibble)), node)
        })
        .collect::<Rows>();
    assert_eq!(
        written
            .iter()
            .map(|((bytes, nibble), hash, node)| (
                sp_trie::prefixed_key::<BlakeTwo256>(hash, (bytes, *nibble)),
                node.clone()
            ))
            .collect::<Rows>(),
        expected
    );
    assert!(
        written.iter().all(|(_, hash, node)| *hash == BlakeTwo256::hash(node)),
        "each row carries its node's hash"
    );
}

#[test]
fn entry_rows_keep_creation_and_emptying_boundaries() {
    use sc_client_api::backend::NewBlockState;

    let entry = [0x42; 32];
    let key = |index: u32| [&entry[..], &index.to_be_bytes()].concat();
    for count in [1u32, 2, 3, 17] {
        let keys = (0..count).map(|index| (key(index), Some(vec![7]))).collect::<Vec<_>>();
        let chain = Signed::bootstrapped(vec![(None, vec![(b"other".to_vec(), Some(vec![1]))])]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![(
                None,
                chain.storage().top.into_iter().map(|(key, value)| (key, Some(value))).collect(),
            )],
            StateVersion::V1,
        );
        let initial = drained(&store);
        let mut parent = chain.headers[0].clone();
        let emptied = keys
            .iter()
            .map(|(key, _)| (key.clone(), None))
            .chain([(key(u32::MAX), None)])
            .collect();
        let mut created = Rows::new();
        for (phase, changes) in
            [("created", keys.clone()), ("unchanged", keys), ("emptied", emptied)]
        {
            sdk.insert(vec![(None, changes.clone())], StateVersion::V1);
            let header = Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                state_root: *sdk.root(),
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                digest: Default::default(),
            };
            import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
            // Drain excludes the current head, whose unchanged write keeps this phase's root.
            let (head, changes) = chain.child(&store, &header, (b"other", vec![1]), &[]);
            import(&store, &head, changes, Vec::new(), NewBlockState::Best).unwrap();
            finalize(&store, &[&header, &head], chain.justify(&head), Vec::new()).unwrap();
            drain(&store);
            assert_eq!(store.core().published.load().published.drained(), head.number);
            let expected = branches(sdk.backend_storage(), sdk.root(), &[])
                .into_iter()
                .map(|((bytes, nibble), (hash, node))| {
                    (sp_trie::prefixed_key::<BlakeTwo256>(&hash, (&bytes, nibble)), node)
                })
                .collect::<Rows>();
            let actual = drained(&store);
            assert_eq!(actual, expected, "{count} keys {phase}: SDK branch records");
            match phase {
                "created" => {
                    assert_eq!(
                        actual.len() - initial.len(),
                        usize::from(count > 1) + usize::from(count > 16),
                        "entry branch boundaries at {count} keys"
                    );
                    created = actual;
                }
                "unchanged" => assert_eq!(actual, created, "{count} keys rewritten unchanged"),
                "emptied" => {
                    assert_eq!(actual, initial, "{count} keys emptied plus absent deletion")
                }
                _ => unreachable!(),
            }
            parent = head;
        }
    }
}

/// A row the branch family wrote cannot be replaced by a successful flat-state rebuild.
#[test]
fn missing_covered_root_is_invalid_state_root() {
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(key(0xA0, 0), Some(vec![1; 40])), (key(0xB0, 0), Some(vec![2; 40]))],
    )]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let root = chain.headers[0].state_root;
    let position = EMPTY_PREFIX;
    let prefixed = sp_trie::prefixed_key::<BlakeTwo256>(&root, position);
    crate::store::tests::stated(&store, |write| {
        assert!(write.open_table(BRANCHES).unwrap().remove(prefixed.as_slice()).unwrap().is_some());
    });
    crate::nodes::tests::clear(store.nodes());
    let state = store.state().unwrap();
    assert_eq!(state.flat().node(None, &root, &position).unwrap(), None);
    assert_eq!(
        state.as_trie_backend().storage(&key(0xA0, 0)),
        Err(format!(
            "Trie lookup error: {}",
            sp_trie::TrieError::<LayoutV1<BlakeTwo256>>::InvalidStateRoot(root)
        ))
    );
}

#[test]
fn branch_node_table_rebuilds_identically() {
    let mut blocks = blocks();
    let _ = blocks[0].insert(
        sp_storage::well_known_keys::CODE.to_vec(),
        Some(crate::store::tests::runtime_code()),
    );
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let mut headers = Vec::<Header>::new();
    let mut tries = Vec::new();
    for (index, changes) in blocks.iter().enumerate() {
        sdk.insert(vec![(None, changes.clone().into_iter().collect())], StateVersion::V1);
        tries.push(sdk.backend_storage().clone());
        headers.push(Header {
            number: 4093 + index as u32,
            #[expect(
                clippy::disallowed_methods,
                reason = "a test chain's first header has the zero parent, as the SDK's genesis block builder sets genesis's"
            )]
            parent_hash: headers.last().map_or(H256::zero(), Header::hash),
            state_root: *sdk.root(),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
            digest: Default::default(),
        });
    }
    let forks = headers
        .iter()
        .enumerate()
        .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
        .collect::<Vec<_>>();
    let finalized = |store: &Store, index: usize| {
        let mut authority = store.chain().authority_set();
        headers[..=index]
            .iter()
            .map(|header| authority.advance(core::slice::from_ref(header), None).unwrap().unwrap())
            .last()
            .unwrap()
    };
    let bootstrap = |store: &Store| {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                blocks[0].iter().map(|(key, value)| {
                    // reason: the bootstrap block writes every key it holds.
                    let value = value.clone().expect("bootstrap value");
                    Ok(crate::Row {
                        child: None,
                        key: key.clone(),
                        value: StorageBytes { hashed: value.len() >= 33, bytes: value },
                    })
                }),
                &finalized(store, 0),
                None,
            )
            .unwrap();
    };
    let unfinalized = |index: usize| {
        Unfinalized::new(
            headers[index].clone(),
            blocks[index].clone().into_iter().collect(),
            Vec::new(),
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        )
    };
    let commit = |store: &Arc<Store>, index: usize| {
        {
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    crate::Candidate {
                        changes: unfinalized(index),
                        body: shukuzo_test_support::history::empty_body(),
                        version: StateVersion::V1,
                    },
                    &finalized(store, index),
                )
                .unwrap();
        }
        let _closing = store.import_lock().upgradable_read();
        while store.close().unwrap().is_some() {}
    };

    // reason: a reopened store's node cache is empty, so each hashed leaf rebuilds from the
    // flat rows below its position, with the overlay's and unfinalized writes.
    let reads = |state: &crate::BlockTrie<crate::FlatStorage>, index: usize| {
        assert_eq!(state.merkle().unwrap().root(), headers[index].state_root);
        for ((bytes, nibble), (hash, node)) in
            hashed(&tries[index], &headers[index].state_root, &[], true)
        {
            assert_eq!(state.flat().node(None, &hash, &(&bytes, nibble)).unwrap(), Some(node));
        }
    };

    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    bootstrap(&store);
    assert_eq!(table(&store), expected(&store));
    let bootstrapped = shapes(&store);
    let closing = store.import_lock().upgradable_read();
    while store.close().unwrap().is_some() {}
    drop(closing);
    commit(&store, 1);
    commit(&store, 2);
    let closed = table(&store);
    assert_eq!(closed, expected(&store));
    // Closing deletes the row of a position that stops being a branch and writes one at a
    // position that becomes one.
    let shaped = shapes(&store);
    let left =
        |from: &Branches, to: &Branches| from.keys().any(|position| !to.contains_key(position));
    assert!(left(&bootstrapped, &shaped) && left(&shaped, &bootstrapped));
    assert_eq!(
        shaped.keys().map(|(bytes, _)| bytes[0]).collect::<std::collections::BTreeSet<_>>(),
        [0xA0, 0xB0, 0xD0].into()
    );
    // Each reopened store starts with an empty node cache: block 4096 reads the table as
    // closing left it, blocks 4097 and 4098 read it under the overlay of block 4096 and,
    // for 4098, the unfinalized writes of 4097, whose roots their materialization checks.
    drop(store);
    let store = open(directory.path(), &forks);
    reads(&store.state().unwrap(), 2);
    commit(&store, 3);
    drop(store);
    let store = open(directory.path(), &forks);
    reads(&store.state().unwrap(), 3);
    let fourth = Materialized::new(&store.state().unwrap(), unfinalized(4)).unwrap();
    let fifth =
        Materialized::new(&store.state().unwrap().above(&[&fourth]).unwrap(), unfinalized(5))
            .unwrap();
    let state = store.state().unwrap().above(&[&fourth, &fifth]).unwrap();
    assert_eq!(state.merkle().unwrap().root(), headers[5].state_root);
    drop(state);
    drop(store);
    let store = open(directory.path(), &forks);
    commit(&store, 4);
    assert_eq!(table(&store), closed);

    // An undrained commit leaves both tables at the previous flushed generation. The committed
    // changes reload after reopening and the drain installs both.
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    bootstrap(&store);
    let closing = store.import_lock().upgradable_read();
    while store.close().unwrap().is_some() {}
    drop(closing);
    commit(&store, 1);
    let kept = store.state().unwrap();
    let boundary = table(&store);
    {
        let _import = store.import_lock().write();
        let _ = store
            .commit(
                crate::Candidate {
                    changes: unfinalized(2),
                    body: shukuzo_test_support::history::empty_body(),
                    version: StateVersion::V1,
                },
                &finalized(&store, 2),
            )
            .unwrap();
    }
    assert_eq!(table(&store), boundary);
    reads(&kept, 1);
    reads(&store.state().unwrap(), 2);
    drop(kept);
    drop(store);
    let store = open(directory.path(), &forks);
    assert_eq!(table(&store), boundary);
    let kept = store.state().unwrap();
    let closing = store.import_lock().upgradable_read();
    while store.close().unwrap().is_some() {}
    drop(closing);
    assert_eq!(table(&store), closed);
    assert_eq!(table(&store), expected(&store));
    reads(&kept, 2);

    // A missing branch is the SDK's missing-node error. Leaves remain derived from flat
    // rows, and rebuilding the family from the flat rows restores the same branches before
    // later drains.
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    bootstrap(&store);
    let probe = key(0xA0, 0);
    let (missing_key, missing) = branches(&tries[0], &headers[0].state_root, &[])
        .into_iter()
        .find_map(|((bytes, nibble), (hash, _))| {
            let under = probe.starts_with(&bytes)
                && match nibble {
                    Some(nibble) => {
                        probe.get(bytes.len()).is_some_and(|byte| byte & 0xF0 == nibble)
                    }
                    None => true,
                };
            if bytes.len() >= 32 && under {
                Some((sp_trie::prefixed_key::<BlakeTwo256>(&hash, (&bytes, nibble)), hash))
            } else {
                None
            }
        })
        .expect("a covered branch on the SDK read path");
    let write = store.core().state.begin_write().unwrap();
    assert!(write.open_table(BRANCHES).unwrap().remove(missing_key.as_slice()).unwrap().is_some());
    write.commit().unwrap();
    drop(store);
    let store = open(directory.path(), &forks);
    assert!(!table(&store).contains_key(&missing_key));
    let state = store.state().unwrap();
    assert_eq!(
        state.as_trie_backend().storage(&probe),
        Err(format!(
            "Trie lookup error: {}",
            sp_trie::TrieError::<LayoutV1<BlakeTwo256>>::IncompleteDatabase(missing)
        )),
        "missing covered rows are the SDK's IncompleteDatabase outcome"
    );
    for ((bytes, nibble), (hash, node)) in hashed(&tries[0], &headers[0].state_root, &[], true) {
        assert_eq!(
            state.flat().node(None, &hash, &(&bytes, nibble)).unwrap(),
            Some(node),
            "a leaf miss still reconstructs"
        );
    }

    crate::store::tests::stated(&store, |write| {
        let read = store.core().state.begin_read().unwrap();
        let mut table = write.open_table(BRANCHES).unwrap();
        table.retain(|_, _| false).unwrap();
        rebuild(&mut table, &read).unwrap();
    });
    assert_eq!(table(&store), expected(&store));
    let closing = store.import_lock().upgradable_read();
    while store.close().unwrap().is_some() {}
    drop(closing);
    commit(&store, 1);
    commit(&store, 2);
    assert_eq!(table(&store), closed);

    // The table a store keeps is the one it reopens with.
    drop(state);
    drop(store);
    let store = open(directory.path(), &forks);
    assert_eq!(table(&store), closed);
}

/// Rebuilds positioned branches from present flat rows through the SDK's streaming visitor, the
/// reference the tests hold maintained branches to.
fn rebuild(
    table: &mut redb::Table<'_, &'static [u8], (i32, &'static [u8])>,
    read: &redb::ReadTransaction,
) -> Result<(), StoreError> {
    let state = read.open_table(STATE)?;
    let main_rows = state.iter()?.filter_map(|row| match row {
        Ok((key, value)) => {
            value.value().value.map(|value| Ok(crate::nodes::bootstrap::row(key.value(), &value)))
        }
        Err(error) => Some(Err(StoreError::from(error))),
    });
    let _ = crate::nodes::bootstrap::build(table, &[], main_rows, None)?;
    let children = read.open_table(crate::state::CHILDREN)?;
    let mut children = children.iter()?.peekable();
    while let Some(first) = children.next() {
        let (first_key, first_value) = first?;
        let namespace = Vec::from(first_key.value().0);
        let Some(child) =
            namespace.strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
        else {
            return Err(StoreError::MalformedRecord);
        };
        let child_rows = core::iter::once(Ok((first_key, first_value)))
            .chain(core::iter::from_fn(|| {
                children.next_if(|row| match row {
                    Ok((key, _)) => key.value().0 == namespace.as_slice(),
                    Err(_) => true,
                })
            }))
            .filter_map(|row| match row {
                Ok((key, value)) => value
                    .value()
                    .value
                    .map(|value| Ok(crate::nodes::bootstrap::row(key.value().1, &value))),
                Err(error) => Some(Err(StoreError::from(error))),
            });
        let _ = crate::nodes::bootstrap::build(table, child, child_rows, None)?;
    }
    Ok(())
}
