//! The Merkle root of one block's state update: the successor of the parent state's merkle
//! values under the block's changed entries, and its root. The parent is the committed Finney
//! slice's first state; the block is the slice's next, beside the SDK trie over the same writes.
//! Separate calls count applying the changes, folding the root, copying the held arrays and
//! hashing the new frontier nodes. The scale series uses a generated parent of 20,000 entries
//! at one, a hundred and ten thousand changed entries. A one-entry state sits beside the bare
//! hash of the one node it hashes.

use core::hint;
use std::collections::BTreeMap;
use std::sync::OnceLock;

use hash_db::{AsHashDB, HashDB, Prefix};
use parity_scale_codec::DecodeAll;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::testing::RawRow;
use shukuzo_core::merkle::{self, Element, Entry, Key, MerkleValues, StorageBytes};
use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::StateVersion;
use sp_trie::{LayoutV1, MemoryDB, NodeCodec, TrieDBMutBuilder};
use trie_db::{
    ChildReference, DBValue, NodeCodec as _, ProcessEncodedNode as _, TrieMut as _, TrieRoot,
};

type Trie = BTreeMap<Vec<u8>, Vec<u8>>;
type Tries = BTreeMap<Option<Vec<u8>>, Trie>;
type Changes = BTreeMap<Option<Vec<u8>>, Vec<(Vec<u8>, Option<Vec<u8>>)>>;
type Block = (Header, Vec<OpaqueExtrinsic>, Option<Vec<u8>>);
type Delta = Vec<(Key<Box<[u8]>>, Option<StorageBytes<Vec<u8>>>)>;

const ITERATIONS: u32 = 2_000;
/// The generated parent's entries, one key under each 32-byte prefix.
const ENTRIES: usize = 20_000;

fn part<T: DecodeAll>(name: &str) -> T {
    let bytes = zstd::decode_all(
        shukuzo_test_utils::vectors::protected(format!("slice/{name}")).as_slice(),
    )
    .unwrap();
    T::decode_all(&mut bytes.as_slice()).unwrap()
}

/// The merkle value of `entry` in `trie`: a short key's value, or its hash when the state
/// version hashes it, or the root node of the keys under a prefix entry; `None` when absent.
fn element(
    db: &mut MemoryDB<BlakeTwo256>,
    trie: &Trie,
    entry: &Key<Box<[u8]>>,
    version: StateVersion,
) -> Option<StorageBytes<Vec<u8>>> {
    let hashed = |value: &[u8]| {
        version.state_value_threshold().is_some_and(|threshold| value.len() >= threshold as usize)
    };
    let rows = trie
        .range(entry.bytes().to_vec()..)
        .take_while(|(key, _)| key.starts_with(entry.bytes()))
        .filter(|(key, _)| Entry::of(key) == *entry)
        .map(|(key, value)| RawRow {
            key: key.clone(),
            value: StorageBytes { hashed: hashed(value), bytes: value.clone() },
        })
        .collect::<Vec<_>>();
    match entry {
        Key::Short(_) => rows.into_iter().next().map(
            |RawRow { key: _, value: StorageBytes { hashed, bytes: value } }| {
                let value = if hashed {
                    db.insert(hash_db::EMPTY_PREFIX, &value).as_bytes().to_vec()
                } else {
                    value
                };
                StorageBytes { hashed, bytes: value }
            },
        ),
        Key::Prefix(_) | Key::ChildRoots => (!rows.is_empty()).then(|| {
            let root = merkle::testing::rebuild(db, &rows).unwrap();
            StorageBytes::inline(db.get(&root, hash_db::EMPTY_PREFIX).unwrap())
        }),
    }
}

/// Each entry of `entries`, in key order, with its merkle value in `trie`.
pub(crate) fn delta<Entries: Iterator<Item = Key<Box<[u8]>>>>(
    trie: &Trie,
    entries: Entries,
    version: StateVersion,
) -> Delta {
    let mut db = MemoryDB::<BlakeTwo256>::new(NodeCodec::<BlakeTwo256>::empty_node());
    let entries = entries.map(|entry| (entry.bytes().to_vec(), entry)).collect::<BTreeMap<_, _>>();
    entries
        .into_values()
        .map(|entry| {
            let value = element(&mut db, trie, &entry, version);
            (entry, value)
        })
        .collect()
}

pub(crate) fn run() {
    let version = StateVersion::V1;
    let (first, _): (Header, Vec<u8>) = part("first.scale.zst");
    let mut tries: Tries = part("state.scale.zst");
    let blocks: Vec<Block> = part("blocks.scale.zst");
    let changes: Vec<Changes> = part("changes.scale.zst");
    let mut trie = tries.remove(&None).unwrap();
    let all = trie.keys().map(|key| Entry::of(key).into_owned());
    let parent = MerkleValues::try_new(Vec::new())
        .unwrap()
        .apply(delta(&trie, all, version), |_, _| 0)
        .unwrap();
    assert_eq!(parent.root(), first.state_root);
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let raw: Vec<_> = trie
        .iter()
        .map(|(key, value)| RawRow { key: key.clone(), value: StorageBytes::hashed(value.clone()) })
        .collect();
    let parent_root = merkle::testing::rebuild(&mut nodes, &raw).unwrap();
    assert_eq!(parent_root, parent.root());

    let rows = &changes[0][&None];
    for (key, value) in rows {
        let _ = match value {
            Some(value) => trie.insert(key.clone(), value.clone()),
            None => trie.remove(key),
        };
    }
    let changed = rows.iter().map(|(key, _)| Entry::of(key).into_owned());
    let update = delta(&trie, changed, version);
    let shape = format!(
        "recorded block, {} held entries, {} changed entries",
        parent.elements().len(),
        update.len()
    );
    let next = parent.apply(update.clone(), |_, _| 0).unwrap();
    // One update per call: the assertion, the warming call and each iteration.
    let mut updates = vec![update.clone(); ITERATIONS as usize + 2];
    let mut root = || parent.apply(updates.pop().unwrap(), |_, _| 0).unwrap().root();
    assert_eq!(root(), blocks[0].0.state_root);
    shukuzo_test_utils::bench::bench(&format!("merkle root: {shape}"), ITERATIONS, root);
    let sdk = || sdk_root(&nodes, parent_root, rows);
    assert_eq!(sdk(), blocks[0].0.state_root);
    shukuzo_test_utils::bench::bench(
        &format!("SDK trie root: {shape}, {} changed keys", rows.len()),
        SERIES,
        sdk,
    );
    split(&parent, &next, &update, &shape);

    let mut sizes = Vec::with_capacity(changes.len());
    let mut inventory = next;
    sizes.push(inventory_bytes(&inventory));
    for (block, changes) in blocks.iter().zip(&changes).skip(1) {
        for (key, value) in &changes[&None] {
            let _ = match value {
                Some(value) => trie.insert(key.clone(), value.clone()),
                None => trie.remove(key),
            };
        }
        let entries = changes[&None].iter().map(|(key, _)| Entry::of(key).into_owned());
        inventory = inventory.apply(delta(&trie, entries, version), |_, _| 0).unwrap();
        assert_eq!(inventory.root(), block.0.state_root);
        sizes.push(inventory_bytes(&inventory));
    }
    println!(
        "recorded merkle inventories, independently owned, allocator padding excluded: \
         first 64 blocks {} bytes; 4096 blocks at the 128-block mean {} bytes",
        size_of::<Vec<(u32, MerkleValues)>>() + sizes[..64].iter().sum::<usize>(),
        size_of::<Vec<(u32, MerkleValues)>>() + 32 * sizes.iter().sum::<usize>(),
    );
    series();
}

fn split(parent: &MerkleValues, next: &MerkleValues, update: &Delta, shape: &str) {
    let mut updates = vec![update.clone(); ITERATIONS as usize + 1];
    let mut successors = Vec::with_capacity(updates.len());
    shukuzo_test_utils::bench::bench(&format!("merkle apply: {shape}"), ITERATIONS, || {
        successors.push(parent.apply(updates.pop().unwrap(), |_, _| 0).unwrap());
    });
    shukuzo_test_utils::bench::bench(&format!("merkle root fold: {shape}"), ITERATIONS, || {
        successors.pop().unwrap().root()
    });

    // An absent deletion isolates array copying from node validation and repositioning.
    let absent = vec![(Entry::of(&[0xFF; 31]).into_owned(), None)];
    assert!(parent.position(absent[0].0.bytes()).is_none());
    let mut deletions = vec![absent; ITERATIONS as usize + 1];
    shukuzo_test_utils::bench::bench(
        &format!(
            "merkle array copy: recorded block, {} held entries, 0 changed entries",
            parent.elements().len()
        ),
        ITERATIONS,
        || successors.push(parent.apply(deletions.pop().unwrap(), |_, _| 0).unwrap()),
    );
    shukuzo_test_utils::bench::bench(
        &format!(
            "merkle root fold with carried boundaries: recorded block, {} held entries, 0 changed entries",
            parent.elements().len()
        ),
        ITERATIONS,
        || successors.pop().unwrap().root(),
    );

    let frontier = |values: &MerkleValues| {
        let mut db = MemoryDB::<BlakeTwo256>::default();
        let _ = values.materialize(&mut db);
        db.drain()
            .into_iter()
            .filter(|(_, (_, count))| *count > 0)
            .map(|(hash, (bytes, _))| (hash, bytes))
            .collect::<BTreeMap<_, _>>()
    };
    let old = frontier(parent);
    let changed: Vec<_> = frontier(next)
        .into_iter()
        .filter(|(hash, _)| !old.contains_key(hash))
        .map(|(_, bytes)| bytes)
        .collect();
    shukuzo_test_utils::bench::bench(
        &format!("merkle hash floor: {shape}, {} new frontier nodes", changed.len()),
        ITERATIONS,
        || {
            for node in &changed {
                let _ = hint::black_box(sp_crypto_hashing::blake2_256(hint::black_box(node)));
            }
        },
    );
    let moved: Vec<_> = update
        .iter()
        .filter_map(|(key, value)| {
            let StorageBytes { hashed: _, bytes } = value.as_ref()?;
            let index = next.position(key.bytes())?;
            if !matches!(key, Key::Short(_)) && next.depth(index) != 0 {
                Some((key.bytes(), next.depth(index), bytes.as_slice()))
            } else {
                None
            }
        })
        .collect();
    shukuzo_test_utils::bench::bench(
        &format!("merkle reposition changed boundaries: {shape}, {} nodes", moved.len()),
        ITERATIONS,
        || {
            for (key, depth, bytes) in &moved {
                let _ = hint::black_box(merkle::closest_descendant(key, 0, *depth, bytes).unwrap());
            }
        },
    );
    let positioned: Vec<_> = moved
        .iter()
        .map(|(key, depth, bytes)| merkle::closest_descendant(key, 0, *depth, bytes).unwrap().0)
        .collect();
    shukuzo_test_utils::bench::bench(
        &format!("merkle discarded reposition references: {shape}, {} nodes", positioned.len()),
        ITERATIONS,
        || {
            for bytes in &positioned {
                let mut root = TrieRoot::<LayoutV1<BlakeTwo256>>::default();
                let reference = root.process(hash_db::EMPTY_PREFIX, bytes.clone(), false);
                let _ = hint::black_box(match reference {
                    ChildReference::Hash(hash) => trie_db::MerkleValue::Hash(hash),
                    ChildReference::Inline(bytes, length) => {
                        trie_db::MerkleValue::Node(bytes.as_bytes()[..length].to_vec())
                    }
                });
            }
        },
    );
}

fn inventory_bytes(values: &MerkleValues) -> usize {
    let arc = 2 * size_of::<usize>();
    size_of::<(u32, MerkleValues)>()
        + 3 * arc
        + size_of::<OnceLock<H256>>()
        + values.elements().len()
            * (size_of::<Element>() + size_of::<(usize, OnceLock<(bool, ChildReference<H256>)>)>())
        + values
            .elements()
            .iter()
            .map(|element| match element {
                Element::Short { key, value, hashed: _ } => key.len() + value.len() + 2 * arc,
                Element::Prefix { node, id: _ } | Element::ChildRoots { node } => {
                    node.data().len() + size_of::<trie_db::node::OwnedNode<Vec<u8>>>() + arc
                }
            })
            .sum::<usize>()
}

pub(crate) fn sdk_root(
    nodes: &MemoryDB<BlakeTwo256>,
    root: H256,
    changes: &[(Vec<u8>, Option<Vec<u8>>)],
) -> H256 {
    let mut overlay = Overlay { parent: nodes, written: MemoryDB::default() };
    sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut overlay,
        root,
        changes.iter().map(|(key, value)| (&key[..], value.as_deref())),
        None,
        None,
    )
    .unwrap()
}

/// The generated parent's `index`th key: its own 32-byte prefix, then 16 bytes.
pub(crate) fn key(index: usize) -> Vec<u8> {
    let mut key = sp_crypto_hashing::blake2_256(&index.to_le_bytes()).to_vec();
    key.extend_from_slice(&[index as u8; 16]);
    key
}

fn series() {
    let version = StateVersion::V1;
    let value =
        |index: usize, generation: u64| ((index as u64) ^ generation).to_le_bytes().to_vec();
    let trie: Trie = (0..ENTRIES).map(|index| (key(index), value(index, 0))).collect();
    let all = trie.keys().map(|key| Entry::of(key).into_owned());
    let parent = MerkleValues::try_new(Vec::new())
        .unwrap()
        .apply(delta(&trie, all, version), |_, _| 0)
        .unwrap();
    let mut nodes = MemoryDB::<BlakeTwo256>::new(NodeCodec::<BlakeTwo256>::empty_node());
    let mut parent_root = H256::default();
    {
        let mut sdk =
            TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::new(&mut nodes, &mut parent_root).build();
        for (key, value) in &trie {
            let _ = sdk.insert(key, value).unwrap();
        }
    }
    assert_eq!(parent.root(), parent_root);

    for count in [1, 100, 10_000] {
        let mut changed = trie.clone();
        let changed_keys: Vec<Vec<u8>> =
            (0..count).map(|index| key(index * (ENTRIES / count))).collect();
        let changes: Vec<(Vec<u8>, Option<Vec<u8>>)> = changed_keys
            .iter()
            .enumerate()
            .map(|(index, key)| (key.clone(), Some(value(index, 1))))
            .collect();
        for (key, value) in &changes {
            let _ = changed.insert(key.clone(), value.clone().unwrap());
        }
        let entry = changed_keys.iter().map(|key| Entry::of(key).into_owned());
        let update = delta(&changed, entry, version);
        let (entries, keys) = match count {
            1 => ("1 changed entry".to_owned(), "1 changed key".to_owned()),
            count => (format!("{count} changed entries"), format!("{count} changed keys")),
        };
        let mut updates = vec![update; SERIES as usize + 2];
        let mut ours = || parent.apply(updates.pop().unwrap(), |_, _| 0).unwrap().root();
        let expected = ours();
        shukuzo_test_utils::bench::bench(
            &format!("merkle root scale series: {ENTRIES} held entries, {entries}"),
            SERIES,
            ours,
        );
        let sdk = || sdk_root(&nodes, parent_root, &changes);
        assert_eq!(sdk(), expected);
        shukuzo_test_utils::bench::bench(
            &format!("SDK trie root scale series: {ENTRIES} held entries, {entries}, {keys}"),
            SERIES,
            sdk,
        );
    }

    let one: Trie = [(key(0), value(0, 0))].into();
    let lone = MerkleValues::try_new(Vec::new())
        .unwrap()
        .apply(delta(&one, one.keys().map(|key| Entry::of(key).into_owned()), version), |_, _| 0)
        .unwrap();
    let changed: Trie = [(key(0), value(0, 1))].into();
    let update = delta(&changed, changed.keys().map(|key| Entry::of(key).into_owned()), version);
    let mut updates = vec![update; ITERATIONS as usize + 2];
    let mut root = || lone.apply(updates.pop().unwrap(), |_, _| 0).unwrap().root();
    let hashed = root();
    shukuzo_test_utils::bench::bench(
        "merkle root: 1 held entry, 1 changed entry",
        ITERATIONS,
        root,
    );
    let StorageBytes { hashed: _, bytes: node } =
        delta(&changed, changed.keys().map(|key| Entry::of(key).into_owned()), version)
            .remove(0)
            .1
            .unwrap();
    assert_eq!(H256(sp_crypto_hashing::blake2_256(&node)), hashed);
    shukuzo_test_utils::bench::bench(
        "blake2_256: 1 held entry, 1 changed trie node",
        ITERATIONS,
        || sp_crypto_hashing::blake2_256(&node),
    );
}

/// Calls per line of the generated parent's series, each folding all its entries.
const SERIES: u32 = 10;

/// The parent trie's nodes, with the nodes an update writes kept apart, as the SDK's state
/// machine computes a storage root without changing its backend.
struct Overlay<'a> {
    parent: &'a MemoryDB<BlakeTwo256>,
    written: MemoryDB<BlakeTwo256>,
}

impl HashDB<BlakeTwo256, DBValue> for Overlay<'_> {
    fn get(&self, key: &H256, prefix: Prefix<'_>) -> Option<DBValue> {
        match HashDB::get(&self.written, key, prefix) {
            Some(value) => Some(value),
            None => HashDB::get(self.parent, key, prefix),
        }
    }

    fn contains(&self, key: &H256, prefix: Prefix<'_>) -> bool {
        HashDB::get(self, key, prefix).is_some()
    }

    fn insert(&mut self, prefix: Prefix<'_>, value: &[u8]) -> H256 {
        HashDB::insert(&mut self.written, prefix, value)
    }

    fn emplace(&mut self, key: H256, prefix: Prefix<'_>, value: DBValue) {
        HashDB::emplace(&mut self.written, key, prefix, value)
    }

    fn remove(&mut self, key: &H256, prefix: Prefix<'_>) {
        HashDB::remove(&mut self.written, key, prefix)
    }
}

impl AsHashDB<BlakeTwo256, DBValue> for Overlay<'_> {
    fn as_hash_db(&self) -> &dyn HashDB<BlakeTwo256, DBValue> {
        self
    }

    fn as_hash_db_mut<'a>(&'a mut self) -> &'a mut (dyn HashDB<BlakeTwo256, DBValue> + 'a) {
        self
    }
}
