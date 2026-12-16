//! Entry insertions, removals and replacements across parent sizes, beside the SDK's delta root
//! on the same keys and values.

use core::hint;
use std::collections::BTreeMap;

use shukuzo_core::merkle::testing::RawRow;
use shukuzo_core::merkle::{Entry, MerkleValues, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::StateVersion;
use sp_trie::{LayoutV1, MemoryDB};
use trie_db::{TrieBuilder, TrieLayout};

use crate::merkle;

const WORK: usize = 4096;

pub(crate) fn run() {
    for count in [16, 256, WORK] {
        updates(count);
    }
}

fn build<L: TrieLayout<Hash = BlakeTwo256>>(rows: &[RawRow]) -> (H256, MemoryDB<BlakeTwo256>) {
    let mut nodes = MemoryDB::default();
    let root = {
        let mut builder = TrieBuilder::<L, _>::new(&mut nodes);
        trie_db::trie_visit::<L, _, _, _, _>(
            rows.iter().map(|row| (&row.key, &row.value.bytes)),
            &mut builder,
        );
        builder.root.unwrap()
    };
    (root, nodes)
}

fn updates(count: usize) {
    let trie: BTreeMap<_, _> = (0..count).map(|index| (merkle::key(index), vec![1; 8])).collect();
    let parent = MerkleValues::try_new(Vec::new())
        .unwrap()
        .apply(
            merkle::delta(
                &trie,
                trie.keys().map(|key| Entry::of(key).into_owned()),
                StateVersion::V1,
            ),
            |_, _| 0,
        )
        .unwrap();
    let rows: Vec<_> = trie
        .iter()
        .map(|(key, value)| RawRow { key: key.clone(), value: StorageBytes::hashed(value.clone()) })
        .collect();
    let (root, nodes) = build::<LayoutV1<BlakeTwo256>>(&rows);
    assert_eq!(parent.root(), root);
    for (operation, changed, start, remove) in [
        ("no changes", 0, 0, false),
        ("1 replacement", 1, 0, false),
        ("16 replacements", 16, 0, false),
        ("1 insertion", 1, count, false),
        ("16 insertions", 16, count, false),
        ("1 removal", 1, 0, true),
        ("16 removals", 16, 0, true),
    ] {
        let mut changes: Vec<_> = (start..start + changed)
            .map(|index| (merkle::key(index), if !remove { Some(vec![2; 8]) } else { None }))
            .collect();
        changes.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let mut next = trie.clone();
        for (key, value) in &changes {
            let _ = match value {
                Some(value) => next.insert(key.clone(), value.clone()),
                None => next.remove(key),
            };
        }
        let update = merkle::delta(
            &next,
            changes.iter().map(|(key, _)| Entry::of(key).into_owned()),
            StateVersion::V1,
        );
        let iterations = if changes.is_empty() { WORK as u32 } else { (WORK / count) as u32 };
        let mut batches = vec![update; iterations as usize + 2];
        let mut ours = || parent.apply(batches.pop().unwrap(), |_, _| 0).unwrap().root();
        let sdk = || merkle::sdk_root(&nodes, root, &changes);
        assert_eq!(ours(), sdk());
        let name = format!("root after {operation} among {count} held entries");
        shukuzo_test_utils::bench::bench(&name, iterations, ours);
        shukuzo_test_utils::bench::bench(&format!("SDK {name}"), iterations, sdk);
    }
    let clone = parent.clone();
    for (name, values) in
        [("read a cached root", &parent), ("read a cached root through a clone", &clone)]
    {
        shukuzo_test_utils::bench::bench(
            &format!("{name} of {count} entries"),
            WORK as u32,
            || hint::black_box(values).root(),
        );
        shukuzo_test_utils::bench::bench(
            &format!("{name} of {count} entries by copying H256"),
            WORK as u32,
            || *hint::black_box(&root),
        );
    }
    let elements = parent.elements();
    let absent = merkle::key(count + 16)[..32].to_vec();
    for (place, key, expected) in [
        ("first", elements[0].key(), Some(0)),
        ("middle", elements[count / 2].key(), Some(count / 2)),
        ("last", elements[count - 1].key(), Some(count - 1)),
        ("missing", absent.as_slice(), None),
    ] {
        assert_eq!(parent.position(key), expected);
        let name = format!("find the {place} merkle entry among {count} entries");
        shukuzo_test_utils::bench::bench(&name, WORK as u32, || {
            parent.position(hint::black_box(key))
        });
        shukuzo_test_utils::bench::bench(
            &format!("{name} with binary search"),
            WORK as u32,
            || elements.binary_search_by(|element| element.key().cmp(hint::black_box(key))),
        );
    }
}
