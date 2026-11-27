//! Uniform trie rebuilding and entry insertions, removals and replacements across parent sizes,
//! beside the SDK's trie builder and delta root on the same keys and values.

use crate::merkle::{delta, key, sdk_root};
use core::hint::black_box;
use shukuzo_core::merkle::{Entry, MerkleValues, RawRow, StorageBytes, rebuild};
use shukuzo_test_utils::bench::bench;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::StateVersion;
use sp_trie::{LayoutV0, LayoutV1, MemoryDB};
use std::collections::BTreeMap;
use trie_db::{TrieBuilder, TrieLayout, trie_visit};

const WORK: usize = 4096;

pub(crate) fn run() {
    for version in [StateVersion::V0, StateVersion::V1] {
        for bytes in [8, 64] {
            for count in [1, 16, 256] {
                let mut rows: Vec<_> = (0..count)
                    .map(|index| RawRow {
                        key: key(index),
                        value: StorageBytes {
                            hashed: version == StateVersion::V1,
                            bytes: vec![1; bytes],
                        },
                    })
                    .collect();
                rows.sort_unstable_by(|left, right| left.key.cmp(&right.key));
                let ours = || {
                    let mut nodes = MemoryDB::<BlakeTwo256>::default();
                    let root = rebuild(&mut nodes, &rows).unwrap();
                    (root, nodes)
                };
                let sdk = || match version {
                    StateVersion::V0 => build::<LayoutV0<BlakeTwo256>>(&rows),
                    StateVersion::V1 => build::<LayoutV1<BlakeTwo256>>(&rows),
                };
                assert_eq!(ours().0, sdk().0);
                let name = format!("{count} trie rows of {bytes} bytes in {version:?}");
                let iterations = (WORK / count) as u32;
                bench(&format!("rebuild {name}"), iterations, ours);
                bench(&format!("build {name} with trie-db"), iterations, sdk);
            }
        }
    }
    for count in [16, 256, WORK] {
        updates(count);
    }
}

fn build<L: TrieLayout<Hash = BlakeTwo256>>(rows: &[RawRow]) -> (H256, MemoryDB<BlakeTwo256>) {
    let mut nodes = MemoryDB::default();
    let root = {
        let mut builder = TrieBuilder::<L, _>::new(&mut nodes);
        trie_visit::<L, _, _, _, _>(
            rows.iter().map(|row| (&row.key, &row.value.bytes)),
            &mut builder,
        );
        builder.root.unwrap()
    };
    (root, nodes)
}

fn updates(count: usize) {
    let trie: BTreeMap<_, _> = (0..count).map(|index| (key(index), vec![1; 8])).collect();
    let parent = MerkleValues::new(Vec::new())
        .unwrap()
        .apply(
            delta(&trie, trie.keys().map(|key| Entry::of(key).into_owned()), StateVersion::V1),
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
            .map(|index| (key(index), if !remove { Some(vec![2; 8]) } else { None }))
            .collect();
        changes.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let mut next = trie.clone();
        for (key, value) in &changes {
            let _ = match value {
                Some(value) => next.insert(key.clone(), value.clone()),
                None => next.remove(key),
            };
        }
        let update = delta(
            &next,
            changes.iter().map(|(key, _)| Entry::of(key).into_owned()),
            StateVersion::V1,
        );
        let iterations = if changes.is_empty() { WORK as u32 } else { (WORK / count) as u32 };
        let mut batches = vec![update; iterations as usize + 2];
        let mut ours = || parent.apply(batches.pop().unwrap(), |_, _| 0).unwrap().root();
        let sdk = || sdk_root(&nodes, root, &changes);
        assert_eq!(ours(), sdk());
        let name = format!("root after {operation} among {count} held entries");
        bench(&name, iterations, ours);
        bench(&format!("SDK {name}"), iterations, sdk);
    }
    let clone = parent.clone();
    for (name, values) in
        [("read a cached root", &parent), ("read a cached root through a clone", &clone)]
    {
        bench(&format!("{name} of {count} entries"), WORK as u32, || black_box(values).root());
        bench(&format!("{name} of {count} entries by copying H256"), WORK as u32, || {
            *black_box(&root)
        });
    }
    let elements = parent.elements();
    let absent = key(count + 16)[..32].to_vec();
    for (place, key, expected) in [
        ("first", elements[0].key(), Some(0)),
        ("middle", elements[count / 2].key(), Some(count / 2)),
        ("last", elements[count - 1].key(), Some(count - 1)),
        ("missing", absent.as_slice(), None),
    ] {
        assert_eq!(parent.position(key), expected);
        let name = format!("find the {place} merkle entry among {count} entries");
        bench(&name, WORK as u32, || parent.position(black_box(key)));
        bench(&format!("{name} with binary search"), WORK as u32, || {
            elements.binary_search_by(|element| element.key().cmp(black_box(key)))
        });
    }
}
