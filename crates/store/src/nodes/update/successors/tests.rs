use std::collections::{BTreeMap, BTreeSet};

use hash_db::HashDB as _;
use sp_trie::{LayoutV1, PrefixedMemoryDB, Trie as _, TrieConfiguration as _, TrieDBBuilder};

use super::{BlakeTwo256, H256, Prefix, Successors};

#[test]
fn sorted_seeks_reuse_the_decoded_trail_and_match_the_sdk() {
    let rows = (0..=17_u8)
        .flat_map(|slot| {
            [
                (vec![slot, 0x12], vec![3; 33]),
                (vec![slot, 0x12, 0xab], vec![1; 35]),
                (vec![slot, 0x12, 0xb0], vec![2; 3]),
                (vec![slot, 0x12, 0xc0, 0x01], vec![4; 6]),
            ]
        })
        .collect::<BTreeMap<_, _>>();
    let mut nodes = PrefixedMemoryDB::<BlakeTwo256>::default();
    let root = LayoutV1::<BlakeTwo256>::trie_build(&mut nodes, &rows);
    let reads = parking_lot::Mutex::new(BTreeSet::new());
    let read = |hash: &H256, prefix: Prefix<'_>| {
        assert!(reads.lock().insert((*hash, prefix.0.to_vec(), prefix.1)));
        Ok(nodes.get(hash, prefix))
    };
    let mut actual = Successors::new(&root, &read);
    let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&nodes, &root).build();
    let mut keys = trie.key_iter().unwrap();

    let mut queries = BTreeSet::from([vec![], vec![0xff], vec![0xff, 0xff]]);
    for slot in 0..=20_u8 {
        let _ = queries.insert(vec![slot]);
        let _ = queries.insert(vec![slot, 0x13]);
        for byte in 0xa0..=0xd0 {
            let _ = queries.insert(vec![slot, 0x12, byte]);
        }
    }

    for query in queries {
        keys.seek(&query).unwrap();
        let expected = keys.next().transpose().unwrap();
        assert_eq!(actual.first_from(&query).unwrap(), expected.as_deref(), "{query:?}");
    }
}
