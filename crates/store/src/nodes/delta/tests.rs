use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::BTreeMap;

use hash_db::HashDB as _;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_core::merkle::testing::RawRow;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_trie::{LayoutV1, MemoryDB, TrieConfiguration as _};
use trie_db::TrieMut as _;

use crate::nodes::delta::Delta;
use crate::nodes::update::TrieUpdate;
use crate::nodes::{SharedCache, tests};

#[test]
fn empty_key_update_matches_sdk() {
    for key in [b"k".as_slice(), b""] {
        let mut sdk = sp_state_machine::BackendTransaction::<BlakeTwo256>::default();
        let old = vec![1; 64];
        let new = vec![2; 64];
        let root = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
            &mut sdk,
            shukuzo_core::merkle::EMPTY_TRIE_ROOT,
            [(key, Some(old.as_slice()))],
            None,
            None,
        )
        .unwrap();
        let mut independent = sdk.clone();
        let read = |hash: &sp_core::H256, prefix: hash_db::Prefix<'_>| {
            Ok::<_, crate::StoreError>(sdk.get(hash, prefix))
        };
        let updated = TrieUpdate::compute(
            &root,
            None,
            vec![(key.to_vec(), Some(new.clone()))],
            Vec::new(),
            sp_storage::StateVersion::V1,
            &read,
        )
        .unwrap()
        .canonicalized(sp_storage::StateVersion::V1, &read)
        .unwrap();
        let actual = updated.root;
        let expected = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
            &mut independent,
            root,
            [(key, Some(new.as_slice()))],
            None,
            None,
        )
        .unwrap();
        assert_eq!(actual, expected, "key {key:?}");
    }
}

#[test]
fn delta_never_writes_shared_cache() {
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let root = shukuzo_core::merkle::testing::rebuild(
        &mut nodes,
        &[RawRow { key: b"key".to_vec(), value: StorageBytes::inline(b"old".to_vec()) }],
    )
    .unwrap();
    let mut independent = nodes.clone();
    let cache = SharedCache::new(u64::MAX, crate::SeedableRandomState::fixed());
    cache.consolidate(nodes, &shukuzo_core::memory::Charge::default()).unwrap();
    let cached = tests::snapshot(&cache);
    let delta =
        vec![(b"key".to_vec(), Some(b"new".to_vec())), (b"second".to_vec(), Some(vec![7; 64]))];
    let expected = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut independent,
        root,
        delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        None,
        None,
    )
    .unwrap();
    let updated = TrieUpdate::compute(
        &root,
        None,
        delta,
        Vec::new(),
        sp_storage::StateVersion::V1,
        &|hash, _| Ok(cache.get(hash)),
    )
    .unwrap();
    assert_eq!(updated.root, expected);
    assert_ne!(updated.root, root);
    assert!(cached == tests::snapshot(&cache));
    drop(updated);
    assert!(cached == tests::snapshot(&cache));
}

#[test]
fn delta_preserves_read_error() {
    let hash = sp_core::H256::repeat_byte(42);
    let changes = vec![(b"key".to_vec(), Some(b"value".to_vec()))];
    let result = TrieUpdate::compute(
        &hash,
        None,
        changes.clone(),
        Vec::new(),
        sp_storage::StateVersion::V1,
        &|_, _| {
            Err(crate::StoreError::Read(std::io::Error::from(std::io::ErrorKind::PermissionDenied)))
        },
    );
    assert!(
        matches!(result, Err(crate::StoreError::Read(ref error)) if error.kind() == std::io::ErrorKind::PermissionDenied)
    );
    let result = TrieUpdate::compute(
        &hash,
        None,
        changes,
        Vec::new(),
        sp_storage::StateVersion::V1,
        &|_, _| Ok(None),
    );
    assert!(
        matches!(result, Err(crate::StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::Traverse(ref native))) if **native == trie_db::TrieError::IncompleteDatabase(hash))
    );
}

fn check<
    L: sp_trie::TrieConfiguration<Hash = BlakeTwo256, Codec = sp_trie::NodeCodec<BlakeTwo256>>,
>(
    version: sp_storage::StateVersion,
) {
    let mut rows = (0..8192_u32)
        .map(|number| {
            (
                sp_crypto_hashing::blake2_256(&number.to_le_bytes()).to_vec(),
                vec![(number % 251) as u8; 64],
            )
        })
        .collect::<BTreeMap<_, _>>();
    let mut source = tests::Table::with_hasher(crate::SeedableRandomState::fixed());
    let mut root = sp_core::H256::zero();
    {
        let mut trie = sp_trie::TrieDBMutBuilder::<L>::new(&mut source, &mut root).build();
        for (key, value) in &rows {
            let _ = trie.insert(key, value).unwrap();
        }
    }
    let delta = rows
        .keys()
        .step_by(16)
        .enumerate()
        .map(|(number, key)| {
            (
                key.clone(),
                if number % 2 == 0 { Some(vec![(number % 251) as u8; 128]) } else { None },
            )
        })
        .collect::<Vec<_>>();
    let borrowed =
        delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())).collect::<Vec<_>>();
    let reads = AtomicUsize::new(0);
    let mut nodes = Delta::over(
        |hash: &sp_core::H256, prefix| {
            let Some((node, count)) = source.raw(hash, prefix) else {
                return Ok(None);
            };
            if count <= 0 {
                return Ok(None);
            }
            let _ = reads.fetch_add(1, Ordering::Relaxed);
            Ok(Some(node.clone()))
        },
        crate::SeedableRandomState::fixed(),
    );
    let read = nodes.get(&root, hash_db::EMPTY_PREFIX).unwrap();
    assert_eq!(&read, source.raw(&root, hash_db::EMPTY_PREFIX).unwrap().0);
    drop(read);
    reads.store(0, Ordering::Relaxed);
    let mut reference = source.clone();
    let expected = sp_trie::delta_trie_root::<L, _, _, _, _, _>(
        &mut reference,
        root,
        borrowed.iter().copied(),
        None,
        None,
    )
    .unwrap();
    let actual = nodes.apply_captured::<L>(&[], &root, &borrowed).unwrap().0;
    assert_eq!(actual, expected);
    let mut merged = source.clone();
    merged.consolidate(nodes.nodes.clone());
    assert_eq!(merged.keys(), reference.keys());
    for (hash, (node, count)) in reference.drain() {
        assert_eq!(merged.raw(&hash, hash_db::EMPTY_PREFIX), Some((&node, count)));
    }
    assert!(reads.load(Ordering::Relaxed) > 200);
    for (key, value) in delta {
        match value {
            Some(value) => {
                let _ = rows.insert(key, value);
            }
            None => {
                let _ = rows.remove(&key);
            }
        }
    }
    assert_eq!(actual, BlakeTwo256::trie_root(rows.into_iter().collect(), version));
}
#[test]
fn lazy_delta_matches_the_sdk_root_with_many_node_reads() {
    check::<sp_trie::LayoutV0<BlakeTwo256>>(sp_storage::StateVersion::V0);
    check::<LayoutV1<BlakeTwo256>>(sp_storage::StateVersion::V1);
}

/// A trie whose new root equals a node its commit removed, as when the keys below a branch
/// replace every key of the trie less their first byte, holds that root.
#[test]
fn delta_holds_a_new_root_equal_to_a_removed_node() {
    let mut parent = MemoryDB::<BlakeTwo256>::default();
    let (first, second) = (vec![1; 40], vec![2; 40]);
    let root = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut parent,
        shukuzo_core::merkle::EMPTY_TRIE_ROOT,
        [
            (vec![0x11, 0xA5, 0x55], Some(first.clone())),
            (vec![0x11, 0xB5, 0x55], Some(second.clone())),
            (vec![0x12, 0x00], Some(vec![3])),
        ],
        None,
        None,
    )
    .unwrap();
    let kept = [(vec![0xA5, 0x55], first), (vec![0xB5, 0x55], second)];
    let expected = LayoutV1::<BlakeTwo256>::trie_root(kept.clone());
    assert!(
        parent.contains(&expected, hash_db::EMPTY_PREFIX),
        "the parent's branch over the moved keys"
    );
    let mut nodes = Delta::over(
        |hash: &sp_core::H256, _| Ok(tests::get(&parent, hash).map(Vec::from)),
        crate::SeedableRandomState::fixed(),
    );
    let changes =
        [(vec![0x11, 0xA5, 0x55], None), (vec![0x11, 0xB5, 0x55], None), (vec![0x12, 0x00], None)]
            .into_iter()
            .chain(kept.map(|(key, value)| (key, Some(value))));
    let result = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut nodes, root, changes, None, None,
    );
    let updated = nodes.result(result).unwrap();
    assert_eq!(updated, expected);
    let node =
        nodes.nodes.raw(&updated, hash_db::EMPTY_PREFIX).map(|(node, _)| BlakeTwo256::hash(node));
    assert_eq!(node, Some(updated));
}

#[test]
#[should_panic(expected = "receiver panic must unwind")]
fn delta_apply_does_not_swallow_panics_as_unsupported_change() {
    let mut nodes = Delta::over(|_, _| Ok(None), crate::SeedableRandomState::fixed());
    let _ = nodes.apply::<LayoutV1<BlakeTwo256>, _>(
        &[],
        &shukuzo_core::merkle::EMPTY_TRIE_ROOT,
        &[(b"key", Some(b"val"))],
        |_| panic!("receiver panic must unwind"),
    );
}
