use hash_db::{AsHashDB as _, EMPTY_PREFIX, HashDB as _};
use shukuzo_core::merkle::{EMPTY_TRIE_ROOT, RawRow, StorageBytes};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_trie::{LayoutV1, MemoryDB, TrieConfiguration as _};

use crate::nodes::SharedCache;
use crate::nodes::delta::Delta;
use crate::nodes::tests::snapshot;

fn referenced_short_key(key: &[u8]) {
    let mut sdk = sp_state_machine::BackendTransaction::<BlakeTwo256>::default();
    let old = vec![1; 64];
    let new = vec![2; 64];
    let root = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut sdk,
        EMPTY_TRIE_ROOT,
        [(key, Some(old.as_slice()))],
        None,
        None,
    )
    .unwrap();
    let mut independent = sdk.clone();
    let read = |hash: &sp_core::H256, prefix: hash_db::Prefix<'_>| {
        Ok::<_, crate::StoreError>(sdk.get(hash, prefix))
    };
    let updated = crate::nodes::update::TrieUpdate::compute(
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
    let mut references = updated.references;
    let expected = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut independent,
        root,
        [(key, Some(new.as_slice()))],
        None,
        None,
    )
    .unwrap();
    assert_eq!(actual, expected, "key {key:?}");
    let mut expected = [(&old, -1), (&new, 1)]
        .map(|(value, count)| {
            (sp_trie::prefixed_key::<BlakeTwo256>(&BlakeTwo256::hash(value), (key, None)), count)
        })
        .to_vec();
    expected.sort_unstable();
    references.sort_unstable();
    assert_eq!(references, expected, "key {key:?}");
}

#[test]
fn referenced_empty_key_matches_sdk() {
    referenced_short_key(b"");
}

#[test]
fn referenced_one_byte_key_matches_sdk() {
    referenced_short_key(b"k");
}

#[test]
fn delta_never_writes_shared_cache() {
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let root = shukuzo_core::merkle::rebuild(
        &mut nodes,
        &[RawRow { key: b"key".to_vec(), value: StorageBytes::inline(b"old".to_vec()) }],
    )
    .unwrap();
    let shared = nodes.insert(EMPTY_PREFIX, b"shared");
    let before = nodes.clone();
    let cache = SharedCache::new(u64::MAX, crate::SeedableRandomState::fixed());
    cache.consolidate(nodes);
    let cached = snapshot(&cache).0;
    {
        let mut nodes = Delta::over(
            |hash: &sp_core::H256, _| Ok(cache.get(hash)),
            crate::SeedableRandomState::fixed(),
        );
        assert_eq!(nodes.get(&shared, (b"ignored", Some(3))), Some(b"shared".to_vec()));
        nodes.remove(&shared, EMPTY_PREFIX);
        assert_eq!(nodes.nodes.raw(&shared, EMPTY_PREFIX).unwrap().1, -1);
        assert_eq!(nodes.get(&shared, EMPTY_PREFIX), Some(b"shared".to_vec()));
        let local = nodes.insert(EMPTY_PREFIX, b"local");
        assert!(nodes.as_hash_db().contains(&local, EMPTY_PREFIX));
        nodes.as_hash_db_mut().remove(&local, EMPTY_PREFIX);
        assert!(!nodes.contains(&local, EMPTY_PREFIX));
        let hash = BlakeTwo256::hash(b"emplaced");
        nodes.emplace(hash, EMPTY_PREFIX, b"emplaced".to_vec());
        assert_eq!(nodes.get(&hash, EMPTY_PREFIX), Some(b"emplaced".to_vec()));
        let delta =
            [(b"key".to_vec(), Some(b"new".to_vec())), (b"second".to_vec(), Some(vec![7; 64]))];
        let actual = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
            &mut nodes,
            root,
            delta.clone(),
            None,
            None,
        )
        .unwrap();
        let mut independent = before.clone();
        let expected = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
            &mut independent,
            root,
            delta,
            None,
            None,
        )
        .unwrap();
        assert_eq!(actual, expected);
        assert_ne!(actual, root);
        assert!(cached == snapshot(&cache).0);
    }
    assert!(cached == snapshot(&cache).0);
}

#[test]
fn delta_preserves_read_error() {
    let mut nodes = Delta::over(
        |_: &sp_core::H256, _| {
            Err(crate::StoreError::Read(std::io::Error::from(std::io::ErrorKind::PermissionDenied)))
        },
        crate::SeedableRandomState::fixed(),
    );
    let result = nodes.apply_captured::<LayoutV1<BlakeTwo256>>(
        &[],
        &sp_core::H256::repeat_byte(42),
        &[(b"key".as_slice(), Some(b"value".as_slice()))],
    );
    assert!(
        matches!(result, Err(crate::StoreError::Read(ref error)) if error.kind() == std::io::ErrorKind::PermissionDenied)
    );
    let mut nodes =
        Delta::over(|_: &sp_core::H256, _| Ok(None), crate::SeedableRandomState::fixed());
    let hash = sp_core::H256::repeat_byte(42);
    let result = nodes.apply_captured::<LayoutV1<BlakeTwo256>>(
        &[],
        &hash,
        &[(b"key".as_slice(), Some(b"value".as_slice()))],
    );
    assert!(
        matches!(result, Err(crate::StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::Traverse(ref native))) if **native == trie_db::TrieError::IncompleteDatabase(hash))
    );
}

#[test]
fn delta_resumes_a_store_read_panic() {
    let panic = std::panic::catch_unwind(|| {
        let mut nodes = Delta::over(
            |_: &sp_core::H256, _| panic!("store read panicked"),
            crate::SeedableRandomState::fixed(),
        );
        let _ = nodes.apply_captured::<LayoutV1<BlakeTwo256>>(
            &[],
            &sp_core::H256::repeat_byte(42),
            &[(b"key".as_slice(), Some(b"value".as_slice()))],
        );
    })
    .unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"store read panicked"));
}

#[test]
fn lazy_delta_matches_the_sdk_root_with_many_node_reads() {
    fn check<
        L: sp_trie::TrieConfiguration<Hash = BlakeTwo256, Codec = sp_trie::NodeCodec<BlakeTwo256>>,
    >(
        version: sp_storage::StateVersion,
    ) {
        use core::sync::atomic::{AtomicUsize, Ordering};
        use std::collections::BTreeMap;

        use trie_db::TrieMut as _;

        let mut rows = (0..8192_u32)
            .map(|number| {
                (
                    sp_crypto_hashing::blake2_256(&number.to_le_bytes()).to_vec(),
                    vec![(number % 251) as u8; 64],
                )
            })
            .collect::<BTreeMap<_, _>>();
        let mut source = crate::nodes::Table::with_hasher(crate::SeedableRandomState::fixed());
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
        let read = nodes.get(&root, EMPTY_PREFIX).unwrap();
        assert_eq!(&read, source.raw(&root, EMPTY_PREFIX).unwrap().0);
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
            assert_eq!(merged.raw(&hash, EMPTY_PREFIX), Some((&node, count)));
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
        EMPTY_TRIE_ROOT,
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
    assert!(parent.contains(&expected, EMPTY_PREFIX), "the parent's branch over the moved keys");
    let mut nodes = Delta::over(
        |hash: &sp_core::H256, _| Ok(crate::nodes::get(&parent, hash)),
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
    assert_eq!(nodes.node(&updated).map(|node| BlakeTwo256::hash(&node)), Some(updated));
}

/// A delta continuing an earlier delta's table holds what one delta doing both writes holds,
/// including a removed node rewritten in a smaller buffer.
#[test]
fn continued_delta_holds_what_one_delta_holds() {
    let read = |_: &sp_core::H256, _: hash_db::Prefix<'_>| Ok::<_, crate::StoreError>(None);
    let prefix = (&[1u8, 2][..], None);
    let first = |delta: &mut Delta<_, sp_trie::PrefixedKey<BlakeTwo256>, sp_trie::RandomState>| {
        let mut node = Vec::with_capacity(256);
        node.extend_from_slice(&[1; 40]);
        let hash = BlakeTwo256::hash(&node);
        delta.emplace(hash, prefix, node);
        let _ = delta.insert(prefix, &[2; 50]);
        hash
    };
    let second = |delta: &mut Delta<_, sp_trie::PrefixedKey<BlakeTwo256>, sp_trie::RandomState>,
                  hash: sp_core::H256| {
        delta.remove(&hash, prefix);
        let _ = delta.insert(prefix, &[1; 40]);
        let _ = delta.insert((&[3u8][..], None), &[3; 60]);
    };
    let mut one = Delta::prefixed(read);
    let hash = first(&mut one);
    second(&mut one, hash);
    let mut earlier = Delta::prefixed(read);
    let _ = first(&mut earlier);
    let mut continued = Delta::continuing(read, earlier.into_table());
    second(&mut continued, hash);
    assert_eq!(continued.into_table().drain(), one.into_table().drain());
}
