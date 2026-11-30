use crate::archive::tests::{READS, sample_archive};
use crate::archive::trie::{Codec, Diff, DiffError, Phase, Row, Side, references};
use crate::archive::{Db, JournalBuilder};
use crate::tests::chain;
use hash_db::EMPTY_PREFIX;
use shukuzo_core::merkle::{EMPTY_TRIE_ROOT, StorageBytes};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use trie_db::{ChildReference, NibbleVec, NodeCodec as _};

#[test]
fn consecutive_diffs_construct_only_the_parent_tables_they_keep() {
    let chain = chain(&[shukuzo_test_support::spec::small_genesis()]);
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = sample_archive(directory.path(), &chain);
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    for cached in [true, false] {
        let previous = Diff::new(
            &source,
            &EMPTY_TRIE_ROOT,
            &EMPTY_TRIE_ROOT,
            shukuzo_store::SeedableRandomState::fixed(),
        );
        let previous = if cached { previous.then(&EMPTY_TRIE_ROOT) } else { previous };
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let next = core::hint::black_box(previous.then(&EMPTY_TRIE_ROOT));
        let calls = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        // Each new parent table owns its null-node byte; a transferred table needs none.
        let tables = if cached { 2 } else { 3 };
        assert_eq!((calls.allocations, calls.bytes), (tables, tables), "cached: {cached}");
        assert!(next.known.0.is_empty());
        assert!(next.read.as_ref().unwrap().0.is_empty());
        assert!(next.pairs.is_empty());
    }
    drop(source);
}

#[test]
fn journal_borrow_survives_fetch_load_and_caches() {
    let chain = chain(&[shukuzo_test_support::spec::small_genesis()]);
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = sample_archive(directory.path(), &chain);
    let secondary = shukuzo_test_utils::directory::scratch();
    let mut source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let encoded =
        Codec::leaf_node(b"key".iter().copied(), 6, trie_db::node::Value::Inline(b"value"));
    let hash = BlakeTwo256::hash(&encoded);
    let mut journal = JournalBuilder::default();
    journal.insert(&hash, &encoded).unwrap();
    source.journal = journal.sort();
    {
        let expected = source.journal.get(&hash).unwrap().as_ptr();
        let mut diff = Diff::new(
            &source,
            &EMPTY_TRIE_ROOT,
            &hash,
            shukuzo_store::SeedableRandomState::fixed(),
        );
        let (fetched, _) = Diff::fetch(&source, None, &hash, &EMPTY_PREFIX, None).unwrap().unwrap();
        assert_eq!(fetched.as_ptr(), expected, "fetch copied journal bytes");
        diff.read = Some((
            std::collections::HashMap::with_hasher(diff.hasher),
            shukuzo_store::Parents::seeded(diff.hasher),
        ));
        let loaded = diff
            .load(
                None,
                &NibbleVec::new(),
                Side::Reference(ChildReference::Hash(hash)),
                Phase::After,
            )
            .unwrap();
        assert_eq!(loaded.node.data().as_ptr(), expected, "load copied journal bytes");
        assert_eq!(diff.read.as_ref().unwrap().0[&hash].data().as_ptr(), expected);
        let mut next = diff.then(&EMPTY_TRIE_ROOT);
        assert_eq!(next.known.0[&hash].data().as_ptr(), expected);
        let loaded = next
            .load(
                None,
                &NibbleVec::new(),
                Side::Reference(ChildReference::Hash(hash)),
                Phase::Before,
            )
            .unwrap();
        assert_eq!(loaded.node.data().as_ptr(), expected);
    }
    drop(source);
}

#[test]
fn corrupt_non_root_nodes_and_external_values_are_refused() {
    use sp_trie::{LayoutV1, MemoryDB};
    use std::borrow::Cow;
    use std::collections::BTreeMap;
    use trie_db::node::OwnedNode;

    let mut memory = MemoryDB::<BlakeTwo256>::default();
    let rows = [(vec![0x10], vec![7; 64]), (vec![0x20], vec![8; 64])];
    let root = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        EMPTY_TRIE_ROOT,
        rows.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
        None,
        None,
    )
    .unwrap();
    let nodes: BTreeMap<_, _> = memory
        .drain()
        .into_iter()
        .filter(|(_, (_, count))| *count > 0)
        .map(|(hash, (bytes, _))| (hash, bytes))
        .collect();
    let root_node = OwnedNode::new::<Codec>(Cow::Borrowed(nodes[&root].as_slice())).unwrap();
    let Some(ChildReference::Hash(node)) = references(&root_node).unwrap()[1] else {
        panic!("the first key must descend through a hashed node")
    };
    assert_ne!(node, root);
    let value = BlakeTwo256::hash(&rows[0].1);
    assert_eq!(nodes[&value], rows[0].1);

    let chain = chain(&[shukuzo_test_support::spec::small_genesis()]);
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = sample_archive(directory.path(), &chain);
    let secondary = shukuzo_test_utils::directory::scratch();
    let mut source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    for (corrupt, before) in
        [(None, false), (None, true), (Some(node), false), (Some(node), true), (Some(value), false)]
    {
        let mut journal = JournalBuilder::default();
        let mut damaged = None;
        for (hash, bytes) in &nodes {
            let mut bytes = bytes.clone();
            if Some(*hash) == corrupt {
                let last = bytes.len() - 1;
                bytes[last] ^= 1;
                if *hash == node {
                    let _ = Codec::decode_plan(&bytes).unwrap();
                }
                damaged = Some(*hash);
            }
            journal.insert(hash, &bytes).unwrap();
        }
        source.journal = journal.sort();
        let _ = READS.take();
        let (before_root, after_root) =
            if before { (root, EMPTY_TRIE_ROOT) } else { (EMPTY_TRIE_ROOT, root) };
        let mut diff = Diff::new(
            &source,
            &before_root,
            &after_root,
            shukuzo_store::SeedableRandomState::fixed(),
        );
        if let Some(expected_hash) = damaged {
            assert!(matches!(
                diff.next(),
                Some(Err(DiffError::Hash { expected }))
                    if expected == expected_hash
            ));
            assert!(diff.next().is_none());
        } else {
            let expected: Vec<_> = rows
                .iter()
                .map(|(key, value)| Row {
                    child: None,
                    key: key.clone(),
                    value: if !before { Some(StorageBytes::hashed(value.clone())) } else { None },
                })
                .collect();
            assert_eq!(diff.collect::<Result<Vec<_>, _>>().unwrap(), expected);
        }
        assert!(READS.take().is_empty());
    }
    drop(source);
}
