use crate::nodes::stored::{StoredRow, build};
use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::trie_types::{TrieDBMutBuilderV0, TrieDBMutBuilderV1};
use sp_trie::{LayoutV1, MemoryDB, Trie as _, TrieDBBuilder, TrieMut as _};
use trie_db::{TrieBuilder, TrieRoot};

/// A state whose long values were written under V0 and V1: the same key set, each value in the
/// form the SDK left it.
fn mixed() -> (MemoryDB<BlakeTwo256>, H256, Vec<StoredRow>) {
    let mut db = MemoryDB::<BlakeTwo256>::default();
    let mut root = H256::default();
    let inline = vec![7_u8; 40];
    let hashed = vec![9_u8; 40];
    {
        let mut trie = TrieDBMutBuilderV0::new(&mut db, &mut root).build();
        let _ = trie.insert(b"alpha", &inline).unwrap();
        let _ = trie.insert(b"alphabet", b"short").unwrap();
        let _ = trie.insert(b"beta", &inline).unwrap();
    }
    {
        let mut trie = TrieDBMutBuilderV1::from_existing(&mut db, &mut root).build();
        let _ = trie.insert(b"beta", &hashed).unwrap();
        let _ = trie.insert(b"gamma", &hashed).unwrap();
    }
    let rows = vec![
        StoredRow { key: b"alpha".to_vec(), value: StorageBytes::inline(inline) },
        StoredRow { key: b"alphabet".to_vec(), value: StorageBytes::inline(b"short".to_vec()) },
        StoredRow { key: b"beta".to_vec(), value: StorageBytes::hashed(hashed.clone()) },
        StoredRow { key: b"gamma".to_vec(), value: StorageBytes::hashed(hashed) },
    ];
    (db, root, rows)
}

#[test]
fn mixed_rows_rebuild_the_sdk_root_and_its_nodes() {
    let (_, expected, rows) = mixed();
    let mut root = TrieRoot::<LayoutV1<BlakeTwo256>>::default();
    let built = build(rows.clone().into_iter().map(Ok), &mut root).unwrap();
    assert_eq!(built, expected);
    assert_eq!(root.root, Some(expected));

    let mut kept = MemoryDB::<BlakeTwo256>::default();
    let built = {
        let mut builder = TrieBuilder::<LayoutV1<BlakeTwo256>, _>::new(&mut kept);
        build(rows.clone().into_iter().map(Ok), &mut builder).unwrap()
    };
    assert_eq!(built, expected);
    let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&kept, &built).build();
    for StoredRow { key, value: StorageBytes { hashed: _, bytes: value } } in &rows {
        assert_eq!(trie.get(key).unwrap().as_ref(), Some(value));
    }
}

#[test]
fn a_value_in_the_wrong_form_changes_the_root() {
    let (_, expected, mut rows) = mixed();
    rows[2].value.hashed = false;
    let mut root = TrieRoot::<LayoutV1<BlakeTwo256>>::default();
    assert_ne!(build(rows.into_iter().map(Ok), &mut root).unwrap(), expected);
}

#[test]
fn empty_rows_have_the_empty_trie_root() {
    let mut root = TrieRoot::<LayoutV1<BlakeTwo256>>::default();
    assert_eq!(
        build(core::iter::empty(), &mut root).unwrap(),
        shukuzo_core::merkle::EMPTY_TRIE_ROOT
    );
}

#[test]
fn interrupted_stored_rows_preserve_the_first_error_without_writing() {
    use crate::{ErrorKind, StoreError};
    use core::cell::Cell;

    for keep_nodes in [false, true] {
        let failure = StoreError::Read(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "interrupted stored rows",
        ));
        let consumed = Cell::new(0);
        let input = core::iter::once(Ok(StoredRow {
            key: b"alpha".to_vec(),
            value: StorageBytes::hashed(vec![7; 64]),
        }))
        .chain(core::iter::once(Err(failure)))
        .chain(core::iter::once_with(|| {
            panic!("stored trie requested a row after the input error")
        }))
        .inspect(|_| consumed.set(consumed.get() + 1));
        let mut root = TrieRoot::<LayoutV1<BlakeTwo256>>::default();
        let mut kept = MemoryDB::<BlakeTwo256>::default();
        let before = kept.keys();
        let result = if keep_nodes {
            let mut builder = TrieBuilder::<LayoutV1<BlakeTwo256>, _>::new(&mut kept);
            build(input, &mut builder)
        } else {
            build(input, &mut root)
        };
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Backend);
        let StoreError::Read(cause) = error else { panic!("{error:?}") };
        assert_eq!(cause.kind(), std::io::ErrorKind::UnexpectedEof);
        assert_eq!(cause.to_string(), "interrupted stored rows");
        assert_eq!(consumed.get(), 2);
        assert_eq!(root.root, None);
        assert_eq!(kept.keys(), before);
    }
}
