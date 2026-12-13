use shukuzo_core::merkle::StorageBytes;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::trie_types::{TrieDBMutBuilderV0, TrieDBMutBuilderV1};
use sp_trie::{LayoutV1, MemoryDB, Trie as _, TrieDBBuilder, TrieMut as _};
use trie_db::{TrieBuilder, TrieRoot};

use crate::nodes::stored::{self, StoredRow};

#[test]
fn mixed_rows_rebuild_the_sdk_root_and_its_nodes() {
    let mut db = MemoryDB::<BlakeTwo256>::default();
    let mut root = sp_core::H256::default();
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
    let mut rows = vec![
        StoredRow { key: b"alpha".to_vec(), value: StorageBytes::inline(inline) },
        StoredRow { key: b"alphabet".to_vec(), value: StorageBytes::inline(b"short".to_vec()) },
        StoredRow { key: b"beta".to_vec(), value: StorageBytes::hashed(hashed.clone()) },
        StoredRow { key: b"gamma".to_vec(), value: StorageBytes::hashed(hashed) },
    ];
    drop(db);
    let expected = root;
    let mut root = TrieRoot::<LayoutV1<BlakeTwo256>>::default();
    let built = stored::build(rows.clone().into_iter().map(Ok), &mut root).unwrap();
    assert_eq!(built, expected);
    assert_eq!(root.root, Some(expected));

    let mut kept = MemoryDB::<BlakeTwo256>::default();
    let built = {
        let mut builder = TrieBuilder::<LayoutV1<BlakeTwo256>, _>::new(&mut kept);
        stored::build(rows.clone().into_iter().map(Ok), &mut builder).unwrap()
    };
    assert_eq!(built, expected);
    let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&kept, &built).build();
    for StoredRow { key, value: StorageBytes { hashed: _, bytes: value } } in &rows {
        assert_eq!(trie.get(key).unwrap().as_ref(), Some(value));
    }
    rows[2].value.hashed = false;
    let mut root = TrieRoot::<LayoutV1<BlakeTwo256>>::default();
    assert_ne!(stored::build(rows.into_iter().map(Ok), &mut root).unwrap(), expected);
    let mut root = TrieRoot::<LayoutV1<BlakeTwo256>>::default();
    assert_eq!(
        stored::build(core::iter::empty(), &mut root).unwrap(),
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
            stored::build(input, &mut builder)
        } else {
            stored::build(input, &mut root)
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
