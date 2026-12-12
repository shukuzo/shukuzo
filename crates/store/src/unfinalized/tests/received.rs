use std::path::Path;
use std::sync::Arc;

use shukuzo_core::block::Header;
use sp_core::H256;
use sp_state_machine::{ChildStorageCollection, StorageCollection};
use sp_storage::ChildInfo;

use crate::store::tests::Signed;
use crate::{BlockTrie, Materialized, Store, StoreError};

/// A store at the state of the main key `kept` and the children `a`, `a0` and `ap`, two keys
/// each. Removing the absent main key `:ch` takes `a`'s root row (trie-db 0.30's
/// `remove_inspector`, triedbmut.rs:1372-1375), so `a` is lost.
fn opened(directory: &Path) -> (Header, Arc<Store>) {
    let signed = Signed::bootstrapped(vec![
        (None, vec![(Vec::from(b"kept"), Some(vec![7; 4]))]),
        child(b"a", 1),
        child(b"a0", 2),
        child(b"ap", 3),
    ]);
    let store = signed.open(directory, None);
    (signed.headers[0].clone(), store)
}

/// The child `name` with two keys of `value`.
fn child(name: &[u8], value: u8) -> (Option<ChildInfo>, StorageCollection) {
    (
        Some(ChildInfo::new_default(name)),
        vec![
            (Vec::from(b"key"), Some(vec![value; 4])),
            (Vec::from(b"other"), Some(vec![value; 40])),
        ],
    )
}

/// The main key of the child `name`'s root.
fn root_row(name: &[u8]) -> Vec<u8> {
    ChildInfo::new_default(name).prefixed_storage_key().into_inner()
}

/// Each rewrite canonicalizing would make of received rows refuses the block before its root is
/// compared, and the store keeps its state. A lost child's rows as its source recorded them are
/// exact.
#[test]
fn rows_refuse_every_rewrite() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (parent, store) = opened(directory.path());
    let state = store.state().unwrap();
    let header = shukuzo_test_support::history::child(&parent, H256::zero());
    let inexact = [
        ("a row of the value held", vec![(Vec::from(b"kept"), Some(vec![7; 4]))], Vec::new()),
        (
            "a child's removals omitted while its root row is removed",
            vec![(Vec::from(b":ch"), None), (root_row(b"a"), None)],
            Vec::new(),
        ),
        (
            "a child root row of another value",
            vec![(root_row(b"a0"), Some(vec![9; 32]))],
            vec![changed(b"a0")],
        ),
        ("a missing child root row", Vec::new(), vec![changed(b"a0")]),
        ("a lost child", vec![(Vec::from(b":ch"), None)], Vec::new()),
    ];
    for (case, main, children) in inexact {
        let error = received(&state, &header, main, children).expect_err(case);
        assert!(
            matches!(error, StoreError::InexactBlock { block } if block == header.number),
            "{case}: {error:?}"
        );
    }
    let orphaned = received(&state, &header, vec![(root_row(b"a"), None)], Vec::new()).unwrap_err();
    assert!(matches!(orphaned, StoreError::ChildRootMismatch), "{orphaned:?}");
    let removed = vec![(Vec::from(b"key"), None), (Vec::from(b"other"), None)];
    let unrooted =
        received(&state, &header, vec![(root_row(b"a"), None)], vec![(Vec::from(b"a"), removed)])
            .unwrap_err();
    assert!(
        matches!(unrooted, StoreError::StateRootMismatch { block: _, found: _ }),
        "{unrooted:?}"
    );
    assert_eq!(store.state().unwrap().root(), state.root());
}

/// The block of `header`'s rows `main` and `children` over `state`, dropped once it materializes.
fn received(
    state: &BlockTrie,
    header: &Header,
    main: StorageCollection,
    children: ChildStorageCollection,
) -> Result<(), StoreError> {
    Materialized::received(state, header.clone(), main, children).map(drop)
}

/// The child `name` with its key changed.
fn changed(name: &[u8]) -> (Vec<u8>, StorageCollection) {
    (Vec::from(name), vec![(Vec::from(b"key"), Some(vec![9; 4]))])
}

/// A received row of another value than its source's gives another root, which the header
/// refuses; the source's rows materialize.
#[test]
fn rows_of_another_value_refuse_the_root() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (parent, store) = opened(directory.path());
    let state = store.state().unwrap();
    let unrooted = shukuzo_test_support::history::child(&parent, H256::zero());
    let Some(StoreError::StateRootMismatch { block: _, found: root }) =
        Materialized::received(&state, unrooted, rows(8), Vec::new()).err()
    else {
        panic!("a header of another root refuses the block");
    };
    let header = shukuzo_test_support::history::child(&parent, root);
    let error = Materialized::received(&state, header.clone(), rows(9), Vec::new()).err().unwrap();
    assert!(
        matches!(error, StoreError::StateRootMismatch { block: _, found } if found != root),
        "{error:?}"
    );
    let block = Materialized::received(&state, header.clone(), rows(8), Vec::new()).unwrap();
    assert_eq!(block.header, header);
}

/// The main key `kept` at `value`.
fn rows(value: u8) -> StorageCollection {
    vec![(Vec::from(b"kept"), Some(vec![value; 4]))]
}
