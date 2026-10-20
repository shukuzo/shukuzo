use shukuzo_core::merkle::StorageBytes;
mod pages;

use core::iter;
use std::collections::BTreeMap;

use sp_core::traits::Externalities;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, InMemoryBackend, IterArgs, OverlayedChanges};
use sp_storage::{ChildInfo, StateVersion, Storage, StorageChild};

use crate::execution::pool::{ChildKey, Completed, Pool, Response};

/// One iteration's pairs, in order.
type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// A state written under V0, then partly under V1, with shared and distinct child roots.
fn source() -> InMemoryBackend<BlakeTwo256> {
    let data = BTreeMap::from([(b"key".to_vec(), vec![7; 64]), (b"tiny".to_vec(), vec![1])]);
    let storage = Storage {
        top: BTreeMap::from([
            (b"a".to_vec(), vec![2]),
            (b"abc".to_vec(), vec![3; 64]),
            (b"abdef".to_vec(), vec![4; 96]),
            (Vec::new(), vec![5; 40]),
        ]),
        children_default: [b"space".as_slice(), b"alias"]
            .into_iter()
            .map(|key| {
                let child_info = ChildInfo::new_default(key);
                (key.to_vec(), StorageChild { data: data.clone(), child_info })
            })
            .chain([(
                b"other".to_vec(),
                StorageChild {
                    data: BTreeMap::from([
                        (b"key".to_vec(), vec![9; 64]),
                        (b"tiny".to_vec(), vec![2]),
                        (b"twig".to_vec(), vec![3]),
                    ]),
                    child_info: ChildInfo::new_default(b"other"),
                },
            )])
            .collect(),
    };
    let mut backend = InMemoryBackend::<BlakeTwo256>::from((storage, StateVersion::V0));
    backend.insert(
        [(None, vec![(b"abc".to_vec(), Some(vec![8; 64])), (b"b".to_vec(), Some(vec![6; 50]))])],
        StateVersion::V1,
    );
    backend
}

fn completed(store: &crate::Store, source: &InMemoryBackend<BlakeTwo256>) -> Completed {
    let root = *source.root();
    let header = shukuzo_test_support::history::child(store.chain().genesis(), root);
    let pool = Pool::new(store, header, 1 << 20).unwrap();
    pool.insert(&Response::whole(source.backend_storage(), &root).unwrap()).unwrap();
    pool.complete().unwrap()
}

#[test]
fn received_rows_keep_mixed_forms_and_shared_child_roots() {
    let source = source();
    let response = Response::whole(source.backend_storage(), source.root()).unwrap();
    let forms = response
        .main
        .iter()
        .filter(|row| row.key.len() < 6)
        .map(|row| (row.key.clone(), row.value.hashed))
        .collect::<Vec<_>>();
    assert_eq!(
        forms,
        [
            (Vec::new(), false),
            (b"a".to_vec(), false),
            (b"abc".to_vec(), true),
            (b"abdef".to_vec(), false),
            (b"b".to_vec(), true),
        ]
    );
    assert_eq!(response.children.len(), 3);
    assert_eq!(response.children[0], response.children[2]);
    assert_ne!(response.children[0], response.children[1]);
}

#[test]
fn received_state_reads_and_roots_equal_the_sdk_backend() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let source = source();
    let completed = completed(&store, &source);
    let keys = [&b""[..], b"a", b"ab", b"abc", b"b", b"key", b"tiny", b"twig", b"zz"];
    for key in keys {
        assert_eq!(completed.storage(key), source.storage(key), "{key:?}");
        assert_eq!(completed.storage_hash(key), source.storage_hash(key));
        assert_eq!(completed.next_storage_key(key), source.next_storage_key(key));
    }
    for child in [b"alias".as_slice(), b"other", b"space"].map(ChildInfo::new_default) {
        for key in keys {
            assert_eq!(completed.child_storage(&child, key), source.child_storage(&child, key));
            assert_eq!(
                completed.child_storage_hash(&child, key),
                source.child_storage_hash(&child, key)
            );
            assert_eq!(
                completed.next_child_storage_key(&child, key),
                source.next_child_storage_key(&child, key)
            );
        }
        let pairs = |backend: &dyn Fn(IterArgs<'_>) -> Pairs| {
            let mut prefixed = IterArgs::default();
            prefixed.prefix = Some(b"ab");
            let mut after = IterArgs::default();
            after.start_at = Some(b"abc");
            after.start_at_exclusive = true;
            let mut children = IterArgs::default();
            children.child_info = Some(child.clone());
            let mut below = IterArgs::default();
            below.prefix = Some(b"ab");
            below.start_at = Some(b"a");
            let mut below_exclusive = IterArgs::default();
            below_exclusive.prefix = Some(b"ab");
            below_exclusive.start_at = Some(b"a");
            below_exclusive.start_at_exclusive = true;
            let mut inside = IterArgs::default();
            inside.prefix = Some(b"ab");
            inside.start_at = Some(b"abc");
            inside.start_at_exclusive = true;
            let mut child_below = IterArgs::default();
            child_below.child_info = Some(child.clone());
            child_below.prefix = Some(b"t");
            child_below.start_at = Some(b"k");
            let mut child_inside = IterArgs::default();
            child_inside.child_info = Some(child.clone());
            child_inside.prefix = Some(b"t");
            child_inside.start_at = Some(b"tiny");
            [
                IterArgs::default(),
                prefixed,
                after,
                children,
                below,
                below_exclusive,
                inside,
                child_below,
                child_inside,
            ]
            .into_iter()
            .map(backend)
            .collect::<Vec<_>>()
        };
        assert_eq!(
            pairs(&|args| completed.pairs(args).unwrap().map(Result::unwrap).collect()),
            pairs(&|args| source.pairs(args).unwrap().map(Result::unwrap).collect()),
        );
        let main = [(&b"abc"[..], None), (b"new", Some(&[9_u8; 70][..])), (b"a", Some(&[1][..]))];
        let children = [(b"tiny".as_slice(), Some(&[2_u8; 40][..]))];
        for version in [StateVersion::V0, StateVersion::V1] {
            assert_eq!(completed.storage_root(iter::empty(), version).0, *source.root());
            assert_eq!(
                completed
                    .full_storage_root(
                        main.iter().copied(),
                        iter::once((&child, children.iter().copied())),
                        version,
                    )
                    .0,
                source
                    .full_storage_root(
                        main.iter().copied(),
                        iter::once((&child, children.iter().copied())),
                        version,
                    )
                    .0,
            );
            let (received, received_empty, _) =
                completed.child_storage_root(&child, children.iter().copied(), version);
            let (expected, expected_empty, _) =
                source.child_storage_root(&child, children.iter().copied(), version);
            assert_eq!((received, received_empty), (expected, expected_empty));
        }
    }
}

/// A runtime call that writes and then asks for the storage root, as a configuration call may,
/// answers over the received rows as over the SDK's own backend.
#[test]
fn runtime_root_request_over_received_state_equals_the_sdk() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let source = source();
    let completed = completed(&store, &source);
    let child = ChildInfo::new_default(b"space");
    let call = |ext: &mut dyn Externalities| {
        ext.set_storage(b"abdef".to_vec(), vec![1; 80]);
        ext.clear_storage(b"a");
        ext.set_child_storage(&child, b"key".to_vec(), vec![3; 33]);
        ext.storage_root(StateVersion::V1)
    };
    let mut overlay = OverlayedChanges::<BlakeTwo256>::default();
    let received = call(&mut sp_state_machine::Ext::new(&mut overlay, &completed, None));
    let mut overlay = OverlayedChanges::<BlakeTwo256>::default();
    let expected = call(&mut sp_state_machine::Ext::new(&mut overlay, &source, None));
    assert_eq!(received, expected);
}

pub(crate) fn with_database(
    store: &crate::Store,
    header: shukuzo_core::block::Header,
    db: redb::Database,
) -> Pool {
    Pool {
        db,
        writes: store.core().writes.database("reception"),
        header,
        directory: store.pending().unwrap(),
    }
}

#[test]
fn reception_rows_keep_the_tuple_encoding() {
    let root = [7; 32];
    let key = ChildKey { root, key: b"key" };
    let bytes = <ChildKey<'_> as redb::Value>::as_bytes(&key);
    let written = <([u8; 32], &'static [u8]) as redb::Value>::as_bytes(&(root, &b"key"[..]));
    assert_eq!(bytes, written);
    assert_eq!(<ChildKey<'_> as redb::Value>::from_bytes(&bytes), key);
    let name = <([u8; 32], &'static [u8]) as redb::Value>::type_name();
    assert_eq!(<ChildKey<'_> as redb::Value>::type_name(), name);
    let lower = <ChildKey<'_> as redb::Value>::as_bytes(&ChildKey { root, key: b"a" });
    assert_eq!(
        <ChildKey<'_> as redb::Key>::compare(&lower, &bytes),
        <([u8; 32], &'static [u8]) as redb::Key>::compare(&lower, &written),
    );
    for hashed in [false, true] {
        for data in [b"".as_slice(), b"\0value".as_slice(), b"value".as_slice()] {
            let value = StorageBytes { hashed, bytes: data };
            let bytes = <crate::state::MerkleBytes as redb::Value>::as_bytes(&value);
            let written = <(bool, &'static [u8]) as redb::Value>::as_bytes(&(hashed, data));
            assert_eq!(bytes, written);
            assert_eq!(<crate::state::MerkleBytes as redb::Value>::from_bytes(&bytes), value);
        }
    }
    assert_eq!(
        <crate::state::MerkleBytes as redb::Value>::fixed_width(),
        <(bool, &'static [u8]) as redb::Value>::fixed_width(),
    );
    let name = <(bool, &'static [u8]) as redb::Value>::type_name();
    assert_eq!(<crate::state::MerkleBytes as redb::Value>::type_name(), name);
}
