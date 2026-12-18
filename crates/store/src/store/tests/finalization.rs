use core::slice;
use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::{DecodeAll as _, Encode};
use redb::{ReadableDatabase as _, ReadableTable as _, ReadableTableMetadata as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_consensus_grandpa::AuthoritySetHardFork;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_test_support::justification;
use sp_blockchain::HeaderBackend as _;
use sp_core::Pair as _;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_storage::{ChildInfo, StateVersion};

use crate::chain::tests::chain;
use crate::generation::Direction;
use crate::state::held::Trie;
use crate::{Store, StoreError, Unfinalized, nodes};

const BLOCKS_PER_FILE: u32 = 32;

fn open(
    path: &Path,
    hard_forks: &[AuthoritySetHardFork<shukuzo_core::block::Block>],
) -> Arc<Store> {
    crate::testing::open(
        path,
        chain(hard_forks),
        Some(crate::pruning::Pruning::default()),
        crate::sync::testing::observed,
    )
}

/// The roots of the tries of every block the store holds in memory, its held blocks' and its
/// undrained generations', each with its block number, in a canonical order: the tries a store
/// derives at open equal those its imports built.
pub(crate) fn heads(store: &Store) -> Vec<u8> {
    let generations = store.overlay.read().generations.clone();
    let mut heads = generations
        .iter()
        .flat_map(|crate::store::LiveGeneration { ordinal: _, blocks: _, generation }| {
            generation.handles()
        })
        .chain(store.tree.read().handles())
        .map(|handle| {
            let head = handle.head().expect("a block over a held parent has tries");
            let children: Vec<_> =
                head.children.iter().map(|(key, trie)| (key, trie.root())).collect();
            (handle.number(), head.main.root(), children).encode()
        })
        .collect::<Vec<_>>();
    heads.sort_unstable();
    heads.encode()
}

macro_rules! rows {
    ($read:ident, $table:expr) => {
        $read
            .open_table($table)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.value().encode(), value.value().encode())
            })
            .collect::<Vec<_>>()
            .encode()
    };
}

macro_rules! flat {
    ($stated:ident, $tables:expr) => {
        crate::state::flat::tests::facts(&$stated, $tables)
            .0
            .into_iter()
            .map(|(key, fact)| (key, format!("{fact:?}")))
            .collect::<Vec<_>>()
            .encode()
    };
}

/// The rows two stores holding the same history share.
pub(crate) fn snapshot(store: &Store) -> Vec<Vec<u8>> {
    let read = store.core.db.begin_read().unwrap();
    let stated = store.core.state.begin_read().unwrap();
    vec![
        flat!(stated, crate::state::flat::MAIN),
        flat!(stated, crate::state::flat::CHILDREN),
        rows!(read, crate::block::BLOCKS),
        rows!(read, crate::changes::CHANGES),
        rows!(read, crate::changes::ORDER),
        heads(store),
        store.core.published.load().published.drained_merkle.encode(),
        rows!(read, crate::store::DRAINED),
        rows!(read, crate::store::FILES),
        rows!(read, crate::store::RESUME),
        rows!(read, crate::store::METADATA),
        rows!(read, crate::store::CHAIN),
        store.core.published.load().published.merkle.encode(),
        rows!(read, crate::store::blockchain::AUX),
        rows!(read, crate::store::KEY_LOOKUP),
        rows!(read, crate::block::BODIES),
        rows!(read, crate::code::history::IDENTITIES),
        rows!(read, <crate::code::history::HeapPages as crate::code::history::Family>::TABLE),
    ]
}

#[test]
fn commits_in_one_transaction() {
    let directory = shukuzo_test_utils::directory::scratch();
    let child = ChildInfo::new_default(b"child");
    let child_key = child.prefixed_storage_key();
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let initial_children =
        vec![(b"a".to_vec(), Some(vec![5; 64])), (b"b".to_vec(), Some(vec![6; 64]))];
    sdk.insert(
        vec![
            (
                None,
                vec![
                    (
                        sp_storage::well_known_keys::CODE.to_vec(),
                        Some(crate::store::tests::runtime_code()),
                    ),
                    (vec![1; 33], Some(vec![9; 64])),
                    (vec![2; 33], Some(vec![11; 8])),
                    (vec![4; 33], Some(vec![14; 8])),
                    (b"short".to_vec(), Some(vec![7; 48])),
                ],
            ),
            (Some(child.clone()), initial_children.clone()),
        ],
        StateVersion::V0,
    );
    let header0 = Header {
        number: BLOCKS_PER_FILE - 2,
        parent_hash: sp_core::H256::zero(),
        state_root: *sdk.root(),
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: Default::default(),
    };
    let mut rows = sdk
        .pairs(Default::default())
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            Ok(crate::Row { child: None, key, value: StorageBytes::inline(value) })
        })
        .collect::<Vec<_>>();
    for (key, value) in initial_children {
        rows.push(Ok(crate::Row {
            child: Some(child.clone()),
            key,
            value: StorageBytes::inline(value.unwrap()),
        }));
    }
    let changes1 = vec![
        (vec![1; 33], Some(vec![10; 64])),
        (vec![2; 33], None),
        (vec![3; 33], Some(vec![12; 40])),
        (vec![4; 33], Some(vec![14; 8])),
        (b"short".to_vec(), Some(vec![7; 48])),
    ];
    let children1 = vec![(
        child.storage_key().to_vec(),
        vec![(b"a".to_vec(), None), (b"c".to_vec(), Some(vec![13; 64]))],
    )];
    sdk.insert(
        vec![(None, changes1.clone()), (Some(child.clone()), children1[0].1.clone())],
        StateVersion::V1,
    );
    let body1 = vec![
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![1; 64])).unwrap(),
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![2; 5])).unwrap(),
    ];
    let header1 = Header {
        number: header0.number + 1,
        parent_hash: header0.hash(),
        state_root: *sdk.root(),
        extrinsics_root: BlakeTwo256::ordered_trie_root(
            body1.iter().map(Encode::encode).collect(),
            StateVersion::V0,
        ),
        digest: shukuzo_test_support::history::digest(u64::from(header0.number) + 1),
    };
    let child_root1 = sdk.storage(child_key.as_slice()).unwrap().unwrap();
    let changes2 = vec![(vec![1; 33], Some(vec![14; 64])), (vec![3; 33], None)];
    let children2 =
        vec![(child.storage_key().to_vec(), vec![(b"b".to_vec(), None), (b"c".to_vec(), None)])];
    sdk.insert(
        vec![(None, changes2.clone()), (Some(child.clone()), children2[0].1.clone())],
        StateVersion::V1,
    );
    let body2 = [
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![3; 80])).unwrap(),
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![4; 16])).unwrap(),
    ];
    let header2 = Header {
        number: header1.number + 1,
        parent_hash: header1.hash(),
        state_root: *sdk.root(),
        extrinsics_root: BlakeTwo256::ordered_trie_root(
            body2.iter().map(Encode::encode).collect(),
            StateVersion::V0,
        ),
        digest: shukuzo_test_support::history::digest(u64::from(header1.number) + 1),
    };
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let hard_forks = vec![
        AuthoritySetHardFork::<shukuzo_core::block::Block> {
            set_id: 0,
            block: (header0.hash(), header0.number),
            authorities: vec![(key.public().into(), 1)],
            last_finalized: None,
        },
        AuthoritySetHardFork::<shukuzo_core::block::Block> {
            set_id: 1,
            block: (header2.hash(), header2.number),
            authorities: vec![(key.public().into(), 1)],
            last_finalized: None,
        },
    ];
    let store = open(directory.path(), &hard_forks);
    let mut authority = store.chain().authority_set();

    let finalized0 = authority.advance(slice::from_ref(&header0), None).unwrap().unwrap();
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(rows.into_iter(), finalized0.header(), None)
    }
    .unwrap();
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(header0.number..=header0.number));
    }
    let closed =
        store.core.db.begin_read().unwrap().open_table(crate::store::FILES).unwrap().len().unwrap();
    let justification = justification::justification(&header1, slice::from_ref(&key), 9, 0);
    let finalized1 = authority
        .advance(slice::from_ref(&header1), Some(&Encode::encode(&justification)[..]))
        .unwrap()
        .unwrap();
    let finalized2 = authority.advance(slice::from_ref(&header2), None).unwrap().unwrap();
    let first =
        || Unfinalized::new(header1.clone(), changes1.clone(), children1.clone(), StateVersion::V1);
    let second =
        || Unfinalized::new(header2.clone(), changes2.clone(), children2.clone(), StateVersion::V1);
    let empty_directory = shukuzo_test_utils::directory::scratch();
    let block = crate::Materialized::try_new(&store.state().unwrap(), first()).unwrap();
    assert!(matches!(
        open(empty_directory.path(), &hard_forks).commit(
            block,
            body1.encode(),
            finalized1.justification()
        ),
        Err(StoreError::MissingHead)
    ));

    let before = snapshot(&store);
    assert_eq!(store.state().unwrap().storage(&[1; 33]).unwrap(), Some(vec![9; 64]));
    {
        let held =
            crate::unfinalized::Materialized::try_new(&store.state().unwrap(), first()).unwrap();
        let cache = nodes::tests::snapshot(&store.nodes);
        let live = store.core.published.load_full();
        let (overlay, replacement) =
            store.overlay.read().prepare(slice::from_ref(&held.overlay)).unwrap();
        let write = store.core.db.begin_write().unwrap();
        crate::block::insert(
            &mut write.open_table(crate::block::BLOCKS).unwrap(),
            &mut write.open_table(crate::block::BODIES).unwrap(),
            &finalized1.hash(),
            finalized1.header(),
            Some(&(StateVersion::V0, body1.encode().as_slice())),
            finalized1
                .justification()
                .map(|proof| (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof)),
            crate::block::FINALIZED,
        )
        .unwrap();
        crate::changes::insert(
            &mut write.open_table(crate::changes::CHANGES).unwrap(),
            &crate::block::Key { number: header1.number, hash: finalized1.hash().0 },
            Some((StateVersion::V0, &held.changes)),
        )
        .unwrap();
        let _ = write
            .open_table(crate::store::RESUME)
            .unwrap()
            .insert(0, (header1.number, finalized1.hash().0))
            .unwrap();
        let mut authorities = store.authority_set();
        let _ = authorities.append(&finalized1).unwrap();
        authorities.write(&write, crate::store::Recorder::Client).unwrap();
        store.replace_authorities(authorities);
        let published = store.core.published.load_full();
        let read = &published.read;
        let committed_number = published.published.committed.map(|head| head.number());
        let committed = crate::finality::at(
            &store,
            crate::finality::HeaderTables {
                blocks: &read.open_table(crate::block::BLOCKS).unwrap(),
                published: &published.published,
            },
            committed_number.unwrap(),
            committed_number,
        )
        .unwrap()
        .unwrap();
        assert_eq!(committed.header(), finalized0.header());
        drop(committed);
        assert_eq!(store.authority_set().head().unwrap().header(), finalized1.header());
        // Restore the test store's exact publication before checking transaction atomicity.
        store.core.published.store(Arc::clone(&live));
        assert_eq!(
            write.open_table(crate::store::RESUME).unwrap().get(0).unwrap().unwrap().value().0,
            header1.number
        );
        assert!(
            write
                .open_table(crate::block::BLOCKS)
                .unwrap()
                .get(crate::block::Key { number: header1.number, hash: header1.hash().0 })
                .unwrap()
                .is_some()
        );
        assert!(
            write
                .open_table(crate::changes::CHANGES)
                .unwrap()
                .get(crate::block::Key { number: header1.number, hash: finalized1.hash().0 })
                .unwrap()
                .unwrap()
                .value()
                .is_some()
        );
        drop(write);
        drop((replacement, overlay));
        assert!(Arc::ptr_eq(&live, &store.core.published.load_full()));
        assert!(store.overlay.read().generations.is_empty());
        assert_eq!(snapshot(&store), before);
        assert!(cache == nodes::tests::snapshot(&store.nodes));
        assert_eq!(store.authority_set().head().unwrap().header(), &header0);
    }
    {
        let _import = store.import_lock().write();
        let block = crate::Materialized::try_new(&store.state().unwrap(), first()).unwrap();
        store.commit(block, body1.encode(), finalized1.justification())
    }
    .unwrap();
    assert_eq!(store.state().unwrap().merkle().unwrap().root(), header1.state_root);
    assert_eq!(snapshot(&store)[..2], before[..2]);
    assert_eq!(store.state().unwrap().storage(&[1; 33]).unwrap(), Some(vec![10; 64]));
    assert_eq!(store.state().unwrap().storage(&[2; 33]).unwrap(), None);
    {
        let read = store.core.db.begin_read().unwrap();
        let blocks = read.open_table(crate::block::BLOCKS).unwrap();
        let row = blocks
            .get(crate::block::Key { number: header1.number, hash: header1.hash().0 })
            .unwrap()
            .unwrap();
        let crate::block::Row { mut header, body, proofs: proof, revision: _ } = row.value();
        let stored_body = crate::block::tests::body(
            &read.open_table(crate::block::BODIES).unwrap(),
            &crate::block::Key { number: header1.number, hash: header1.hash().0 },
        )
        .unwrap()
        .unwrap();
        assert_eq!(Header::decode_all(&mut header).unwrap(), header1);
        assert_eq!(
            (crate::block::version(body), stored_body),
            (Some(StateVersion::V0), body1.clone())
        );
        assert_eq!(
            crate::block::tests::justification(proof, store.appended()).unwrap(),
            Some(justification::encode(justification))
        );
        let published = store.core.published.load_full();
        let branch = published.published.branch_at(header1.number);
        let change = |key: &[u8]| {
            let place = branch.get(Trie::Main, key)?;
            let value = crate::generation::value(branch.changes(place), place.item());
            Some((place.number(), value.map(StorageBytes::into_owned)))
        };
        assert_eq!(change(&[2; 33]), Some((header1.number, None)));
        assert_eq!(change(&[4; 33]), None, "an equal source write leaves no row");
        assert_eq!(
            change(b"short"),
            Some((header1.number, Some(StorageBytes::hashed(vec![7; 48]))))
        );
        let stated = store.core.state.begin_read().unwrap();
        let fact = crate::state::flat::tests::fact(
            &stated,
            crate::state::flat::CHILDREN,
            (child_key.as_slice(), b"b".as_slice()),
        );
        assert_eq!(fact.unwrap().value, Some(StorageBytes::inline(vec![6; 64])));
        assert_eq!(read.open_table(crate::store::FILES).unwrap().len().unwrap(), closed);
        assert_eq!(
            read.open_table(crate::store::RESUME).unwrap().get(0).unwrap().unwrap().value(),
            (header1.number, header1.hash().to_fixed_bytes())
        );
    }
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(header1.number..=header1.number));
        let closing = store.closing.lock();
        let frozen = store.overlay.read().frozen().next().unwrap();
        assert_eq!(store.core.published.load().published.drained(), header0.number);
        assert_eq!(
            frozen
                .generation
                .ordered_next(
                    Some(&Entry::Main(Entry::of(&[2; 33]).into_owned())),
                    Some(&[2; 33]),
                    header1.number..=header1.number,
                    None,
                    Direction::Forward,
                    |key, block, value| {
                        assert_eq!(key, &[2; 33]);
                        assert_eq!(value, None);
                        Ok(block)
                    },
                )
                .unwrap(),
            crate::generation::tests::Lookup::Found(header1.number)
        );
        drop(frozen);
        assert!(store.drain(&closing, None).unwrap());
        assert_eq!(store.core.published.load().published.drained(), header1.number);
    }
    let closed =
        store.core.db.begin_read().unwrap().open_table(crate::store::FILES).unwrap().len().unwrap();
    let committed = snapshot(&store);
    // reason: over the committed block its own rows change nothing, which only the crate's
    // canonicalizing build keeps, so the commit's parent check is what refuses the block.
    let replayed = crate::Materialized::try_new(&store.state().unwrap(), first()).unwrap();
    assert!(matches!({
            let _import = store.import_lock().write();
            store.commit(replayed, body1.encode(), finalized1.justification())
        }, Err(StoreError::ParentMismatch { block }) if block == header1.number));
    assert_eq!(snapshot(&store), committed);
    let mut wrong = changes2.clone();
    wrong.push((vec![4; 33], Some(vec![99; 40])));
    assert!(matches!(
            crate::Materialized::try_new(&store.state().unwrap(), Unfinalized::new(header2.clone(), wrong, children2.clone(), StateVersion::V1)),
        Err(StoreError::StateRootMismatch { block, found }) if block == header2.number && found != header2.state_root));
    assert_eq!(snapshot(&store), committed);
    assert!(matches!({
            let _import = store.import_lock().write();
            let block = crate::Materialized::try_new(&store.state().unwrap(), second()).unwrap();
            store.commit(block, body2[..1].encode(), finalized2.justification())
        }, Err(StoreError::ExtrinsicsRootMismatch { block, found }) if block == header2.number && found != header2.extrinsics_root));
    assert_eq!(snapshot(&store), committed);
    let child_root = vec![(child_key.to_vec(), Some(vec![42; 32]))];
    let result =
        crate::Materialized::received(&store.state().unwrap(), header2.clone(), child_root, vec![]);
    assert!(matches!(result, Err(StoreError::ChildRootMismatch)));
    assert_eq!(store.state().unwrap().storage(child_key.as_slice()).unwrap(), Some(child_root1));
    assert_eq!(snapshot(&store), committed);
    {
        let _import = store.import_lock().write();
        let block = crate::Materialized::try_new(&store.state().unwrap(), second()).unwrap();
        store.commit(block, body2.as_slice().encode(), finalized2.justification())
    }
    .unwrap();
    {
        assert_eq!(snapshot(&store)[..2], committed[..2]);
        let state = store.state().unwrap();
        assert_eq!(state.merkle().unwrap().root(), header2.state_root);
        for row in sdk.pairs(Default::default()).unwrap() {
            let (key, value) = row.unwrap();
            assert_eq!(state.storage(&key).unwrap(), Some(value));
        }
        assert_eq!(state.storage(child_key.as_slice()).unwrap(), None);
        let read = store.core.db.begin_read().unwrap();
        assert_eq!(
            read.open_table(crate::block::BLOCKS)
                .unwrap()
                .get(crate::block::Key { number: header2.number, hash: header2.hash().0 })
                .unwrap()
                .unwrap()
                .value()
                .proofs,
            None
        );
        let published = store.core.published.load_full();
        let wanted = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
        let removed = published
            .sources
            .iter()
            .flat_map(|(_, _, source)| source.changes())
            .find(|changes| changes.number() == header2.number)
            .and_then(|changes| {
                let row = changes.merkle_rows().find(|row| row.key == wanted)?;
                Some((changes.number(), row.value.map(StorageBytes::into_owned)))
            });
        assert_eq!(removed, Some((header2.number, None)));
        assert_eq!(read.open_table(crate::store::FILES).unwrap().len().unwrap(), closed);
    }
    let header3 = shukuzo_test_support::history::child(&header2, header2.state_root);
    let justification = justification::justification(&header3, slice::from_ref(&key), 10, 1);
    let finalized3 = authority
        .advance(slice::from_ref(&header3), Some(&Encode::encode(&justification)[..]))
        .unwrap()
        .unwrap();
    {
        let _import = store.import_lock().write();
        store.commit(
            crate::Materialized::received(&store.state().unwrap(), header3.clone(), vec![], vec![])
                .unwrap(),
            shukuzo_test_support::history::empty_body(),
            finalized3.justification(),
        )
    }
    .unwrap();
    {
        let read = store.core.db.begin_read().unwrap();
        let row = read
            .open_table(crate::changes::CHANGES)
            .unwrap()
            .get(crate::block::Key { number: header3.number, hash: header3.hash().0 })
            .unwrap()
            .unwrap();
        let (_, changes) = crate::changes::Changes::read(row.value().unwrap()).unwrap();
        assert!(changes.main().is_empty());
        assert_eq!(changes.children_len(), 0);
        assert_eq!(changes.merkle_len(), 0);
        let blocks = read.open_table(crate::block::BLOCKS).unwrap();
        for header in [&header2, &header3] {
            assert!(
                blocks
                    .get(crate::block::Key { number: header.number, hash: header.hash().0 })
                    .unwrap()
                    .is_some()
            );
        }
        assert_eq!(store.header(header0.hash()).unwrap(), Some(header0.clone()));
        assert_eq!(
            read.open_table(crate::store::RESUME).unwrap().get(0).unwrap().unwrap().value(),
            (header3.number, header3.hash().to_fixed_bytes())
        );
    }
    let committed = snapshot(&store);
    drop(store);
    let reopened = open(directory.path(), &hard_forks);
    assert_eq!(snapshot(&reopened), committed);
    assert_eq!(reopened.state().unwrap().merkle().unwrap().root(), header2.state_root);
    // The range's close applies header1's rows.
    reopened.close_all().unwrap();
    {
        let read = reopened.core.state.begin_read().unwrap();
        // A deleted child key keeps its grave while kept files hold its history.
        let (children, _) = crate::state::flat::tests::facts(&read, crate::state::flat::CHILDREN);
        assert_eq!(children.values().filter(|fact| fact.value.is_some()).count(), 2);
        assert_eq!(children.len(), 3);
        let main = |key: &[u8]| {
            crate::state::flat::tests::fact(&read, crate::state::flat::MAIN, key).unwrap().value
        };
        assert_eq!(main(&[1; 33]), Some(StorageBytes::hashed(vec![10; 64])));
        assert_eq!(main(b"short"), Some(StorageBytes::hashed(vec![7; 48])));
    }

    // The SDK client's finality operation commits the route it marks, with the operation's
    // auxiliary writes, in one transaction: a block of it that cannot commit leaves every block
    // and write of it uncommitted, and the blocks stay held.
    let chain = crate::store::backend::tests::Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let first = chain.headers[0].clone();
    let body = vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![6; 3])).unwrap()];
    let (header1, changes1) = chain.child(&store, &first, (b"a", vec![1; 40]), &body);
    crate::store::backend::tests::import(
        &store,
        &header1,
        changes1,
        body.clone(),
        NewBlockState::Best,
    )
    .unwrap();
    let (header2, changes2) = chain.child(&store, &header1, (b"a", vec![2; 40]), &body);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, header2.parent_hash).unwrap();
    crate::store::backend::tests::update_storage(
        &mut operation,
        changes2.clone(),
        Vec::new(),
        StateVersion::V1,
    )
    .unwrap();
    operation.set_block_data(header2.clone(), None, None, None, NewBlockState::Best).unwrap();
    store.commit_operation(operation).unwrap();
    let before = snapshot(&store);
    let aux = vec![(b"set".to_vec(), Some(b"enacted".to_vec()))];
    let refused = sp_blockchain::Error::from(
        crate::store::backend::tests::finalize(
            &store,
            &[&header1, &header2],
            chain.justify(&header2),
            aux.clone(),
        )
        .unwrap_err(),
    )
    .to_string();
    assert_eq!(
        refused,
        sp_blockchain::Error::from(StoreError::InvalidBlock { hash: header2.hash() }).to_string()
    );
    assert_eq!(snapshot(&store), before);
    assert_eq!(sc_client_api::backend::AuxStore::get_aux(&*store, b"set").unwrap(), None);
    assert_eq!(store.info().finalized_hash, first.hash());
    assert_eq!(store.header(header1.hash()).unwrap(), Some(header1.clone()));
    crate::store::backend::tests::import(&store, &header2, changes2, body, NewBlockState::Best)
        .unwrap();
    crate::store::backend::tests::finalize(
        &store,
        &[&header1, &header2],
        chain.justify(&header2),
        aux,
    )
    .unwrap();
    let read = store.core.db.begin_read().unwrap();
    assert_eq!(
        read.open_table(crate::store::RESUME).unwrap().get(0).unwrap().unwrap().value(),
        (header2.number, header2.hash().to_fixed_bytes())
    );
    for header in [&header1, &header2] {
        assert!(
            read.open_table(crate::block::BLOCKS)
                .unwrap()
                .get(crate::block::Key { number: header.number, hash: header.hash().0 })
                .unwrap()
                .is_some()
        );
    }
    assert_eq!(
        read.open_table(crate::store::blockchain::AUX)
            .unwrap()
            .get(b"set".as_slice())
            .unwrap()
            .map(|value| value.value().to_vec()),
        Some(b"enacted".to_vec())
    );
}

#[test]
fn later_finality_links_are_refused_without_writes() {
    let chain = crate::store::tests::Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let parent = &chain.headers[0];
    let first = shukuzo_test_support::history::child(parent, parent.state_root);
    let second = shukuzo_test_support::history::child(&first, first.state_root);
    let third = shukuzo_test_support::history::child(&second, second.state_root);
    for header in [&first, &second, &third] {
        crate::store::backend::tests::import(
            &store,
            header,
            Vec::new(),
            Vec::new(),
            NewBlockState::Best,
        )
        .unwrap();
    }
    let before = (snapshot(&store), store.info(), store.revision(), store.appended());
    let published = store.core.published.load_full();
    let aux = vec![(b"route".to_vec(), Some(b"complete".to_vec()))];
    assert_eq!(sc_client_api::backend::AuxStore::get_aux(&*store, b"route").unwrap(), None);
    let error = sp_blockchain::Error::from(
        crate::store::backend::tests::finalize(
            &store,
            &[&first, &third],
            chain.justify(&third),
            aux.clone(),
        )
        .unwrap_err(),
    );
    assert!(matches!(
        error,
        sp_blockchain::Error::NonSequentialFinalization(message)
            if message == format!(
                "Last finalized {:?} not parent of {:?}",
                first.hash(), third.hash()
            )
    ));
    assert_eq!((snapshot(&store), store.info(), store.revision(), store.appended()), before);
    assert!(Arc::ptr_eq(&store.core.published.load_full(), &published));
    assert_eq!(sc_client_api::backend::AuxStore::get_aux(&*store, b"route").unwrap(), None);
    crate::store::backend::tests::finalize(
        &store,
        &[&first, &second, &third],
        chain.justify(&third),
        aux,
    )
    .unwrap();
    assert_eq!(store.info().finalized_hash, third.hash());
    assert_eq!(
        sc_client_api::backend::AuxStore::get_aux(&*store, b"route").unwrap(),
        Some(b"complete".to_vec())
    );
}
