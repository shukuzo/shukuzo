use core::ops::Bound;
use shukuzo_core::merkle::StorageBytes;
use std::collections::BTreeMap;

use shukuzo_core::block::Header;
use shukuzo_test_support::spec;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_storage::{ChildInfo, StateVersion};

use crate::Unfinalized;
use crate::store::tests::open;

#[test]
fn head_read_merges_pending_writes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let child = ChildInfo::new_default(b"child");
    let sibling = ChildInfo::new_default(b"sibling");
    let key = |suffix| [[7; 32].as_slice(), &[suffix]].concat();
    let initial = vec![
        (sp_storage::well_known_keys::CODE.to_vec(), Some(crate::store::tests::runtime_code())),
        (key(1), Some(vec![1; 64])),
        (key(3), Some(vec![3; 64])),
        (key(5), Some(vec![5; 64])),
        (b"short".to_vec(), Some(vec![8; 64])),
    ];
    let child_initial = vec![
        (key(1), Some(vec![11; 64])),
        (key(2), Some(vec![12; 64])),
        (key(5), Some(vec![15; 64])),
    ];
    let top = [
        vec![
            (key(1), Some(vec![21; 64])),
            (key(2), Some(Vec::new())),
            (key(3), None),
            (b"short".to_vec(), Some(vec![8; 64])),
        ],
        vec![(key(1), Some(vec![31; 32])), (key(2), None), (key(3), Some(vec![33; 80]))],
    ];
    let children = [
        vec![(key(1), None), (key(2), Some(vec![22; 64])), (key(4), Some(Vec::new()))],
        vec![(key(1), Some(vec![31; 80])), (key(2), None)],
    ];
    let versions = [StateVersion::V1, StateVersion::V0];
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(
        vec![
            (None, initial),
            (Some(child.clone()), child_initial),
            (Some(sibling.clone()), vec![(key(1), Some(vec![42]))]),
        ],
        StateVersion::V0,
    );
    let mut headers = vec![Header {
        number: u32::MAX - 2,
        parent_hash: sp_core::H256::zero(),
        state_root: *sdk.root(),
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: Default::default(),
    }];
    let mut bootstrap = sdk
        .pairs(Default::default())
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            Ok(crate::Row { child: None, key, value: StorageBytes::inline(value) })
        })
        .collect::<Vec<_>>();
    for namespace in [&child, &sibling] {
        for suffix in 0..=6 {
            if let Some(value) = sdk.child_storage(namespace, &key(suffix)).unwrap() {
                bootstrap.push(Ok(crate::Row {
                    child: Some(namespace.clone()),
                    key: key(suffix),
                    value: StorageBytes::inline(value),
                }));
            }
        }
    }
    let mut expected = Vec::new();
    for index in 0..2 {
        sdk.insert(
            vec![(None, top[index].clone()), (Some(child.clone()), children[index].clone())],
            versions[index],
        );
        expected.push((
            sdk.pairs(Default::default()).unwrap().map(Result::unwrap).collect::<BTreeMap<_, _>>(),
            (0..=6)
                .filter_map(|suffix| {
                    sdk.child_storage(&child, &key(suffix))
                        .unwrap()
                        .map(|value| (key(suffix), value))
                })
                .collect::<BTreeMap<_, _>>(),
        ));
        headers.push(Header {
            number: u32::MAX - 1 + index as u32,
            parent_hash: headers[index].hash(),
            state_root: *sdk.root(),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
            digest: Default::default(),
        });
    }
    let hard_forks = headers
        .iter()
        .enumerate()
        .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
        .collect::<Vec<_>>();

    let store = open(directory.path(), &hard_forks);
    let mut authority = store.chain().authority_set();
    let finalized = authority.advance(core::slice::from_ref(&headers[0]), None).unwrap().unwrap();
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(bootstrap.into_iter(), &finalized, None)
    }
    .unwrap();
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(headers[0].number..=headers[0].number));
    }
    let initial_state = store.state().unwrap();
    assert_eq!(initial_state.merkle().unwrap().root(), headers[0].state_root);
    assert_eq!(initial_state.storage(&key(1)).unwrap(), Some(vec![1; 64]));
    drop(initial_state);
    for index in 0..2 {
        let finalized =
            authority.advance(core::slice::from_ref(&headers[index + 1]), None).unwrap().unwrap();
        let block = || {
            let mut block = Unfinalized::new(
                headers[index + 1].clone(),
                top[index].clone(),
                vec![(child.storage_key().to_vec(), children[index].clone())],
                versions[index],
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            );
            block.changes[0].1.as_mut().unwrap().reserve(1024);
            block
        };
        let _ = {
            let _import = store.import_lock().write();
            store.commit(
                crate::Candidate {
                    changes: block(),
                    body: parity_scale_codec::Encode::encode(&parity_scale_codec::Compact(0_u32)),
                    version: StateVersion::V0,
                },
                &finalized,
            )
        }
        .unwrap();

        let state = store.state().unwrap();
        assert_eq!(state.merkle().unwrap().root(), headers[index + 1].state_root);
        let (top, child_rows) = &expected[index];
        for suffix in 0..=6 {
            let key = key(suffix);
            assert_eq!(state.storage(&key).unwrap().as_ref(), top.get(&key));
            assert_eq!(
                state.storage_hash(&key).unwrap(),
                top.get(&key).map(|value| BlakeTwo256::hash(value))
            );
            assert_eq!(state.exists_storage(&key).unwrap(), top.contains_key(&key));
            assert_eq!(
                state.next_storage_key(&key).unwrap().as_ref(),
                top.range::<Vec<u8>, _>((Bound::Excluded(&key), Bound::Unbounded))
                    .next()
                    .map(|(key, _)| key)
            );
            assert_eq!(state.child_storage(&child, &key).unwrap().as_ref(), child_rows.get(&key));
            assert_eq!(
                state.child_storage_hash(&child, &key).unwrap(),
                child_rows.get(&key).map(|value| BlakeTwo256::hash(value))
            );
            assert_eq!(
                state.exists_child_storage(&child, &key).unwrap(),
                child_rows.contains_key(&key)
            );
            assert_eq!(
                state.next_child_storage_key(&child, &key).unwrap().as_ref(),
                child_rows
                    .range::<Vec<u8>, _>((Bound::Excluded(&key), Bound::Unbounded))
                    .next()
                    .map(|(key, _)| key)
            );
        }
        assert_eq!(state.child_storage(&sibling, &key(1)).unwrap(), Some(vec![42]));
        assert_eq!(
            state
                .flat()
                .owned_rows(None, &(Bound::Unbounded, Bound::Unbounded))
                .unwrap()
                .map(|row| {
                    {
                        let (key, value) = row.unwrap();
                        (key.clone(), value.bytes.clone())
                    }
                })
                .collect::<BTreeMap<_, _>>(),
            *top
        );
        assert_eq!(
            state
                .flat()
                .owned_rows(Some(&child), &(Bound::Unbounded, Bound::Unbounded))
                .unwrap()
                .map(|row| {
                    {
                        let (key, value) = row.unwrap();
                        (key.clone(), value.bytes.clone())
                    }
                })
                .collect::<BTreeMap<_, _>>(),
            *child_rows
        );
        assert_eq!(latest(&store, b"short"), Some(true));
        assert_eq!(latest(&store, &key(1)), Some(index == 0));
        assert_eq!(latest(&store, &key(if index == 0 { 3 } else { 2 })), None);
    }
    let head = store.head();
    drop(store);

    let reopened = open(directory.path(), &hard_forks);
    assert_eq!(reopened.head(), head);
    let state = reopened.state().unwrap();
    assert_eq!(state.merkle().unwrap().root(), headers[2].state_root);
    assert_eq!(state.storage(&key(1)).unwrap(), Some(vec![31; 32]));
    assert_eq!(state.storage(&key(2)).unwrap(), None);
    assert_eq!(state.child_storage(&child, &key(1)).unwrap(), Some(vec![31; 80]));
    assert_eq!(state.child_storage(&child, &key(2)).unwrap(), None);
    assert_eq!(state.child_storage(&sibling, &key(1)).unwrap(), Some(vec![42]));
    assert_eq!(latest(&reopened, &key(1)), Some(false));
    assert_eq!(latest(&reopened, b"short"), Some(true));
}

fn latest(store: &crate::Store, key: &[u8]) -> Option<bool> {
    let published = store.core.published.load_full();
    for crate::store::LiveGeneration { ordinal: _, blocks: _, generation } in
        published.published.generations.iter().rev()
    {
        match generation
            .get(None, key, u32::MAX, |_, _, value| {
                Ok(value.map(|StorageBytes { hashed, bytes: _ }| hashed))
            })
            .unwrap()
        {
            crate::generation::Lookup::Found(row) => return row,
            crate::generation::Lookup::Cleared => panic!("loaded test generation"),
            crate::generation::Lookup::Absent => {}
        }
    }
    panic!("key is present in a captured generation")
}
