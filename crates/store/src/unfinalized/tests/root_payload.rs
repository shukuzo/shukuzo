use crate::store::tests::Signed;
use crate::{Store, Unfinalized};
use sc_client_api::backend::{Backend, BlockImportOperation as _, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Block;
use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, BackendTransaction, InMemoryBackend, IndexOperation};
use sp_storage::{ChildInfo, StateVersion};
use std::path::Path;
use std::sync::Arc;

#[test]
fn miss_reconstructs() {
    let prefix =
        hex::decode("22675d5b0c6bb35f892f28ed2a462afda7757669c622fbcfb4f60aec18bc821c").unwrap();
    let keys: Vec<_> = (0_u16..=255)
        .map(|index| [prefix.clone(), Vec::from(index.to_be_bytes())].concat())
        .collect();
    let signed = Signed::bootstrapped(vec![
        (None, vec![(Vec::from(b"key"), Some(vec![0; 40]))]),
        (
            Some(ChildInfo::new_default(b"child")),
            keys.iter().map(|key| (key.clone(), Some(vec![0; 40]))).collect(),
        ),
    ]);
    let directory = tempfile::tempdir().unwrap();
    let store = open_bootstrapped(directory.path(), &signed);
    let child = ChildInfo::new_default(b"child");
    let sdk = sdk_with_child(&signed, &child, &keys);
    let parent = &signed.headers[0];
    assert_eq!(*sdk.root(), parent.state_root);
    let state = Backend::state_at(&*store, parent.hash(), TrieCacheContext::Trusted).unwrap();
    let child_delta = vec![(keys[0].clone(), Some(vec![1; 40]))];
    let (expected_child, _, _) = sdk.child_storage_root(
        &child,
        child_delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    let (child_root, _, mut transaction) = state.child_storage_root(
        &child,
        child_delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    assert_eq!(child_root, expected_child);
    let mut main = vec![
        (Vec::from(b"key"), Some(vec![1; 40])),
        (child.prefixed_storage_key().into_inner(), Some(Vec::from(child_root.as_bytes()))),
    ];
    main.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    let (expected_root, _) = sdk.storage_root(
        main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    let (root, main_transaction) = state.storage_root(
        main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    assert_eq!(root, expected_root);
    transaction.consolidate(main_transaction);
    let header = shukuzo_test_support::history::child(parent, root);
    let operation = operation(
        &store,
        &parent.hash(),
        Unfinalized::new(
            header.clone(),
            main,
            vec![(Vec::from(child.storage_key()), child_delta)],
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        ),
        Vec::new(),
        transaction,
        Vec::new(),
    )
    .unwrap();
    store.commit_operation(operation).unwrap();
    let imported = Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted).unwrap();
    assert_eq!(imported.merkle().unwrap().root(), header.state_root);
}

fn sdk_with_child(
    signed: &Signed,
    child: &ChildInfo,
    keys: &[Vec<u8>],
) -> InMemoryBackend<BlakeTwo256> {
    let mut storage = signed.storage();
    let _ = storage.children_default.insert(
        Vec::from(child.storage_key()),
        sp_storage::StorageChild {
            child_info: child.clone(),
            data: keys.iter().map(|key| (key.clone(), vec![0; 40])).collect(),
        },
    );
    InMemoryBackend::<BlakeTwo256>::from((storage, StateVersion::V1))
}

fn open_bootstrapped(path: &Path, signed: &Signed) -> Arc<Store> {
    let store = Store::open(
        path,
        signed.chain(),
        Vec::new(),
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets { cache_bytes: 0, open_files: crate::store::tests::OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    signed.bootstrap(&store);
    store
}

fn operation(
    store: &Store,
    parent: &H256,
    block: Unfinalized,
    body: Vec<OpaqueExtrinsic>,
    transaction: BackendTransaction<BlakeTwo256>,
    index: Vec<IndexOperation>,
) -> Result<<Store as Backend<Block>>::BlockImportOperation, crate::StoreError> {
    let mut operation = store.begin_operation()?;
    store.begin_state_operation(&mut operation, *parent)?;
    operation.update_db_storage(transaction)?;
    operation.update_storage(block.changes, block.children)?;
    operation.update_transaction_index(index)?;
    operation.set_block_data(block.header, Some(body), None, None, NewBlockState::Best)?;
    Ok(operation)
}

fn branch_node(
    sdk: &InMemoryBackend<BlakeTwo256>,
    transaction: &BackendTransaction<BlakeTwo256>,
    prefix: &[u8],
) -> Option<(H256, Vec<u8>, i32)> {
    use sp_trie::{LayoutV1, TrieDBBuilder};
    use trie_db::TrieDBNodeIterator;

    let trie =
        TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(sdk.backend_storage(), sdk.root()).build();
    let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
    nodes.prefix(prefix).unwrap();
    for item in nodes {
        let (path, hash, _) = item.unwrap();
        if path.as_prefix() != (prefix, Some(0)) {
            continue;
        }
        let Some(hash) = hash else { continue };
        if let Some((bytes, count)) = transaction.raw(&hash, (prefix, Some(0))) {
            return Some((hash, bytes.clone(), count));
        }
    }
    None
}

fn later_stages(
    store: &Store,
    sdk: &InMemoryBackend<BlakeTwo256>,
    header: &shukuzo_test_support::spec::Header,
    node: Option<&(H256, Vec<u8>, i32)>,
    prefix: &[u8],
    key: &[u8],
    table: &mut Vec<serde_json::Value>,
) {
    let state = Backend::state_at(store, header.hash(), TrieCacheContext::Trusted).unwrap();
    table.push(serde_json::json!({"stage":"A imported root","valid":state.as_trie_backend().root() == sdk.root(),"expected":sdk.root(),"actual":state.as_trie_backend().root()}));
    if let Some((hash, bytes, _)) = node {
        let node_key = sp_trie::prefixed_key::<BlakeTwo256>(hash, (prefix, Some(0)));
        let actual = crate::store::tests::journal_node(store, &node_key);
        table.push(serde_json::json!({"stage":"A SDK record visible in Core","valid":actual.as_ref() == Some(bytes),"expected":hex::encode(bytes),"actual":actual.as_ref().map(hex::encode)}));
        let positioned = state.flat().node(None, hash, &(prefix, Some(0))).unwrap();
        table.push(serde_json::json!({"stage":"A positioned node read","valid":positioned.as_ref() == Some(bytes),"expected":hex::encode(bytes),"actual":positioned.as_ref().map(hex::encode)}));
    }
    let next_main = vec![(Vec::from(key), Some(vec![2; 8]))];
    let expected = sdk
        .storage_root(
            next_main.iter().map(|(entry, value)| (entry.as_slice(), value.as_deref())),
            StateVersion::V1,
        )
        .0;
    let (actual_root, next_transaction) = state.storage_root(
        next_main.iter().map(|(entry, value)| (entry.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    table.push(serde_json::json!({"stage":"B reads A branch","valid":actual_root == expected,"expected":expected,"actual":actual_root}));
    let next = shukuzo_test_support::history::child(header, actual_root);
    let imported_next = operation(
        store,
        &header.hash(),
        Unfinalized::new(
            next.clone(),
            next_main,
            Vec::new(),
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        ),
        Vec::new(),
        next_transaction,
        Vec::new(),
    )
    .and_then(|operation| store.commit_operation(operation).map_err(crate::StoreError::from));
    table.push(serde_json::json!({"stage":"commit B","valid":imported_next.is_ok(),"expected":"Ok","actual":imported_next.as_ref().err().map(|error| shukuzo_core::error::report(error))}));
    if imported_next.is_ok() {
        let next_state = Backend::state_at(store, next.hash(), TrieCacheContext::Trusted).unwrap();
        table.push(serde_json::json!({"stage":"B imported root","valid":*next_state.as_trie_backend().root() == expected,"expected":expected,"actual":next_state.as_trie_backend().root()}));
    }
}

#[test]
fn main_miss_reconstructs() {
    let prefix =
        hex::decode("22675d5b0c6bb35f892f28ed2a462afda7757669c622fbcfb4f60aec18bc821c").unwrap();
    let keys: Vec<_> = [
        "06a4a3d6d7a1f1146c00",
        "0763c98381dc89ab6500",
        "08623cdffc7c35c01d00",
        "0e2f7621c6dc7e6f6600",
        "0f885f36b5135d135a00",
        "0f9348d93d5f460c1800",
        "134f242988b41c264300",
    ]
    .into_iter()
    .map(|suffix| [prefix.clone(), hex::decode(suffix).unwrap()].concat())
    .collect();
    let signed = Signed::bootstrapped(vec![(
        None,
        keys.iter().map(|key| (key.clone(), Some(vec![0; 8]))).collect(),
    )]);
    let directory = tempfile::tempdir().unwrap();
    let store = open_bootstrapped(directory.path(), &signed);
    let mut sdk = InMemoryBackend::<BlakeTwo256>::from((signed.storage(), StateVersion::V1));
    let parent = &signed.headers[0];
    let main: Vec<_> = keys[..6].iter().map(|key| (key.clone(), Some(vec![1; 8]))).collect();
    let (root, transaction) = sdk.storage_root(
        main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    sdk.apply_transaction(root, transaction.clone());
    let node = branch_node(&sdk, &transaction, &prefix);
    let mut table = Vec::new();
    table.push(serde_json::json!({"stage":"SDK A branch at 65 nibbles","valid":node.as_ref().is_some_and(|(_,bytes,count)| *count == 1_i32 && matches!(<sp_trie::NodeCodec<BlakeTwo256> as trie_db::NodeCodec>::decode_plan(bytes), Ok(trie_db::node::NodePlan::NibbledBranch { partial: _, value: _, children: _ }))),"expected":{"count":1_i32,"keys_below":6_i32},"actual":node.as_ref().map(|(hash,bytes,count)| (hash,bytes.len(),count)),"prefix":hex::encode(&prefix),"nibble":0_i32}));
    let header = shukuzo_test_support::history::child(parent, root);
    let imported = operation(
        &store,
        &parent.hash(),
        Unfinalized::new(
            header.clone(),
            main,
            Vec::new(),
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        ),
        Vec::new(),
        transaction,
        Vec::new(),
    )
    .and_then(|operation| store.commit_operation(operation).map_err(crate::StoreError::from));
    table.push(serde_json::json!({"stage":"commit A","valid":imported.is_ok(),"expected":"Ok","actual":imported.as_ref().err().map(|error| shukuzo_core::error::report(error))}));
    if imported.is_ok() {
        later_stages(&store, &sdk, &header, node.as_ref(), &prefix, &keys[0], &mut table);
    }
    let first = table.iter().find(|row| row["valid"] != true).cloned();
    let table = serde_json::Value::Array(table);
    assert!(
        first.is_none(),
        "first differing stage={}; table={table:#}",
        first.unwrap_or(serde_json::Value::Null)
    );
}
