use crate::archive::Db;
use crate::import;
use crate::import::ImportError;
use crate::import::tests::{code, store};
use parity_scale_codec::Encode;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_consensus_grandpa::AuthoritySetHardFork;
use shukuzo_core::block::Header;
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::Pair as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{Justifications, OpaqueExtrinsic};
use sp_state_machine::IndexOperation;
use sp_storage::well_known_keys::CODE;
use sp_storage::{StateVersion, Storage};
use std::path::Path;

/// An archive the SDK's own backend writes: genesis, block 1, the chain's first hard fork, with
/// its state, and block 2 with `body`, each finalized with its justification. Block 2's body is
/// in the SDK's indexed form when `indexed`, as the SDK writes it for a block whose execution
/// made a transaction-index call.
fn archive(
    path: &Path,
    body: &[OpaqueExtrinsic],
    indexed: bool,
) -> (shukuzo_store::chain::Request, [Header; 2]) {
    let state = vec![(CODE.to_vec(), code(1, 1)), (b"same".to_vec(), vec![7; 80])];
    let first = Header {
        number: 1,
        parent_hash: sp_core::H256::zero(),
        state_root: BlakeTwo256::trie_root(state.clone(), StateVersion::V0),
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: Default::default(),
    };
    let second = Header {
        number: 2,
        parent_hash: first.hash(),
        state_root: first.state_root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(
            body.iter().map(Encode::encode).collect(),
            StateVersion::V0,
        ),
        digest: Default::default(),
    };
    let authority = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let forks = [AuthoritySetHardFork::<shukuzo_core::block::Block> {
        set_id: 0,
        block: (first.hash(), 1),
        authorities: vec![(authority.public(), 1)],
        last_finalized: None,
    }];
    let chain = crate::tests::chain(&forks);
    let justifications = |header: &Header| {
        Justifications::from((
            GRANDPA_ENGINE_ID,
            shukuzo_test_support::justification::justification(
                header,
                core::slice::from_ref(&authority),
                1,
                0,
            )
            .encode(),
        ))
    };
    let database = sc_client_db::Backend::<shukuzo_core::block::Block>::new(
        sc_client_db::DatabaseSettings {
            trie_cache_maximum_size: None,
            state_pruning: Some(sc_client_db::PruningMode::ArchiveAll),
            source: sc_client_db::DatabaseSource::ParityDb { path: path.to_owned() },
            blocks_pruning: sc_client_db::BlocksPruning::KeepAll,
            metrics_registry: None,
        },
        0,
    )
    .unwrap();
    let mut operation = database.begin_operation().unwrap();
    operation
        .set_block_data(chain.genesis().clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    database.commit_operation(operation).unwrap();
    let mut operation = database.begin_operation().unwrap();
    let storage =
        Storage { top: state.into_iter().collect(), children_default: Default::default() };
    assert_eq!(operation.reset_storage(storage, StateVersion::V0).unwrap(), first.state_root);
    operation
        .set_block_data(
            first.clone(),
            Some(Vec::new()),
            None,
            Some(justifications(&first)),
            NewBlockState::Final,
        )
        .unwrap();
    database.commit_operation(operation).unwrap();
    let mut operation = database.begin_operation().unwrap();
    database.begin_state_operation(&mut operation, first.hash()).unwrap();
    operation
        .set_block_data(
            second.clone(),
            Some(body.to_vec()),
            None,
            Some(justifications(&second)),
            NewBlockState::Final,
        )
        .unwrap();
    if indexed {
        let data = body[0].encode();
        operation
            .update_transaction_index(vec![IndexOperation::Insert {
                extrinsic: 0,
                hash: BlakeTwo256::hash(&data[2..]).as_bytes().to_vec(),
                size: data.len() as u32 - 2,
            }])
            .unwrap();
    }
    database.commit_operation(operation).unwrap();
    (chain, [first, second])
}

/// An archive whose block holds its body only in the SDK's indexed form is refused as missing that
/// block's body; the same block in the plain form imports with its body.
#[test]
fn body_is_refused_and_plain_body_imports() {
    let body = vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![9; 80])).unwrap()];
    for indexed in [true, false] {
        let directory = shukuzo_test_utils::directory::scratch();
        let path = directory.path().join("archive");
        let (chain, [first, second]) = archive(&path, &body, indexed);
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(&path, secondary.path(), &chain).unwrap();
        let destination = shukuzo_test_utils::directory::scratch();
        let store = store(destination.path(), chain);
        let (running, _stopped) = tokio::sync::oneshot::channel();
        let result = import::import(&store, &source, Storage::default(), &running);
        if indexed {
            assert!(
                matches!(
                    result,
                    Err(ImportError::Archive(crate::archive::ReadError::Missing(
                        crate::archive::BODY
                    )))
                ),
                "{result:?}"
            );
            assert_eq!(store.head(), Some((1, first.hash())));
        } else {
            result.unwrap();
            assert_eq!(store.head(), Some((2, second.hash())));
            assert_eq!(
                sp_blockchain::Backend::body(&*store, second.hash()).unwrap(),
                Some(body.clone())
            );
        }
    }
}
