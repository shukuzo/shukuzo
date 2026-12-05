use crate::queue;
use crate::sync::{aura, aura_input, babe, child, close, incoming, justify, open};
use parity_scale_codec::Encode as _;
use redb::ReadableTable as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _};
use sc_client_api::{HeaderBackend as _, ProofProvider as _};
use sc_consensus::BlockImportError;
use sc_network_sync::service::network::NetworkServiceProvider;
use sc_network_sync::strategy::SyncingAction;
use sc_network_sync::strategy::state::StateStrategy;
use sc_network_sync::strategy::state_sync::{ImportResult, StateSync, StateSyncProvider as _};
use shukuzo_core::block::Block;
use shukuzo_node::service;
use shukuzo_test_support::generated;
use sp_consensus::BlockOrigin;
use sp_core::Pair as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use std::sync::Arc;

/// A block whose state holds code needing a host function this binary lacks does not enter the
/// store: its import fails as the node's own error, which costs its peer nothing, the best block
/// stays its parent, and the store keeps the refusal for the status line, naming the first block
/// the code runs and the function. A finality proof for the block leaves the node running.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_setting_code_this_binary_cannot_prepare_is_refused_without_a_peer_report() {
    let missing = wat::parse_str(
        r#"(module (import "env" "ext_probe_missing_version_1" (func)) (memory (export "memory") 2) (global (export "__heap_base") i32 (i32.const 1024)))"#,
    )
    .unwrap();
    let (genesis, document) = aura_input(vec![(CODE.to_vec(), generated::before_babe(&missing))]);
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, mut partial) = open(directory.path(), &document, &["--sync=full"]);
    let peer = sc_network::PeerId::random();
    let upgrade = child(
        &genesis,
        BlakeTwo256::trie_root(vec![(CODE.to_vec(), missing)], StateVersion::V1),
        sp_consensus_aura::AURA_ENGINE_ID,
        sp_consensus_babe::Slot::from(1).encode(),
        Vec::new(),
    );
    let expected = "block #2 runs code that needs host function env:ext_probe_missing_version_1, \
                    which this Shukuzo lacks; a newer Shukuzo runs it";
    for attempt in 0..2 {
        let result = queue::import(
            &mut partial.task_manager,
            &mut partial.parts.import_queue,
            BlockOrigin::NetworkBroadcast,
            incoming(&[(upgrade.clone(), None)])
                .into_iter()
                .map(|block| sc_consensus::IncomingBlock { origin: Some(peer), ..block })
                .collect(),
        )
        .await;
        assert!(
            matches!(result.as_slice(),
            [(Err(BlockImportError::Other(sp_consensus::Error::ClientImport(_))), hash)]
                if *hash == upgrade.hash()),
            "attempt {attempt}: {result:?}"
        );
        assert!(partial.parts.client.header(upgrade.hash()).unwrap().is_none());
        assert_eq!(partial.parts.client.info().best_hash, genesis.hash());
        let status = shukuzo_store::metrics::Status::capture(&partial.parts.backend);
        assert_eq!(status.held.map(|hold| hold.to_string()).as_deref(), Some(expected));
    }
    let proof = justify(&upgrade, &generated::SEED, 0);
    assert!(!crate::sync::authorities::justification(&mut partial, &upgrade, proof).await);
    assert_eq!(partial.parts.client.info().finalized_hash, genesis.hash());
    close(partial).await;
}

/// Before Subtensor's runtime authors BABE blocks it answers BABE's configuration with zero
/// durations and no authorities. A peer's header naming BABE under that runtime, with an empty
/// pre-runtime digest, is refused as a verification error with the queue still importing, and
/// nothing read for it decides how the chain's first BABE block, under the code an Aura block
/// installs, is verified.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn babe_header_under_a_runtime_without_babe_is_refused() {
    let next = generated::code();
    let (genesis, document) = aura_input(vec![(CODE.to_vec(), generated::before_babe(&next))]);
    let forged = child(
        &genesis,
        genesis.state_root,
        sp_consensus_babe::BABE_ENGINE_ID,
        Vec::new(),
        Vec::new(),
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, mut partial) = open(directory.path(), &document, &["--sync=full"]);
    let result = queue::import(
        &mut partial.task_manager,
        &mut partial.parts.import_queue,
        BlockOrigin::NetworkBroadcast,
        incoming(&[(forged.clone(), None)]),
    )
    .await;
    assert!(
        matches!(result.as_slice(),
        [(Err(BlockImportError::VerificationFailed(_, _)), hash)] if *hash == forged.hash()),
        "{result:?}"
    );
    assert!(partial.parts.client.header(forged.hash()).unwrap().is_none());
    let upgrade = child(
        &genesis,
        BlakeTwo256::trie_root(vec![(CODE.to_vec(), next)], StateVersion::V1),
        sp_consensus_aura::AURA_ENGINE_ID,
        sp_consensus_babe::Slot::from(1).encode(),
        Vec::new(),
    );
    let first_babe = babe(
        &upgrade,
        2,
        vec![sp_runtime::DigestItem::Consensus(
            sp_consensus_babe::BABE_ENGINE_ID,
            sp_consensus_babe::ConsensusLog::NextEpochData(
                sp_consensus_babe::digests::NextEpochDescriptor {
                    authorities: vec![(
                        sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED).public(),
                        1,
                    )],
                    randomness: [0; 32],
                },
            )
            .encode(),
        )],
    );
    for header in [&upgrade, &first_babe] {
        let result = queue::import(
            &mut partial.task_manager,
            &mut partial.parts.import_queue,
            BlockOrigin::NetworkBroadcast,
            incoming(&[(header.clone(), None)]),
        )
        .await;
        assert!(
            matches!(result.as_slice(), [(Ok(_), hash)] if *hash == header.hash()),
            "{result:?}"
        );
    }
    assert_eq!(partial.parts.client.info().best_hash, first_babe.hash());
    close(partial).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn altered_parent_state_is_refused_by_sdk_root_check() {
    const INPUT: &[u8] = b"input";
    const OUTPUT: &[u8] = b"output";
    let code = generated::copying(INPUT, OUTPUT);
    let (genesis, document) =
        aura_input(vec![(CODE.to_vec(), code.clone()), (INPUT.to_vec(), b"good".to_vec())]);
    let target = child(
        &genesis,
        BlakeTwo256::trie_root(
            vec![
                (CODE.to_vec(), code),
                (INPUT.to_vec(), b"good".to_vec()),
                (OUTPUT.to_vec(), b"good".to_vec()),
            ],
            StateVersion::V1,
        ),
        sp_consensus_aura::AURA_ENGINE_ID,
        sp_consensus_babe::Slot::from(1).encode(),
        Vec::new(),
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let database = {
        let (config, partial) = open(directory.path(), &document, &["--sync=full"]);
        let path = service::store_directory(&config.data_path).join("state.redb");
        close(partial).await;
        path
    };
    let replace = |value: &[u8]| {
        let database = redb::Database::open(&database).unwrap();
        let write = database.begin_write().unwrap();
        let mut state =
            write.open_table(redb::TableDefinition::<&[u8], FlatRow>::new("head")).unwrap();
        // reason: a short genesis value's head row is its flags, its block and no file range,
        // then the value; the replacement keeps all but the value.
        let row = state.get(INPUT).unwrap().unwrap().value().to_vec();
        assert_eq!((row[0], row[5]), (0, 0));
        let replaced = [&row[..6], value].concat();
        let _ = state.insert(INPUT, replaced.as_slice()).unwrap();
        drop(state);
        write.commit().unwrap();
    };
    // reason: as in a stock node, GRANDPA's import wraps the client's refusal of the root.
    let root_error =
        sp_consensus::Error::ClientImport(sp_blockchain::Error::InvalidStateRoot.to_string())
            .to_string();
    replace(b"evil");
    let (_, mut partial) = open(directory.path(), &document, &["--sync=full"]);
    assert_eq!(
        sp_state_machine::Backend::storage(&partial.parts.backend.state().unwrap(), INPUT).unwrap(),
        Some(b"evil".to_vec())
    );
    let result = queue::import(
        &mut partial.task_manager,
        &mut partial.parts.import_queue,
        BlockOrigin::NetworkInitialSync,
        incoming(&[(target.clone(), None)]),
    )
    .await;
    assert!(
        matches!(result.as_slice(),
        [(Err(BlockImportError::Other(sp_consensus::Error::ClientImport(cause))), hash)]
            if *hash == target.hash() && cause == &root_error),
        "{result:?}"
    );
    assert_eq!(partial.parts.client.info().best_hash, genesis.hash());
    assert_eq!(partial.parts.client.info().finalized_hash, genesis.hash());
    assert!(partial.parts.client.header(target.hash()).unwrap().is_none());
    assert!(!partial.parts.backend.have_state_at(target.hash(), target.number));
    close(partial).await;

    let (_, mut partial) = open(directory.path(), &document, &["--sync=full"]);
    assert_eq!(
        sp_state_machine::Backend::storage(&partial.parts.backend.state().unwrap(), INPUT).unwrap(),
        Some(b"evil".to_vec())
    );
    let result = queue::import(
        &mut partial.task_manager,
        &mut partial.parts.import_queue,
        BlockOrigin::NetworkInitialSync,
        incoming(&[(target.clone(), None)]),
    )
    .await;
    assert!(
        matches!(result.as_slice(),
        [(Err(BlockImportError::Other(sp_consensus::Error::ClientImport(cause))), hash)]
            if *hash == target.hash() && cause == &root_error),
        "{result:?}"
    );
    assert_eq!(partial.parts.client.info().best_hash, genesis.hash());
    assert_eq!(partial.parts.client.info().finalized_hash, genesis.hash());
    assert!(partial.parts.client.header(target.hash()).unwrap().is_none());
    assert!(!partial.parts.backend.have_state_at(target.hash(), target.number));
    close(partial).await;

    replace(b"good");
    let (_, mut partial) = open(directory.path(), &document, &["--sync=full"]);
    assert_eq!(
        sp_state_machine::Backend::storage(&partial.parts.backend.state().unwrap(), INPUT).unwrap(),
        Some(b"good".to_vec())
    );
    let result = queue::import(
        &mut partial.task_manager,
        &mut partial.parts.import_queue,
        BlockOrigin::NetworkInitialSync,
        incoming(&[(target.clone(), None)]),
    )
    .await;
    assert!(matches!(result.as_slice(), [(Ok(_), hash)] if *hash == target.hash()), "{result:?}");
    assert_eq!(partial.parts.client.info().best_hash, target.hash());
    close(partial).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bad_starting_state_is_bad_response_and_rejects_peer() {
    let directory = shukuzo_test_utils::directory::scratch();
    let code = generated::code();
    let (genesis, document) = aura_input(vec![(CODE.to_vec(), code.clone())]);
    let (_, good) = open(&directory.path().join("good"), &document, &["--sync=full"]);
    let (_, foreign) =
        aura_input(vec![(CODE.to_vec(), code), (b"foreign".to_vec(), b"state".to_vec())]);
    let (_, bad) = open(&directory.path().join("bad"), &foreign, &["--sync=full"]);
    let target = aura(&genesis, 1, Vec::new());
    let proof = justify(&target, &generated::SEED, 0);
    let finalized = good
        .parts
        .backend
        .authority_set()
        .advance(core::slice::from_ref(&target), Some(&proof))
        .unwrap()
        .unwrap();
    let response = |client: &service::Client| sc_network_sync::StateResponse {
        proof: client
            .read_proof_collection(client.info().genesis_hash, &[], 1 << 20)
            .unwrap()
            .0
            .encode(),
        ..Default::default()
    };
    let invalid = response(&bad.parts.client);
    let mut sync = StateSync::<Block, _>::new(
        Arc::clone(&good.parts.client),
        finalized.header().clone(),
        None,
        None,
        false,
    );
    assert!(matches!(sync.import(invalid.clone()), ImportResult::BadResponse));
    assert!(!sync.is_complete());
    assert!(matches!(sync.import(response(&good.parts.client)),
        ImportResult::Import(hash, _, _, _, _) if hash == target.hash()));
    let peer = sc_network::PeerId::random();
    let mut strategy = StateStrategy::<Block>::new(
        Arc::clone(&good.parts.client),
        finalized.header().clone(),
        None,
        None,
        false,
        core::iter::once((peer, target.number)),
        "/starting-state-test".into(),
    );
    let before = good.parts.client.info();
    strategy.on_state_response(&peer, prost_sdk::Message::encode_to_vec(&invalid));
    let provider = NetworkServiceProvider::new();
    let actions = strategy.actions(&provider.handle()).collect::<Vec<_>>();
    assert!(actions.iter().any(|action| matches!(action,
        SyncingAction::DropPeer(sc_network_sync::types::BadPeer(id, _)) if *id == peer)));
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, SyncingAction::ImportBlocks { origin: _, blocks: _ }))
    );
    assert!(!strategy.is_succeeded());
    assert_eq!(good.parts.client.info().best_hash, before.best_hash);
    assert!(good.parts.client.header(target.hash()).unwrap().is_none());
    assert!(!good.parts.backend.have_state_at(target.hash(), target.number));
    drop((sync, strategy));
    close(good).await;
    close(bad).await;
}

/// A Shukuzo that cannot prepare the code its store's head runs, as an older one opening a newer
/// one's store, ends the open with the statement the live hold makes, naming the block after the
/// head. Under a best block whose header names BABE the open ends the same way, before any engine
/// asks the runtime for BABE's configuration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opening_a_head_that_runs_code_this_binary_cannot_prepare_is_refused() {
    let missing = wat::parse_str(
        r#"(module (import "env" "ext_probe_missing_version_1" (func)) (memory (export "memory") 2) (global (export "__heap_base") i32 (i32.const 1024)))"#,
    )
    .unwrap();
    for babe_head in [false, true] {
        let (genesis, document) = aura_input(vec![(CODE.to_vec(), generated::code())]);
        let directory = shukuzo_test_utils::directory::scratch();
        let (config, partial) = open(directory.path(), &document, &["--sync=full"]);
        if babe_head {
            let header = child(
                &genesis,
                genesis.state_root,
                sp_consensus_babe::BABE_ENGINE_ID,
                Vec::new(),
                Vec::new(),
            );
            let store = &partial.parts.backend;
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, genesis.hash()).unwrap();
            operation
                .set_block_data(
                    header.clone(),
                    Some(Vec::new()),
                    None,
                    None,
                    sc_client_api::backend::NewBlockState::Best,
                )
                .unwrap();
            store.commit_operation(operation).unwrap();
            assert_eq!(partial.parts.client.info().best_hash, header.hash());
        }
        assert_eq!(partial.parts.client.info().finalized_hash, genesis.hash());
        let path = service::store_directory(&config.data_path);
        close(partial).await;
        // reason: the store a newer Shukuzo leaves when the chain's code needs a host function
        // this one lacks: the head's `:code` row and its code identity name that code.
        {
            let database = redb::Database::open(path.join("state.redb")).unwrap();
            let write = database.begin_write().unwrap();
            let mut state =
                write.open_table(redb::TableDefinition::<&[u8], FlatRow>::new("head")).unwrap();
            // reason: the code's head row ends with its hash, its bytes being in `values`.
            let row = state.get(CODE).unwrap().unwrap().value().to_vec();
            let hash = BlakeTwo256::hash(&missing);
            let replaced = [&row[..row.len() - 32], hash.as_bytes()].concat();
            let _ = state.insert(CODE, replaced.as_slice()).unwrap();
            drop(state);
            let mut values =
                write.open_table(redb::TableDefinition::<&[u8], &[u8]>::new("values")).unwrap();
            let _ = values.insert(CODE, missing.as_slice()).unwrap();
            drop(values);
            write.commit().unwrap();
        }
        {
            let database = redb::Database::open(path.join("store.redb")).unwrap();
            let write = database.begin_write().unwrap();
            let mut identities = write
                .open_table(redb::TableDefinition::<u32, Option<[u8; 32]>>::new("code/1"))
                .unwrap();
            let _ = identities.insert(0, Some(BlakeTwo256::hash(&missing).0)).unwrap();
            drop(identities);
            write.commit().unwrap();
        }
        let (config, command) =
            crate::node::configuration(&document, directory.path(), &["--sync=full"], 32);
        let Err(refused) = crate::node::store(&config, &command, &document, 1) else {
            panic!("the open yielded a store whose head runs code this binary lacks")
        };
        let report = shukuzo_core::error::report(&*refused);
        assert_eq!(
            report,
            "block #1 runs code that needs host function env:ext_probe_missing_version_1, which this Shukuzo lacks; a newer Shukuzo runs it"
        );
    }
}

/// The store's head row as its bytes, so a test can alter a value the store committed.
#[derive(Debug)]
struct FlatRow;

impl redb::Value for FlatRow {
    type SelfType<'a> = &'a [u8];
    type AsBytes<'a> = &'a [u8];

    fn fixed_width() -> Option<usize> {
        None
    }

    fn from_bytes<'a>(data: &'a [u8]) -> &'a [u8]
    where
        Self: 'a,
    {
        data
    }

    fn as_bytes<'a, 'b: 'a>(value: &'a &'b [u8]) -> &'a [u8]
    where
        Self: 'b,
    {
        value
    }

    fn type_name() -> redb::TypeName {
        redb::TypeName::new("shukuzo::state::flat::Head")
    }
}
