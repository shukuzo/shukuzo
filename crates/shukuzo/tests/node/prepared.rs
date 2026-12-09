//! The import owns its final root result while public runtime calls compute unrelated roots.
use crate::node::{Mortal as _, run};
use core::sync::atomic::{AtomicUsize, Ordering};
use parity_scale_codec::Encode as _;
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, PreCommitActions as _};
use sc_consensus::{
    BlockCheckParams, BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult,
    StateAction,
};
use shukuzo_core::block::{Block, Header};
use shukuzo_node::service;
use shukuzo_store::Store;
use shukuzo_test_support::{history, runtime, spec};
use sp_core::{H256, traits::CallContext};
use sp_runtime::generic::DigestItem;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_storage::{StateVersion, well_known_keys::CODE};
use std::sync::Arc;

const MARKER: &[u8] = b"prepared";

fn code() -> Vec<u8> {
    let version =
        runtime::version("prepared", 1, 1, &[("Core", 5), ("Metadata", 1), ("GrandpaApi", 3)]);
    let authority: sp_consensus_grandpa::AuthorityId =
        sp_core::ed25519::Public::from_raw([1; 32]).into();
    let mut data = Vec::new();
    let mut put = |bytes: &[u8]| {
        let packed = sp_runtime_interface::pack_ptr_and_len(data.len() as u32, bytes.len() as u32);
        data.extend_from_slice(bytes);
        packed
    };
    let version = put(&version.encode());
    let metadata = put(&runtime::empty_metadata().encode().encode());
    let authorities = put(&vec![(authority, 1_u64)].encode());
    let key = put(MARKER);
    let unrelated = put(b"unrelated");
    // The refused block is the second with a one-byte digest, whose number encodes as 8.
    let refused = unrooted(H256::zero(), 2, 1).encoded_size();
    let data: String = data.iter().map(|byte| format!("\\{byte:02x}")).collect();
    wat::parse_str(format!(r#"(module
        (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (import "env" "ext_storage_root_version_2" (func $root (param i32) (result i64)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{data}")
        (func (export "Core_version") (param i32 i32) (result i64) i64.const {version})
        (func (export "Metadata_metadata") (param i32 i32) (result i64) i64.const {metadata})
        (func (export "GrandpaApi_grandpa_authorities") (param i32 i32) (result i64) i64.const {authorities})
        (func (export "Core_execute_block") (param $input i32) (param $length i32) (result i64)
            (i32.store (i32.const 65500) (local.get $length))
            (call $set (i64.const {key}) (i64.const {written}))
            (drop (call $root (i32.const 1)))
            (if (i32.and
                    (i32.eq (i32.load8_u offset=32 (local.get $input)) (i32.const 8))
                    (i32.eq (local.get $length) (i32.const {refused})))
                (then unreachable))
            i64.const 0)
        (func (export "Test_root") (param i32 i32) (result i64)
            (call $set (i64.const {key}) (i64.const {unrelated}))
            (call $root (i32.const 1))))"#,
        written=sp_runtime_interface::pack_ptr_and_len(65500, 4))).unwrap()
}

fn start(path: &std::path::Path) -> (sc_service::Configuration, Arc<Store>, service::Service) {
    let code = code();
    let root = BlakeTwo256::trie_root(vec![(CODE.to_vec(), code.clone())], StateVersion::V1);
    let genesis = history::header(0, H256::zero(), root);
    let document = serde_json::to_vec(&spec::document(
        "prepared",
        [(CODE.to_vec(), code)],
        &[spec::fork(0, (genesis.hash(), 0))],
    ))
    .unwrap();
    let (config, command) = crate::node::configuration(&document, path, &["--sync=full"], 32);
    let (store, storage) = crate::node::store(&config, &command, &document, 1).unwrap();
    let service = service::new_partial(&config, Arc::clone(&store), storage).unwrap();
    (config, store, service)
}

fn unrooted(parent: H256, number: u32, digest_bytes: usize) -> Block {
    let mut header = history::header(number, parent, H256::zero());
    header.digest.push(DigestItem::Other(vec![9; digest_bytes]));
    Block { header, extrinsics: Vec::new() }
}

fn block(parent: &Header, number: u32, digest_bytes: usize) -> Block {
    let mut block = unrooted(parent.hash(), number, digest_bytes);
    let written = u32::try_from(block.encoded_size()).unwrap().to_le_bytes().to_vec();
    block.header.state_root = BlakeTwo256::trie_root(
        vec![(CODE.to_vec(), code()), (MARKER.to_vec(), written)],
        StateVersion::V1,
    );
    block
}

fn params(block: &Block, existing: bool) -> BlockImportParams<Block> {
    let mut params =
        BlockImportParams::new(sp_consensus::BlockOrigin::NetworkBroadcast, block.header.clone());
    params.body = Some(block.extrinsics.clone());
    params.import_existing = existing;
    params.state_action = StateAction::Execute;
    params.fork_choice = Some(ForkChoiceStrategy::LongestChain);
    params
}

/// The SDK calls its import actions after execution and before committing the checked output.
fn interleave(
    service: &service::Service,
    method: &'static str,
    input: Vec<u8>,
) -> Arc<AtomicUsize> {
    let client = Arc::downgrade(&service.parts.client);
    let store = Arc::downgrade(&service.parts.backend);
    let parent = service.parts.backend.chain().genesis().hash();
    let calls = Arc::new(AtomicUsize::new(0));
    let called = Arc::clone(&calls);
    service.parts.client.register_import_action(Box::new(move |_| {
        let client = client.upgrade().unwrap();
        assert!(store.upgrade().unwrap().preparation_locked());
        let _ = client.executor().call(parent, method, &input, CallContext::Offchain).unwrap();
        let _ = called.fetch_add(1, Ordering::SeqCst);
        Vec::new()
    }));
    calls
}

async fn shutdown(service: service::Service) {
    let service::Service { task_manager, parts } = service;
    drop(parts);
    shukuzo_test_support::service::shutdown(task_manager).await;
}

async fn wait<T>(service: &mut service::Service, what: &str, event: impl Future<Output = T>) -> T {
    let store = &service.parts.backend;
    shukuzo_test_utils::wait::value(
        what,
        shukuzo_test_utils::process::PROGRESS,
        || {
            format!(
                "{} active preparations; {} root results held",
                shukuzo_store::sync::testing::counts(store).active_preparations,
                shukuzo_store::sync::testing::counts(store).root_results_held,
            )
        },
        async {
            let error = tokio::select! {
                biased;
                failed = crate::node::failed(store) => failed,
                died = service.task_manager.died() => died,
            };
            format!("{error} while waiting until {what}")
        },
        event,
    )
    .await
}

#[test]
fn concurrent_rpc_does_not_add_commit_root_updates() {
    run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (_config, store, mut service) = start(directory.path());
        let parent = store.chain().genesis();
        let block = block(parent, 1, 1);
        let import = service.parts.consensus.clone();
        let calls = interleave(&service, "Test_root", Vec::new());
        let before = shukuzo_store::sync::testing::counts(&store).root_updates;
        assert!(matches!(
            wait(
                &mut service,
                "the prepared block import returns",
                import.import_block(params(&block, false)),
            )
            .await
            .unwrap(),
            ImportResult::Imported(_)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            shukuzo_store::sync::testing::counts(&store).root_updates - before,
            2,
            "one import and one RPC root"
        );
        assert_eq!(shukuzo_store::sync::testing::counts(&store).root_results_held, 0);
        assert_eq!(shukuzo_store::sync::testing::counts(&store).active_preparations, 0);
        shutdown(service).await;
    });
}

#[test]
fn sibling_forks_keep_their_prepared_root_results() {
    run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (_config, store, mut service) = start(directory.path());
        let parent = store.chain().genesis();
        let first = block(parent, 1, 1);
        let sibling = block(parent, 1, 19);
        assert_ne!(first.header.state_root, sibling.header.state_root);
        let import = service.parts.consensus.clone();
        let calls = interleave(&service, "Core_execute_block", sibling.encode());
        let before = shukuzo_store::sync::testing::counts(&store).root_updates;
        let (first_result, sibling_result) =
            wait(&mut service, "both competing block imports return", async {
                futures::join!(
                    import.import_block(params(&first, false)),
                    import.import_block(params(&sibling, false)),
                )
            })
            .await;
        assert!(matches!(first_result.unwrap(), ImportResult::Imported(_)));
        assert!(matches!(sibling_result.unwrap(), ImportResult::Imported(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            shukuzo_store::sync::testing::counts(&store).root_updates - before,
            4,
            "two imports and two RPC roots"
        );
        for block in [&first, &sibling] {
            let state = service.parts.client.state_at(block.header.hash()).unwrap();
            assert_eq!(*state.root(), block.header.state_root);
            assert_eq!(
                state.storage(MARKER).unwrap(),
                Some(u32::try_from(block.encoded_size()).unwrap().to_le_bytes().to_vec())
            );
        }
        assert_eq!(shukuzo_store::sync::testing::counts(&store).root_results_held, 0);
        assert_eq!(shukuzo_store::sync::testing::counts(&store).active_preparations, 0);
        drop(import);
        shutdown(service).await;
        drop(store);
        let (_config, store, service) = start(directory.path());
        for block in [&first, &sibling] {
            let state = service.parts.client.state_at(block.header.hash()).unwrap();
            assert_eq!(*state.root(), block.header.state_root);
            assert_eq!(
                state.storage(MARKER).unwrap(),
                Some(u32::try_from(block.encoded_size()).unwrap().to_le_bytes().to_vec())
            );
        }
        assert_eq!(shukuzo_store::sync::testing::counts(&store).root_results_held, 0);
        assert_eq!(shukuzo_store::sync::testing::counts(&store).active_preparations, 0);
        shutdown(service).await;
    });
}

#[test]
fn refused_preparation_releases_root_result() {
    run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (_config, store, mut service) = start(directory.path());
        let refused = block(store.chain().genesis(), 2, 1);
        let import = service.parts.consensus.clone();
        let before = shukuzo_store::sync::testing::counts(&store).root_updates;
        let _ = wait(
            &mut service,
            "the refused preparation returns",
            import.import_block(params(&refused, false)),
        )
        .await
        .unwrap_err();
        assert_eq!(shukuzo_store::sync::testing::counts(&store).root_updates - before, 1);
        assert_eq!(
            shukuzo_store::sync::testing::counts(&store).root_results_held,
            0,
            "refusal leaves no checked result in the live importer"
        );
        assert_eq!(shukuzo_store::sync::testing::counts(&store).active_preparations, 0);
        let mut wrong_root = block(store.chain().genesis(), 1, 1);
        wrong_root.header.state_root = H256::repeat_byte(9);
        let before = shukuzo_store::sync::testing::counts(&store).root_updates;
        let _ = wait(
            &mut service,
            "the wrong-root import is refused",
            import.import_block(params(&wrong_root, false)),
        )
        .await
        .unwrap_err();
        assert_eq!(shukuzo_store::sync::testing::counts(&store).root_updates - before, 1);
        assert_eq!(shukuzo_store::sync::testing::counts(&store).root_results_held, 0);
        assert_eq!(shukuzo_store::sync::testing::counts(&store).active_preparations, 0);
        shutdown(service).await;
    });
}

#[test]
fn prepared_import_reexecutes_existing_block_without_commit_update() {
    run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (_config, store, mut service) = start(directory.path());
        let parent = store.chain().genesis();
        let block = block(parent, 1, 1);
        let import = service.parts.consensus.clone();
        let _ = wait(
            &mut service,
            "the prepared block import returns",
            import.import_block(params(&block, false)),
        )
        .await
        .unwrap();
        assert_eq!(
            service.parts.client.block_status(block.header.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainWithState
        );
        let _ = service.parts.client.state_at(parent.hash()).unwrap();
        let _ = service.parts.client.state_at(block.header.hash()).unwrap();
        let client = Arc::clone(&service.parts.client);
        let checked = wait(
            &mut service,
            "the existing block check returns",
            client.check_block(BlockCheckParams {
                hash: block.header.hash(),
                number: 1,
                parent_hash: parent.hash(),
                allow_missing_state: false,
                allow_missing_parent: false,
                import_existing: true,
            }),
        )
        .await
        .unwrap();
        assert!(matches!(checked, ImportResult::AlreadyInChain));
        let calls = interleave(&service, "Test_root", Vec::new());
        let before = shukuzo_store::sync::testing::counts(&store).root_updates;
        assert!(matches!(
            wait(
                &mut service,
                "the prepared block import returns",
                import.import_block(params(&block, true)),
            )
            .await
            .unwrap(),
            ImportResult::Imported(_)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            shukuzo_store::sync::testing::counts(&store).root_updates - before,
            2,
            "one import and one RPC root"
        );
        let before = shukuzo_store::sync::testing::counts(&store).root_updates;
        assert!(matches!(
            wait(
                &mut service,
                "the prepared block import returns",
                import.import_block(params(&block, false)),
            )
            .await
            .unwrap(),
            ImportResult::AlreadyInChain
        ));
        assert_eq!(shukuzo_store::sync::testing::counts(&store).root_updates, before);
        assert_eq!(shukuzo_store::sync::testing::counts(&store).root_results_held, 0);
        assert_eq!(shukuzo_store::sync::testing::counts(&store).active_preparations, 0);
        shutdown(service).await;
    });
}

/// A block branching below the committed head, whose parent's state the Client still holds, is
/// answered at the check with missing state, which SDK sync drops without restarting or
/// penalizing the peer (`chain_sync.rs:762-767`); import then goes on.
#[test]
fn a_branch_below_the_committed_head_is_missing_state() {
    run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (_config, store, mut service) = start(directory.path());
        let import = service.parts.consensus.clone();
        let mut headers = vec![store.chain().genesis().clone()];
        for number in 1..=shukuzo_store::UNFINALIZED_BLOCKS as u32 + 1 {
            let next = block(headers.last().unwrap(), number, 2);
            let imported = wait(
                &mut service,
                "the block import returns",
                import.import_block(params(&next, false)),
            )
            .await
            .unwrap();
            assert!(matches!(imported, ImportResult::Imported(_)));
            headers.push(next.header);
        }
        let committed = shukuzo_store::SEGMENT_BLOCKS - 1;
        assert_eq!(store.head(), Some((committed, headers[committed as usize].hash())));
        let parent = &headers[committed as usize - 1];
        assert_eq!(
            service.parts.client.block_status(parent.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainWithState
        );
        let branch = block(parent, committed, 3);
        let incoming = sc_consensus::IncomingBlock {
            hash: branch.header.hash(),
            header: Some(branch.header.clone()),
            body: Some(branch.extrinsics.clone()),
            indexed_body: None,
            justifications: None,
            origin: None,
            allow_missing_state: false,
            skip_execution: false,
            import_existing: false,
            state: None,
        };
        let processed = crate::queue::import(
            &mut service.task_manager,
            &mut service.parts.import_queue,
            sp_consensus::BlockOrigin::NetworkBroadcast,
            vec![incoming],
        )
        .await;
        assert!(
            matches!(
                processed.as_slice(),
                [(Err(sc_consensus::BlockImportError::MissingState), _)]
            ),
            "{processed:?}"
        );
        let refused =
            shukuzo_store::BelowCommitted { block: committed, branch: committed - 1, committed };
        let holding = store.holding().watch();
        assert_eq!(*holding.borrow(), Some(shukuzo_store::ImportHold::Branch(refused)));
        let header =
            sp_blockchain::HeaderBackend::header(&*service.parts.client, branch.header.hash());
        assert!(header.unwrap().is_none());
        let next = block(headers.last().unwrap(), headers.len() as u32, 2);
        let imported = wait(
            &mut service,
            "the next block import returns",
            import.import_block(params(&next, false)),
        )
        .await
        .unwrap();
        assert!(matches!(imported, ImportResult::Imported(_)));
        assert!(holding.borrow().is_none());
        shutdown(service).await;
    });
}
