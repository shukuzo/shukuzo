//! Import continues after a branch below the committed head.

use parity_scale_codec::Encode as _;
use sc_consensus::{
    BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult, StateAction,
};
use shukuzo_core::block::{Block, Header};
use shukuzo_node::service;
use shukuzo_test_support::{history, runtime, spec};
use sp_core::H256;
use sp_runtime::generic::DigestItem;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{StateVersion, well_known_keys};

const MARKER: &[u8] = b"prepared";
/// A block encoded longer than this indexes a transaction.
const INDEXING: usize = 1000;

fn code() -> Vec<u8> {
    let version =
        runtime::version("prepared", 1, 1, &[("Core", 5), ("Metadata", 1), ("GrandpaApi", 3)]);
    let authority: sp_consensus_grandpa::AuthorityId =
        sp_core::ed25519::Public::from_raw([1; 32]).into();
    let mut data = runtime::Segment::default();
    let version = data.put(&version.encode());
    let metadata = data.put(&runtime::empty_metadata().encode().encode());
    let authorities = data.put(&vec![(authority, 1_u64)].encode());
    let key = data.put(MARKER);
    data.module(
        r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (import "env" "ext_storage_root_version_2" (func $root (param i32) (result i64)))
        (import "env" "ext_transaction_index_index_version_1" (func $index (param i32 i32 i32)))"#,
        &format!(
            r#"(func (export "Core_version") (param i32 i32) (result i64) i64.const {version})
        (func (export "Metadata_metadata") (param i32 i32) (result i64) i64.const {metadata})
        (func (export "GrandpaApi_grandpa_authorities") (param i32 i32) (result i64) i64.const {authorities})
        (func (export "Core_execute_block") (param i32) (param $length i32) (result i64)
            (i32.store (i32.const 65500) (local.get $length))
            (call $set (i64.const {key}) (i64.const {written}))
            (drop (call $root (i32.const 1)))
            (if (i32.gt_u (local.get $length) (i32.const {INDEXING}))
                (then (call $index (i32.const 0) (i32.const 1) (i32.const 65504))))
            i64.const 0)"#,
            written = sp_runtime_interface::pack_ptr_and_len(65500, 4)
        ),
    )
}

fn start(path: &std::path::Path) -> service::Service {
    let code = code();
    let root = BlakeTwo256::trie_root(
        vec![(well_known_keys::CODE.to_vec(), code.clone())],
        StateVersion::V1,
    );
    let genesis = history::header(0, H256::zero(), root);
    let document = serde_json::to_vec(&spec::document(
        "prepared",
        [(well_known_keys::CODE.to_vec(), code)],
        &[spec::fork(0, (genesis.hash(), 0))],
    ))
    .unwrap();
    crate::setup::service(path, &document, &["--sync=full"]).1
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
        vec![(well_known_keys::CODE.to_vec(), code()), (MARKER.to_vec(), written)],
        StateVersion::V1,
    );
    block
}

fn params(block: &Block) -> BlockImportParams<Block> {
    let mut params =
        BlockImportParams::new(sp_consensus::BlockOrigin::NetworkBroadcast, block.header.clone());
    params.body = Some(block.extrinsics.clone());
    params.state_action = StateAction::Execute;
    params.fork_choice = Some(ForkChoiceStrategy::LongestChain);
    params
}

async fn wait<T>(service: &mut service::Service, what: &str, event: impl Future<Output = T>) -> T {
    crate::node::alive(what, &mut [("prepared", crate::node::service_watch(service))], event).await
}

/// A block branching below the committed head, whose parent's state the Client still holds, is
/// answered at the check with missing state, which SDK sync drops without restarting or
/// penalizing the peer (`chain_sync.rs:762-767`); import then goes on.
#[test]
fn a_branch_below_the_committed_head_is_missing_state() {
    crate::node::run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let mut service = start(directory.path());
        let store = std::sync::Arc::clone(&service.parts.backend);
        let import = service.parts.consensus.clone();
        let mut headers = vec![store.chain().genesis().clone()];
        for number in 1..=shukuzo_store::limits::UNFINALIZED_BLOCKS as u32 + 1 {
            let next = block(headers.last().unwrap(), number, 2);
            let imported =
                wait(&mut service, "the block import returns", import.import_block(params(&next)))
                    .await
                    .unwrap();
            assert!(matches!(imported, ImportResult::Imported(_)));
            headers.push(next.header);
        }
        let committed = shukuzo_store::limits::SEGMENT_BLOCKS - 1;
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
        let imported =
            wait(&mut service, "the next block import returns", import.import_block(params(&next)))
                .await
                .unwrap();
        assert!(matches!(imported, ImportResult::Imported(_)));
        assert!(holding.borrow().is_none());
        crate::setup::close(service).await;
    });
}

/// The store keeps no transaction index: a block that writes to it is refused, and the same block
/// without the write goes in.
#[test]
fn a_block_that_indexes_a_transaction_is_refused() {
    crate::node::run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let mut service = start(directory.path());
        let genesis = service.parts.backend.chain().genesis().clone();
        let import = service.parts.consensus.clone();
        let indexing = params(&block(&genesis, 1, INDEXING));
        let refused =
            wait(&mut service, "the refusal returns", import.import_block(indexing)).await;
        let unsupported = shukuzo_store::StoreError::UnsupportedRequest.to_string();
        assert!(refused.unwrap_err().to_string().contains(&unsupported));
        let plain = params(&block(&genesis, 1, 2));
        let imported =
            wait(&mut service, "the block import returns", import.import_block(plain)).await;
        assert!(matches!(imported.unwrap(), ImportResult::Imported(_)));
        crate::setup::close(service).await;
    });
}
