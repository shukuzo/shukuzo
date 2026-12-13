//! The SDK client the node assembles over `Store`.

use shukuzo_core::merkle::{Entry, StorageBytes};
use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;

use arrow::array::{Array as _, RecordBatch};
use frame_metadata::{v15, v16};
use parity_scale_codec::{Decode as _, DecodeAll as _, Encode as _};
use sc_client_api::backend::{Backend, BlockImportOperation as _, NewBlockState};
use sc_client_api::{
    CallExecutor as _, ExecutorProvider as _, HeaderBackend as _, StateBackend as _,
};
use sc_executor_common::runtime_blob::RuntimeBlob;
use sc_rpc_api::state::StateApiServer as _;
use sc_service::TaskManager;
use scale_info::meta_type;
use serde_json::json;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::memory::Budget;
use shukuzo_executor::MissingImports;
use shukuzo_node::service;
use shukuzo_node::service::Service;
use shukuzo_sql::ParamValues;
use shukuzo_sql::session::{Head, Session};
use shukuzo_store::Store;
use shukuzo_store::file::{Kind, Storage};
use shukuzo_store::runtime::Code;
use shukuzo_test_support::{generated, history, runtime, spec};
use shukuzo_test_utils::vectors::protected;
use shukuzo_test_utils::wait;
use sp_api::{ApiExt as _, Core as _, ProvideRuntimeApi as _};
use sp_core::traits::CallContext;
use sp_core::{H256, Pair as _};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::BasicExternalities;
use sp_storage::well_known_keys::{CODE, HEAP_PAGES};
use sp_storage::{ChildInfo, StateVersion};
use sp_version::RuntimeVersion;

use crate::node;
use crate::support::subtensor;

/// Exercises the SDK client and isolated provider, independently of the historical worker.
pub(crate) fn execute_client(
    client: &service::ClientOf<shukuzo_store::execution::Backend, shukuzo_executor::Executor>,
    backend: &shukuzo_store::execution::Backend,
    mut block: sc_consensus::BlockImportParams<Block>,
) -> Result<(), Box<sp_blockchain::Error>> {
    let hash = block.post_header().hash();
    if block.post_hash.is_some_and(|cached| cached != hash) {
        return Err(Box::new(sp_blockchain::Error::UnknownBlock(
            "historical post-header differs from post_hash".to_owned(),
        )));
    }
    let parent = block.header.parent_hash;
    let body = block
        .body
        .take()
        .ok_or_else(|| sp_blockchain::Error::Backend("test block body".to_owned()))?;
    let mut api = client.runtime_api();
    api.set_call_context(CallContext::Onchain);
    api.execute_block(parent, Block { header: block.header, extrinsics: body })
        .map_err(|error| Box::new(sp_blockchain::Error::from(error)))?;
    let state = backend.state_at(parent, sc_client_api::TrieCacheContext::Untrusted)?;
    let changes =
        api.into_storage_changes(&state, parent).map_err(sp_blockchain::Error::Storage)?;
    drop(state);
    backend
        .commit_seeded(&hash, &changes.transaction_storage_root, changes.transaction)
        .map_err(|error| Box::new(sp_blockchain::Error::from(error)))
}

/// An SDK client whose backend owns only the execution `backend`'s unfinished state, under the
/// node's `client_config`.
pub(crate) fn execution_client(
    client_config: &sc_service::ClientConfig<Block>,
    store: &Store,
    backend: Arc<shukuzo_store::execution::Backend>,
    spawn: Box<dyn sp_core::traits::SpawnNamed>,
) -> Arc<service::ClientOf<shukuzo_store::execution::Backend, shukuzo_executor::Executor>> {
    let executor = store.chain().executor().importing();
    let genesis = sc_service::GenesisBlockBuilder::new_with_storage(
        sp_storage::Storage::default(),
        false,
        Arc::clone(&backend),
        executor.clone(),
    )
    .unwrap();
    let extensions = sc_client_api::execution_extensions::ExecutionExtensions::new(
        None,
        Arc::new(executor.clone()),
    );
    let call = sc_service::client::LocalCallExecutor::new(
        Arc::clone(&backend),
        executor,
        client_config.clone(),
        extensions,
    )
    .unwrap();
    Arc::new(
        sc_service::client::Client::new(
            backend,
            call,
            spawn,
            genesis,
            store.chain().fork_blocks().clone(),
            store.chain().bad_blocks().clone(),
            None,
            None,
            client_config.clone(),
        )
        .unwrap(),
    )
}

/// An empty store at `path` over the chain spec `document` and the node's service over it.
pub(crate) fn start(path: &Path, document: &[u8]) -> (Arc<Store>, Service) {
    let (config, command) = node::configuration(document, path, &["--sync=full"], 32);
    let (store, genesis) = node::store(&config, &command, document).unwrap();
    let service = service::new_partial(&config, Arc::clone(&store), genesis).unwrap();
    (store, service)
}

struct GeneratedHistory {
    base: StateVersion,
    version: StateVersion,
    child: ChildInfo,
    changes: Vec<runtime::Changes>,
    code: Vec<u8>,
    sdk: sp_state_machine::InMemoryBackend<BlakeTwo256>,
    following_state: sp_state_machine::InMemoryBackend<BlakeTwo256>,
    parent: Header,
    target: Header,
    following: Header,
    fragments: Vec<shukuzo_store::finality::WarpSyncFragment>,
    document: Vec<u8>,
    chain: Arc<shukuzo_store::chain::Request>,
    genesis_storage: sp_storage::Storage,
}

impl GeneratedHistory {
    fn config(&self, path: &Path) -> sc_service::Configuration {
        node::configuration(
            &self.document,
            path,
            &["--sync=full", "--state-pruning=archive-canonical"],
            self.chain.requested_blocks_per_file().unwrap().get(),
        )
        .0
    }
    fn open(&self, path: &Path) -> Arc<Store> {
        let config = self.config(path);
        std::fs::create_dir_all(
            Path::new(&service::store_directory(&config.data_path)).parent().unwrap(),
        )
        .unwrap();
        Store::open(
            &service::store_directory(&config.data_path),
            Arc::clone(&self.chain),
            None,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::testing::observed,
                budgets: shukuzo_store::Budgets { cache_bytes: 8 << 20 },
            },
            None,
            &shukuzo_store::testing::RANDOMNESS,
        )
        .unwrap()
    }
}

struct Replay {
    version: StateVersion,
    number: u32,
    child: ChildInfo,
    initial: [sp_state_machine::StorageCollection; 2],
    delta: [sp_state_machine::StorageCollection; 2],
    changes: Vec<runtime::Changes>,
    code: Vec<u8>,
}

const FILE_BLOCKS: u32 = 32;

fn replay(count: u32, version: StateVersion) -> Replay {
    let child = ChildInfo::new_default(b"historical");
    let mut initial = [Vec::new(), Vec::new()];
    let mut delta = [Vec::new(), Vec::new()];
    for index in 0..count {
        let trie = index as usize % 2;
        let key = [&[0x42; 32][..], &index.to_be_bytes()].concat();
        if index % 3 != 0 {
            initial[trie].push((key.clone(), Some(vec![1; 64])));
        }
        delta[trie].push((key, if index % 3 != 2 { Some(vec![2; 64]) } else { None }));
    }
    let changes = vec![(None, delta[0].clone()), (Some(child.clone()), delta[1].clone())];
    let number = FILE_BLOCKS - 2;
    let code = generated::replaying(&changes, version, number);
    initial[0].push((CODE.to_vec(), Some(code.clone())));
    Replay { version, number, child, initial, delta, changes, code }
}

fn generated_history(count: u32, base: StateVersion, version: StateVersion) -> GeneratedHistory {
    generated_history_from(base, &replay(count, version))
}

fn generated_history_from(base: StateVersion, replay: &Replay) -> GeneratedHistory {
    let version = replay.version;
    let number = replay.number;
    let child = replay.child.clone();
    let (initial, delta, changes, code) =
        (&replay.initial, &replay.delta, &replay.changes, &replay.code);
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(vec![(None, initial[0].clone()), (Some(child.clone()), initial[1].clone())], base);
    let mut next = sdk.clone();
    next.insert(changes.clone(), version);
    let other = if version == StateVersion::V0 { StateVersion::V1 } else { StateVersion::V0 };
    assert_ne!(
        *next.root(),
        sdk.full_storage_root(
            delta[0].iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            core::iter::once((
                &child,
                delta[1].iter().map(|(key, value)| (key.as_slice(), value.as_deref()))
            )),
            other,
        )
        .0,
        "identical long-value changes distinguish the requested layouts"
    );
    let genesis = history::header(
        0,
        H256::zero(),
        BlakeTwo256::trie_root(vec![(CODE.to_vec(), code.clone())], version),
    );
    let parent = history::header(number - 1, genesis.hash(), *sdk.root());
    let target = history::child(&parent, *next.root());
    let mut following_state = next.clone();
    following_state.insert(vec![(None, vec![(CODE.to_vec(), Some(code.clone()))])], version);
    let following = history::child(&target, *following_state.root());
    let headers = [&parent, &target, &following];
    let (forks, justifications) = generated::finality(&headers);
    let fragments = headers
        .iter()
        .zip(justifications)
        .map(|(header, justification)| shukuzo_store::finality::WarpSyncFragment {
            header: (*header).clone(),
            justification,
        })
        .collect();
    let document =
        serde_json::to_vec(&spec::document("historical", [(CODE.to_vec(), code.clone())], &forks))
            .unwrap();
    let (chain, genesis_storage) = shukuzo_store::chain::Request::new(
        &document,
        &runtime::executor(),
        Some(core::num::NonZeroU32::new(number + 2).unwrap()),
        None,
    )
    .unwrap();
    let chain = Arc::new(chain);
    GeneratedHistory {
        base,
        version,
        child,
        changes: changes.clone(),
        code: code.clone(),
        sdk,
        following_state,
        parent,
        target,
        following,
        fragments,
        document,
        chain,
        genesis_storage,
    }
}

fn commit_source(
    history: &GeneratedHistory,
) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>) {
    let GeneratedHistory {
        child,
        code,
        sdk,
        parent,
        target,
        following,
        fragments,
        base: _,
        version: _,
        changes: _,
        following_state: _,
        document: _,
        chain: _,
        genesis_storage: _,
    } = history;
    let base = history.base;
    // reason: the rows are the exact transitions: the target's carry its child's new root, and
    // the following `:code` write changes a row only where it changes the value's layout.
    let key = child.prefixed_storage_key();
    let root = sp_state_machine::Backend::storage(&history.following_state, &key).unwrap();
    let mut changes = history.changes.clone();
    changes[0].1.push((key.into_inner(), root));
    let rewritten = if base == history.version {
        Vec::new()
    } else {
        vec![(None, vec![(CODE.to_vec(), Some(code.clone()))])]
    };
    let source_directory = shukuzo_test_utils::directory::scratch();
    let source = history.open(source_directory.path());
    shukuzo_test_support::commit_history!(
        source,
        [parent, target, following],
        fragments.iter().map(|fragment| &fragment.justification).collect::<Vec<_>>(),
        shukuzo_test_support::rows!(shukuzo_store, sdk, core::slice::from_ref(child), base),
        [changes, rewritten],
        shukuzo_store::Materialized::received
    );
    (source_directory, source)
}

fn written_history(
    history: &GeneratedHistory,
    source: &Arc<Store>,
    budget: &Arc<Budget>,
) -> shukuzo_test_utils::directory::Scratch {
    let directory = shukuzo_test_utils::directory::scratch();
    let target = history.open(directory.path());
    target.warp(&history.fragments).unwrap();
    let mut operation = target.begin_operation().unwrap();
    let _ = operation
        .reset_storage(
            shukuzo_test_support::storage!(
                &history.following_state,
                core::slice::from_ref(&history.child)
            ),
            history.version,
        )
        .unwrap();
    operation
        .set_block_data(
            history.following.clone(),
            Some(Vec::new()),
            None,
            None,
            NewBlockState::Final,
        )
        .unwrap();
    target.commit_operation(operation).unwrap();
    let _ = shukuzo_store::testing::record_ancestry(
        &target,
        vec![(history.target.clone(), Vec::new())],
    )
    .unwrap();
    assert!(matches!(
        target
            .settle_justifications(
                history.target.number,
                &[(
                    history.target.hash(),
                    Some(
                        (
                            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                            history.fragments[1].justification.encode(),
                        )
                            .into(),
                    ),
                )],
            )
            .unwrap(),
        shukuzo_store::Settlement::Settled(_)
    ));
    for shukuzo_store::testing::KeptFile { kind, from, file: _ } in source
        .files(None, history.parent.number, history.parent.number + 1)
        .unwrap()
        .into_iter()
        .filter(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| {
            matches!(kind, Kind::Chain(shukuzo_store::file::Chain::Merkle) | Kind::Storage(_))
        })
    {
        let _ =
            shukuzo_store::close::testing::copy_test(source, &target, &kind, from, budget).unwrap();
    }
    let _ = shukuzo_store::close::testing::write_test(
        source,
        &target,
        &Kind::Storage(Storage::Changes(Entry::Extrinsics)),
        &shukuzo_store::file::Range::Changes(history.target.number..=history.following.number),
        budget,
    )
    .unwrap();
    drop(target);
    directory
}

async fn check_cell(
    history: &GeneratedHistory,
    path: &Path,
    budget: &Arc<Budget>,
    recorded: bool,
    closed: bool,
) -> bool {
    let cache_bytes: u64 = 8 << 20;
    let (parent, target, following) = (&history.parent, &history.target, &history.following);
    let version = history.version;
    let config = history.config(path);
    let store = Store::open(
        &service::store_directory(&config.data_path),
        Arc::clone(&history.chain),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes },
        },
        None,
        &shukuzo_store::testing::RANDOMNESS,
    )
    .unwrap();
    assert!(store.chain().is_file_range_end(following.number));
    if closed {
        store.close_all().unwrap();
        if !recorded {
            assert!(
                shukuzo_store::testing::close_gap_blocks(&store, target.number..=following.number)
                    .unwrap(),
                "starting-state ancestry must include the native Block range"
            );
        }
    }
    assert_eq!(
        store.has_block_file(target.number..=following.number).unwrap(),
        closed,
        "target physical placement"
    );
    let Service {
        task_manager,
        parts:
            service::Parts {
                client,
                backend: _,
                genesis: _,
                keystore_container: _,
                import_queue: _,
                transaction_pool: _,
                link: _,
                consensus: _,
                head_executing: _,
                start: _,
            },
    } = service::new_partial(&config, Arc::clone(&store), history.genesis_storage.clone()).unwrap();
    if !recorded {
        // Unjoined imported rows are no longer execution parents. The joined-range regression
        // exercises native parents after execution joins.
        let _ = client.state_at(parent.hash()).unwrap_err();
        drop((client, store));
        shukuzo_test_support::service::shutdown(task_manager).await;
        return false;
    }
    assert_eq!(
        *client.state_at(parent.hash()).unwrap().merkle().unwrap().root().as_bytes(),
        *history.sdk.root().as_bytes()
    );
    assert_eq!(client.state_at(parent.hash()).unwrap().execution_version().unwrap().0, version);
    let block = Block { header: target.clone(), extrinsics: Vec::new() };
    client
        .runtime_api()
        .execute_block(parent.hash(), block.clone())
        .expect("Core_execute_block must reproduce the authenticated SDK root");
    client
        .runtime_api()
        .execute_block(parent.hash(), block.clone())
        .expect("the second Core call must reproduce the authenticated SDK root");
    let mut rpc = sc_rpc::state::new_full::<Store, Block, _>(
        Arc::clone(&client),
        Arc::new(task_manager.spawn_handle()),
    )
    .0
    .into_rpc();
    let _ = rpc.extensions_mut().insert(sc_rpc_api::DenyUnsafe::No);
    let request = json!({"jsonrpc":"2.0","id":1,"method":"state_traceBlock","params":[target.hash(),"","",""]}).to_string();
    let response: serde_json::Value = serde_json::from_str(
        &wait::completed("the JSON-RPC request returns", rpc.raw_json_request(&request, 1))
            .await
            .unwrap()
            .0,
    )
    .unwrap();
    assert!(
        response.get("error").is_none(),
        "state_traceBlock must execute the authenticated block: {response}"
    );
    assert_eq!(
        response["result"]["blockTrace"]["blockHash"],
        hex::encode(target.hash()),
        "trace must name the executed target"
    );
    assert_eq!(
        response["result"]["blockTrace"]["parentHash"],
        hex::encode(parent.hash()),
        "trace must execute at the authenticated parent"
    );
    if history.base == StateVersion::V0
        && history.version == StateVersion::V0
        && recorded
        && !closed
    {
        controls(&client, &rpc, &block).await;
    }
    if closed {
        closed_block_justifications(&store, history, budget);
    }

    drop((rpc, client, store));
    shukuzo_test_support::service::shutdown(task_manager).await;
    true
}

async fn controls<T: Send + Sync + 'static>(
    client: &Arc<service::Client>,
    rpc: &jsonrpsee::RpcModule<T>,
    block: &Block,
) {
    let mut wrong = block.clone();
    wrong.header.state_root = H256::repeat_byte(91);
    assert!(
        client.runtime_api().execute_block(block.header.parent_hash, wrong).is_err(),
        "execution must reject another header root"
    );
    assert!(
        client.runtime_api().execute_block(H256::repeat_byte(92), block.clone()).is_err(),
        "execution must require its parent state"
    );
    assert!(
        client.runtime_api().execute_block(block.header.hash(), block.clone()).is_err(),
        "the already-applied block is not its own parent state"
    );
    let missing = json!({"jsonrpc":"2.0","id":2,"method":"state_traceBlock","params":[H256::repeat_byte(93),"","",""]}).to_string();
    let missing: serde_json::Value = serde_json::from_str(
        &wait::completed("the JSON-RPC request returns", rpc.raw_json_request(&missing, 1))
            .await
            .unwrap()
            .0,
    )
    .unwrap();
    assert!(
        missing["error"].to_string().contains("Header not found"),
        "trace requires its stored header: {missing}"
    );
    {
        let missing = json!({"jsonrpc":"2.0","id":3,"method":"state_traceBlock","params":[block.header.parent_hash,"","",""]}).to_string();
        let missing: serde_json::Value = serde_json::from_str(
            &wait::completed("the JSON-RPC request returns", rpc.raw_json_request(&missing, 1))
                .await
                .unwrap()
                .0,
        )
        .unwrap();
        assert!(
            missing["error"].to_string().contains("Extrinsics not found"),
            "trace requires its canonical body: {missing}"
        );
    }
}

fn closed_block_justifications(
    store: &Arc<Store>,
    history: &GeneratedHistory,
    budget: &Arc<Budget>,
) {
    let pin =
        store.pin(&Kind::Chain(shukuzo_store::file::Chain::Block), history.parent.number).unwrap();
    let mut input = pin.reader().unwrap();
    let shukuzo_store::file::ReadFile { kind: _, range: _, rows, charge: _charge } =
        shukuzo_store::file::read_test(&mut input, store.chain(), budget).unwrap();
    let row = rows.iter().find(|row| row.block == history.target.number).unwrap();
    let payload = row.payload();
    let length = u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
    assert_eq!(&payload[4..4 + length], history.target.encode().as_slice());
    let appended = store.appended();
    let payload = &payload[4 + length..];
    assert_eq!(payload[0], 1, "the authenticated justification stays in the closed Block row");
    let length = u32::from_le_bytes(payload[1..5].try_into().unwrap()) as usize;
    let proofs =
        Vec::<(u64, sp_runtime::Justification)>::decode_all(&mut &payload[5..5 + length]).unwrap();
    let expected = history
        .fragments
        .iter()
        .find(|fragment| fragment.header.number == history.target.number)
        .unwrap()
        .justification
        .encode();
    assert!(proofs.iter().any(|(at, (engine, bytes))| *at <= appended
        && *engine == sp_consensus_grandpa::GRANDPA_ENGINE_ID
        && *bytes == expected));
    assert_eq!(payload[5 + length..], [0_u8; 0]);
}

/// Every parent/output layout pair, placement and state-history availability executes both SDK APIs.
async fn historical_execution_roots(count: u32) {
    shukuzo_test_support::levels::levels();
    let budget = Arc::new(Budget::new(256 << 20).unwrap());
    let replays = [StateVersion::V0, StateVersion::V1].map(|version| replay(count, version));
    for replay in &replays {
        for trie in 0..2 {
            let before = replay.initial[trie]
                .iter()
                .map(|(key, _)| key)
                .collect::<std::collections::BTreeSet<_>>();
            let (mut inserted, mut updated, mut deleted) = (0, 0, 0);
            for (key, value) in &replay.delta[trie] {
                match (before.contains(key), value.is_some()) {
                    (false, true) => inserted += 1,
                    (true, true) => updated += 1,
                    (true, false) => deleted += 1,
                    (false, false) => panic!("a deletion names a parent key"),
                }
            }
            assert!(inserted > 0 && updated > 0 && deleted > 0);
            assert_eq!(inserted + updated + deleted, count as usize / 2);
        }
    }
    for base in [StateVersion::V0, StateVersion::V1] {
        for replay in &replays {
            let history = generated_history_from(base, replay);
            let (source_directory, source) = commit_source(&history);
            let written_directory = written_history(&history, &source, &budget);
            drop(source);
            for recorded in [true, false] {
                let path =
                    if recorded { source_directory.path() } else { written_directory.path() };
                for closed in [false, true] {
                    let executed = check_cell(&history, path, &budget, recorded, closed).await;
                    assert_eq!(executed, recorded);
                }
            }
        }
    }
}

#[tokio::test]
async fn historical_execution_roots_100() {
    historical_execution_roots(100).await;
}
#[tokio::test]
async fn historical_execution_roots_6() {
    historical_execution_roots(6).await;
}

/// The hidden parent executes, and auxiliary changes follow the block's root-checked commit.
#[test]
fn hidden_execution_parent_is_executable() {
    node::run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let marker = b"executed";
        let codes = generated::upgrading(marker, b"yes");
        let root = |code: &[u8], written: bool| {
            let mut rows = vec![(CODE.to_vec(), code.to_vec())];
            if written {
                rows.push((marker.to_vec(), b"yes".to_vec()));
            }
            BlakeTwo256::trie_root(rows, StateVersion::V1)
        };
        let onchain = generated::code();
        let genesis = history::header(0, H256::zero(), root(&onchain, false));
        let mut document = spec::document(
            "execution",
            [(CODE.to_vec(), onchain)],
            &generated::finality(&[&genesis]).0,
        );
        document["codeSubstitutes"] =
            serde_json::json!({"0": format!("0x{}", hex::encode(&codes[0]))});
        let document = serde_json::to_vec(&document).unwrap();
        let (config, command) =
            node::configuration(&document, directory.path(), &["--sync=warp"], 32);
        let (store, storage) = node::store(&config, &command, &document).unwrap();
        let mut parent = genesis.clone();
        let mut headers = Vec::new();
        for (index, state_root) in
            [root(&codes[1], false), root(&codes[1], true), H256::zero()].into_iter().enumerate()
        {
            let header = history::header(index as u32 + 1, parent.hash(), state_root);
            let mut operation = store.begin_operation().unwrap();
            operation
                .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Normal)
                .unwrap();
            store.commit_operation(operation).unwrap();
            parent = header.clone();
            headers.push(header);
        }
        let target = history::child(&parent, genesis.state_root);
        let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        store
            .warp(&[shukuzo_store::finality::WarpSyncFragment {
                header: target.clone(),
                justification: shukuzo_test_support::justification::justification(
                    &target,
                    &[signer],
                    1,
                    0,
                ),
            }])
            .unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage.clone(), StateVersion::V1).unwrap();
        operation
            .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let _ = shukuzo_store::testing::record_ancestry(
            &store,
            headers.iter().rev().cloned().map(|header| (header, Vec::new())).collect(),
        )
        .unwrap();
        store.close_all().unwrap();
        let head = store.head();
        let (config, _) = node::configuration(
            &document,
            directory.path(),
            &["--sync=full"],
            store.chain().blocks_per_file(),
        );
        let (_, storage) = service::chain(
            &config,
            &document,
            None,
            core::num::NonZeroU32::new(store.chain().blocks_per_file()),
            None,
        )
        .unwrap();
        let mut service =
            service::new_partial(&config, Arc::clone(&store), storage.clone()).unwrap();
        let mut wrong_genesis = storage.clone();
        let _ = wrong_genesis.top.insert(b"unbound".to_vec(), b"value".to_vec());
        assert!(matches!(
            shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &wrong_genesis)
                .map_err(sp_blockchain::Error::from),
            Err(sp_blockchain::Error::InvalidStateRoot)
        ));
        let backend =
            shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
        let execution = execution_client(
            &service::client_config(&config, store.chain()),
            &store,
            Arc::clone(&backend),
            Box::new(service.task_manager.spawn_handle()),
        );
        assert_eq!(
            backend.blockchain().status(genesis.hash()).unwrap(),
            sp_blockchain::BlockStatus::InChain
        );
        assert!(
            sc_client_api::backend::AuxStore::insert_aux(
                &*backend,
                &[(&b"execution"[..], &b"aux"[..])],
                &[],
            )
            .is_err()
        );
        assert!(
            sc_client_api::backend::AuxStore::get_aux(&*store, b"execution").unwrap().is_none()
        );
        assert!(
            sc_client_api::backend::AuxStore::insert_aux(&*backend, &[], &[&b"execution"[..]])
                .is_err()
        );
        assert_eq!(
            sc_client_api::backend::AuxStore::get_aux(&*execution, b"execution").unwrap(),
            None
        );
        assert!(
            sc_client_api::backend::AuxStore::insert_aux(
                &*execution,
                &[(&b"unused"[..], &b"write"[..])],
                &[]
            )
            .is_err()
        );
        assert!(matches!(backend.pin_block(genesis.hash()), Err(sp_blockchain::Error::Backend(_))));
        backend.unpin_block(genesis.hash());
        for header in &headers[..2] {
            execute_client(&execution, &backend, {
                let mut block = sc_consensus::BlockImportParams::new(
                    sp_consensus::BlockOrigin::File,
                    header.clone(),
                );
                block.body = Some(Vec::new());
                block
            })
            .unwrap();
            assert!(backend.have_state_at(header.hash(), header.number));
            assert!(!store.have_state_at(header.hash(), header.number));
            let _ = service.parts.client.state_at(header.hash()).unwrap_err();
        }
        let state = backend
            .state_at(headers[1].hash(), sc_client_api::TrieCacheContext::Untrusted)
            .unwrap();
        assert_eq!(
            sp_state_machine::Backend::storage(&state, marker).unwrap(),
            Some(b"yes".to_vec())
        );
        assert_eq!(
            sp_state_machine::Backend::storage(&state, CODE).unwrap(),
            Some(codes[1].clone())
        );
        drop(state);
        let error = execute_client(&execution, &backend, {
            let mut block = sc_consensus::BlockImportParams::new(
                sp_consensus::BlockOrigin::File,
                headers[2].clone(),
            );
            block.body = Some(Vec::new());
            block
        })
        .unwrap_err();
        assert!(error.to_string().to_ascii_lowercase().contains("state root"), "{error}");
        assert!(!backend.have_state_at(headers[2].hash(), headers[2].number));
        let parent = execution.state_at(headers[1].hash()).unwrap();
        assert_eq!(
            sp_state_machine::Backend::storage(&parent, marker).unwrap(),
            Some(b"yes".to_vec())
        );
        let head_state = service.parts.client.state_at(target.hash()).unwrap();
        assert_eq!(
            sp_state_machine::Backend::storage(&head_state, CODE).unwrap(),
            Some(generated::code())
        );
        assert_eq!(store.head(), head);
        let mut block = sc_consensus::BlockImportParams::new(
            sp_consensus::BlockOrigin::File,
            headers[0].clone(),
        );
        block.import_existing = true;
        block.state_action = sc_consensus::StateAction::Execute;
        block.fork_choice = Some(sc_consensus::ForkChoiceStrategy::Custom(false));
        block.body = Some(Vec::new());
        let client = &*service.parts.client;
        assert!(matches!(
            node::alive(
                "the hidden-parent block import returns",
                &mut [("importing", &mut service.task_manager)],
                sc_consensus::BlockImport::import_block(&client, block),
            )
            .await
            .unwrap(),
            sc_consensus::ImportResult::MissingState
        ));
        assert!(!store.have_state_at(headers[0].hash(), headers[0].number));
        let boundary =
            shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
        let boundary_client = execution_client(
            &service::client_config(&config, store.chain()),
            &store,
            Arc::clone(&boundary),
            Box::new(service.task_manager.spawn_handle()),
        );
        assert_eq!(store.status(headers[0].hash()).unwrap(), sp_blockchain::BlockStatus::InChain);
        assert_eq!(
            boundary.blockchain().status(headers[0].hash()).unwrap(),
            sp_blockchain::BlockStatus::Unknown
        );
        execute_client(&boundary_client, &boundary, {
            let mut block = sc_consensus::BlockImportParams::new(
                sp_consensus::BlockOrigin::File,
                headers[0].clone(),
            );
            block.body = Some(Vec::new());
            block
        })
        .unwrap();
        assert!(boundary.have_state_at(headers[0].hash(), headers[0].number));
        let _ = backend
            .state_at(genesis.hash(), sc_client_api::TrieCacheContext::Untrusted)
            .unwrap_err();
        assert!(
            sc_client_api::backend::AuxStore::get_aux(&*store, b"execution").unwrap().is_none()
        );
        let _ = backend.begin_operation().unwrap_err();
        assert!(backend.finalize_block(headers[1].hash(), None).is_err());
        assert_eq!(backend.blockchain().info().best_hash, headers[1].hash());
        assert_eq!(backend.blockchain().info().finalized_hash, headers[1].hash());
        assert_eq!(
            backend.blockchain().status(headers[2].hash()).unwrap(),
            sp_blockchain::BlockStatus::Unknown
        );
    });
}

/// The client over an empty store commits the chain spec's genesis as its finalized block, and its
/// runtime API executes the genesis code over the store's state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_assembles() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, service) = start(directory.path(), &spec::small(&[spec::small_genesis()]));
    let hash = store.chain().genesis().hash();
    let client = service.parts.client;
    let info = client.info();
    assert_eq!((info.genesis_hash, info.finalized_hash, info.finalized_number), (hash, hash, 0));
    assert_eq!(client.runtime_api().version(hash).unwrap(), *store.chain().code().version());
}

/// Genesis assembly uses the chain's prepared header and version, while mismatched supplied
/// storage is refused by the root check before any genesis block is committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_genesis_refuses_other_storage() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = spec::small(&[spec::small_genesis()]);
    let (config, command) = node::configuration(&document, directory.path(), &["--sync=full"], 32);
    let (store, mut genesis) = node::store(&config, &command, &document).unwrap();
    let _ = genesis.top.insert(CODE.to_vec(), b"another genesis".to_vec());
    let error = service::new_partial(&config, Arc::clone(&store), genesis)
        .err()
        .expect("different genesis storage is refused");
    assert!(
        matches!(error, sc_service::Error::Client(sp_blockchain::Error::InvalidStateRoot)),
        "{error:?}"
    );
    assert!(store.head().is_none());
}

/// The declared runtime APIs bind no runtime: Finney's protected runtime declares every one of
/// them, through its own `Core_version`, at the declared version.
#[test]
fn client_apis_exist_in_the_finney_runtime() {
    let (blob, _, _) = subtensor();
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(blob)),
        "2cd343bec81ad88125ebc68a76e176fb566da800dabc0c2421a10bd6ff90f189"
    );
    let version = runtime::executor()
        .uncached_call(
            RuntimeBlob::uncompress_if_needed(blob).unwrap(),
            &mut BasicExternalities::new_empty(),
            MissingImports::Reject,
            "Core_version",
            &[],
        )
        .unwrap();
    let version = RuntimeVersion::decode(&mut version.as_slice()).unwrap();
    for (id, declared) in service::RUNTIME_API_VERSIONS.iter() {
        assert_eq!(
            version.api_version(id),
            Some(*declared),
            "{} in spec {}",
            hex::encode(id),
            version.spec_version
        );
    }
}

/// A generated chain whose genesis `:code` is `first` and whose block 1 writes `second`, each block
/// a configured hard fork, and the client over its store; block 1 is imported best and unfinalized.
fn upgrade(
    path: &Path,
    first: &[u8],
    second: &[u8],
) -> (Arc<Store>, Arc<service::Client>, TaskManager, [H256; 2]) {
    let executor = runtime::executor();
    let version = Code::new(first, &executor).unwrap().version().state_version();
    let genesis = Header {
        number: 0,
        parent_hash: H256::zero(),
        state_root: BlakeTwo256::trie_root(vec![(CODE.to_vec(), first.to_vec())], version),
        extrinsics_root: BlakeTwo256::trie_root(Vec::new(), version),
        digest: Default::default(),
    };
    let next = Header {
        number: 1,
        parent_hash: genesis.hash(),
        state_root: BlakeTwo256::trie_root(vec![(CODE.to_vec(), second.to_vec())], version),
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), version),
        digest: history::digest(1),
    };
    let forks = [&genesis, &next].map(|header| spec::fork(0, (header.hash(), header.number)));
    let document = spec::document("upgrade", [(CODE.to_vec(), first.to_vec())], &forks);
    let (store, service) = start(path, &serde_json::to_vec(&document).unwrap());
    let Service {
        task_manager: tasks,
        parts:
            service::Parts {
                client,
                backend: _,
                genesis: _,
                keystore_container: _,
                import_queue: _,
                transaction_pool: _,
                link: _,
                consensus: _,
                head_executing: _,
                start: _,
            },
    } = service;
    assert_eq!(client.info().genesis_hash, genesis.hash());
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, genesis.hash()).unwrap();
    operation.update_storage(vec![(CODE.to_vec(), Some(second.to_vec()))], Vec::new()).unwrap();
    operation
        .set_block_data(next.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    store.commit_operation(operation).unwrap();
    (store, client, tasks, [genesis.hash(), next.hash()])
}

/// The client's runtime API calls follow `:code` with no code change: over a generated chain
/// whose block 1 replaces Subtensor's spec-101 code with its spec-143 code, each block answers
/// `state_getRuntimeVersion` and `Metadata_metadata` from the code its own state holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_calls_follow_upgrades() {
    let first = "47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f";
    let recorded = crate::support::runtime_143();
    let runtimes = [
        (
            protected(format!("runtime/{first}.blob")),
            protected(format!("runtime/{first}.metadata")),
            101,
        ),
        (recorded.0.clone(), recorded.1.clone(), 143),
    ];
    let directory = shukuzo_test_utils::directory::scratch();
    let (_store, client, _tasks, blocks) =
        upgrade(directory.path(), &runtimes[0].0, &runtimes[1].0);
    for (hash, (_, metadata, spec)) in blocks.into_iter().zip(&runtimes) {
        assert_eq!(client.runtime_version_at(hash).unwrap().spec_version, *spec);
        let answer =
            client.executor().call(hash, "Metadata_metadata", &[], CallContext::Offchain).unwrap();
        assert_eq!(Vec::<u8>::decode_all(&mut answer.as_slice()).unwrap(), *metadata);
    }
}

struct Upgrade {
    document: Vec<u8>,
    headers: [Header; 2],
    files: Vec<(std::path::PathBuf, Vec<u8>)>,
}

fn upgrade_image() -> &'static Upgrade {
    static IMAGE: std::sync::LazyLock<Upgrade> = std::sync::LazyLock::new(|| {
        let first = crate::support::runtime_143().0.clone();
        let (second, version, root) = subtensor();
        assert_eq!(
            Code::new(&first, &runtime::executor()).unwrap().version().state_version(),
            *version
        );
        let genesis = Header {
            number: 0,
            parent_hash: H256::zero(),
            state_root: BlakeTwo256::trie_root(vec![(CODE.to_vec(), first.clone())], *version),
            extrinsics_root: BlakeTwo256::trie_root(Vec::new(), *version),
            digest: Default::default(),
        };
        let next = Header {
            number: 1,
            parent_hash: genesis.hash(),
            state_root: *root,
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), *version),
            digest: history::digest(1),
        };
        let forks = [&genesis, &next].map(|header| spec::fork(0, (header.hash(), header.number)));
        let document =
            serde_json::to_vec(&spec::document("upgrade", [(CODE.to_vec(), first)], &forks))
                .unwrap();
        let (chain, storage) = shukuzo_store::chain::Request::new(
            &document,
            &runtime::executor(),
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = shukuzo_store::testing::open(
            directory.path(),
            chain,
            Some(shukuzo_store::pruning::Pruning {
                states: Some(shukuzo_node::cli::pruning::sdk_window()),
                blocks: Some(shukuzo_node::cli::pruning::sdk_window()),
            }),
            shukuzo_store::sync::testing::observed,
        );
        let mut operation = store.begin_operation().unwrap();
        assert_eq!(operation.reset_storage(storage, *version).unwrap(), genesis.state_root);
        operation
            .set_block_data(genesis.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, genesis.hash()).unwrap();
        operation.update_storage(vec![(CODE.to_vec(), Some(second.clone()))], Vec::new()).unwrap();
        operation
            .set_block_data(next.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        store.commit_operation(operation).unwrap();
        Backend::finalize_block(&*store, next.hash(), None).unwrap();
        assert_eq!(store.head(), Some((1, next.hash())));
        drop(store);
        let files = crate::setup::store_files(directory.path(), directory.path());
        eprintln!(
            "upgrade image: {} files, {} bytes per private copy",
            files.len(),
            files.iter().map(|(_, bytes)| bytes.len()).sum::<usize>()
        );
        Upgrade { document, headers: [genesis, next], files }
    });
    &IMAGE
}

fn copy_upgrade(path: &Path) {
    crate::setup::copy_store(path, &upgrade_image().files);
}

/// A private store and SDK client over the finalized spec-143 to spec-447 upgrade.
fn upgraded(path: &Path) -> (Arc<Store>, Arc<service::Client>, TaskManager, [H256; 2]) {
    let image = upgrade_image();
    let (config, command) = node::configuration(&image.document, path, &["--sync=full"], 32);
    copy_upgrade(&service::store_directory(&config.data_path));
    let (store, genesis) = node::store(&config, &command, &image.document).unwrap();
    let Service {
        task_manager: tasks,
        parts:
            service::Parts {
                client,
                backend: _,
                genesis: _,
                keystore_container: _,
                import_queue: _,
                transaction_pool: _,
                link: _,
                consensus: _,
                head_executing: _,
                start: _,
            },
    } = service::new_partial(&config, Arc::clone(&store), genesis).unwrap();
    let blocks = image.headers.each_ref().map(Header::hash);
    assert_eq!(client.info().genesis_hash, blocks[0]);
    assert_eq!(store.head(), Some((1, blocks[1])));
    (store, client, tasks, blocks)
}

/// The rows of `sql` at the store's finalized head, with runtime calls through `client`.
async fn query(
    store: &Arc<Store>,
    client: &service::Client,
    sql: &str,
) -> Result<RecordBatch, String> {
    wait::completed("the SQL query returns its batch", async {
        let head = store.finalized(None).unwrap().unwrap();
        // reason: an edge renders an error with its cause chain.
        let reader = Session::new(&Head::new(Arc::clone(store)), head, 64 << 20)
            .map_err(|error| shukuzo_core::error::report(&error))?
            .with_executor(Arc::new(client.executor().clone()))
            .execute(sql, ParamValues::List(Vec::new()))
            .await
            .map_err(|error| shukuzo_core::error::report(&error))?;
        let batches = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
            .await
            .unwrap()
            .map_err(|error| shukuzo_core::error::report(&error))?;
        let [batch] = batches.try_into().unwrap();
        Ok(batch)
    })
    .await
}

/// The first row of `column` as text.
fn text(batch: &RecordBatch, column: usize) -> String {
    arrow::util::display::array_value_to_string(batch.column(column), 0).unwrap()
}

/// A constant of Proxy's `ProxyType`, the input of the `is_superset` view function `code`
/// declares: its first variant, built from the declared variant names.
fn any_proxy_type(code: &[u8]) -> (String, String) {
    let executor = runtime::executor();
    let metadata = Code::new(code, &executor).unwrap().metadata().unwrap();
    let frame_metadata::RuntimeMetadata::V16(declared) = &metadata.original().1 else {
        panic!("spec 447 declares metadata V16")
    };
    let proxy = declared.pallets.iter().find(|pallet| pallet.name == "Proxy").unwrap();
    let superset =
        proxy.view_functions.iter().find(|function| function.name == "is_superset").unwrap();
    let scale_info::TypeDef::Variant(proxy_type) =
        &declared.types.resolve(superset.inputs[0].ty.id).unwrap().type_def
    else {
        panic!("ProxyType is an enum")
    };
    let mut variants = proxy_type.variants.clone();
    variants.sort_by_key(|variant| variant.index);
    let whole = format!(
        "named_struct('tag', '{}', 'variants', named_struct({}))",
        variants[0].name,
        variants
            .iter()
            .enumerate()
            .map(|(position, variant)| format!(
                "'{}', {}",
                variant.name,
                if position == 0 { "true" } else { "CAST(NULL AS BOOLEAN)" }
            ))
            .collect::<Vec<_>>()
            .join(", ")
    );
    (whole, format!("'{}'", variants[0].name))
}

/// `runtime_call` encodes its inputs and decodes its result by the runtime API declaration of the
/// metadata at its block: each typed column equals the SDK type decoded from `state_call`'s bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_calls_are_typed_by_metadata() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, client, _tasks, [_, block]) = upgraded(directory.path());
    let call = |method: &str, input: &[u8]| {
        client.executor().call(block, method, input, CallContext::Offchain).unwrap()
    };

    let version = RuntimeVersion::decode_all(&mut call("Core_version", &[]).as_slice()).unwrap();
    let rows = query(
        &store,
        &client,
        "SELECT value.spec_name, value.spec_version, cardinality(value.apis), value.apis[1]['_1'] \
         FROM runtime_call('Core', 'version', block => 1)",
    )
    .await
    .unwrap();
    assert_eq!(
        (0..4).map(|column| text(&rows, column)).collect::<Vec<_>>(),
        [
            version.spec_name.to_string(),
            version.spec_version.to_string(),
            version.apis.len().to_string(),
            version.apis[0].1.to_string(),
        ]
    );

    let versions =
        Vec::<u32>::decode_all(&mut call("Metadata_metadata_versions", &[]).as_slice()).unwrap();
    let rows = query(
        &store,
        &client,
        "SELECT CAST(value AS VARCHAR) FROM runtime_call('Metadata', 'metadata_versions', block => 1)",
    )
    .await
    .unwrap();
    assert_eq!(
        text(&rows, 0),
        format!("[{}]", versions.iter().map(u32::to_string).collect::<Vec<_>>().join(", "))
    );

    let account = [7; 32];
    let nonce =
        u32::decode_all(&mut call("AccountNonceApi_account_nonce", &account).as_slice()).unwrap();
    let rows = query(
        &store,
        &client,
        &format!(
            "SELECT value FROM runtime_call('AccountNonceApi', 'account_nonce', X'{}', block => 1)",
            hex::encode(account)
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        (rows.schema().field(0).data_type(), text(&rows, 0)),
        (&arrow::datatypes::DataType::UInt32, nonce.to_string())
    );

    let address = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
        &sp_core::crypto::AccountId32::new(account),
        42_u16.into(),
    );
    let rows = query(
        &store,
        &client,
        &format!("SELECT value FROM runtime_call('AccountNonceApi', 'account_nonce', '{address}')"),
    )
    .await
    .unwrap();
    assert_eq!(text(&rows, 0), nonce.to_string());

    let dynamic = call("SubnetInfoRuntimeApi_get_dynamic_info", &1_u16.encode());
    let rows = query(
        &store,
        &client,
        "SELECT value IS NULL FROM runtime_call('SubnetInfoRuntimeApi', 'get_dynamic_info', 1, block => 1)",
    )
    .await
    .unwrap();
    assert_eq!(text(&rows, 0), (dynamic == [0]).to_string());

    let error = query(
        &store,
        &client,
        "SELECT * FROM runtime_call('AccountNonceApi', 'account_nonce', block => 1)",
    )
    .await
    .unwrap_err();
    assert!(error.contains("declares 1 inputs, got 0"), "{error}");
}

/// The callable runtime APIs and view functions are those the metadata at each block declares, so
/// the generated upgrade from spec 143, whose metadata V14 declares none, to spec 447 changes them
/// with no code change. Spec 447 declares view functions but not the `RuntimeViewFunction` API,
/// so calling one refuses with the executor's error. Planning a call executes nothing: `DESCRIBE`
/// and `EXPLAIN` state that relation's fields from the metadata at its block, and only reading it
/// reaches the executor's refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_call_set_follows_upgrades() {
    let (subtensor, ..) = subtensor();
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, client, _tasks, _) = upgraded(directory.path());
    let (any, name) = any_proxy_type(subtensor);

    for (sql, expected) in [
        (
            "SELECT value.spec_version FROM runtime_call('Core', 'version', block => 1)".to_owned(),
            Ok("447".to_owned()),
        ),
        (
            "SELECT value IS NOT NULL FROM \
             runtime_call('SubnetRegistrationRuntimeApi', 'get_network_registration_cost', block => 1)"
                .to_owned(),
            Ok("true".to_owned()),
        ),
        (
            "SELECT * FROM runtime_call('Core', 'version', block => 0)".to_owned(),
            Err("metadata V14 at block 0 declares no runtime API"),
        ),
        (
            "SELECT * FROM runtime_call('DelegateInfoRuntimeApi', 'get_delegated_stake', block => 1)"
                .to_owned(),
            Err("Runtime API method `get_delegated_stake` not found"),
        ),
        (
            format!("SELECT * FROM view_function('Proxy', 'is_superset', {any}, {any}, block => 0)"),
            Err("metadata V14 at block 0 declares no view function"),
        ),
        (
            format!("SELECT * FROM view_function('Proxy', 'is_superset', {any}, {any}, block => 1)"),
            Err("Exported method RuntimeViewFunction_execute_view_function is not found"),
        ),
        // reason: a text names a variant that carries no value, so it encodes and reaches the
        // executor as the whole form does.
        (
            format!("SELECT * FROM view_function('Proxy', 'is_superset', {name}, {any}, block => 1)"),
            Err("Exported method RuntimeViewFunction_execute_view_function is not found"),
        ),
        (
            format!("SELECT * FROM view_function('Proxy', 'is_superset', 'NoSuch', {any}, block => 1)"),
            Err("cannot be encoded as"),
        ),
        (
            "SELECT * FROM runtime_call('Core', 'version', block => 1, block_start => 0)"
                .to_owned(),
            Err("cannot combine block with block_start"),
        ),
        (
            "SELECT * FROM runtime_call('Core', 'version', block_end => 1)".to_owned(),
            Err("needs block_start"),
        ),
        (
            "SELECT * FROM runtime_call('Core', 'version', block_start => 1, block_end => 0)"
                .to_owned(),
            Err("invalid runtime_call range 1..=0 at session block 1"),
        ),
        (
            "SELECT * FROM runtime_call('Core', 'version', block => 2)".to_owned(),
            Err("invalid runtime_call range 2..=2 at session block 1"),
        ),
        (
            "SELECT * FROM runtime_call('Core', 'version', block => null)".to_owned(),
            Err("invalid block for runtime_call"),
        ),
        (
            "SELECT * FROM runtime_call('Core', 'version', block => 1, block => 1)".to_owned(),
            Err("repeated argument block"),
        ),
        (
            "SELECT * FROM runtime_call('Core', 'version', unknown => 1)".to_owned(),
            Err("unknown argument unknown"),
        ),
    ] {
        match (query(&store, &client, &sql).await, expected) {
            (Ok(rows), Ok(expected)) => assert_eq!(text(&rows, 0), expected, "{sql}"),
            (Err(error), Err(expected)) => assert!(error.contains(expected), "{sql}: {error}"),
            (actual, expected) => panic!("{sql}: {actual:?}, expected {expected:?}"),
        }
    }
    let call =
        format!("SELECT * FROM view_function('Proxy', 'is_superset', {any}, {any}, block => 1)");
    let fields = query(&store, &client, &format!("DESCRIBE {call}")).await.unwrap();
    assert_eq!(text(&fields, 0), "block");
    assert_eq!(fields.num_rows(), 3);
    assert_eq!(
        arrow::util::display::array_value_to_string(fields.column(0), 1).unwrap(),
        "timestamp"
    );
    assert_eq!(arrow::util::display::array_value_to_string(fields.column(0), 2).unwrap(), "value");
    let _ = query(&store, &client, &format!("EXPLAIN {call}")).await.unwrap();
}

/// A call plans only at a block whose state the store keeps, and keeps that state for its scan,
/// as `chainHead_v1` pins a block: under `--state-pruning 2`, retained state below the window
/// answers, and a call planned at the window's first block still answers after the head advances
/// and file removal runs, until the call is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calls_pin_their_block() {
    let counter = b"counter".as_slice();
    let (code, version, state_root) = subtensor();
    let (version, state_root) = (*version, *state_root);
    let mut headers = vec![Header {
        number: 0,
        parent_hash: H256::zero(),
        state_root,
        extrinsics_root: BlakeTwo256::trie_root(Vec::new(), version),
        digest: Default::default(),
    }];
    while headers.len() < 34 {
        let parent = headers.last().unwrap();
        headers.push(Header {
            number: parent.number + 1,
            parent_hash: parent.hash(),
            state_root: BlakeTwo256::trie_root(
                vec![
                    (CODE.to_vec(), code.clone()),
                    (counter.to_vec(), (parent.number + 1).to_le_bytes().to_vec()),
                ],
                version,
            ),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), version),
            digest: history::digest(u64::from(parent.number) + 1),
        });
    }
    let forks: Vec<_> =
        headers.iter().map(|header| spec::fork(0, (header.hash(), header.number))).collect();
    let document =
        serde_json::to_vec(&spec::document("pinned", [(CODE.to_vec(), code.clone())], &forks))
            .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let (config, command) =
        node::configuration(&document, directory.path(), &["--sync=full", "--state-pruning=2"], 32);
    let (store, genesis) = node::store(&config, &command, &document).unwrap();
    let Service {
        task_manager: _tasks,
        parts:
            service::Parts {
                client,
                backend: _,
                genesis: _,
                keystore_container: _,
                import_queue: _,
                transaction_pool: _,
                link: _,
                consensus: _,
                head_executing: _,
                start: _,
            },
    } = service::new_partial(&config, Arc::clone(&store), genesis).unwrap();
    let import = |header: &Header| {
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
        let value = header.number.to_le_bytes();
        let (root, transaction) = operation
            .state()
            .unwrap()
            .unwrap()
            .storage_root(core::iter::once((counter, Some(value.as_slice()))), version);
        assert_eq!(root, header.state_root);
        operation.update_db_storage(transaction).unwrap();
        operation
            .update_storage(vec![(counter.to_vec(), Some(value.to_vec()))], Vec::new())
            .unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        store.commit_operation(operation).unwrap();
        // reason: the client's `finalize_block` pins each block for its finality notification
        // until a task it spawned unpins it (`client.rs:290-304`), which keeps the block's state
        // past pruning for as long as that task takes, so the store finalizes it directly.
        Backend::finalize_block(&*store, header.hash(), None).unwrap();
        store.close_all().unwrap();
        let _ = store.prune().unwrap();
    };
    // reason: an undrained finality stream holds every notification it is sent, as a slow
    // subscriber does; the store's own finality sends none, so nothing pins a pruned block.
    let _finality = sc_client_api::BlockchainEvents::finality_notification_stream(&*client);
    for header in &headers[1..=3] {
        import(header);
    }
    let call = |block: u32| {
        format!("SELECT value.spec_version FROM runtime_call('Core', 'version', block => {block})")
    };
    let retained = query(&store, &client, &call(1)).await.unwrap();
    assert_eq!(text(&retained, 0), "447");
    let head = store.finalized(None).unwrap().unwrap();
    let reader = Session::new(&Head::new(Arc::clone(&store)), head, 64 << 20)
        .unwrap()
        .with_executor(Arc::new(client.executor().clone()))
        .execute(&call(2), ParamValues::List(Vec::new()))
        .await
        .unwrap();
    for header in &headers[4..] {
        import(header);
    }
    assert_eq!(store.head(), Some((33, headers[33].hash())));
    let pinned = headers[2].hash();
    assert!(store.have_state_at(pinned, 2));
    let changes = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(counter).into_owned())));
    let old_changes = || {
        store
            .files(None, 0, 32)
            .unwrap()
            .iter()
            .filter(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| *kind == changes)
            .count()
    };
    assert_ne!(old_changes(), 0, "the call keeps its changes files");
    let batches = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(text(&batches[0], 0), "447");
    let removal = store.prune().unwrap();
    assert_eq!(old_changes(), 0, "pruning returned {removal:?}");
    assert!(!store.have_state_at(pinned, 2));
}

/// Fresh service processes keep the genesis runtime and every declared substitute in the SDK cache,
/// and a later process loads each of them from it without compiling; a cache path that cannot be a
/// directory refuses the executor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::disallowed_methods,
    reason = "the test re-runs its own binary as a child that receives its arguments through the environment"
)]
async fn compiled_runtimes_are_kept_for_later_processes() {
    use core::mem::ManuallyDrop;
    use core::panic::AssertUnwindSafe;
    use core::time::Duration;
    use std::fs;
    use std::io::Write as _;
    use std::panic::catch_unwind;

    const CHILD: &str = "SHUKUZO_TEST_COMPILED_RUNTIME_CACHE_BASE";
    const BLOCKED: &str = "SHUKUZO_TEST_COMPILED_RUNTIME_CACHE_BLOCKED";
    const PASS: &str = "SHUKUZO_TEST_COMPILED_RUNTIME_CACHE_PASS";
    const TEST: &str = "client::compiled_runtimes_are_kept_for_later_processes";
    const WAIT: Duration = Duration::from_secs(60);

    /// Each compiled module file by its path, with the inode, the modification time and the length.
    type Files = BTreeMap<String, (u64, i64, i64, u64)>;

    /// The compiled modules under `modules`, each by its path below it, with the inode, the
    /// modification time and the length that identify one write of it: wasmtime-cache 8.0.1 writes
    /// a module only after it compiled one the cache lacked or could not load, to a new file it
    /// renames over the path (`lib.rs:153-182,203-226`), and only reads it at a lookup.
    fn written(modules: &Path) -> Files {
        use std::os::unix::fs::MetadataExt as _;
        let mut files = BTreeMap::new();
        let Ok(compilers) = fs::read_dir(modules) else { return files };
        for compiler in compilers {
            for entry in fs::read_dir(compiler.unwrap().path()).unwrap() {
                let file = entry.unwrap().path();
                if file.is_file() && file.extension().is_none() {
                    let metadata = file.metadata().unwrap();
                    let _ = files.insert(
                        file.strip_prefix(modules).unwrap().display().to_string(),
                        (metadata.ino(), metadata.mtime(), metadata.mtime_nsec(), metadata.size()),
                    );
                }
            }
        }
        files
    }

    /// The modules `cache` holds, as one line of the child's log.
    fn state(cache: &Path) -> String {
        serde_json::json!(written(&cache.join("wasmtime/modules"))).to_string()
    }

    let expected = runtime::empty_metadata();
    let mut document: serde_json::Value =
        serde_json::from_slice(&spec::small(&[spec::small_genesis()])).unwrap();
    document["codeSubstitutes"] = serde_json::json!({
        "1": format!("0x{}", hex::encode(runtime::metadata_code(2, 1, runtime::empty_metadata()))),
        "2": format!("0x{}", hex::encode(runtime::metadata_code(3, 1, runtime::empty_metadata())))
    });
    let document = serde_json::to_vec(&document).unwrap();
    if let Some(path) = std::env::var_os(CHILD) {
        let (config, _) = node::configuration(&document, Path::new(&path), &["--sync=full"], 32);
        sc_tracing::logging::LoggerBuilder::new("warn").init().unwrap();
        let cache = if std::env::var_os(BLOCKED).is_some() {
            Path::new(&path).join("blocked")
        } else {
            config.data_path.join("executor")
        };
        // The SDK buffers logs, so phase markers must use the same writer to keep their order.
        drop(writeln!(std::io::stderr(), "runtime cache state before start: {}", state(&cache)));
        drop(writeln!(std::io::stderr(), "runtime cache phase: start"));
        let (chain, genesis) =
            service::chain(&config, &document, Some(&cache), core::num::NonZeroU32::new(32), None)
                .unwrap();
        assert_eq!(chain.substitutes().keys().copied().collect::<Vec<_>>(), [2, 3]);
        assert_eq!(chain.substitutes()[&2].0, 1);
        assert_eq!(chain.substitutes()[&3].0, 2);
        for (version, code) in core::iter::once(chain.code().as_ref())
            .chain(chain.substitutes().values().map(|(_, code)| code.as_ref()))
            .enumerate()
        {
            assert_eq!(code.version().spec_version, (version + 1) as u32);
            assert_eq!(code.metadata().unwrap().original().as_ref().encode(), expected.encode());
        }
        let (store, _) = service::open(
            &config,
            chain,
            shukuzo_store::pruning::Request::default(),
            service::resources(
                shukuzo_store::sync::testing::observed,
                shukuzo_store::SeedableRandomState::fixed(),
            ),
            &shukuzo_store::testing::RANDOMNESS,
        )
        .unwrap();
        let partial = service::new_partial(&config, Arc::clone(&store), genesis).unwrap();
        assert_eq!(partial.parts.client.info().genesis_hash, store.chain().genesis().hash());
        assert_eq!(partial.parts.client.info().finalized_number, 0);
        let (mut tasks, network, rpc, _) = node::Running::start(config, partial);
        let (health, _) = node::alive(
            "the runtime-cache node answers system_health",
            &mut [("runtime-cache node", &mut tasks)],
            rpc.rpc_query(r#"{"jsonrpc":"2.0","id":1,"method":"system_health","params":[]}"#),
        )
        .await
        .unwrap();
        assert!(
            serde_json::from_str::<serde_json::Value>(&health).unwrap().get("result").is_some()
        );
        drop((network, rpc));
        tasks.stop().await;
        if std::env::var(PASS).unwrap() == "first" {
            for code in core::iter::once(store.chain().code())
                .chain(store.chain().substitutes().values().map(|(_, code)| code))
            {
                let _ = store.runtime(code.blob()).unwrap().metadata().unwrap();
            }
        }
        // reason: the JSON-RPC serving threads, which no task registry lists, own the store
        // until they observe the server's stop.
        let closed = store.closed();
        drop(store);
        shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
        drop(writeln!(std::io::stderr(), "runtime cache state before offline: {}", state(&cache)));
        drop(writeln!(std::io::stderr(), "runtime cache phase: offline"));
        let (config, _) = node::configuration(&document, Path::new(&path), &["--sync=full"], 32);
        let (chain, _) =
            service::chain(&config, &document, Some(&cache), core::num::NonZeroU32::new(32), None)
                .unwrap();
        let (store, _) = service::open(
            &config,
            chain,
            shukuzo_store::pruning::Request::default(),
            service::resources(
                shukuzo_store::sync::testing::observed,
                shukuzo_store::SeedableRandomState::fixed(),
            ),
            &shukuzo_store::testing::RANDOMNESS,
        )
        .unwrap();
        for code in core::iter::once(store.chain().code())
            .chain(store.chain().substitutes().values().map(|(_, code)| code))
        {
            let (version, _) = store.prepared(&code.hash()).unwrap().unwrap();
            assert_eq!(version.spec_version, code.version().spec_version);
        }
        let head = store.finalized(None).unwrap().unwrap();
        let reader = Session::new(&Head::new(Arc::clone(&store)), head, 64 << 20)
            .unwrap()
            .execute(
                "SELECT spec_version, metadata_identity FROM runtimes ORDER BY spec_version",
                ParamValues::List(Vec::new()),
            )
            .await
            .unwrap();
        let batches = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
            .await
            .unwrap()
            .unwrap();
        let versions: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(move |row| {
                    assert!(!batch.column(1).is_null(row));
                    arrow::util::display::array_value_to_string(batch.column(0), row).unwrap()
                })
            })
            .collect();
        assert_eq!(versions, ["1", "2", "3"]);
        drop(batches);
        drop(Arc::into_inner(store).expect("the offline query releases the native store"));
        drop(writeln!(std::io::stderr(), "runtime cache state before finished: {}", state(&cache)));
        drop(writeln!(std::io::stderr(), "runtime cache phase: finished"));
        return;
    }

    let directory = ManuallyDrop::new(shukuzo_test_utils::directory::scratch());
    eprintln!("cache test directory {}", directory.path().display());
    let base = directory.path().join("base");
    let (config, _) = node::configuration(&document, &base, &[], 32);
    let cache = config.data_path.join("executor/wasmtime/modules");
    let entries = || {
        assert!(cache.is_dir(), "the SDK module cache directory is kept");
        let mut files = BTreeMap::new();
        for compiler in fs::read_dir(&cache).unwrap() {
            let compiler = compiler.unwrap().path();
            for entry in fs::read_dir(compiler).unwrap() {
                let file = entry.unwrap().path();
                if file.is_file() && file.extension().is_none() {
                    let _ = files.insert(
                        file.strip_prefix(&cache).unwrap().to_path_buf(),
                        file.metadata().unwrap().len(),
                    );
                }
            }
        }
        files
    };
    let logged = |log: &str, phase: &str| -> Files {
        let marker = format!("runtime cache state before {phase}: ");
        let line = log.lines().find_map(|line| line.split_once(&marker)).unwrap().1;
        serde_json::from_str(line).unwrap()
    };
    // A module file written between two states is one compile there.
    let compiled = |before: &Files, after: &Files| -> Vec<String> {
        after
            .iter()
            .filter(|(name, identity)| before.get(*name) != Some(*identity))
            .map(|(name, _)| name.clone())
            .collect()
    };
    let mut first: Option<BTreeMap<std::path::PathBuf, u64>> = None;
    let mut kept = Files::new();
    for pass in ["first", "second", "blocked"] {
        let output_path = directory.path().join(format!("{pass}.log"));
        let output = fs::File::create(&output_path).unwrap();
        let executable = std::env::current_exe().unwrap();
        let mut command = if cfg!(target_os = "macos") {
            let mut command = Command::new("/usr/bin/time");
            let _ = command.arg("-l").arg(executable);
            command
        } else {
            Command::new(executable)
        };
        #[cfg(target_os = "macos")]
        {
            use std::os::unix::process::CommandExt as _;
            let _ = command.process_group(0);
        }
        if pass == "blocked" {
            fs::write(base.join("blocked"), b"a file cannot be a cache directory").unwrap();
            let _ = command.env(BLOCKED, "1");
        }
        let mut child = command
            .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
            .env(CHILD, &base)
            .env(PASS, pass)
            .stdin(Stdio::null())
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn()
            .unwrap();
        let status = match catch_unwind(AssertUnwindSafe(|| wait::exit(&mut child, WAIT))) {
            Ok(status) => status,
            Err(primary) => {
                if cfg!(target_os = "macos") {
                    drop(
                        Command::new("/bin/kill")
                            .args(["-KILL", "--", &format!("-{}", child.id())])
                            .status(),
                    );
                }
                if let Err(error) = child.kill() {
                    drop(writeln!(
                        std::io::stderr(),
                        "cache test child {} stop: {error}",
                        child.id()
                    ));
                }
                let _reaped = catch_unwind(AssertUnwindSafe(|| wait::exit(&mut child, wait::STOP)));
                drop(writeln!(
                    std::io::stderr(),
                    "retained cache test directory {}",
                    directory.path().display()
                ));
                std::panic::resume_unwind(primary);
            }
        };
        if pass == "blocked" {
            // reason: Shukuzo's executor refuses a cache it cannot set up, where the SDK's logged
            // and compiled without one (`sc-executor-wasmtime` `runtime.rs:577-584`).
            let log = fs::read_to_string(&output_path).unwrap();
            assert!(!status.success(), "{log}");
            assert!(
                log.contains("cannot set up the wasmtime cache: cannot create the dirs to cache"),
                "the cache setup failure refuses the executor: {log}"
            );
            continue;
        }
        assert!(status.success(), "{pass}: {status}: {}", fs::read_to_string(output_path).unwrap());
        let log = fs::read_to_string(&output_path).unwrap();
        let instructions = log.lines().find_map(|line| {
            line.trim()
                .strip_suffix(" instructions retired")
                .map(|value| value.trim().parse::<u64>().unwrap())
        });
        eprintln!(
            "runtime cache {pass}: whole-process instructions including setup, start, offline query and shutdown: {instructions:?}"
        );
        if cfg!(target_os = "macos") {
            assert!(
                instructions.is_some_and(|instructions| instructions > 0),
                "native Mac instruction counter unavailable: {log}"
            );
        }
        let states = ["start", "offline", "finished"].map(|phase| logged(&log, phase));
        let phases = [("start", &states[0], &states[1]), ("offline", &states[1], &states[2])];
        let compiles: usize =
            phases.iter().map(|(_, before, after)| compiled(before, after).len()).sum();
        let now = written(&cache);
        assert_eq!(now, states[2], "{pass}: the child's last state is the cache it leaves");
        let actual = entries();
        assert!(actual.values().all(|bytes| *bytes > 0));
        assert!(actual.len() >= 3, "genesis and both substitutes have cached modules");
        if let Some(first) = &first {
            assert!(
                first.keys().all(|name| actual.contains_key(name)),
                "a later process keeps every SDK module"
            );
            assert_eq!(
                compiled(&kept, &now),
                Vec::<String>::new(),
                "a later process compiles nothing: {log}"
            );
            assert_eq!(compiles, 0, "a later process compiles nothing: {log}");
            for (phase, before, after) in phases {
                assert_eq!(
                    compiled(before, after),
                    Vec::<String>::new(),
                    "{pass} {phase}: actual compile miss: {log}"
                );
                eprintln!(
                    "runtime cache {pass} {phase}: actual modules {}, compiles 0",
                    first.len()
                );
            }
        } else {
            assert_eq!(
                compiled(&kept, &now).len(),
                actual.len(),
                "the first process writes each module"
            );
            assert_eq!(compiles, actual.len(), "the first process compiles each runtime once");
            first = Some(actual);
        }
        kept = now;
    }
    drop(ManuallyDrop::into_inner(directory));
}

/// Supervision hands off an SDK-hook panic and restores the thread policy before another poll.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the child shows that a panic outside supervision never returns through catch_unwind, and exits with a code the parent refuses if it does"
)]
fn supervised_pending_restores_the_sdk_panic_policy() {
    use core::task::{Context, Poll, Waker};

    const TEST: &str = "client::supervised_pending_restores_the_sdk_panic_policy";
    const SUPERVISED: &str = "supervised panic must reach failure handoff";
    const HANDOFF: &str = "supervised panic reached failure handoff";
    const BEFORE: &str = "supervised poll returned Pending";
    const PANIC: &str = "outside supervised poll must use SDK abort";
    const AFTER: &str = "outside panic returned through catch_unwind";

    // The child ends by the SDK's abort, which runs no destructor, so the parent owns its directory.
    if let Some(directory) = shukuzo_test_utils::process::handed_directory() {
        sp_panic_handler::set("", env!("CARGO_PKG_VERSION"));
        let mut context = Context::from_waker(Waker::noop());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // reason: the service the store opens under spawns onto the runtime it runs in.
        let _entered = runtime.enter();
        let (store, _service) =
            start(&directory, &generated::document(&[(generated::genesis().hash(), 0)]));
        {
            let mut panicking = std::pin::pin!(service::supervised(
                Arc::downgrade(&store),
                "backfill",
                core::future::poll_fn(|_| -> Poll<Result<(), std::io::Error>> {
                    panic!("{SUPERVISED}");
                }),
            ));
            assert!(panicking.as_mut().poll(&mut context).is_ready());
            let Some(shukuzo_store::End::Failed(error)) = store.ended() else {
                panic!("the supervised panic did not end the store");
            };
            assert_eq!(error.to_string(), "task `backfill` panicked");
            eprintln!("{HANDOFF}");
        }
        let mut supervised = std::pin::pin!(service::supervised(
            Arc::downgrade(&store),
            "backfill",
            core::future::pending::<Result<(), std::io::Error>>(),
        ));
        assert!(supervised.as_mut().poll(&mut context).is_pending());
        eprintln!("{BEFORE}");
        let caught = std::panic::catch_unwind(|| panic!("{PANIC}"));
        // The pending future remains alive, so a guard held across await would still leak.
        let _alive = core::hint::black_box(supervised.as_mut());
        eprintln!("{AFTER}: {}", caught.is_err());
        std::process::exit(97);
    }

    let directory = shukuzo_test_utils::directory::scratch();
    let output = wait::output(
        shukuzo_test_utils::process::test_command_in(TEST, directory.path())
            .unwrap()
            .stdin(Stdio::null()),
    )
    .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    eprintln!("SDK policy child {}:\n{stderr}", output.status);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    let Some(handoff) = stderr.lines().position(|line| line == HANDOFF) else {
        panic!("the native panic reached its failure handoff: {stderr}");
    };
    let Some(pending) = stderr.lines().position(|line| line == BEFORE) else {
        panic!("the later supervised poll returned Pending: {stderr}");
    };
    assert!(handoff < pending, "{stderr}");
    assert!(stderr.contains(SUPERVISED), "{stderr}");
    assert!(stderr.contains(PANIC), "{stderr}");
    assert!(stderr.contains("This is a bug. Please report it at:"), "{stderr}");
    assert!(!stderr.contains(AFTER), "{stderr}");
}

/// Observes successful preparations and the INFO record emitted from inside the fixture's Aura call.
#[derive(Clone, Default)]
struct RuntimeEvents {
    prepared: Arc<core::sync::atomic::AtomicUsize>,
    entered: Arc<core::sync::atomic::AtomicUsize>,
    inside: Arc<std::sync::OnceLock<wait::Barrier>>,
}

impl RuntimeEvents {
    fn subscriber(self) -> impl tracing::Subscriber + Send + Sync {
        use tracing_subscriber::layer::SubscriberExt as _;
        tracing_subscriber::registry()
            .with(tracing_subscriber::EnvFilter::new("info,wasm-runtime=debug"))
            .with(self)
    }

    fn preparations(&self) -> usize {
        self.prepared.load(core::sync::atomic::Ordering::Relaxed)
    }
}

impl tracing::field::Visit for RuntimeEvents {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn core::fmt::Debug) {
        if field.name() == "message"
            && format!("{value:?}").starts_with("Prepared new runtime version ")
        {
            let _ = self.prepared.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RuntimeEvents {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        use tracing_log::NormalizeEvent as _;
        let metadata = event.metadata();
        if metadata.target() == "wasm-runtime" && metadata.module_path() == Some("shukuzo_executor")
        {
            event.record(&mut self.clone());
        }
        if let Some(barrier) = self.inside.get()
            && event
                .normalized_metadata()
                .is_some_and(|logged| logged.target() == "execution_runtime")
        {
            let _ = self.entered.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            barrier.wait();
        }
    }
}

/// Four independent execution clients each hold the runtime module they ran last and run it again
/// however many modules readers prepare past the cache's two places, and all five run a call at
/// once: each call waits inside the runtime until every caller has reached it.
#[test]
fn execution_clients_share_runtimes() {
    node::run(async {
        shukuzo_test_support::levels::levels();
        let mut codes = vec![generated::aura_counting(7, 6000, "execution_runtime", None)];
        for version in (1..7).rev() {
            codes.push(generated::aura_counting(
                version,
                6000,
                "execution_runtime",
                Some((CODE, codes.last().unwrap())),
            ));
        }
        codes.reverse();
        let directory = shukuzo_test_utils::directory::scratch();
        let genesis = history::header(
            0,
            H256::zero(),
            BlakeTwo256::trie_root(vec![(CODE.to_vec(), codes[0].clone())], StateVersion::V1),
        );
        let document = serde_json::to_vec(&spec::document(
            "execution-runtimes",
            [(CODE.to_vec(), codes[0].clone())],
            &[spec::fork(0, (genesis.hash(), 0))],
        ))
        .unwrap();
        // reason: the in-process node's configuration is derived for four threads, so four
        // execution slots.
        let (config, command) =
            node::configuration(&document, directory.path(), &["--sync=full"], 32);
        assert_eq!(config.executor.runtime_cache_size, 2);
        assert_eq!(config.executor.max_runtime_instances, 68);
        let (store, storage) = node::store(&config, &command, &document).unwrap();
        let mut service =
            service::new_partial(&config, Arc::clone(&store), storage.clone()).unwrap();
        let mut headers = vec![genesis];
        for code in &codes[1..] {
            let parent = headers.last().unwrap();
            let header = history::header(
                parent.number + 1,
                parent.hash(),
                BlakeTwo256::trie_root(vec![(CODE.to_vec(), code.clone())], StateVersion::V1),
            );
            let mut block = sc_consensus::BlockImportParams::new(
                sp_consensus::BlockOrigin::File,
                header.clone(),
            );
            block.body = Some(Vec::new());
            block.finalized = true;
            block.fork_choice = Some(sc_consensus::ForkChoiceStrategy::Custom(true));
            let head = &*service.parts.client;
            let _ = node::alive(
                "the runtime-upgrade block import returns",
                &mut [("importing", &mut service.task_manager)],
                sc_consensus::BlockImport::import_block(&head, block),
            )
            .await
            .unwrap();
            headers.push(header);
        }
        let executions = (0..4)
            .map(|_| {
                let backend =
                    shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage)
                        .unwrap();
                let client = execution_client(
                    &service::client_config(&config, store.chain()),
                    &store,
                    Arc::clone(&backend),
                    Box::new(service.task_manager.spawn_handle()),
                );
                (backend, client)
            })
            .collect::<Vec<_>>();
        for (index, (backend, client)) in executions.iter().enumerate() {
            for header in &headers[1..=index + 1] {
                execute_client(client, backend, {
                    let mut block = sc_consensus::BlockImportParams::new(
                        sp_consensus::BlockOrigin::File,
                        header.clone(),
                    );
                    block.body = Some(Vec::new());
                    block
                })
                .unwrap();
            }
        }
        // The live head and four execution parents exercise five codes; one further block warms six.
        let (backend, client) = &executions[3];
        execute_client(client, backend, {
            let mut block = sc_consensus::BlockImportParams::new(
                sp_consensus::BlockOrigin::File,
                headers[5].clone(),
            );
            block.body = Some(Vec::new());
            block
        })
        .unwrap();
        let _ = client.runtime_api().version(headers[5].hash()).unwrap();
        let probe = |code: &[u8]| {
            let _ = sp_core::traits::CodeExecutor::call(
                store.chain().executor(),
                &mut BasicExternalities::new_empty(),
                &sp_core::traits::RuntimeCode {
                    code_fetcher: &sp_core::traits::WrappedRuntimeCode(code.into()),
                    heap_pages: None,
                    hash: BlakeTwo256::hash(code).as_bytes().to_vec(),
                },
                "Core_version",
                &[],
                CallContext::Offchain,
            )
            .0
            .unwrap();
        };
        let events = RuntimeEvents::default();
        let dispatch = tracing::Dispatch::new(events.clone().subscriber());
        let tracing = shukuzo_test_support::capture::register(&dispatch);
        let executed = || {
            for (backend, client) in &executions {
                let _ =
                    client.runtime_api().version(backend.blockchain().info().best_hash).unwrap();
            }
        };
        // The executions hold four modules; readers then fill the cache's two places with others.
        executed();
        for code in &codes[..6] {
            probe(code);
        }
        for version in [8, 9] {
            probe(&generated::aura_counting(version, 6000, "execution_runtime", None));
        }
        let before = events.preparations();
        for _ in 0..3 {
            executed();
        }
        assert_eq!(events.preparations(), before, "no execution prepared its held module again");
        probe(&codes[1]);
        assert_eq!(events.preparations() - before, 1, "a reader finds only the cache's modules");
        let before = events.preparations();
        execute_client(client, backend, {
            let mut block = sc_consensus::BlockImportParams::new(
                sp_consensus::BlockOrigin::File,
                headers[6].clone(),
            );
            block.body = Some(Vec::new());
            block
        })
        .unwrap();
        assert_eq!(events.preparations(), before, "the parent's module is held");
        let _ = client.runtime_api().version(headers[6].hash()).unwrap();
        probe(&codes[6]);
        assert_eq!(events.preparations() - before, 1, "the new module is prepared once");
        for (backend, client) in &executions[..3] {
            let first = backend.blockchain().info().best_number as usize;
            for header in &headers[first + 1..] {
                execute_client(client, backend, {
                    let mut block = sc_consensus::BlockImportParams::new(
                        sp_consensus::BlockOrigin::File,
                        header.clone(),
                    );
                    block.body = Some(Vec::new());
                    block
                })
                .unwrap();
            }
        }
        assert_eq!(service.parts.client.info().best_hash, headers[6].hash());
        drop(tracing);
        let callers = executions.len() + 1;
        events
            .inside
            .set(wait::Barrier::new("every runtime call has entered execution", callers))
            .unwrap();
        let pool = rayon::ThreadPoolBuilder::new().num_threads(callers).build().unwrap();
        pool.scope(|scope| {
            use sp_consensus_aura::AuraApi as _;
            let hash = headers[6].hash();
            let head = &service.parts.client;
            let dispatch = &dispatch;
            scope.spawn(move |_| {
                let _tracing = shukuzo_test_support::capture::register(dispatch);
                assert_eq!(head.runtime_api().slot_duration(hash).unwrap().as_millis(), 6000);
            });
            for (_, client) in &executions {
                scope.spawn(move |_| {
                    let _tracing = shukuzo_test_support::capture::register(dispatch);
                    assert_eq!(client.runtime_api().slot_duration(hash).unwrap().as_millis(), 6000);
                });
            }
        });
        assert_eq!(events.entered.load(core::sync::atomic::Ordering::Relaxed), callers);
    });
}

/// A code's typed facts are derived as the block that writes it is recorded, so closing derives
/// none and prepares no runtime. The SDK executor keys an instance by code hash and heap strategy
/// (`substrate/client/executor/src/wasm_runtime.rs:235-237`), and a block executes under its
/// parent state's `:heappages` (`executor.rs:511-523`). Block 1 installs a second code, which
/// executes block 2 alone and installs a third, which executes the rest of the first file range.
/// Closing that range prepares no runtime under the default heap, under a nondefault
/// `:heappages`, and where block 2 also changes `:heappages`, so the second code's last block
/// executed under a value its post-state no longer holds. A fresh executor prepares exactly one
/// runtime for the same code.
#[test]
fn closing_compiles_no_executed_runtime() {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let events = RuntimeEvents::default();
                tracing_log::LogTracer::builder()
                    .with_max_level(tracing_log::log::LevelFilter::Info)
                    .init()
                    .unwrap();
                tracing::subscriber::set_global_default(events.clone().subscriber()).unwrap();
                // reason: the first file range of 32 blocks per file ends at block 31.
                let (blocks_per_file, end) = (32, 31);
                for (genesis_pages, changed_pages) in
                    [(None, None), (Some(1024_u64), None), (Some(1024), Some(2048_u64))]
                {
                    let (genesis_pages, changed_pages) = (
                        genesis_pages.map(|pages| pages.encode()),
                        changed_pages.map(|pages| pages.encode()),
                    );
                    let third = generated::versioned(3, &[]);
                    let second = generated::versioned(
                        2,
                        &core::iter::once((CODE, third.as_slice()))
                            .chain(changed_pages.as_deref().map(|pages| (HEAP_PAGES, pages)))
                            .collect::<Vec<_>>(),
                    );
                    let first = generated::versioned(1, &[(CODE, &second)]);
                    let state = |code: &[u8], pages: Option<&Vec<u8>>| {
                        core::iter::once((CODE.to_vec(), code.to_vec()))
                            .chain(pages.map(|pages| (HEAP_PAGES.to_vec(), pages.clone())))
                            .collect::<Vec<_>>()
                    };
                    let genesis = history::header(
                        0,
                        H256::zero(),
                        BlakeTwo256::trie_root(
                            state(&first, genesis_pages.as_ref()),
                            StateVersion::V1,
                        ),
                    );
                    let document = serde_json::to_vec(&spec::document(
                        "closing-runtime",
                        state(&first, genesis_pages.as_ref()),
                        &[spec::fork(0, (genesis.hash(), 0))],
                    ))
                    .unwrap();
                    let directory = shukuzo_test_utils::directory::scratch();
                    let (config, command) = node::configuration(
                        &document,
                        directory.path(),
                        &["--sync=full"],
                        blocks_per_file,
                    );
                    let (store, storage) = node::store(&config, &command, &document).unwrap();
                    let service =
                        service::new_partial(&config, Arc::clone(&store), storage).unwrap();
                    // reason: the block ending a file range waits until the genesis snapshot has closed.
                    store.close_all().unwrap();
                    let mut parent = genesis;
                    for number in 1..=end {
                        let state = match number {
                            1 => state(&second, genesis_pages.as_ref()),
                            _ => state(&third, changed_pages.as_ref().or(genesis_pages.as_ref())),
                        };
                        let header = history::header(
                            number,
                            parent.hash(),
                            BlakeTwo256::trie_root(state, StateVersion::V1),
                        );
                        let mut block = sc_consensus::BlockImportParams::new(
                            sp_consensus::BlockOrigin::File,
                            header.clone(),
                        );
                        block.body = Some(Vec::new());
                        block.finalized = true;
                        block.fork_choice = Some(sc_consensus::ForkChoiceStrategy::Custom(true));
                        let head = &*service.parts.client;
                        let _ =
                            sc_consensus::BlockImport::import_block(&head, block).await.unwrap();
                        parent = header;
                    }
                    let hash = |code: &[u8]| BlakeTwo256::hash(code).0;
                    assert!(store.prepared(&hash(&first)).unwrap().is_some());
                    for code in [&second, &third] {
                        assert!(store.prepared(&hash(code)).unwrap().is_some());
                    }
                    let before = events.preparations();
                    store.close_all().unwrap();
                    assert_eq!(
                        events.preparations() - before,
                        0,
                        "{genesis_pages:?} {changed_pages:?}"
                    );
                    for code in [&second, &third] {
                        assert!(store.prepared(&hash(code)).unwrap().is_some());
                    }
                    let fresh = shukuzo_executor::Executor::new(
                        sc_executor::DEFAULT_HEAP_ALLOC_PAGES,
                        core::num::NonZeroU32::new(64).unwrap(),
                        core::num::NonZeroU32::new(4).unwrap(),
                        Some(&runtime::executor_cache()),
                    )
                    .unwrap();
                    let _ = sp_core::traits::CodeExecutor::call(
                        &fresh,
                        &mut BasicExternalities::new_empty(),
                        &sp_core::traits::RuntimeCode {
                            code_fetcher: &sp_core::traits::WrappedRuntimeCode(
                                third.as_slice().into(),
                            ),
                            heap_pages: None,
                            hash: hash(&third).to_vec(),
                        },
                        "Core_version",
                        &[],
                        CallContext::Offchain,
                    )
                    .0
                    .unwrap();
                    assert_eq!(
                        events.preparations() - before,
                        1,
                        "the counter sees a fresh executor prepare"
                    );
                    drop((service, store));
                }
            })
    })
}

/// An independently recorded upper state must wait for the executed prefix below it.
#[test]
fn history_above_validated_is_unavailable() {
    node::run(async {
        let history = generated_history(2, StateVersion::V1, StateVersion::V1);
        let (_source_directory, source) = commit_source(&history);
        let budget = Arc::new(Budget::new(256 << 20).unwrap());
        let directory = written_history(&history, &source, &budget);
        let store = history.open(directory.path());
        let _ = store
            .state_at(history.parent.hash(), sc_client_api::TrieCacheContext::Untrusted)
            .unwrap_err();
        crate::execution::joined_ranges().await;
    });
}

/// Authenticated bodies stay readable while their state awaits historical execution.
#[tokio::test]
async fn authenticated_bodies_precede_validated_state() {
    let history = generated_history(2, StateVersion::V1, StateVersion::V1);
    let (_source_directory, source) = commit_source(&history);
    let budget = Arc::new(Budget::new(256 << 20).unwrap());
    let directory = written_history(&history, &source, &budget);
    let store = history.open(directory.path());
    let code = Entry::Main(Entry::of(CODE).into_owned());
    let rows = store
        .availability(history.target.number..=history.target.number, store.head().unwrap().0)
        .unwrap();
    assert_eq!(rows.as_slice().len(), 1);
    assert_eq!(rows.as_slice()[0].at, history.target.number);
    assert!(rows.as_slice().iter().all(
        |shukuzo_store::availability::Row { available, absent, at: _ }| {
            available.contains(&Entry::Extrinsics)
                && !available.contains(&code)
                && !absent.contains(&code)
        }
    ));
    let head = store.finalized(None).unwrap().unwrap();
    let states = history.target.number..=history.target.number;
    let requested = std::collections::BTreeSet::from([code.clone(), Entry::Extrinsics]);
    let captured = store
        .history(
            &head,
            &[shukuzo_store::import::Requested {
                entries: requested.clone(),
                blocks: states.clone(),
            }],
            None,
        )
        .unwrap();
    let rows = captured.rows(&requested, states, None).unwrap();
    assert!(rows.as_slice().iter().all(
        |shukuzo_store::availability::Row { available, absent, at: _ }| {
            available.contains(&Entry::Extrinsics)
                && !available.contains(&code)
                && !absent.contains(&code)
        }
    ));
    let _ = store
        .state_at(history.target.hash(), sc_client_api::TrieCacheContext::Untrusted)
        .unwrap_err();
}

#[tokio::test]
async fn view_function_dispatch_checks_its_id_inputs_and_each_result_variant() {
    let id: [u8; 32] = core::array::from_fn(|index| u8::try_from(index).unwrap());
    let metadata: frame_metadata::RuntimeMetadataPrefixed = v16::RuntimeMetadataV16::new(
        vec![v16::PalletMetadata {
            name: "Example",
            storage: None,
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            associated_types: Vec::new(),
            view_functions: vec![v16::PalletViewFunctionMetadata {
                id,
                name: "read",
                inputs: vec![v16::FunctionParamMetadata {
                    name: "argument",
                    ty: meta_type::<u32>(),
                }],
                output: meta_type::<u32>(),
                docs: Vec::new(),
                deprecation_info: v16::ItemDeprecationInfo::NotDeprecated,
            }],
            index: 1,
            docs: Vec::new(),
            deprecation_info: v16::ItemDeprecationInfo::NotDeprecated,
        }],
        v16::ExtrinsicMetadata {
            versions: vec![4],
            address_ty: meta_type::<()>(),
            call_ty: meta_type::<()>(),
            signature_ty: meta_type::<()>(),
            transaction_extensions_by_version: BTreeMap::new(),
            transaction_extensions: Vec::new(),
        },
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: meta_type::<()>(),
            event_enum_ty: meta_type::<()>(),
            error_enum_ty: meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    )
    .into();
    let mut not_found = vec![1, 1];
    not_found.extend(id);
    let calls =
        [(7_u32, vec![0, 16, 42, 0, 0, 0]), (8, vec![1, 0]), (9, not_found), (10, vec![1, 2])].map(
            |(argument, output)| {
                let mut input = id.to_vec();
                input.push(16);
                input.extend(argument.to_le_bytes());
                ("RuntimeViewFunction_execute_view_function", input, output)
            },
        );
    let code = runtime::checking(
        &[
            (
                "Core_version",
                runtime::version(
                    "generated",
                    1,
                    1,
                    &[("Core", 4), ("Metadata", 1), ("RuntimeViewFunction", 1)],
                )
                .encode(),
            ),
            ("Metadata_metadata", metadata.encode().encode()),
        ],
        &calls,
    );
    let header = history::header(
        0,
        H256::zero(),
        BlakeTwo256::trie_root(vec![(CODE.to_vec(), code.clone())], StateVersion::V1),
    );
    let document = serde_json::to_vec(&spec::document(
        "view-function",
        [(CODE.to_vec(), code.clone())],
        &[spec::fork(0, (header.hash(), 0))],
    ))
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::setup::store(directory.path(), &document, 32);
    let finalized =
        store.authority_set().advance(core::slice::from_ref(&header), None).unwrap().unwrap();
    let code_row =
        shukuzo_store::Row { child: None, key: CODE.to_vec(), value: StorageBytes::hashed(code) };
    shukuzo_store::testing::bootstrap(&store, [code_row], &finalized);
    let wasm = runtime::executor();
    let executor = Arc::new(
        sc_service::LocalCallExecutor::new(
            Arc::clone(&store),
            wasm.clone(),
            sc_service::ClientConfig::default(),
            sc_client_api::execution_extensions::ExecutionExtensions::new(None, Arc::new(wasm)),
        )
        .unwrap(),
    );
    let read = |argument| {
        let store = Arc::clone(&store);
        let executor = Arc::clone(&executor);
        async move {
            let head = store.finalized(None).unwrap().unwrap();
            let reader = Session::new(&Head::new(Arc::clone(&store)), head, 4 << 20)
                .map_err(|error| shukuzo_core::error::report(&error))?
                .with_executor(executor)
                .execute(
                    &format!(
                        "SELECT value FROM view_function('Example', 'read', {argument}, block => 0)"
                    ),
                    ParamValues::List(Vec::new()),
                )
                .await
                .map_err(|error| shukuzo_core::error::report(&error))?;
            let batches =
                tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
                    .await
                    .unwrap()
                    .map_err(|error| shukuzo_core::error::report(&error))?;
            let [batch]: [RecordBatch; 1] = batches.try_into().unwrap();
            Ok::<_, String>(batch)
        }
    };
    let rows = read(7).await.unwrap();
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.schema().field(0).data_type(), &arrow::datatypes::DataType::UInt32);
    assert_eq!(text(&rows, 0), "42");
    for (argument, error) in [
        (8, "NotImplemented".to_owned()),
        (
            9,
            format!(
                "NotFound(ViewFunctionId {{ prefix: {:?}, suffix: {:?} }})",
                &id[..16],
                &id[16..],
            ),
        ),
        (10, "Codec".to_owned()),
    ] {
        let refused = read(argument).await.unwrap_err();
        assert!(
            refused.ends_with(&format!("view function Example.read: {error}")),
            "{argument}: {refused}"
        );
    }
}

#[tokio::test]
async fn runtime_call_results_require_complete_scale_and_decode_memory() {
    #[derive(scale_info::TypeInfo)]
    struct Input {
        _bytes: [u8; 4],
    }
    let metadata: frame_metadata::RuntimeMetadataPrefixed = v15::RuntimeMetadataV15::new(
        Vec::new(),
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: meta_type::<()>(),
            call_ty: meta_type::<()>(),
            signature_ty: meta_type::<()>(),
            extra_ty: meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        meta_type::<()>(),
        vec![v15::RuntimeApiMetadata {
            name: "Example",
            methods: vec![
                v15::RuntimeApiMethodMetadata {
                    name: "read",
                    inputs: vec![v15::RuntimeApiMethodParamMetadata {
                        name: "argument",
                        ty: meta_type::<u32>(),
                    }],
                    output: meta_type::<u32>(),
                    docs: Vec::new(),
                },
                v15::RuntimeApiMethodMetadata {
                    name: "record",
                    inputs: vec![v15::RuntimeApiMethodParamMetadata {
                        name: "argument",
                        ty: meta_type::<Input>(),
                    }],
                    output: meta_type::<u32>(),
                    docs: Vec::new(),
                },
                v15::RuntimeApiMethodMetadata {
                    name: "wide",
                    inputs: vec![v15::RuntimeApiMethodParamMetadata {
                        name: "argument",
                        ty: meta_type::<u32>(),
                    }],
                    output: meta_type::<[u32; 65_536]>(),
                    docs: Vec::new(),
                },
            ],
            docs: Vec::new(),
        }],
        v15::OuterEnums {
            call_enum_ty: meta_type::<()>(),
            event_enum_ty: meta_type::<()>(),
            error_enum_ty: meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    )
    .into();
    let calls = [
        ("Example_record", 0x0403_0201_u32, vec![73, 0, 0, 0]),
        ("Example_read", 7_u32, vec![42, 0, 0, 0]),
        ("Example_read", 8, vec![42, 0, 0]),
        ("Example_read", 9, vec![42, 0, 0, 0, 99]),
        ("Example_wide", 7, vec![0; 65_536 * size_of::<u32>()]),
    ]
    .map(|(method, argument, output)| (method, argument.to_le_bytes().to_vec(), output));
    let code = runtime::checking(
        &[
            (
                "Core_version",
                runtime::version(
                    "generated",
                    1,
                    1,
                    &[("Core", 4), ("Metadata", 1), ("Example", 1)],
                )
                .encode(),
            ),
            ("Metadata_metadata", metadata.encode().encode()),
        ],
        &calls,
    );
    let header = history::header(
        0,
        H256::zero(),
        BlakeTwo256::trie_root(vec![(CODE.to_vec(), code.clone())], StateVersion::V1),
    );
    let document = serde_json::to_vec(&spec::document(
        "runtime-call",
        [(CODE.to_vec(), code.clone())],
        &[spec::fork(0, (header.hash(), 0))],
    ))
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::setup::store(directory.path(), &document, 32);
    let finalized =
        store.authority_set().advance(core::slice::from_ref(&header), None).unwrap().unwrap();
    let code_row =
        shukuzo_store::Row { child: None, key: CODE.to_vec(), value: StorageBytes::hashed(code) };
    shukuzo_store::testing::bootstrap(&store, [code_row], &finalized);
    let wasm = runtime::executor().for_state_machine();
    let executor = Arc::new(
        sc_service::LocalCallExecutor::new(
            Arc::clone(&store),
            wasm.clone(),
            sc_service::ClientConfig::default(),
            sc_client_api::execution_extensions::ExecutionExtensions::new(None, Arc::new(wasm)),
        )
        .unwrap(),
    );
    let read = |method, argument: &'static str, bytes| {
        let store = Arc::clone(&store);
        let executor = Arc::clone(&executor);
        async move {
            let head = store.finalized(None).unwrap().unwrap();
            let reader = Session::new(&Head::new(Arc::clone(&store)), head, bytes)
                .map_err(|error| shukuzo_core::error::report(&error))?
                .with_executor(executor)
                .execute(
                    &format!("SELECT value FROM runtime_call('Example', '{method}', {argument}, block => 0)"),
                    ParamValues::List(Vec::new()),
                )
                .await
                .map_err(|error| shukuzo_core::error::report(&error))?;
            tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
                .await
                .unwrap()
                .map_err(|error| shukuzo_core::error::report(&error))
        }
    };
    let [record]: [RecordBatch; 1] = read("record", "named_struct('_bytes', X'01020304')", 4 << 20)
        .await
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(text(&record, 0), "73");
    let [row]: [RecordBatch; 1] = read("read", "7", 4 << 20).await.unwrap().try_into().unwrap();
    assert_eq!(row.num_rows(), 1);
    assert_eq!(row.schema().field(0).data_type(), &arrow::datatypes::DataType::UInt32);
    assert_eq!(text(&row, 0), "42");
    let undeclared = read("missing", "7", 4 << 20).await.unwrap_err();
    assert!(undeclared.contains("block 0"), "{undeclared}");
    assert!(undeclared.contains("missing"), "{undeclared}");
    let truncated = read("read", "8", 4 << 20).await.unwrap_err();
    assert!(truncated.contains("runtime call result"), "{truncated}");
    assert!(truncated.contains("block 0"), "{truncated}");
    let trailing = read("read", "9", 4 << 20).await.unwrap_err();
    assert!(trailing.ends_with("runtime call result leaves 1 undecoded bytes"), "{trailing}");
    let [wide]: [RecordBatch; 1] = read("wide", "7", 4 << 20).await.unwrap().try_into().unwrap();
    assert_eq!(wide.num_rows(), 1);
    assert_eq!(
        wide.column(0)
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeListArray>()
            .unwrap()
            .value_length(),
        65_536,
    );
    let exhausted = read("wide", "7", 64 << 10).await.unwrap_err();
    assert!(exhausted.contains("runtime call decode"), "{exhausted}");
    assert!(exhausted.contains("262144 bytes") && exhausted.contains("65536 bytes"), "{exhausted}");
    assert!(exhausted.contains("block 0"), "{exhausted}");
    let [row]: [RecordBatch; 1] = read("read", "7", 4 << 20).await.unwrap().try_into().unwrap();
    assert_eq!(text(&row, 0), "42");
}

fn series_code(
    spec: u32,
    inputs: Vec<v15::RuntimeApiMethodParamMetadata>,
    output: scale_info::MetaType,
    call: (Vec<u8>, Vec<u8>),
) -> Vec<u8> {
    let metadata: frame_metadata::RuntimeMetadataPrefixed = v15::RuntimeMetadataV15::new(
        Vec::new(),
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: meta_type::<()>(),
            call_ty: meta_type::<()>(),
            signature_ty: meta_type::<()>(),
            extra_ty: meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        meta_type::<()>(),
        vec![v15::RuntimeApiMetadata {
            name: "Example",
            methods: vec![v15::RuntimeApiMethodMetadata {
                name: "read",
                inputs,
                output,
                docs: Vec::new(),
            }],
            docs: Vec::new(),
        }],
        v15::OuterEnums {
            call_enum_ty: meta_type::<()>(),
            event_enum_ty: meta_type::<()>(),
            error_enum_ty: meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    )
    .into();
    runtime::checking(
        &[
            (
                "Core_version",
                runtime::version(
                    "generated",
                    spec,
                    1,
                    &[("Core", 4), ("Metadata", 1), ("Example", 1), ("AuraApi", 1)],
                )
                .encode(),
            ),
            ("Metadata_metadata", metadata.encode().encode()),
            ("AuraApi_slot_duration", 1000_u64.encode()),
        ],
        &[("Example_read", call.0, call.1)],
    )
}

/// A store finalized through one block per code of `codes`, each block's state holding only that
/// code.
fn series_store<const N: usize>(
    codes: [Vec<u8>; N],
) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, Vec<Header>) {
    let states = codes.map(|code| BTreeMap::from([(CODE.to_vec(), code)]));
    let headers = history::headers(
        0,
        H256::zero(),
        states.iter().map(|state| {
            (
                BlakeTwo256::trie_root(state.clone().into_iter().collect(), StateVersion::V1),
                BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
            )
        }),
    );
    let forks: Vec<_> =
        headers.iter().map(|header| spec::fork(0, (header.hash(), header.number))).collect();
    let document =
        serde_json::to_vec(&spec::document("call-series", states[0].clone(), &forks)).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::setup::store(directory.path(), &document, 32);
    let mut authority = store.authority_set();
    for (header, state) in headers.iter().zip(states) {
        let at = authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
        if header.number == 0 {
            let rows = state.into_iter().map(|(key, value)| shukuzo_store::Row {
                child: None,
                key,
                value: StorageBytes::hashed(value),
            });
            shukuzo_store::testing::bootstrap(&store, rows, &at);
        } else {
            let main = state.into_iter().map(|(key, value)| (key, Some(value))).collect();
            let header = header.clone();
            let body = history::empty_body();
            shukuzo_store::testing::commit(&store, header, main, Vec::new(), body, &at).unwrap();
        }
    }
    (directory, store, headers)
}

#[tokio::test]
async fn call_series_uses_post_state_and_maps_arguments_by_name() {
    #[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
    struct Before {
        shared: u16,
        earlier: u32,
    }
    #[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
    struct After {
        added: bool,
        shared: u32,
    }
    let parameter = |name, ty| v15::RuntimeApiMethodParamMetadata { name, ty };
    let first = series_code(
        1,
        vec![parameter("block", meta_type::<u16>()), parameter("flag", meta_type::<bool>())],
        meta_type::<Before>(),
        ((9_u16, true).encode(), Before { shared: 10, earlier: 11 }.encode()),
    );
    let second = series_code(
        2,
        vec![parameter("flag", meta_type::<bool>()), parameter("block", meta_type::<u32>())],
        meta_type::<After>(),
        ((true, 9_u32).encode(), After { added: true, shared: 70_000 }.encode()),
    );
    let third = series_code(
        3,
        vec![parameter("flag", meta_type::<bool>()), parameter("different", meta_type::<u32>())],
        meta_type::<After>(),
        ((true, 9_u32).encode(), vec![1_u8]),
    );
    let (_directory, store, headers) = series_store([first, second, third]);
    let wasm = runtime::executor();
    let executor = Arc::new(
        sc_service::LocalCallExecutor::new(
            Arc::clone(&store),
            wasm.clone(),
            sc_service::ClientConfig::default(),
            sc_client_api::execution_extensions::ExecutionExtensions::new(None, Arc::new(wasm)),
        )
        .unwrap(),
    );
    let head = Head::new(Arc::clone(&store));
    let at_one = store.finalized(Some(&sp_runtime::generic::BlockId::Number(1))).unwrap().unwrap();
    let session = async || {
        Session::new(&head, at_one.clone(), 64 << 20).unwrap().with_executor(executor.clone())
    };
    let reader = session().await.execute(
        "SELECT * FROM runtime_call('Example', 'read', true, 9, block_start => 0) ORDER BY block",
        ParamValues::List(Vec::new()),
    ).await.unwrap();
    let schema = reader.schema();
    let status: serde_json::Value =
        serde_json::from_str(&schema.metadata()["shukuzo.status"]).unwrap();
    assert_eq!(status["head"]["number"], 1);
    assert_eq!(status["head"]["hash"], format!("{:x}", headers[1].hash()));
    assert_eq!(status["inputs"][0]["from_block"], 0);
    assert_eq!(status["inputs"][0]["to_block"], 2);
    let batches = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap();
    let rows = arrow::compute::concat_batches(&schema, &batches).unwrap();
    assert_eq!(rows.num_rows(), 2);
    let times =
        rows.column(1).as_any().downcast_ref::<arrow::array::TimestampMillisecondArray>().unwrap();
    assert!(times.is_null(0));
    assert_eq!(times.value(1), 1000);
    let values = rows.column(2).as_any().downcast_ref::<arrow::array::StructArray>().unwrap();
    assert_eq!(values.column_names(), ["added", "shared", "earlier"]);
    assert_eq!(
        values.column(1).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap().values(),
        &[10, 70_000]
    );
    assert_eq!(arrow::util::display::array_value_to_string(rows.column(0), 0).unwrap(), "0");
    assert_eq!(arrow::util::display::array_value_to_string(rows.column(0), 1).unwrap(), "1");
    assert!(values.column(0).is_null(0));
    assert!(values.column(2).is_null(1));
    assert_eq!(arrow::util::display::array_value_to_string(values.column(2), 0).unwrap(), "11");

    let reader = session()
        .await
        .execute(
            "SELECT block, value.shared FROM runtime_call('Example', 'read', true, 9)",
            ParamValues::List(Vec::new()),
        )
        .await
        .unwrap();
    let [row] = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(text(&row, 0), "1");
    assert_eq!(text(&row, 1), "70000");

    let latest = store.finalized(None).unwrap().unwrap();
    let before = shukuzo_store::sync::testing::counts(&store).states(&headers[0].hash());
    let error = Session::new(&head, latest, 64 << 20).unwrap().with_executor(executor)
        .execute(
            "SELECT block FROM runtime_call('Example', 'read', true, 9, block_start => 0) WHERE false",
            ParamValues::List(Vec::new()),
        ).await.err().unwrap();
    let error = shukuzo_core::error::report(&error);
    assert!(
        error.contains("block 2") && error.contains("different") && error.contains("spec 3"),
        "{error}"
    );
    assert_eq!(shukuzo_store::sync::testing::counts(&store).states(&headers[0].hash()), before);
}

#[tokio::test]
async fn call_series_names_a_changed_result_declaration() {
    let first = series_code(1, Vec::new(), meta_type::<u32>(), (Vec::new(), 7_u32.encode()));
    let second = series_code(2, Vec::new(), meta_type::<bool>(), (Vec::new(), true.encode()));
    let (_directory, store, _) = series_store([first, second]);
    let wasm = runtime::executor();
    let executor = Arc::new(
        sc_service::LocalCallExecutor::new(
            Arc::clone(&store),
            wasm.clone(),
            sc_service::ClientConfig::default(),
            sc_client_api::execution_extensions::ExecutionExtensions::new(None, Arc::new(wasm)),
        )
        .unwrap(),
    );
    let head = Head::new(Arc::clone(&store));
    let at = store.finalized(None).unwrap().unwrap();
    let error = Session::new(&head, at, 64 << 20)
        .unwrap()
        .with_executor(executor)
        .execute(
            "SELECT * FROM runtime_call('Example', 'read', block_start => 0)",
            ParamValues::List(Vec::new()),
        )
        .await
        .err()
        .unwrap();
    let error = shukuzo_core::error::report(&error);
    assert!(
        error.contains(
            "cannot read runtime API Example.read.value over blocks 0 to 1: at block 1 the \
             declaration changes from UInt32 (spec 1) to Boolean (spec 2). This change is absent \
             from blocks up to 0 and from blocks 1 on."
        ),
        "{error}"
    );
}

#[tokio::test]
async fn call_series_refuses_an_interior_state_gap_before_execution() {
    let code = series_code(1, Vec::new(), meta_type::<u32>(), (Vec::new(), 7_u32.encode()));
    let top = BTreeMap::from([(CODE.to_vec(), code)]);
    let root = BlakeTwo256::trie_root(top.clone().into_iter().collect(), StateVersion::V1);
    let headers = history::headers(
        0,
        H256::zero(),
        core::iter::repeat_n(
            (root, BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1)),
            3,
        ),
    );
    let (forks, proofs) = generated::finality(&[&headers[1], &headers[2]]);
    let document = serde_json::to_vec(&spec::document("call-gap", top.clone(), &forks)).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::setup::store(directory.path(), &document, 32);
    let fragments: Vec<_> = headers[1..]
        .iter()
        .zip(proofs)
        .map(|(header, justification)| shukuzo_store::finality::WarpSyncFragment {
            header: header.clone(),
            justification,
        })
        .collect();
    store.warp(&fragments).unwrap();
    let target = &headers[2];
    let storage = sp_storage::Storage { top, children_default: Default::default() };
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage.clone(), StateVersion::V1).unwrap();
    operation
        .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        vec![(headers[1].clone(), Vec::new()), (headers[0].clone(), Vec::new())],
    )
    .unwrap();
    let wasm = runtime::executor();
    let executor = Arc::new(
        sc_service::LocalCallExecutor::new(
            Arc::clone(&store),
            wasm.clone(),
            sc_service::ClientConfig::default(),
            sc_client_api::execution_extensions::ExecutionExtensions::new(None, Arc::new(wasm)),
        )
        .unwrap(),
    );
    let head = Head::new(Arc::clone(&store));
    let at = store.finalized(None).unwrap().unwrap();
    let session =
        async || Session::new(&head, at.clone(), 64 << 20).unwrap().with_executor(executor.clone());
    let head_before = store.head();
    let revision_before = store.revision();
    let point = "SELECT block, value FROM runtime_call('Example', 'read', block => 0)";
    let unavailable =
        session().await.execute(point, ParamValues::List(Vec::new())).await.err().unwrap();
    let unavailable = shukuzo_core::error::report(&unavailable);
    assert!(unavailable.contains("no history is kept at block 0"), "{unavailable}");

    let lower = shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
    let _lower = shukuzo_store::execution::Run::new(lower, 1 << 20).unwrap();
    assert_eq!(store.validated().unwrap(), Some(0));
    assert!(store.have_state_at(headers[0].hash(), 0));
    assert!(!store.have_state_at(headers[1].hash(), 1));
    assert!(store.have_state_at(target.hash(), 2));

    assert_eq!(store.head(), head_before);
    assert!(store.revision() > revision_before);
    let reader = session().await.execute(point, ParamValues::List(Vec::new())).await.unwrap();
    let [row] = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(text(&row, 0), "0");
    assert_eq!(text(&row, 1), "7");

    let before = shukuzo_store::sync::testing::counts(&store).states(&headers[0].hash());
    let error = session()
        .await
        .execute(
            "SELECT block, value FROM runtime_call('Example', 'read', block_start => 0) WHERE value = 0",
            ParamValues::List(Vec::new()),
        )
        .await
        .err()
        .unwrap();
    let error = shukuzo_core::error::report(&error);
    assert!(error.contains("no history is kept at block 1"), "{error}");
    assert_eq!(shukuzo_store::sync::testing::counts(&store).states(&headers[0].hash()), before);

    assert!(!store.write_ranges(&at).iter().any(|range| range.contains(&2)));
    let reader = session()
        .await
        .execute(
            "SELECT block, value FROM runtime_call('Example', 'read', block => 2)",
            ParamValues::List(Vec::new()),
        )
        .await
        .unwrap();
    let [row] = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(text(&row, 0), "2");
    assert_eq!(text(&row, 1), "7");

    let reader = session()
        .await
        .execute(
            "SELECT block, value FROM runtime_call('Example', 'read', block_start => 0) \
             WHERE block = 2",
            ParamValues::List(Vec::new()),
        )
        .await
        .unwrap();
    let status: serde_json::Value =
        serde_json::from_str(&reader.schema().metadata()["shukuzo.status"]).unwrap();
    assert_eq!(status["inputs"][0]["from_block"], 2);
    assert_eq!(status["inputs"][0]["to_block"], 3);
    let [row] = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(text(&row, 0), "2");
    assert_eq!(text(&row, 1), "7");

    let reader = session()
        .await
        .execute(
            "SELECT a.block, b.block FROM \
             runtime_call('Example', 'read', block_start => 0) AS a CROSS JOIN \
             runtime_call('Example', 'read', block_start => 0) AS b \
             WHERE a.block = 0 AND b.block = 2",
            ParamValues::List(Vec::new()),
        )
        .await
        .unwrap();
    let [row] = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(text(&row, 0), "0");
    assert_eq!(text(&row, 1), "2");

    let before = (
        shukuzo_store::sync::testing::counts(&store).states(&headers[0].hash()),
        shukuzo_store::sync::testing::counts(&store).states(&target.hash()),
    );
    let reader = session()
        .await
        .execute(
            "SELECT block, value FROM runtime_call('Example', 'read', block_start => 0) WHERE block > 2",
            ParamValues::List(Vec::new()),
        )
        .await
        .unwrap();
    assert_eq!(reader.schema().field(1).data_type(), &arrow::datatypes::DataType::UInt32);
    let batches = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    assert_eq!(
        (
            shukuzo_store::sync::testing::counts(&store).states(&headers[0].hash()),
            shukuzo_store::sync::testing::counts(&store).states(&target.hash())
        ),
        before
    );
}
