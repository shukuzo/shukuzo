//! Historical execution through the public importer and its verification and import components.
//! Verification's floor checks the same Aura seal; import's floor prepares the same runtime block.
//! Import at a file boundary also records its range. Explicit recording before that boundary is
//! beside direct writes of its output bytes, excluding encoding, catalogue and scratch transactions.
//! The pre-boundary case has backfilled bodies without state history; the other cases reuse it.
use crate::{network, persisted};
use shukuzo_core::merkle::StorageBytes;

use core::num::NonZeroU32;
use parity_scale_codec::{Decode as _, Encode as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_consensus::{
    BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult, Verifier as _,
};
use shukuzo_core::block::Block;
use shukuzo_node::{execution, service};
use shukuzo_store::chain::Request;
use shukuzo_store::finality::WarpSyncProof;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Store, Unfinalized};
use shukuzo_test_support::justification::justification;
use shukuzo_test_support::{generated, history, spec};
use shukuzo_test_utils::bench::bench;
use sp_api::{ApiExt as _, Core as _, ProvideRuntimeApi as _};
use sp_blockchain::HeaderBackend as _;
use sp_consensus::BlockOrigin;
use sp_core::Pair as _;
use sp_core::traits::CallContext;
use sp_runtime::DigestItem;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

const LAST: u32 = 130;
const BLOCKS_PER_FILE: u32 = 64;

pub(crate) fn run() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let pools = shukuzo_store::Pools {
        state: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
        closing: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
        sync: shukuzo_store::sync::issue,
    };
    let aura = sp_consensus_aura::sr25519::AuthorityPair::from_seed(&generated::SEED);
    let grandpa = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let top = BTreeMap::from([(CODE.to_vec(), code())]);
    let genesis = history::header(
        0,
        Default::default(),
        BlakeTwo256::trie_root(top.clone().into_iter().collect(), StateVersion::V1),
    );
    let mut fork = spec::fork(0, (genesis.hash(), 0));
    fork.authorities = vec![(grandpa.public(), 1)];
    let document = serde_json::to_vec(&spec::document("historical", top.clone(), &[fork])).unwrap();
    let (chain, storage) = Request::new(
        &document,
        &shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES),
        NonZeroU32::new(BLOCKS_PER_FILE),
    )
    .unwrap();
    assert_eq!(chain.genesis(), &genesis);
    let mut headers = vec![genesis];
    let mut state = top;
    for number in 1..=LAST {
        let parent = headers.last().unwrap();
        let _ = state.insert(b"executed".to_vec(), number.to_le_bytes().to_vec());
        let root = BlakeTwo256::trie_root(
            state.iter().map(|(key, value)| (key.clone(), value.clone())).collect(),
            StateVersion::V1,
        );
        assert_ne!(root, parent.state_root);
        let mut header = history::child(parent, root);
        header.digest.push(DigestItem::PreRuntime(
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_aura::Slot::from(u64::from(number)).encode(),
        ));
        let seal = aura.sign(header.hash().as_ref());
        header.digest.push(DigestItem::Seal(sp_consensus_aura::AURA_ENGINE_ID, seal.encode()));
        headers.push(header);
    }
    let proofs: Vec<_> = headers
        .iter()
        .map(|header| justification(header, core::slice::from_ref(&grandpa), 1, 0).encode())
        .collect();
    let mut prepared = Vec::new();
    bench("prepare historical serving of 130 blocks", 1, || {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            &directory.path().join("state"),
            chain.clone(),
            Vec::new(),
            Some(Pruning::default()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: pools.clone(),
                budgets: shukuzo_store::Budgets {
                    cache_bytes: service::CACHE_BYTES,
                    open_files: service::OPEN_FILES,
                },
            },
            None,
            &crate::RANDOMNESS,
        )
        .unwrap();
        let mut authorities = store.authority_set();
        for (header, proof) in headers.iter().zip(&proofs) {
            store.close_each(|| (), |(), _| {}).unwrap();
            let finalized =
                authorities.advance(core::slice::from_ref(header), Some(proof)).unwrap().unwrap();
            let _import = store.import_lock().write();
            if header.number == 0 {
                let _ = store
                    .bootstrap(
                        storage.top.iter().map(|(key, value)| {
                            Ok(shukuzo_store::Row {
                                child: None,
                                key: key.clone(),
                                value: StorageBytes {
                                    hashed: value.len() >= 33,
                                    bytes: value.clone(),
                                },
                            })
                        }),
                        &finalized,
                        None,
                    )
                    .unwrap();
            } else {
                let _ = store
                    .commit(
                        shukuzo_store::Candidate {
                            changes: Unfinalized::new(
                                header.clone(),
                                vec![(
                                    b"executed".to_vec(),
                                    Some(header.number.to_le_bytes().to_vec()),
                                )],
                                Vec::new(),
                                StateVersion::V1,
                                shukuzo_store::Parents::seeded(
                                    shukuzo_store::SeedableRandomState::fixed(),
                                ),
                            ),
                            body: history::empty_body(),
                            version: StateVersion::V1,
                        },
                        &finalized,
                    )
                    .unwrap();
            }
        }
        store.close_each(|| (), |(), _| {}).unwrap();
        prepared.push((store, directory));
    });
    let (store, directory) = prepared.pop().unwrap();
    drop(prepared);
    let closed = store.closed();
    drop(store);
    assert_eq!(closed.head().unwrap().unwrap().unwrap().0, LAST);
    let mut backfill_storage = storage.clone();
    backfill_storage.top = state;
    let mut prepared = Vec::new();
    bench("prepare historical backfill of 130 blocks", 1, || {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            &directory.path().join("state"),
            chain.clone(),
            Vec::new(),
            Some(Pruning::default()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: pools.clone(),
                budgets: shukuzo_store::Budgets {
                    cache_bytes: service::CACHE_BYTES,
                    open_files: service::OPEN_FILES,
                },
            },
            None,
            &crate::RANDOMNESS,
        )
        .unwrap();
        let target = &headers[LAST as usize];
        let fragments = [(target, justification(target, core::slice::from_ref(&grandpa), 1, 0))];
        let proof = (fragments.as_slice(), true).encode();
        store.warp_encoded(WarpSyncProof::new(&proof).unwrap(), 0).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let root = operation.reset_storage(backfill_storage.clone(), StateVersion::V1).unwrap();
        assert_eq!(root, target.state_root);
        operation
            .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let mut ancestry = store.ancestry(0).unwrap();
        ancestry
            .push(
                headers[..LAST as usize]
                    .iter()
                    .rev()
                    .map(|header| (header.clone(), Vec::new()))
                    .collect(),
            )
            .unwrap();
        let _ = ancestry.record().unwrap();
        store.close_each(|| (), |(), _| {}).unwrap();
        prepared.push((store, directory));
    });
    let (store, backfilled) = prepared.pop().unwrap();
    drop(prepared);
    assert_eq!(store.lowest_block().unwrap(), Some(headers[0].clone()));
    drop(store);
    for (place, number, source) in [
        ("at the first block", 1, directory.path()),
        ("after 15 blocks", 16, directory.path()),
        ("before a file boundary", BLOCKS_PER_FILE - 2, backfilled.path()),
        ("at a file boundary", BLOCKS_PER_FILE - 1, directory.path()),
        ("at the head", LAST, directory.path()),
    ] {
        let mut contexts = Vec::new();
        bench(&format!("prepare historical parent {place}"), 6, || {
            let local = shukuzo_test_utils::directory::scratch();
            std::fs::create_dir(local.path().join("state")).unwrap();
            persisted::copy(&source.join("state"), &local.path().join("state"));
            let store = Store::open(
                &local.path().join("state"),
                chain.clone(),
                Vec::new(),
                Some(Pruning::default()),
                shukuzo_store::Resources {
                    hasher: shukuzo_store::SeedableRandomState::fixed(),
                    pools: pools.clone(),
                    budgets: shukuzo_store::Budgets {
                        cache_bytes: service::CACHE_BYTES,
                        open_files: service::OPEN_FILES,
                    },
                },
                None,
                &crate::RANDOMNESS,
            )
            .unwrap();
            let config = network::configuration(&document, local.path(), &runtime);
            let partial =
                service::new_partial(&config, Arc::clone(&store), storage.clone(), None).unwrap();
            let backend =
                shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
            let client = service::execution(
                &service::client_config(&config, store.chain()),
                config.prometheus_registry(),
                &store,
                Arc::clone(&backend),
                Box::new(partial.task_manager.spawn_handle()),
            )
            .unwrap();
            let service::Historical { verifier, failure, progress } = service::historical(
                &store,
                Arc::clone(&client),
                &backend,
                sc_transaction_pool_api::OffchainTransactionPoolFactory::new(Arc::clone(
                    &partial.parts.transaction_pool,
                )),
                service::EXECUTION_CACHE_BYTES,
            )
            .unwrap();
            for number in 1..number {
                assert!(
                    runtime
                        .block_on(execution::worker::import(
                            &store, &verifier, &failure, number, None
                        ))
                        .unwrap()
                );
            }
            contexts.push((verifier, failure, progress, client, backend, store, partial, local));
        });
        let mut native = contexts[..2].iter();
        bench(&format!("execute one historical block {place}"), 1, || {
            let (verifier, failure, _, _, _, store, _, _) = native.next().unwrap();
            assert!(
                runtime
                    .block_on(execution::worker::import(store, verifier, failure, number, None))
                    .unwrap()
            );
        });
        let header = &headers[number as usize];
        let mut direct = contexts[2..4].iter();
        bench(&format!("SDK verify and import one block {place}"), 1, || {
            let (verifier, _, _, _, _, _, _, _) = direct.next().unwrap();
            runtime.block_on(async {
                let mut block =
                    BlockImportParams::new(BlockOrigin::NetworkInitialSync, header.clone());
                block.body = Some(Vec::new());
                block.import_existing = true;
                block.fork_choice = Some(ForkChoiceStrategy::Custom(false));
                let checked = verifier.verify(block).await.unwrap();
                assert!(matches!(
                    verifier.import_block(checked).await.unwrap(),
                    ImportResult::Imported(_),
                ));
            });
        });
        let mut supplied = (0..2)
            .map(|_| {
                let mut block =
                    BlockImportParams::new(BlockOrigin::NetworkInitialSync, header.clone());
                block.body = Some(Vec::new());
                block.import_existing = true;
                block.fork_choice = Some(ForkChoiceStrategy::Custom(false));
                block
            })
            .collect::<Vec<_>>()
            .into_iter();
        let mut verifiers = contexts[4..6].iter();
        let mut checked = Vec::with_capacity(2);
        bench(&format!("verify one supplied historical block {place}"), 1, || {
            let (verifier, _, _, _, _, _, _, _) = verifiers.next().unwrap();
            checked.push(runtime.block_on(verifier.verify(supplied.next().unwrap())).unwrap());
        });
        let mut pre_seal = header.clone();
        let Some(DigestItem::Seal(engine, seal)) = pre_seal.digest.pop() else {
            panic!("an Aura seal");
        };
        assert_eq!(engine, sp_consensus_aura::AURA_ENGINE_ID);
        let signature =
            sp_consensus_aura::sr25519::AuthoritySignature::decode(&mut seal.as_slice()).unwrap();
        let authority = aura.public();
        bench(&format!("check the same Aura seal directly {place}"), 100, || {
            assert!(sp_consensus_aura::sr25519::AuthorityPair::verify(
                &signature,
                pre_seal.hash().as_ref(),
                &authority,
            ));
        });
        let mut imports = contexts[4..6].iter().zip(checked);
        bench(&format!("import one verified historical block {place}"), 1, || {
            let ((verifier, _, _, _, _, _, _, _), checked) = imports.next().unwrap();
            assert!(matches!(
                runtime.block_on(verifier.import_block(checked)).unwrap(),
                ImportResult::Imported(_),
            ));
        });
        for (_, failure, _, _, backend, _, _, _) in &contexts[..6] {
            assert!(failure.lock().is_none());
            assert_eq!(backend.blockchain().info().best_number, number);
            assert_eq!(backend.blockchain().info().best_hash, header.hash());
            let state = backend
                .state_at(header.hash(), sc_client_api::TrieCacheContext::Untrusted)
                .unwrap();
            assert_eq!(state.storage(b"executed").unwrap(), Some(number.to_le_bytes().to_vec()),);
            let (root, _) = state.storage_root(core::iter::empty(), StateVersion::V1);
            assert_eq!(root, header.state_root);
        }
        let (_, _, _, client, backend, _, _, _) = &contexts[6];
        let block = Block { header: pre_seal, extrinsics: Vec::new() };
        let state = backend
            .state_at(header.parent_hash, sc_client_api::TrieCacheContext::Untrusted)
            .unwrap();
        let expected = vec![(b"executed".to_vec(), Some(number.to_le_bytes().to_vec()))];
        bench(&format!("prepare the same runtime block {place}"), 100, || {
            let mut api = client.runtime_api();
            api.set_call_context(CallContext::Onchain);
            api.execute_block(header.parent_hash, block.clone()).unwrap();
            let changes = api.into_storage_changes(&state, header.parent_hash).unwrap();
            assert_eq!(changes.main_storage_changes, expected);
            assert_eq!(changes.transaction_storage_root, header.state_root);
            changes
        });
        if number == BLOCKS_PER_FILE - 2 {
            let directory = contexts[5].7.path().join("state");
            let before = persisted::names(&directory);
            let mut pending = contexts[4..6].iter();
            bench(
                &format!("record historical range through block {number} and checkpoint"),
                1,
                || {
                    let (_, _, progress, _, _, _, _, _) = pending.next().unwrap();
                    progress.record().unwrap();
                },
            );
            let files = persisted::produced(&directory, &before);
            assert_ne!(files, []);
            let bytes: usize = files.iter().map(|(_, bytes)| bytes.len()).sum();
            let directories: Vec<_> = (0..2).map(|_| persisted::directory()).collect();
            let mut pending = directories.iter();
            bench(
                &format!(
                    "write the historical range's {} files and {bytes} bytes directly",
                    files.len()
                ),
                1,
                || persisted::write(pending.next().unwrap().path(), &files),
            );
            for directory in &directories {
                for (name, bytes) in &files {
                    assert_eq!(std::fs::read(directory.path().join(name)).unwrap(), *bytes);
                }
            }
            for (_, _, _, _, backend, _, _, _) in &contexts[4..6] {
                assert_eq!(backend.blockchain().info().best_hash, header.hash());
            }
        }
    }
}

fn code() -> Vec<u8> {
    let exports = [
        (
            "Core_version",
            shukuzo_test_support::runtime::version(
                "historical",
                1,
                1,
                &[
                    ("Core", 5),
                    ("Metadata", 1),
                    ("BlockBuilder", 6),
                    ("AuraApi", 1),
                    ("GrandpaApi", 3),
                ],
            )
            .encode(),
        ),
        ("Metadata_metadata", shukuzo_test_support::runtime::empty_metadata().encode().encode()),
        ("BlockBuilder_check_inherents", sp_inherents::CheckInherentsResult::new().encode()),
        ("AuraApi_slot_duration", sp_consensus_aura::SlotDuration::from_millis(6000).encode()),
        (
            "AuraApi_authorities",
            vec![sp_consensus_aura::sr25519::AuthorityPair::from_seed(&generated::SEED).public()]
                .encode(),
        ),
        (
            "GrandpaApi_grandpa_authorities",
            vec![(
                sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED).public(),
                1_u64,
            )]
            .encode(),
        ),
    ];
    let mut data = Vec::new();
    let mut functions = String::new();
    for (name, bytes) in exports {
        let result = sp_runtime_interface::pack_ptr_and_len(data.len() as u32, bytes.len() as u32);
        data.extend(bytes);
        functions.push_str(&format!(
            r#"(func (export "{name}") (param i32 i32) (result i64) i64.const {result})"#,
        ));
    }
    let key = sp_runtime_interface::pack_ptr_and_len(data.len() as u32, 8);
    data.extend(b"executed");
    let output = data.len();
    let value = sp_runtime_interface::pack_ptr_and_len(output as u32, 4);
    data.extend([0; 4]);
    let data: String = data.iter().map(|byte| format!("\\{byte:02x}")).collect();
    // reason: these block numbers use the one- and two-byte SCALE compact encodings.
    const { assert!(LAST < 1 << 14) };
    wat::parse_str(format!(
        r#"(module
        (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{data}") {functions}
        (func (export "Core_execute_block") (param $input i32) (param i32) (result i64)
            (local $number i32)
            (local.set $number (i32.load8_u offset=32 (local.get $input)))
            (if (i32.eqz (i32.and (local.get $number) (i32.const 3)))
                (then (local.set $number (i32.shr_u (local.get $number) (i32.const 2))))
                (else (local.set $number
                    (i32.shr_u (i32.load16_u offset=32 (local.get $input)) (i32.const 2)))))
            (i32.store (i32.const {output}) (local.get $number))
            (call $set (i64.const {key}) (i64.const {value}))
            i64.const 0))"#,
    ))
    .unwrap()
}
