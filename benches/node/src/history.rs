//! Prepare authenticated history for serving and backfill.
use core::num::NonZeroU32;
use std::collections::BTreeMap;

use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_node::service;
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::WarpSyncProof;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::{generated, history, justification, spec};
use shukuzo_test_utils::bench;
use sp_core::Pair as _;
use sp_runtime::DigestItem;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;

const LAST: u32 = 130;
const BLOCKS_PER_FILE: u32 = 64;

pub(crate) fn run() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let aura = sp_consensus_aura::sr25519::AuthorityPair::from_seed(&generated::SEED);
    let grandpa = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let top = BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), code())]);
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
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(BLOCKS_PER_FILE),
        None,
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
        .map(|header| {
            justification::justification(header, core::slice::from_ref(&grandpa), 1, 0).encode()
        })
        .collect();
    let mut prepared = Vec::new();
    bench::bench("prepare historical serving of 130 blocks", 1, || {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            &directory.path().join("state"),
            chain.clone(),
            Some(Pruning::default()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::issue,
                budgets: shukuzo_store::Budgets { cache_bytes: service::CACHE_BYTES },
            },
            None,
            &shukuzo_store::testing::RANDOMNESS,
        )
        .unwrap();
        let mut authorities = store.authority_set();
        for (header, proof) in headers.iter().zip(&proofs) {
            store.close_all().unwrap();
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
                        finalized.header(),
                        finalized.justification(),
                        None,
                    )
                    .unwrap();
            } else {
                store
                    .commit(
                        shukuzo_store::Materialized::received(
                            &store.state().unwrap(),
                            header.clone(),
                            vec![(
                                b"executed".to_vec(),
                                Some(header.number.to_le_bytes().to_vec()),
                            )],
                            Vec::new(),
                        )
                        .unwrap(),
                        history::empty_body(),
                        finalized.justification(),
                    )
                    .unwrap();
            }
        }
        store.close_all().unwrap();
        prepared.push((store, directory));
    });
    let (store, _directory) = prepared.pop().unwrap();
    drop(prepared);
    let closed = store.closed();
    drop(store);
    assert_eq!(closed.head().unwrap().unwrap().unwrap().0, LAST);
    let mut backfill_storage = storage.clone();
    backfill_storage.top = state;
    let mut prepared = Vec::new();
    bench::bench("prepare historical backfill of 130 blocks", 1, || {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            &directory.path().join("state"),
            chain.clone(),
            Some(Pruning::default()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::issue,
                budgets: shukuzo_store::Budgets { cache_bytes: service::CACHE_BYTES },
            },
            None,
            &shukuzo_store::testing::RANDOMNESS,
        )
        .unwrap();
        let target = &headers[LAST as usize];
        let fragments =
            [(target, justification::justification(target, core::slice::from_ref(&grandpa), 1, 0))];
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
        store.close_all().unwrap();
        prepared.push((store, directory));
    });
    let (store, _backfilled) = prepared.pop().unwrap();
    drop(prepared);
    assert_eq!(store.lowest_block().unwrap(), Some(headers[0].clone()));
    drop(store);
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
