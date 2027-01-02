use core::fmt::Write as _;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use frame_metadata::v14::{
    PalletMetadata, PalletStorageMetadata, StorageEntryMetadata, StorageEntryModifier,
    StorageEntryType, StorageHasher,
};
use parity_scale_codec::Encode as _;
use serde_json::value::RawValue;
use shukuzo_core::memory::{Budget, MemoryError};
use shukuzo_test_support::runtime;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::OverlayedChanges;

use crate::rpc::RpcError;
use crate::rpc::eth::EthError;
use crate::rpc::eth::simulation::overrides;
use crate::rpc::eth::tests::Native;

const ROWS: u32 = 4096;
#[test]
fn the_tombstone_charge_covers_live_allocations_in_each_insertion_order() {
    let orders: [fn(u32) -> u32; 3] = [
        |index| index,
        |index| ROWS - 1 - index,
        |index| if index.is_multiple_of(2) { index / 2 } else { ROWS - 1 - index / 2 },
    ];
    for order in orders {
        let mut changes = OverlayedChanges::<BlakeTwo256>::default();
        let root = overrides::overlay_node_bytes(changes.changes());
        let row = overrides::overlay_row_bytes(changes.changes()) + overrides::STORAGE_KEY_BYTES;
        let slot = 4 * size_of::<(H256, usize, H256)>() + row + H256::len_bytes();
        assert!(slot <= overrides::ENTRY_FACTOR * crate::rpc::eth::tests::SLOT_BYTES);
        let actual = shukuzo_test_utils::allocations::peak(1_usize);
        for index in 0..ROWS {
            let key = order(index);
            let mut bytes = vec![0; overrides::STORAGE_KEY_BYTES];
            bytes[..size_of::<u32>()].copy_from_slice(&key.to_be_bytes());
            changes.set_storage(bytes, None);
            let admitted = root + overrides::STORAGE_KEY_BYTES + row * (index as usize + 1);
            assert!(actual.bytes() <= admitted, "{index}: {} > {admitted}", actual.bytes());
        }
        assert_eq!(changes.changes().count(), ROWS as usize);
        assert!(actual.live() > 0);
        drop(changes);
        assert_eq!(actual.live(), 0);
    }
}

#[tokio::test]
async fn the_request_limit_slot_map_charge_covers_the_allocation_peak() {
    let node = crate::rpc::eth::tests::native();
    let (request, raw, slots) = crate::rpc::eth::tests::override_request_at_limit();
    let bytes = request.capacity();
    let text = request[raw].to_owned();
    drop(request);
    measure_override(&node, text, slots, bytes, input_limit()).await;

    let mut text = format!(r#"{{"{:#x}":{{"stateDiff":{{"#, sp_core::H160::zero());
    let requested = 100_000_u32;
    for number in 0..requested {
        if number != 0 {
            text.push(',');
        }
        let slot = H256::from_low_u64_be(u64::from(number));
        write!(text, r#""{slot:#x}":"{slot:#x}""#).unwrap();
    }
    text.push_str("}}}");

    let body = text.len();
    measure_override(&node, text, requested as usize, body, input_limit()).await;

    let prefix = overrides::map_key(b"EVM", b"AccountStorages", sp_core::H160::zero().as_bytes());
    let admitted_rows = 458_074_u32;
    let rows = (0..admitted_rows)
        .map(|number| {
            let mut key = Vec::with_capacity(overrides::STORAGE_KEY_BYTES);
            key.extend_from_slice(&prefix);
            overrides::append_key(&mut key, H256::from_low_u64_be(u64::from(number)).as_bytes());
            (key, Some(vec![1; H256::len_bytes()]))
        })
        .collect();
    let _ = crate::rpc::eth::tests::import_storage(&node, rows);
    let text = format!(r#"{{"{:#x}":{{"state":{{}}}}}}"#, sp_core::H160::zero());

    let body = text.len();
    measure_override(&node, text, admitted_rows as usize, body, input_limit()).await;
}

#[test]
fn two_request_limit_slot_maps_do_not_fit_the_input_budget_together() {
    let (request, raw, _) = crate::rpc::eth::tests::override_request_at_limit();
    let raw: &RawValue = serde_json::from_str(&request[raw]).unwrap();
    let input = crate::rpc::server::root_budget(512 << 20).unwrap();
    let _bodies =
        [input.charge(request.capacity()).unwrap(), input.charge(request.capacity()).unwrap()];
    let _first =
        futures::executor::block_on(overrides::Accounts::decode_async(raw, &input)).unwrap();
    let second = futures::executor::block_on(overrides::Accounts::decode_async(raw, &input));
    assert!(matches!(second, Err(RpcError::Eth(EthError::OverrideMemory(MemoryError::Exhausted)))));
}

const ACCOUNTS: u32 = 240_000;

#[tokio::test]
async fn dense_code_account_charges_cover_the_live_overlay() {
    let node = crate::rpc::eth::tests::native();
    let capacity = 59 * usize::try_from(ACCOUNTS).unwrap() + 1;
    let mut text = String::with_capacity(capacity);
    text.push('{');
    for index in 0..ACCOUNTS {
        if index != 0 {
            text.push(',');
        }
        write!(text, r#""0x{index:040x}":{{"code":"0x"}}"#).unwrap();
    }
    text.push('}');
    assert_eq!(text.len(), capacity);
    measure_override(&node, text, 2 * ACCOUNTS as usize, capacity, 2 * input_limit()).await;
}

fn input_limit() -> usize {
    crate::rpc::server::tests::input().unwrap().limit()
}

async fn measure_override(node: &Native, text: String, rows: usize, body: usize, limit: usize) {
    let (input, reserved_peak) = crate::rpc::eth::tests::measured_input(limit);
    let simulation = crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.remote.pool),
        Arc::clone(&node.pool),
        Arc::clone(&input),
    );
    let mut extensions = jsonrpsee::Extensions::new();
    let _ = extensions.insert(crate::rpc::concurrency::Connection::new(Arc::clone(&node.pool), 1));
    simulation
        .with_state(&extensions, None, move |state| {
            let _transport = input.charge(body).unwrap();
            let raw: &RawValue = serde_json::from_str(&text).unwrap();
            let actual = shukuzo_test_utils::allocations::peak(1_usize);
            let decoded =
                futures::executor::block_on(overrides::Accounts::decode_async(raw, &input))?;
            let decode_charge = charged(&input, body);
            assert!(actual.bytes() <= decode_charge);

            decoded.apply(state)?;
            let retained = charged(&input, body);
            let live = usize::try_from(actual.live()).unwrap();
            let reserved = reserved_peak.load(Ordering::Relaxed) - body;
            assert_eq!(state.changes().changes().count(), rows);
            assert!(live <= retained, "{rows} rows: live {live} > retained {retained}");
            assert!(
                actual.bytes() <= reserved,
                "{rows} rows: peak {} > {reserved}",
                actual.bytes()
            );
            Ok(())
        })
        .await
        .unwrap();
}

fn charged(input: &Budget, body: usize) -> usize {
    input.limit() - input.remaining() - body
}

#[derive(Default, parity_scale_codec::Encode)]
struct MockBalances {
    free: u64,
}

impl scale_info::TypeInfo for MockBalances {
    type Identity = Self;

    fn type_info() -> scale_info::Type {
        scale_info::Type::builder()
            .path(scale_info::Path::new("MockBalances", module_path!()))
            .composite(
                scale_info::build::Fields::named().field(|field| field.ty::<u64>().name("free")),
            )
    }
}

#[derive(Default, parity_scale_codec::Encode)]
struct MockAccount {
    nonce: u32,
    data: MockBalances,
}

impl scale_info::TypeInfo for MockAccount {
    type Identity = Self;

    fn type_info() -> scale_info::Type {
        scale_info::Type::builder()
            .path(scale_info::Path::new("MockAccount", module_path!()))
            .composite(
                scale_info::build::Fields::named()
                    .field(|field| field.ty::<u32>().name("nonce"))
                    .field(|field| field.ty::<MockBalances>().name("data")),
            )
    }
}

fn account_metadata(
    with_nonces: bool,
    with_aliases: bool,
) -> frame_metadata::RuntimeMetadataPrefixed {
    let map_entry = |name, modifier, key, value, default| StorageEntryMetadata {
        name,
        modifier,
        ty: StorageEntryType::Map { hashers: vec![StorageHasher::Blake2_128Concat], key, value },
        default,
        docs: Vec::new(),
    };
    let mut pallets = vec![PalletMetadata {
        name: "System",
        storage: Some(PalletStorageMetadata {
            prefix: "System",
            entries: vec![map_entry(
                "Account",
                StorageEntryModifier::Default,
                scale_info::meta_type::<[u8; 32]>(),
                scale_info::meta_type::<MockAccount>(),
                MockAccount::default().encode(),
            )],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 0,
    }];
    if with_nonces {
        pallets.push(PalletMetadata {
            name: "EVM",
            storage: Some(PalletStorageMetadata {
                prefix: "EVM",
                entries: vec![map_entry(
                    "AccountNonces",
                    StorageEntryModifier::Optional,
                    scale_info::meta_type::<[u8; 32]>(),
                    scale_info::meta_type::<u32>(),
                    Vec::new(),
                )],
            }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 1,
        });
    }
    if with_aliases {
        pallets.push(PalletMetadata {
            name: "HashedAccounts",
            storage: Some(PalletStorageMetadata {
                prefix: "HashedAccounts",
                entries: vec![map_entry(
                    "EvmAliases",
                    StorageEntryModifier::Optional,
                    scale_info::meta_type::<[u8; 20]>(),
                    scale_info::meta_type::<[u8; 32]>(),
                    Vec::new(),
                )],
            }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 2,
        });
    }
    runtime::pallets_metadata(pallets)
}

/// Builds a WASM runtime whose `EthereumRuntimeRPCApi_account_basic` reads `balance_key`
/// (`System.Account` of the balance owner) and `legacy_key` / optional `nonce_key`, converting
/// 64-bit rao to 128-bit wei without overflow.
fn account_override_runtime(
    metadata: &frame_metadata::RuntimeMetadataPrefixed,
    balance_key: &[u8],
    legacy_key: &[u8],
    nonce_key: Option<&[u8]>,
) -> Vec<u8> {
    let mut data = runtime::Segment::default();
    let version = runtime::version(
        "ethereum",
        1,
        1,
        &[("Core", 5), ("Metadata", 1), ("EthereumRuntimeRPCApi", 6)],
    );
    let functions = data.exports(&[
        ("Core_version", version.encode()),
        ("Metadata_metadata", metadata.encode().encode()),
    ]);
    let bal_key = data.put(balance_key);
    let leg_key = data.put(legacy_key);
    let nonce_key_packed = nonce_key.map(|key| data.put(key));
    let acct_buf = data.put(&[0_u8; 12]);
    let acct_ptr = u32::try_from(acct_buf & u64::from(u32::MAX)).unwrap();
    let res_buf = data.put(&[0_u8; 64]);
    let res_ptr = u32::try_from(res_buf & u64::from(u32::MAX)).unwrap();
    let read_nonce = match nonce_key_packed {
        Some(key) => {
            format!("(drop (call $read (i64.const {key}) (i64.const {acct_buf}) (i32.const 0)))")
        }
        None => String::new(),
    };
    data.module(
        r#"(import "env" "ext_storage_read_version_1" (func $read (param i64 i64 i32) (result i64)))"#,
        &format!(
            r#"{functions}
        (func (export "EthereumRuntimeRPCApi_account_basic") (param i32 i32) (result i64)
            (local $free i64)
            (local $p0 i64)
            (local $p1 i64)
            ;; Zero 12-byte account buffer and 64-byte result buffer.
            (i64.store (i32.const {acct_ptr}) (i64.const 0))
            (i32.store offset=8 (i32.const {acct_ptr}) (i32.const 0))
            (i64.store offset=0 (i32.const {res_ptr}) (i64.const 0))
            (i64.store offset=8 (i32.const {res_ptr}) (i64.const 0))
            (i64.store offset=16 (i32.const {res_ptr}) (i64.const 0))
            (i64.store offset=24 (i32.const {res_ptr}) (i64.const 0))
            (i64.store offset=32 (i32.const {res_ptr}) (i64.const 0))
            (i64.store offset=40 (i32.const {res_ptr}) (i64.const 0))
            (i64.store offset=48 (i32.const {res_ptr}) (i64.const 0))
            (i64.store offset=56 (i32.const {res_ptr}) (i64.const 0))
            ;; Read balance owner's System.Account (4-byte nonce + 8-byte free).
            (drop (call $read (i64.const {bal_key}) (i64.const {acct_buf}) (i32.const 0)))
            (local.set $free (i64.load offset=4 (i32.const {acct_ptr})))
            ;; free * 1_000_000_000 into 128 bits (word0, word1).
            (local.set $p0 (i64.mul (i64.and (local.get $free) (i64.const 4294967295)) (i64.const 1000000000)))
            (local.set $p1 (i64.add
                (i64.mul (i64.shr_u (local.get $free) (i64.const 32)) (i64.const 1000000000))
                (i64.shr_u (local.get $p0) (i64.const 32))))
            (i64.store offset=0 (i32.const {res_ptr})
                (i64.or (i64.and (local.get $p0) (i64.const 4294967295)) (i64.shl (local.get $p1) (i64.const 32))))
            (i64.store offset=8 (i32.const {res_ptr}) (i64.shr_u (local.get $p1) (i64.const 32)))
            ;; Read legacy System.Account nonce, then optional EVM.AccountNonces override.
            (i64.store (i32.const {acct_ptr}) (i64.const 0))
            (drop (call $read (i64.const {leg_key}) (i64.const {acct_buf}) (i32.const 0)))
            {read_nonce}
            (i32.store offset=32 (i32.const {res_ptr}) (i32.load (i32.const {acct_ptr})))
            (i64.const {res_buf}))"#
        ),
    )
}

async fn run_account_override(
    node: &Native,
    address: sp_core::H160,
    json_body: String,
) -> Result<(sp_core::U256, sp_core::U256), RpcError> {
    let input = crate::rpc::server::tests::input().unwrap();
    let simulation = crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.remote.pool),
        Arc::clone(&node.pool),
        Arc::clone(&input),
    );
    let mut ext = jsonrpsee::Extensions::new();
    let _ = ext.insert(crate::rpc::concurrency::Connection::new(Arc::clone(&node.pool), 1));
    simulation
        .with_state(&ext, None, move |state| {
            let raw: &RawValue = serde_json::from_str(&json_body).unwrap();
            let decoded =
                futures::executor::block_on(overrides::Accounts::decode_async(raw, &input))?;
            decoded.apply(state)?;
            overrides::account_basic(state, &address)
        })
        .await
}

#[tokio::test]
async fn account_balance_and_nonce_overrides_cover_legacy_aliased_and_refusal_paths() {
    let address = sp_core::H160::repeat_byte(0x42);
    let legacy = overrides::backing_account(&address);
    let alias_owner = [0x99_u8; 32];
    let legacy_key = overrides::map_key(b"System", b"Account", &legacy);
    let alias_key = overrides::map_key(b"System", b"Account", &alias_owner);
    let nonce_key = overrides::map_key(b"EVM", b"AccountNonces", &legacy);
    let evm_alias_key = overrides::map_key(b"HashedAccounts", b"EvmAliases", address.as_bytes());

    // 1. Legacy balance + nonce override with EVM.AccountNonces, plus non-rao and over-ceiling rejections.
    let node = crate::rpc::eth::tests::native();
    let code = account_override_runtime(
        &account_metadata(true, false),
        &legacy_key,
        &legacy_key,
        Some(&nonce_key),
    );
    let _ = crate::rpc::eth::tests::import_storage(
        &node,
        vec![(sp_core::storage::well_known_keys::CODE.to_vec(), Some(code))],
    );
    let target_balance = sp_core::U256::from(5_000_000_000_u64);
    let body = format!(r#"{{"{address:#x}":{{"balance":"{target_balance:#x}","nonce":"0x7"}}}}"#);
    assert_eq!(
        run_account_override(&node, address, body).await.unwrap(),
        (target_balance, sp_core::U256::from(7))
    );

    let bad_rao = format!(r#"{{"{address:#x}":{{"balance":"0x1"}}}}"#);
    let Err(RpcError::Refuse(error)) = run_account_override(&node, address, bad_rao).await else {
        panic!("expected refusal");
    };
    assert_eq!(error.message(), "balance override is not representable in rao");

    let over_ceiling = format!(r#"{{"{address:#x}":{{"balance":"{:#x}"}}}}"#, sp_core::U256::MAX);
    let Err(RpcError::Refuse(error)) = run_account_override(&node, address, over_ceiling).await
    else {
        panic!("expected refusal");
    };
    assert_eq!(error.message(), "balance override exceeds Finney's spendable balance");

    // 2. Aliased balance override (HashedAccounts.EvmAliases) + nonce without EVM.AccountNonces.
    let aliased_node = crate::rpc::eth::tests::native();
    let aliased_code =
        account_override_runtime(&account_metadata(false, true), &alias_key, &legacy_key, None);
    let _ = crate::rpc::eth::tests::import_storage(
        &aliased_node,
        vec![
            (sp_core::storage::well_known_keys::CODE.to_vec(), Some(aliased_code)),
            (evm_alias_key, Some(alias_owner.encode())),
        ],
    );
    let aliased_balance = sp_core::U256::from(12_000_000_000_u64);
    let body = format!(r#"{{"{address:#x}":{{"balance":"{aliased_balance:#x}","nonce":"0x3"}}}}"#);
    assert_eq!(
        run_account_override(&aliased_node, address, body).await.unwrap(),
        (aliased_balance, sp_core::U256::from(3))
    );

    // 3. Missing System.Account metadata refuses account overrides cleanly.
    let empty_node = crate::rpc::eth::tests::native();
    let empty_code =
        account_override_runtime(&runtime::empty_metadata(), &legacy_key, &legacy_key, None);
    let _ = crate::rpc::eth::tests::import_storage(
        &empty_node,
        vec![(sp_core::storage::well_known_keys::CODE.to_vec(), Some(empty_code))],
    );
    let body = format!(r#"{{"{address:#x}":{{"nonce":"0x1"}}}}"#);
    let Err(RpcError::Refuse(error)) = run_account_override(&empty_node, address, body).await
    else {
        panic!("expected refusal");
    };
    assert_eq!(error.message(), "missing System.Account metadata");
}

#[tokio::test]
async fn disconnected_override_caller_stops_without_applying_state() {
    let node = crate::rpc::eth::tests::native();
    let input = crate::rpc::server::tests::input().unwrap();
    let simulation = crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.remote.pool),
        Arc::clone(&node.pool),
        Arc::clone(&input),
    );
    let connection = crate::rpc::concurrency::Connection::new(Arc::clone(&node.pool), 1);
    let request = crate::rpc::answer::Request::admitted(1 << 20, 0, connection.clone(), &input)
        .await
        .unwrap();
    let response = request.response(&jsonrpsee::types::Id::Number(1)).unwrap();
    let mut ext = jsonrpsee::Extensions::new();
    let _ = ext.insert(connection);
    let _ = ext.insert(response);

    // Dropping the request before `with_state` starts ends the call immediately with Busy.
    drop(request);
    let early: Result<(), RpcError> =
        simulation.with_state(&ext, None, |_| panic!("must not run")).await;
    assert!(matches!(early, Err(RpcError::Busy)));

    // Dropping the request while `Accounts::apply` / `clear_storage` runs stops immediately.
    let prefix = overrides::map_key(b"EVM", b"AccountStorages", sp_core::H160::zero().as_bytes());
    let rows = (0..10_u32)
        .map(|number| {
            let mut key = Vec::with_capacity(overrides::STORAGE_KEY_BYTES);
            key.extend_from_slice(&prefix);
            overrides::append_key(&mut key, H256::from_low_u64_be(u64::from(number)).as_bytes());
            (key, Some(vec![1; H256::len_bytes()]))
        })
        .collect();
    let _ = crate::rpc::eth::tests::import_storage(&node, rows);
    let connection = crate::rpc::concurrency::Connection::new(Arc::clone(&node.pool), 1);
    let request = crate::rpc::answer::Request::admitted(1 << 20, 0, connection.clone(), &input)
        .await
        .unwrap();
    let response = request.response(&jsonrpsee::types::Id::Number(2)).unwrap();
    let mut ext = jsonrpsee::Extensions::new();
    let _ = ext.insert(connection);
    let _ = ext.insert(response);
    let text = format!(r#"{{"{:#x}":{{"state":{{}}}}}}"#, sp_core::H160::zero());
    let raw: &RawValue = serde_json::from_str(&text).unwrap();
    let decoded = overrides::Accounts::decode_async(raw, &input).await.unwrap();
    let result = simulation
        .with_state(&ext, None, move |state| {
            drop(request);
            decoded.apply(state)
        })
        .await;
    assert!(matches!(result, Err(RpcError::Busy)));
}

#[tokio::test]
async fn clear_storage_charges_state_page_before_reading_from_the_node() {
    let node = crate::rpc::eth::tests::native();
    let prefix = overrides::map_key(b"EVM", b"AccountStorages", sp_core::H160::zero().as_bytes());
    let rows = (0..2_000_u32)
        .map(|number| {
            let mut key = Vec::with_capacity(overrides::STORAGE_KEY_BYTES);
            key.extend_from_slice(&prefix);
            overrides::append_key(&mut key, H256::from_low_u64_be(u64::from(number)).as_bytes());
            (key, Some(vec![1; H256::len_bytes()]))
        })
        .collect();
    let _ = crate::rpc::eth::tests::import_storage(&node, rows);
    let text = format!(r#"{{"{:#x}":{{"state":{{}}}}}}"#, sp_core::H160::zero());
    let raw: &RawValue = serde_json::from_str(&text).unwrap();
    let empty = OverlayedChanges::<BlakeTwo256>::default();
    let base_bytes = raw.get().len() * (4 + overrides::ENTRY_FACTOR)
        + overrides::overlay_node_bytes(empty.changes())
        + overrides::STORAGE_KEY_BYTES;
    // Budget fits decoding and the sparse root, but not even one buffered page key.
    let tight = Arc::new(Budget::try_new(base_bytes + 64).unwrap());
    let decoded = overrides::Accounts::decode_async(raw, &tight).await.unwrap();
    let simulation = crate::rpc::tests::simulation(
        node.calls(),
        Arc::clone(&node.remote.pool),
        Arc::clone(&node.pool),
        Arc::clone(&tight),
    );
    let mut ext = jsonrpsee::Extensions::new();
    let _ = ext.insert(crate::rpc::concurrency::Connection::new(Arc::clone(&node.pool), 1));
    let refused = simulation.with_state(&ext, None, move |state| decoded.apply(state)).await;
    assert!(matches!(
        refused,
        Err(RpcError::Eth(EthError::OverrideMemory(MemoryError::Exhausted)))
    ));
}
