use core::fmt::Write as _;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use serde_json::value::RawValue;
use shukuzo_core::memory::{Budget, MemoryError};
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
    let node = crate::rpc::eth::tests::native(false);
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
    let node = crate::rpc::eth::tests::native(false);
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
    crate::rpc::server::input().unwrap().limit()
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
            let decode_peak = actual.bytes();

            decoded.apply(state)?;
            let retained = charged(&input, body);
            let live = usize::try_from(actual.live()).unwrap();
            let reserved = reserved_peak.load(Ordering::Relaxed) - body;
            assert_eq!(state.changes().changes().count(), rows);
            assert!(live <= retained, "{rows} rows: live {live} > retained {retained}");
            assert!(actual.bytes() <= reserved, "{rows} rows: peak {} > {reserved}", actual.bytes());
            println!(
                "{rows} rows: body {body}, decode peak {decode_peak}, decode charge {decode_charge}, live {live}, charge {retained}, peak {}, peak charge {reserved}",
                actual.bytes(),
            );
            Ok(())
        })
        .await
        .unwrap();
}

fn charged(input: &Budget, body: usize) -> usize {
    input.limit() - input.remaining() - body
}
