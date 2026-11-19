use super::{STORAGE_KEY_BYTES, overlay_node_bytes, overlay_row_bytes};
use crate::rpc::RpcError;
use crate::rpc::eth::EthError;
use crate::rpc::eth::tests::{
    Native, import_storage, measured_input, native, override_request_at_limit,
};
use core::fmt::Write as _;
use core::sync::atomic::Ordering;
use jsonrpsee::Extensions;
use serde_json::value::RawValue;
use shukuzo_core::memory::{Budget, MemoryError};
use shukuzo_test_utils::allocations::peak;
use sp_core::{H160, H256};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::OverlayedChanges;
use std::sync::Arc;

#[test]
fn the_tombstone_charge_covers_live_allocations_in_each_insertion_order() {
    const ROWS: u32 = 4096;
    let orders: [fn(u32) -> u32; 3] = [
        |index| index,
        |index| ROWS - 1 - index,
        |index| if index.is_multiple_of(2) { index / 2 } else { ROWS - 1 - index / 2 },
    ];
    for order in orders {
        let mut changes = OverlayedChanges::<BlakeTwo256>::default();
        let root = overlay_node_bytes(changes.changes());
        let row = overlay_row_bytes(changes.changes()) + STORAGE_KEY_BYTES;
        let actual = peak(1_usize);
        for index in 0..ROWS {
            let key = order(index);
            let mut bytes = vec![0; STORAGE_KEY_BYTES];
            bytes[..size_of::<u32>()].copy_from_slice(&key.to_be_bytes());
            changes.set_storage(bytes, None);
            let admitted = root + STORAGE_KEY_BYTES + row * (index as usize + 1);
            assert!(actual.bytes() <= admitted, "{index}: {} > {admitted}", actual.bytes());
        }
        assert_eq!(changes.changes().count(), ROWS as usize);
        assert!(actual.live() > 0);
        drop(changes);
        assert_eq!(actual.live(), 0);
    }
}

#[tokio::test]
async fn the_largest_full_replacement_charges_the_keys_and_live_overlay() {
    const ADMITTED_ROWS: u32 = 458_074;
    let node = native(false);
    let prefix = super::map_key(b"EVM", b"AccountStorages", H160::zero().as_bytes());
    let rows = (0..ADMITTED_ROWS)
        .map(|number| {
            let mut key = Vec::with_capacity(STORAGE_KEY_BYTES);
            key.extend_from_slice(&prefix);
            super::append_key(&mut key, H256::from_low_u64_be(u64::from(number)).as_bytes());
            (key, Some(vec![1; H256::len_bytes()]))
        })
        .collect();
    let _ = import_storage(&node, rows);
    let text = format!(r#"{{"{:#x}":{{"state":{{}}}}}}"#, H160::zero());

    let body = text.len();
    measure_override(&node, text, ADMITTED_ROWS as usize, body, input_limit()).await;
}

#[tokio::test]
async fn a_large_supplied_override_charges_the_decoded_slots_and_live_overlay() {
    const SLOTS: u32 = 100_000;
    let node = native(false);
    let mut text = format!(r#"{{"{:#x}":{{"stateDiff":{{"#, H160::zero());
    for number in 0..SLOTS {
        if number != 0 {
            text.push(',');
        }
        let slot = H256::from_low_u64_be(u64::from(number));
        write!(text, r#""{slot:#x}":"{slot:#x}""#).unwrap();
    }
    text.push_str("}}}");

    let body = text.len();
    measure_override(&node, text, SLOTS as usize, body, input_limit()).await;
}

#[tokio::test]
async fn the_request_limit_slot_map_charge_covers_the_allocation_peak() {
    let node = native(false);
    let (request, raw, slots) = override_request_at_limit();
    let bytes = request.capacity();
    let text = request[raw].to_owned();
    drop(request);
    measure_override(&node, text, slots, bytes, input_limit()).await;
}

#[test]
fn two_request_limit_slot_maps_do_not_fit_the_input_budget_together() {
    let (request, raw, _) = override_request_at_limit();
    let raw: &RawValue = serde_json::from_str(&request[raw]).unwrap();
    let input = crate::rpc::server::input().unwrap();
    let _bodies =
        [input.charge(request.capacity()).unwrap(), input.charge(request.capacity()).unwrap()];
    let _first = super::Accounts::decode(raw, &input).unwrap();
    let second = super::Accounts::decode(raw, &input);
    assert!(matches!(second, Err(RpcError::Eth(EthError::OverrideMemory(MemoryError::Exhausted)))));
}

#[tokio::test]
async fn dense_code_account_charges_cover_the_live_overlay() {
    const ACCOUNTS: u32 = 240_000;
    let node = native(false);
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
    let (input, reserved_peak) = measured_input(limit);
    let simulation =
        crate::rpc::tests::simulation(node.calls(), Arc::clone(&node.pool), Arc::clone(&input));
    simulation
        .with_state(&Extensions::new(), None, move |state| {
            let _transport = input.charge(body).unwrap();
            let raw: &RawValue = serde_json::from_str(&text).unwrap();
            let actual = peak(1_usize);
            let decoded = super::Accounts::decode(raw, &input)?;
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
    input.limit() - input.remaining_shared() - body
}
