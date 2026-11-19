use super::{Fees, Invocation, Mode, Outcome, revert_reason};
use crate::rpc::RpcError;
use crate::rpc::eth::wire::TransactionRequest;
use evm_core::{ExitReason, ExitRevert};
use parity_scale_codec::Encode as _;
use serde_json::json;
use sp_core::{Bytes, H160, H256, U256};

#[test]
fn earlier_abis_keep_the_original_arities_for_call_and_create() {
    let from = H160::repeat_byte(1);
    let to = H160::repeat_byte(2);
    let wei = U256::from(3);
    let gas = U256::from(30_000);
    let data = vec![5_u8, 6];
    for destination in [None, Some(to)] {
        let request: TransactionRequest = serde_json::from_value(json!({
            "from":from, "to":destination, "value":wei, "input":"0x0506", "nonce":"0x7",
        }))
        .unwrap();
        let mut common = from.encode();
        if let Some(to) = destination {
            to.encode_to(&mut common);
        }
        (data.as_slice(), wei, gas).encode_to(&mut common);
        for version in 1..=6 {
            let mut expected = common.clone();
            None::<U256>.encode_to(&mut expected);
            if version >= 2 {
                Some(U256::zero()).encode_to(&mut expected);
            }
            (None::<U256>, false).encode_to(&mut expected);
            if version >= 4 {
                Some(Vec::<(H160, Vec<H256>)>::new()).encode_to(&mut expected);
            }
            if version == 6 {
                Some(Vec::<(u64, H160, U256, bool, H256, H256)>::new()).encode_to(&mut expected);
            }
            let call =
                Invocation { request: &request, version, fees: Fees::new(&request).unwrap() };
            assert_eq!(call.arguments(&gas, Mode::Verify).unwrap(), expected);
        }
    }
}

#[test]
fn pectra_preserves_signed_authorizations_and_older_abis_omit_them() {
    let address = H160::repeat_byte(0x11);
    let signature_r = H256::repeat_byte(0x22);
    let signature_s = H256::repeat_byte(0x33);
    let request: TransactionRequest = serde_json::from_value(json!({
        "authorizationList":[{"chainId":964, "address":address, "nonce":"0x7", "yParity":true, "r":signature_r, "s":signature_s}]
    })).unwrap();
    let gas = U256::from(30_000);
    let empty: TransactionRequest = serde_json::from_value(json!({})).unwrap();
    let make =
        |version| Invocation { request: &request, version, fees: Fees::new(&request).unwrap() };
    for version in 1..6 {
        let baseline = Invocation { request: &empty, version, fees: Fees::new(&empty).unwrap() };
        assert_eq!(
            make(version).arguments(&gas, Mode::Execute).unwrap(),
            baseline.arguments(&gas, Mode::Execute).unwrap(),
        );
    }
    let args = make(6).arguments(&gas, Mode::Execute).unwrap();
    assert!(args.ends_with(
        &Some(vec![(964_u64, address, U256::from(7), true, signature_r, signature_s)]).encode()
    ));
}

#[test]
fn only_solidity_error_string_has_a_decoded_reason() {
    let mut reason = vec![0x08, 0xC3, 0x79, 0xA0];
    reason.extend(U256::from(32).to_big_endian());
    reason.extend(U256::from(4).to_big_endian());
    reason.extend(b"fail");
    reason.resize(100, 0);
    assert_eq!(revert_reason(&reason), Some("fail"));
    reason[0] = 0;
    assert_eq!(revert_reason(&reason), None);
    reason[0] = 8;
    reason[4] = 0xFF;
    assert_eq!(revert_reason(&reason), None);
}

#[test]
fn an_in_range_offset_other_than_one_word_has_no_revert_reason() {
    let mut data = vec![0x08, 0xC3, 0x79, 0xA0];
    data.extend(U256::from(64).to_big_endian());
    data.extend([0; 32]);
    data.extend(U256::from(4).to_big_endian());
    data.extend(b"fail");
    data.resize(132, 0);
    assert_eq!(revert_reason(&data), None);
}

#[test]
fn a_revert_reason_requires_a_complete_zero_padded_word() {
    let mut data = vec![0x08, 0xC3, 0x79, 0xA0];
    data.extend(U256::from(32).to_big_endian());
    data.extend(U256::from(4).to_big_endian());
    data.extend(b"fail");
    assert_eq!(revert_reason(&data), None);
    data.resize(100, 0);
    assert_eq!(revert_reason(&data), Some("fail"));
    data[99] = 1;
    assert_eq!(revert_reason(&data), None);
}

#[test]
fn an_empty_revert_reason_has_no_message_suffix_and_keeps_the_data() {
    let mut data = vec![0x08, 0xC3, 0x79, 0xA0];
    data.extend(U256::from(32).to_big_endian());
    data.extend([0; 32]);
    let outcome = Outcome {
        reason: ExitReason::Revert(ExitRevert::Reverted),
        data: data.clone(),
        gas: U256::zero(),
    };
    let Err(RpcError::Refuse(error)) = outcome.success() else {
        panic!("expected a revert");
    };
    assert_eq!(error.message(), "VM Exception while processing transaction: revert");
    let reply: Bytes = serde_json::from_str(error.data().unwrap().get()).unwrap();
    assert_eq!(reply.0, data);
}

#[test]
fn fee_fields_match_the_runtime_arguments_and_sender_cap() {
    let gas = U256::from(30_000);
    let cases = [
        (json!({}), None, None, Some(0_u64), 0_u64),
        (json!({"gasPrice":"0x1"}), Some(1), None, None, 1),
        (json!({"maxFeePerGas":"0x1"}), None, None, Some(0), 0),
        (json!({"maxPriorityFeePerGas":"0x1"}), None, None, Some(0), 0),
        (json!({"maxFeePerGas":"0x3","maxPriorityFeePerGas":"0x2"}), None, Some(3), Some(2), 3),
        (json!({"gasPrice":"0x1","maxFeePerGas":"0x2"}), None, None, Some(0), 0),
        (json!({"gasPrice":"0x1","maxPriorityFeePerGas":"0x2"}), None, None, Some(0), 0),
    ];
    for (fields, legacy, cap, tip, sender_cap) in cases {
        let request: TransactionRequest = serde_json::from_value(fields).unwrap();
        for version in 1..=6 {
            let fees = Fees::new(&request).unwrap();
            assert_eq!(fees.cap(), U256::from(sender_cap));
            let invocation = Invocation { request: &request, version, fees };
            let mut expected = (H160::zero(), Vec::<u8>::new(), U256::zero(), gas).encode();
            if version == 1 {
                legacy.map(U256::from).encode_to(&mut expected);
            } else {
                (cap.map(U256::from), tip.map(U256::from)).encode_to(&mut expected);
            }
            (None::<U256>, false).encode_to(&mut expected);
            if version >= 4 {
                Some(Vec::<(H160, Vec<H256>)>::new()).encode_to(&mut expected);
            }
            if version == 6 {
                Some(Vec::<(u64, H160, U256, bool, H256, H256)>::new()).encode_to(&mut expected);
            }
            assert_eq!(
                invocation.arguments(&gas, Mode::Execute).unwrap(),
                expected,
                "API {version}"
            );
        }
    }
}

#[test]
fn access_lists_are_omitted_before_version_four() {
    let gas = U256::from(30_000);
    let address = H160::repeat_byte(1);
    let request: TransactionRequest =
        serde_json::from_value(json!({"accessList":[{"address":address,"storageKeys":[]}]}))
            .unwrap();
    let empty: TransactionRequest = serde_json::from_value(json!({})).unwrap();
    for version in 1..4 {
        let input = |request| {
            Invocation { request, version, fees: Fees::new(request).unwrap() }
                .arguments(&gas, Mode::Execute)
                .unwrap()
        };
        assert_eq!(input(&request), input(&empty));
    }
}
