use evm_core::{ExitReason, ExitRevert};
use parity_scale_codec::Encode as _;
use serde_json::json;
use sp_core::{Bytes, H160, H256, U256};

use crate::rpc::RpcError;
use crate::rpc::eth::simulation::abi::{self, Fees, Invocation, Mode, Outcome};
use crate::rpc::eth::wire::TransactionRequest;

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
            let call = Invocation {
                request: &request,
                version: abi::Abi::try_from(version).unwrap(),
                fees: Fees::try_new(&request).unwrap(),
            };
            assert_eq!(call.arguments(&gas, Mode::Verify), expected);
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
    let make = |version| Invocation {
        request: &request,
        version: abi::Abi::try_from(version).unwrap(),
        fees: Fees::try_new(&request).unwrap(),
    };
    for version in 1..6 {
        let baseline = Invocation {
            request: &empty,
            version: abi::Abi::try_from(version).unwrap(),
            fees: Fees::try_new(&empty).unwrap(),
        };
        assert_eq!(
            make(version).arguments(&gas, Mode::Execute),
            baseline.arguments(&gas, Mode::Execute),
        );
    }
    let args = make(6).arguments(&gas, Mode::Execute);
    assert!(args.ends_with(
        &Some(vec![(964_u64, address, U256::from(7), true, signature_r, signature_s)]).encode()
    ));
}

#[test]
fn a_revert_reason_requires_a_complete_zero_padded_word() {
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
    data.truncate(36);
    data.extend(U256::from(4).to_big_endian());
    data.extend(b"fail");
    assert_eq!(abi::revert_reason(&data), None);
    data.resize(100, 0);
    assert_eq!(abi::revert_reason(&data), Some("fail"));
    for (offset, wrong) in [(0, 0), (4, 0xFF), (99, 1)] {
        let saved = data[offset];
        data[offset] = wrong;
        assert_eq!(abi::revert_reason(&data), None);
        data[offset] = saved;
    }
    data[35] = 64;
    let _ = data.splice(36..36, [0; 32]);
    assert_eq!(abi::revert_reason(&data), None);
}

#[test]
fn fee_fields_match_the_runtime_arguments_and_sender_cap() {
    let gas = U256::from(30_000);
    let cases = [
        (json!({}), None, None, Some(0_u64), 0_u64),
        (
            json!({"accessList":[{"address":H160::repeat_byte(1),"storageKeys":[]}]}),
            None,
            None,
            Some(0),
            0,
        ),
        (json!({"gasPrice":"0x1"}), Some(1), None, None, 1),
        (json!({"maxFeePerGas":"0x1"}), None, None, Some(0), 0),
        (json!({"maxPriorityFeePerGas":"0x1"}), None, None, Some(0), 0),
        (json!({"maxFeePerGas":"0x3","maxPriorityFeePerGas":"0x2"}), None, Some(3), Some(2), 3),
        (json!({"gasPrice":"0x1","maxFeePerGas":"0x2"}), None, None, Some(0), 0),
        (json!({"gasPrice":"0x1","maxPriorityFeePerGas":"0x2"}), None, None, Some(0), 0),
    ];
    for (fields, legacy, cap, tip, sender_cap) in cases {
        let access = fields.get("accessList").is_some();
        let request: TransactionRequest = serde_json::from_value(fields).unwrap();
        for version in 1..=6 {
            let fees = Fees::try_new(&request).unwrap();
            assert_eq!(fees.cap(), U256::from(sender_cap));
            let invocation = Invocation {
                request: &request,
                version: abi::Abi::try_from(version).unwrap(),
                fees,
            };
            let mut expected = (H160::zero(), Vec::<u8>::new(), U256::zero(), gas).encode();
            if version == 1 {
                legacy.map(U256::from).encode_to(&mut expected);
            } else {
                (cap.map(U256::from), tip.map(U256::from)).encode_to(&mut expected);
            }
            (None::<U256>, false).encode_to(&mut expected);
            if version >= 4 {
                let list = if access {
                    vec![(H160::repeat_byte(1), Vec::<H256>::new())]
                } else {
                    Vec::new()
                };
                Some(list).encode_to(&mut expected);
            }
            if version == 6 {
                Some(Vec::<(u64, H160, U256, bool, H256, H256)>::new()).encode_to(&mut expected);
            }
            assert_eq!(invocation.arguments(&gas, Mode::Execute), expected, "API {version}");
        }
    }
}
