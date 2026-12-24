use evm_core::{ExitError, ExitFatal, ExitReason, ExitRevert};
use parity_scale_codec::Encode as _;
use serde_json::json;
use sp_core::{Bytes, H160, H256, U256};

use crate::rpc::RpcError;
use crate::rpc::eth::simulation::abi::{self, Fees, Invocation, Mode, Outcome};
use crate::rpc::eth::wire::TransactionRequest;

#[test]
fn abi_versions_encode_expected_arities_and_fee_caps() {
    let from = H160::repeat_byte(1);
    let to = H160::repeat_byte(2);
    let wei = U256::from(3);
    let gas = U256::from(30_000);
    let data = vec![5_u8, 6];
    let access_item = (H160::repeat_byte(1), Vec::<H256>::new());
    let empty_access = Some(Vec::<(H160, Vec<H256>)>::new());
    let empty_auth = Some(Vec::<(u64, H160, U256, bool, H256, H256)>::new());

    // Verify explicit per-version encodings for both call (with `to`) and create (without `to`).
    for destination in [None, Some(to)] {
        let request: TransactionRequest = serde_json::from_value(json!({
            "from": from, "to": destination, "value": wei, "input": "0x0506", "nonce": "0x7",
        }))
        .unwrap();
        let prefix = match destination {
            Some(target) => (from, target, data.as_slice(), wei, gas).encode(),
            None => (from, data.as_slice(), wei, gas).encode(),
        };
        let suffix = |extra: &[u8]| [prefix.as_slice(), extra].concat();
        for (version, expected) in [
            (1, suffix(&(None::<U256>, None::<U256>, false).encode())),
            (2, suffix(&(None::<U256>, Some(U256::zero()), None::<U256>, false).encode())),
            (3, suffix(&(None::<U256>, Some(U256::zero()), None::<U256>, false).encode())),
            (
                4,
                suffix(
                    &(None::<U256>, Some(U256::zero()), None::<U256>, false, &empty_access)
                        .encode(),
                ),
            ),
            (
                5,
                suffix(
                    &(None::<U256>, Some(U256::zero()), None::<U256>, false, &empty_access)
                        .encode(),
                ),
            ),
            (
                6,
                suffix(
                    &(
                        None::<U256>,
                        Some(U256::zero()),
                        None::<U256>,
                        false,
                        &empty_access,
                        &empty_auth,
                    )
                        .encode(),
                ),
            ),
        ] {
            let call = Invocation {
                request: &request,
                version: abi::Abi::try_from(version).unwrap(),
                fees: Fees::try_new(&request).unwrap(),
            };
            assert_eq!(call.arguments(&gas, Mode::Verify), expected, "API {version}");
        }
    }

    // Fee-field combinations: legacy (API 1), dynamic (API 2-5), and Pectra (API 6) with accessList.
    let base = (H160::zero(), Vec::<u8>::new(), U256::zero(), gas).encode();
    for (fields, legacy, cap, tip, sender_cap, access) in [
        (json!({}), None, None, Some(0_u64), 0_u64, false),
        (
            json!({"accessList":[{"address":H160::repeat_byte(1),"storageKeys":[]}]}),
            None,
            None,
            Some(0),
            0,
            true,
        ),
        (json!({"gasPrice":"0x1"}), Some(1), None, None, 1, false),
        (json!({"maxFeePerGas":"0x1"}), None, None, Some(0), 0, false),
        (json!({"maxPriorityFeePerGas":"0x1"}), None, None, Some(0), 0, false),
        (
            json!({"maxFeePerGas":"0x3","maxPriorityFeePerGas":"0x2"}),
            None,
            Some(3),
            Some(2),
            3,
            false,
        ),
        (json!({"gasPrice":"0x1","maxFeePerGas":"0x2"}), None, None, Some(0), 0, false),
        (json!({"gasPrice":"0x1","maxPriorityFeePerGas":"0x2"}), None, None, Some(0), 0, false),
    ] {
        let request: TransactionRequest = serde_json::from_value(fields).unwrap();
        let access_list = if access { Some(vec![access_item.clone()]) } else { Some(Vec::new()) };
        for (version, expected) in [
            (
                1,
                [base.as_slice(), &(legacy.map(U256::from), None::<U256>, false).encode()].concat(),
            ),
            (
                2,
                [
                    base.as_slice(),
                    &(cap.map(U256::from), tip.map(U256::from), None::<U256>, false).encode(),
                ]
                .concat(),
            ),
            (
                6,
                [
                    base.as_slice(),
                    &(
                        cap.map(U256::from),
                        tip.map(U256::from),
                        None::<U256>,
                        false,
                        &access_list,
                        &empty_auth,
                    )
                        .encode(),
                ]
                .concat(),
            ),
        ] {
            let fees = Fees::try_new(&request).unwrap();
            assert_eq!(fees.cap(), U256::from(sender_cap));
            let invocation = Invocation {
                request: &request,
                version: abi::Abi::try_from(version).unwrap(),
                fees,
            };
            assert_eq!(invocation.arguments(&gas, Mode::Execute), expected, "API {version}");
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
fn fees_and_outcomes_reject_invalid_inputs_and_format_evm_failures() {
    for (payload, expected_message) in [
        (
            json!({"gasPrice":"0x1","maxFeePerGas":"0x2","maxPriorityFeePerGas":"0x1"}),
            "both gasPrice and (maxFeePerGas or maxPriorityFeePerGas) specified",
        ),
        (
            json!({"maxFeePerGas":"0x1","maxPriorityFeePerGas":"0x2"}),
            "Invalid input: `max_priority_fee_per_gas` greater than `max_fee_per_gas`",
        ),
    ] {
        let request: TransactionRequest = serde_json::from_value(payload).unwrap();
        let Err(RpcError::Refuse(error)) = Fees::try_new(&request) else {
            panic!("expected refused fee fields");
        };
        assert_eq!(error.code(), -32603);
        assert_eq!(error.message(), expected_message);
    }

    let out_of_gas =
        Outcome { reason: ExitReason::Error(ExitError::OutOfGas), data: Vec::new(), gas: 0.into() };
    let Err(RpcError::Refuse(error)) = out_of_gas.success() else { panic!("expected out of gas") };
    assert_eq!(error.message(), "out of gas");
    assert!(error.data().is_none());

    for (reason, expected_message) in [
        (ExitReason::Error(ExitError::InvalidJump), "evm error: InvalidJump"),
        (ExitReason::Fatal(ExitFatal::NotSupported), "evm fatal: NotSupported"),
    ] {
        let outcome = Outcome { reason, data: vec![0xAA], gas: 0.into() };
        let Err(RpcError::Refuse(error)) = outcome.success() else {
            panic!("expected refused EVM failure");
        };
        assert_eq!(error.message(), expected_message);
        let data: Bytes = serde_json::from_str(error.data().unwrap().get()).unwrap();
        assert_eq!(data.0, Vec::<u8>::new());
    }

    // Non-empty valid UTF-8 Solidity Error(string) appends the message; non-UTF-8 keeps raw bytes.
    let mut valid_revert = vec![0x08, 0xC3, 0x79, 0xA0];
    valid_revert.extend(U256::from(32).to_big_endian());
    valid_revert.extend(U256::from(4).to_big_endian());
    valid_revert.extend(b"boom");
    valid_revert.resize(100, 0);
    let Err(RpcError::Refuse(error)) = (Outcome {
        reason: ExitReason::Revert(ExitRevert::Reverted),
        data: valid_revert.clone(),
        gas: 0.into(),
    })
    .success() else {
        panic!("expected revert");
    };
    assert_eq!(error.message(), "VM Exception while processing transaction: revert boom");
    assert_eq!(serde_json::from_str::<Bytes>(error.data().unwrap().get()).unwrap().0, valid_revert);

    let mut invalid_utf8 = valid_revert;
    invalid_utf8[68] = 0xFF;
    invalid_utf8[69] = 0xFE;
    let Err(RpcError::Refuse(error)) = (Outcome {
        reason: ExitReason::Revert(ExitRevert::Reverted),
        data: invalid_utf8.clone(),
        gas: 0.into(),
    })
    .success() else {
        panic!("expected revert");
    };
    assert_eq!(error.message(), "VM Exception while processing transaction: revert");
    assert_eq!(serde_json::from_str::<Bytes>(error.data().unwrap().get()).unwrap().0, invalid_utf8);
}
