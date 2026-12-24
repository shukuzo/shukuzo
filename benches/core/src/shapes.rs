//! Values of one shape each: integers, accounts, options, structs and nested enums.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, Decimal256Array, FixedSizeBinaryArray, Int8Array, StringArray,
    StructArray, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{Field, i256};
use parity_scale_codec::{Compact, Decode, Encode};
use scale_info::TypeInfo;
use shukuzo_core::ss58::Format;
use sp_core::crypto::AccountId32;

use crate::support::schema;
use crate::{columns, payload_cases};

#[derive(Decode, Encode, TypeInfo)]
struct Record {
    block: u32,
    balance: u64,
    account: [u8; 32],
    pair: (u16, i8),
}

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod call;

use call::{BalancesCall, Call, SystemCall};

pub(crate) fn run() {
    measure(
        "u64 values",
        |index| (index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
        |values, _| Arc::new(UInt64Array::from_iter_values(values.iter().copied())),
    );
    measure(
        "compact u128 values",
        |index| Compact((index as u128 + 1) << (index % 4 * 31)),
        |values, _| decimals(values.iter().map(|value| value.0)),
    );
    measure(
        "accounts",
        |index| AccountId32::new(sp_crypto_hashing::blake2_256(&index.to_le_bytes())),
        |values, _| accounts(values.iter().map(AsRef::as_ref)),
    );
    measure(
        "optional u32 values",
        |index| (index % 2 == 0).then_some(index as u32),
        |values, _| Arc::new(UInt32Array::from_iter(values.iter().copied())),
    );
    measure(
        "structs",
        |index| Record {
            block: index as u32,
            balance: (index as u64) << 20,
            account: [index as u8; 32],
            pair: (index as u16, (index as i8).wrapping_neg()),
        },
        records,
    );
    measure(
        "nested calls",
        |index| {
            let destination = AccountId32::new([index as u8; 32]);
            let value = (index as u128) * 1_000_000_007;
            match index % 4 {
                0 => Call::System(SystemCall::Remark { remark: vec![index as u8; index % 33] }),
                1 => Call::System(SystemCall::RemarkWithEvent {
                    remark: vec![index as u8; index % 7],
                }),
                2 => Call::Balances(BalancesCall::TransferAllowDeath { dest: destination, value }),
                _ => Call::Balances(BalancesCall::TransferKeepAlive { dest: destination, value }),
            }
        },
        calls,
    );
}

fn measure<T: Encode + Decode + TypeInfo + 'static>(
    shape: &str,
    value: fn(usize) -> T,
    array: fn(&[T], &Field) -> ArrayRef,
) {
    let values: Vec<_> = (0..payload_cases::MAX_ROWS).map(value).collect();
    columns::measure(&schema::schema::<T>(), shape, &values, array);
}

fn records(values: &[Record], field: &Field) -> ArrayRef {
    let pair = structure(
        &columns::fields(field)[3],
        vec![
            Arc::new(UInt16Array::from_iter_values(values.iter().map(|record| record.pair.0))),
            Arc::new(Int8Array::from_iter_values(values.iter().map(|record| record.pair.1))),
        ],
    );
    let accounts =
        FixedSizeBinaryArray::try_from_iter(values.iter().map(|record| &record.account)).unwrap();
    structure(
        field,
        vec![
            Arc::new(UInt32Array::from_iter_values(values.iter().map(|record| record.block))),
            Arc::new(UInt64Array::from_iter_values(values.iter().map(|record| record.balance))),
            Arc::new(accounts),
            pair,
        ],
    )
}

fn calls(values: &[Call], field: &Field) -> ArrayRef {
    let tags: Vec<&str> = values
        .iter()
        .map(|call| match call {
            Call::System(_) => "System",
            Call::Balances(_) => "Balances",
        })
        .collect();
    flat_variants(field, &tags, |arm, arm_field| match arm {
        "System" => {
            let calls: Vec<(&str, &[u8])> = values
                .iter()
                .map(|call| match call {
                    Call::System(SystemCall::Remark { remark }) => ("Remark", &remark[..]),
                    Call::System(SystemCall::RemarkWithEvent { remark }) => {
                        ("RemarkWithEvent", &remark[..])
                    }
                    Call::Balances(_) => ("Remark", &[][..]),
                })
                .collect();
            let remarks: ArrayRef =
                Arc::new(BinaryArray::from_iter_values(calls.iter().map(|call| call.1)));
            let inner_tags: Vec<&str> = calls.iter().map(|call| call.0).collect();
            flat_variants(arm_field, &inner_tags, |_, inner| {
                structure(inner, vec![Arc::clone(&remarks)])
            })
        }
        _ => {
            let none = ("TransferAllowDeath", &[0; 32][..], 0);
            let calls: Vec<(&str, &[u8], u128)> = values
                .iter()
                .map(|call| match call {
                    Call::Balances(BalancesCall::TransferAllowDeath {
                        dest: destination,
                        value,
                    }) => ("TransferAllowDeath", destination.as_ref(), *value),
                    Call::Balances(BalancesCall::TransferKeepAlive {
                        dest: destination,
                        value,
                    }) => ("TransferKeepAlive", destination.as_ref(), *value),
                    Call::System(_) => none,
                })
                .collect();
            let destinations = accounts(calls.iter().map(|call| call.1));
            let amounts = decimals(calls.iter().map(|call| call.2));
            let inner_tags: Vec<&str> = calls.iter().map(|call| call.0).collect();
            flat_variants(arm_field, &inner_tags, |_, inner| {
                structure(inner, vec![Arc::clone(&destinations), Arc::clone(&amounts)])
            })
        }
    })
}

fn structure(field: &Field, columns: Vec<ArrayRef>) -> ArrayRef {
    Arc::new(StructArray::new(columns::fields(field).clone(), columns, None))
}

fn flat_variants<F: Fn(&str, &Field) -> ArrayRef>(
    field: &Field,
    tags: &[&str],
    payload: F,
) -> ArrayRef {
    let cols = columns::fields(field);
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(cols.len());
    arrays.push(Arc::new(StringArray::from_iter_values(tags.iter().copied())));
    for arm_field in cols.iter().skip(1) {
        let name = arm_field.name().as_str();
        let built = payload(name, arm_field);
        let chosen = NullBuffer::from_iter(tags.iter().map(|&tag| tag == name));
        let data = built.to_data().into_builder().nulls(Some(chosen)).build().unwrap();
        arrays.push(arrow::array::make_array(data));
    }
    structure(field, arrays)
}

fn accounts<'a>(accounts: impl Iterator<Item = &'a [u8]>) -> ArrayRef {
    let format = Format::bind(42).unwrap();
    Arc::new(StringArray::from_iter_values(accounts.map(|raw| {
        let bytes: [u8; 32] = raw.try_into().unwrap();
        let mut buffer = [0; shukuzo_core::ss58::MAX_TEXT];
        format.encode(&bytes, &mut buffer).to_owned()
    })))
}

fn decimals(values: impl Iterator<Item = u128>) -> ArrayRef {
    let values = values.map(|value| i256::from_parts(value, 0));
    Arc::new(Decimal256Array::from_iter_values(values).with_precision_and_scale(39, 0).unwrap())
}
