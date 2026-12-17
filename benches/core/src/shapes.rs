//! Values of one shape decoded into an Arrow column, passed over, their column finished and
//! encoded back, at one, a hundred and ten thousand values, beside parity-scale-codec decoding
//! and encoding the Rust type, arrow building the same column from the Rust values and
//! scale-decode skipping the same bytes by type; and the same, where it exists, for the records
//! of the committed Finney slice's first `System.Events` value and its first signed extrinsic,
//! typed by Finney's metadata, which have no Rust type here.

use core::ops::ControlFlow;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryViewArray, Decimal256Array, FixedSizeBinaryArray, Int8Array, ListArray,
    StringViewArray, StructArray, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Fields, i256};
use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode, DecodeAll as _, Encode};
use scale_info::{TypeDef, TypeInfo};
use shukuzo_core::block::Header;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::ss58::Format;
use shukuzo_test_utils::vectors;
use sp_core::crypto::AccountId32;
use sp_runtime::OpaqueExtrinsic;

use crate::columns::Declared;
use crate::envelope::Extrinsics;

/// The values each line decodes over all its calls, so that every line takes about as long.
const VALUES: usize = 10_000;
const SIZES: [usize; 3] = [1, 100, VALUES];

/// One slice block's changes by trie, and the block itself.
type Changes = BTreeMap<Option<Vec<u8>>, Vec<(Vec<u8>, Option<Vec<u8>>)>>;
type Block = (Header, Vec<OpaqueExtrinsic>, Option<Vec<u8>>);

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
    synthetic("u64", |index| (index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    synthetic("compact u128", |index| Compact((index as u128 + 1) << (index % 4 * 31)));
    synthetic("AccountId32", |index| {
        AccountId32::new(sp_crypto_hashing::blake2_256(&index.to_le_bytes()))
    });
    synthetic("byte string", |index| vec![index as u8; index % 65]);
    synthetic("Option<u32>", |index| if index % 2 == 0 { Some(index as u32) } else { None });
    synthetic("struct", |index| Record {
        block: index as u32,
        balance: (index as u64) << 20,
        account: [index as u8; 32],
        pair: (index as u16, (index as i8).wrapping_neg()),
    });
    synthetic("nested call", |index| {
        let destination = AccountId32::new([index as u8; 32]);
        let value = (index as u128) * 1_000_000_007;
        match index % 4 {
            0 => Call::System(SystemCall::Remark { remark: vec![index as u8; index % 33] }),
            1 => Call::System(SystemCall::RemarkWithEvent { remark: vec![index as u8; index % 7] }),
            2 => Call::Balances(BalancesCall::TransferAllowDeath { dest: destination, value }),
            _ => Call::Balances(BalancesCall::TransferKeepAlive { dest: destination, value }),
        }
    });
    synthetic("map", |index| {
        (0..4)
            .map(|step| ((index * 4 + step) as u32, (index * step) as u64))
            .collect::<BTreeMap<_, _>>()
    });
    finney();
}

fn iterations(count: usize) -> u32 {
    (VALUES / count) as u32
}

/// `count` items named `item`, as a line names them.
fn items(count: usize, item: &str) -> String {
    match count {
        1 => format!("1 {item}"),
        count => format!("{count} {item}s"),
    }
}

/// The lines of values of type `T`, the `i`th `value(i)`.
fn synthetic<T: Encode + Decode + TypeInfo + Arrow + 'static>(shape: &str, value: fn(usize) -> T) {
    let declared = crate::columns::schema::<T>();
    let field = Arc::clone(&declared.field);
    let values: Vec<T> = (0..VALUES).map(value).collect();
    let encoded: Vec<Vec<u8>> = values.iter().map(Encode::encode).collect();
    for count in SIZES {
        let (values, iterations) = (&values[..count], iterations(count));
        let inputs: Vec<&[u8]> = encoded[..count].iter().map(Vec::as_slice).collect();
        let items = items(count, &format!("{shape} value"));
        let column = ours(&declared, &items, &inputs);
        shukuzo_test_utils::bench::bench(
            &format!("decode {items} with parity-scale-codec"),
            iterations,
            || {
                inputs
                    .iter()
                    .map(|input| T::decode_all(&mut &input[..]).unwrap())
                    .collect::<Vec<_>>()
            },
        );
        assert_eq!(&*T::array(values, &field), &*column, "{items}");
        shukuzo_test_utils::bench::bench(
            &format!("build the Arrow column of {items} with arrow"),
            iterations,
            || T::array(values, &field),
        );
        shukuzo_test_utils::bench::bench(
            &format!("encode {items} with parity-scale-codec"),
            iterations,
            || values.iter().map(Encode::encode).collect::<Vec<_>>(),
        );
    }
}

/// The lines of the product's own operations over `inputs`, values of `declared`,
/// and of scale-decode skipping them; the column they decode to.
fn ours(declared: &Declared, items: &str, inputs: &[&[u8]]) -> ArrayRef {
    let program = declared.program();
    let iterations = iterations(inputs.len());
    let mut rest = inputs.to_vec();
    let mut filled = || crate::columns::fill(&program, inputs, &mut rest);
    shukuzo_test_utils::bench::bench(&format!("decode {items}"), iterations, || {
        crate::columns::finish(filled())
    });

    // One filled decoder per call: the warming call's and each iteration's.
    let mut decoders: Vec<_> = (0..=iterations).map(|_| filled()).collect();
    shukuzo_test_utils::bench::bench(
        &format!("finish the Arrow column of {items}"),
        iterations,
        || crate::columns::finish(decoders.pop().unwrap()),
    );
    let column = Arc::clone(crate::columns::finish(filled()).value());
    let rows = || {
        (0..inputs.len()).map(|index| declared.encode(column.as_ref(), index)).collect::<Vec<_>>()
    };
    assert!(rows().iter().zip(inputs).all(|(row, input)| row == input));
    shukuzo_test_utils::bench::bench(&format!("encode {items}"), iterations, rows);
    crate::columns::measure_pass(declared, &program, inputs, items, iterations);
    column
}

/// The records of the slice's first `System.Events` value at one, a hundred and the block's
/// count, and its first signed extrinsic at one, a hundred and the block's extrinsic count.
fn finney() {
    let encoded = vectors::protected("shapes/finney/metadata.scale");
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut encoded.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney's metadata is V16") };
    let info = native.storage_info("System", "Events").unwrap();
    let TypeDef::Sequence(sequence) = &native.types.resolve(info.value_id).unwrap().type_def else {
        panic!("System.Events is a sequence")
    };
    let records = Declared::from_metadata(Arc::clone(&metadata), sequence.type_param.id);
    let changes =
        zstd::decode_all(vectors::protected("slice/changes.scale.zst").as_slice()).unwrap();
    let changes = Vec::<Changes>::decode_all(&mut changes.as_slice()).unwrap();
    let key = frame_decode::storage::encode_storage_key_prefix("System", "Events");
    let (_, events) = changes[0][&None].iter().find(|(changed, _)| *changed == key).unwrap();
    let mut input = events.as_deref().unwrap();
    let count = Compact::<u32>::decode(&mut input).unwrap().0;
    let mut split = Vec::new();
    let _ = Program::reporting(
        &records.binding(),
        &crate::columns::scan_selection(),
        shukuzo_core::decode::program::declared::Report::Members(&mut |_| Ok(None)),
        &mut Charge::default(),
    )
    .unwrap()
    .scan::<(), _>(&mut input, count, &mut Charge::default(), |_, record, _| {
        split.push(record);
        ControlFlow::Continue(())
    })
    .unwrap();
    for size in [1, 100, split.len()] {
        let inputs: Vec<&[u8]> = split.iter().copied().cycle().take(size).collect();
        let _ = ours(&records, &items(size, "System.Events record"), &inputs);
    }

    let decoded_extrinsics = Extrinsics::from_metadata(&metadata.1);
    let blocks = zstd::decode_all(vectors::protected("slice/blocks.scale.zst").as_slice()).unwrap();
    let blocks = Vec::<Block>::decode_all(&mut blocks.as_slice()).unwrap();
    let extrinsics: Vec<Vec<u8>> = blocks[0].1.iter().map(Encode::encode).collect();
    let signed = extrinsics
        .iter()
        .find(|encoded| {
            let mut payload = encoded.as_slice();
            let _ = Compact::<u32>::decode(&mut payload).unwrap();
            payload[0] & 0b1000_0000 != 0
        })
        .unwrap();
    for size in [1, 100, extrinsics.len()] {
        let inputs = vec![Some(signed.as_slice()); size];
        shukuzo_test_utils::bench::bench(
            &format!("decode {}", items(size, "signed extrinsic")),
            iterations(size),
            || decoded_extrinsics.body.decode(&inputs, &mut Charge::default()).unwrap(),
        );
    }
}

/// `values` as arrow's own arrays build them, typed by `field`, the decoder's.
trait Arrow: Sized {
    fn array(values: &[Self], field: &Field) -> ArrayRef;
}

impl Arrow for u64 {
    fn array(values: &[Self], _: &Field) -> ArrayRef {
        Arc::new(UInt64Array::from_iter_values(values.iter().copied()))
    }
}

impl Arrow for Compact<u128> {
    fn array(values: &[Self], _: &Field) -> ArrayRef {
        decimals(values.iter().map(|value| value.0))
    }
}

impl Arrow for AccountId32 {
    fn array(values: &[Self], _: &Field) -> ArrayRef {
        ss58_accounts(values.iter().map(AsRef::as_ref))
    }
}

impl Arrow for Vec<u8> {
    fn array(values: &[Self], _: &Field) -> ArrayRef {
        Arc::new(BinaryViewArray::from_iter_values(values))
    }
}

impl Arrow for Option<u32> {
    fn array(values: &[Self], _: &Field) -> ArrayRef {
        Arc::new(UInt32Array::from_iter(values.iter().copied()))
    }
}

impl Arrow for Record {
    fn array(values: &[Self], field: &Field) -> ArrayRef {
        let pair = &members(field)[3];
        let pair = structure(
            pair,
            vec![
                Arc::new(UInt16Array::from_iter_values(values.iter().map(|record| record.pair.0))),
                Arc::new(Int8Array::from_iter_values(values.iter().map(|record| record.pair.1))),
            ],
            None,
        );
        structure(
            field,
            vec![
                Arc::new(UInt32Array::from_iter_values(values.iter().map(|record| record.block))),
                Arc::new(UInt64Array::from_iter_values(values.iter().map(|record| record.balance))),
                raw_accounts(values.iter().map(|record| &record.account[..])),
                pair,
            ],
            None,
        )
    }
}

impl Arrow for BTreeMap<u32, u64> {
    fn array(values: &[Self], field: &Field) -> ArrayRef {
        let DataType::List(entry) = field.data_type() else {
            panic!("a map is a list of its entries")
        };
        let keys = values.iter().flat_map(|map| map.keys().copied());
        let entries = structure(
            entry,
            vec![
                Arc::new(UInt32Array::from_iter_values(keys)),
                Arc::new(UInt64Array::from_iter_values(
                    values.iter().flat_map(|map| map.values().copied()),
                )),
            ],
            None,
        );
        let lengths = OffsetBuffer::from_lengths(values.iter().map(Self::len));
        Arc::new(ListArray::new(Arc::clone(entry), lengths, entries, None))
    }
}

impl Arrow for Call {
    fn array(values: &[Self], field: &Field) -> ArrayRef {
        let tags: Vec<&str> = values
            .iter()
            .map(|call| match call {
                Self::System(_) => "System",
                Self::Balances(_) => "Balances",
            })
            .collect();
        flat_variants(field, &tags, |arm, arm_field| match arm {
            "System" => {
                let calls: Vec<(&str, &[u8])> = values
                    .iter()
                    .map(|call| match call {
                        Self::System(SystemCall::Remark { remark }) => ("Remark", &remark[..]),
                        Self::System(SystemCall::RemarkWithEvent { remark }) => {
                            ("RemarkWithEvent", &remark[..])
                        }
                        Self::Balances(_) => ("Remark", &[][..]),
                    })
                    .collect();
                let remarks: ArrayRef =
                    Arc::new(BinaryViewArray::from_iter_values(calls.iter().map(|call| call.1)));
                let inner_tags: Vec<&str> = calls.iter().map(|call| call.0).collect();
                flat_variants(arm_field, &inner_tags, |_, inner| {
                    structure(inner, vec![Arc::clone(&remarks)], None)
                })
            }
            _ => {
                let none = ("TransferAllowDeath", &[0; 32][..], 0);
                let calls: Vec<(&str, &[u8], u128)> = values
                    .iter()
                    .map(|call| match call {
                        Self::Balances(BalancesCall::TransferAllowDeath {
                            dest: destination,
                            value,
                        }) => ("TransferAllowDeath", destination.as_ref(), *value),
                        Self::Balances(BalancesCall::TransferKeepAlive {
                            dest: destination,
                            value,
                        }) => ("TransferKeepAlive", destination.as_ref(), *value),
                        Self::System(_) => none,
                    })
                    .collect();
                let destinations = ss58_accounts(calls.iter().map(|call| call.1));
                let amounts = decimals(calls.iter().map(|call| call.2));
                let inner_tags: Vec<&str> = calls.iter().map(|call| call.0).collect();
                flat_variants(arm_field, &inner_tags, |_, inner| {
                    structure(inner, vec![Arc::clone(&destinations), Arc::clone(&amounts)], None)
                })
            }
        })
    }
}

fn members(field: &Field) -> &Fields {
    let DataType::Struct(fields) = field.data_type() else { panic!("{field} is a struct") };
    fields
}

fn structure(field: &Field, columns: Vec<ArrayRef>, nulls: Option<NullBuffer>) -> ArrayRef {
    Arc::new(StructArray::new(members(field).clone(), columns, nulls))
}

fn flat_variants<F: Fn(&str, &Field) -> ArrayRef>(
    field: &Field,
    tags: &[&str],
    payload: F,
) -> ArrayRef {
    let cols = members(field);
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(cols.len());
    arrays.push(Arc::new(StringViewArray::from_iter_values(tags.iter().copied())));
    for arm_field in cols.iter().skip(1) {
        let name = arm_field.name().as_str();
        let built = payload(name, arm_field);
        let chosen = NullBuffer::from_iter(tags.iter().map(|&tag| tag == name));
        let data = built.to_data().into_builder().nulls(Some(chosen)).build().unwrap();
        arrays.push(arrow::array::make_array(data));
    }
    structure(field, arrays, None)
}

fn raw_accounts<'a>(accounts: impl Iterator<Item = &'a [u8]>) -> ArrayRef {
    Arc::new(FixedSizeBinaryArray::try_from_iter(accounts).unwrap())
}

fn ss58_accounts<'a>(accounts: impl Iterator<Item = &'a [u8]>) -> ArrayRef {
    let format = Format::bind(42).unwrap();
    Arc::new(StringViewArray::from_iter_values(accounts.map(|raw| {
        let bytes: [u8; 32] = raw.try_into().unwrap();
        let mut buffer = [0; shukuzo_core::ss58::MAX_TEXT];
        format.encode(&bytes, &mut buffer).to_owned()
    })))
}

fn decimals(values: impl Iterator<Item = u128>) -> ArrayRef {
    let values = values.map(|value| i256::from_parts(value, 0));
    Arc::new(Decimal256Array::from_iter_values(values).with_precision_and_scale(39, 0).unwrap())
}
