//! Values of one shape decoded into an Arrow column, passed over, their column finished and
//! encoded back, at one, a hundred and ten thousand values, beside parity-scale-codec decoding
//! and encoding the Rust type, arrow building the same column from the Rust values and
//! scale-decode skipping the same bytes by type; and the same, where it exists, for the records
//! of the committed Finney slice's first `System.Events` value and its first signed extrinsic,
//! typed by Finney's metadata, which have no Rust type here.

use core::ops::ControlFlow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, Decimal256Array, FixedSizeBinaryArray, Int8Array, ListArray,
    StructArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Fields, i256};
use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode, DecodeAll as _, Encode};
use scale_info::{Registry, TypeInfo};
use shukuzo_core::block::Header;
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;
use shukuzo_test_utils::vectors;
use sp_core::crypto::AccountId32;
use sp_runtime::OpaqueExtrinsic;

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
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    let metadata = crate::columns::metadata(registry.into());
    let schema = Schema::try_new(Arc::new(metadata), &[0; 32], &[("value", id)]).unwrap();
    let field = Arc::clone(&schema.columns()[0].1);
    let values: Vec<T> = (0..VALUES).map(value).collect();
    let encoded: Vec<Vec<u8>> = values.iter().map(Encode::encode).collect();
    for count in SIZES {
        let (values, iterations) = (&values[..count], iterations(count));
        let inputs: Vec<&[u8]> = encoded[..count].iter().map(Vec::as_slice).collect();
        let items = items(count, &format!("{shape} value"));
        let column = ours(&schema, &items, &inputs);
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

/// The lines of the product's own operations over `inputs`, values of `schema`'s first column,
/// and of scale-decode skipping them; the column they decode to.
fn ours(schema: &Schema, items: &str, inputs: &[&[u8]]) -> ArrayRef {
    let program = Program::try_new(schema, 0).unwrap();
    let iterations = iterations(inputs.len());
    let bytes = inputs.iter().map(|input| input.len()).sum();
    let mut rest = inputs.to_vec();
    let mut filled = || crate::columns::fill(&program, inputs, &mut rest, bytes);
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
        let bound = encode::rows(schema, 0, column.as_ref()).unwrap();
        (0..inputs.len()).map(|index| bound.row(index).unwrap()).collect::<Vec<_>>()
    };
    assert!(rows().iter().zip(inputs).all(|(row, input)| row == input));
    shukuzo_test_utils::bench::bench(&format!("encode {items}"), iterations, rows);
    crate::columns::measure_pass(schema, &program, inputs, items, iterations);
    column
}

/// The records of the slice's first `System.Events` value at one, a hundred and the block's
/// count, and its first signed extrinsic at one, a hundred and the block's extrinsic count.
fn finney() {
    let encoded = vectors::protected("shapes/finney/metadata.scale");
    let identity = sp_crypto_hashing::blake2_256(&encoded);
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut encoded.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney's metadata is V16") };
    let info = native.storage_info("System", "Events").unwrap();
    let records = Schema::try_new(Arc::clone(&metadata), &identity, &[])
        .unwrap()
        .storage(&info)
        .unwrap()
        .schema;
    let changes =
        zstd::decode_all(vectors::protected("slice/changes.scale.zst").as_slice()).unwrap();
    let changes = Vec::<Changes>::decode_all(&mut changes.as_slice()).unwrap();
    let key = frame_decode::storage::encode_storage_key_prefix("System", "Events");
    let (_, events) = changes[0][&None].iter().find(|(changed, _)| *changed == key).unwrap();
    let mut input = events.as_deref().unwrap();
    let count = Compact::<u32>::decode(&mut input).unwrap().0;
    let mut split = Vec::new();
    let _ = Program::scanner(&records, 0, &BTreeSet::new(), &mut Charge::default())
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

    let table = Table::try_new(Arc::clone(&metadata), &identity).unwrap().unwrap();
    let blocks = zstd::decode_all(vectors::protected("slice/blocks.scale.zst").as_slice()).unwrap();
    let blocks = Vec::<Block>::decode_all(&mut blocks.as_slice()).unwrap();
    let extrinsics: Vec<Vec<u8>> = blocks[0].1.iter().map(Encode::encode).collect();
    let signed = extrinsics
        .iter()
        .find(|encoded| {
            // After the compact length, the version byte's top bit marks a signed extrinsic.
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
            || table.rows(&inputs, &mut Charge::default()).unwrap(),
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
        accounts(values.iter().map(AsRef::as_ref))
    }
}

impl Arrow for Vec<u8> {
    fn array(values: &[Self], _: &Field) -> ArrayRef {
        Arc::new(BinaryArray::from_iter_values(values))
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
                accounts(values.iter().map(|record| &record.account[..])),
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
        let tags = values.iter().map(|call| match call {
            Self::System(_) => 0,
            Self::Balances(_) => 1,
        });
        variants(field, tags.collect(), |arm, payload| {
            let inner = &members(payload)[0];
            match arm {
                0 => {
                    let calls: Vec<(u8, &[u8])> = values
                        .iter()
                        .map(|call| match call {
                            Self::System(SystemCall::Remark { remark }) => (0, &remark[..]),
                            Self::System(SystemCall::RemarkWithEvent { remark }) => {
                                (1, &remark[..])
                            }
                            Self::Balances(_) => (0, &[][..]),
                        })
                        .collect();
                    let remarks: ArrayRef =
                        Arc::new(BinaryArray::from_iter_values(calls.iter().map(|call| call.1)));
                    let tags = calls.iter().map(|call| call.0).collect();
                    vec![variants(inner, tags, |_, _| vec![Arc::clone(&remarks)])]
                }
                _ => {
                    let none = (0, &[0; 32][..], 0);
                    let calls: Vec<(u8, &[u8], u128)> = values
                        .iter()
                        .map(|call| match call {
                            Self::Balances(BalancesCall::TransferAllowDeath {
                                dest: destination,
                                value,
                            }) => (0, destination.as_ref(), *value),
                            Self::Balances(BalancesCall::TransferKeepAlive {
                                dest: destination,
                                value,
                            }) => (1, destination.as_ref(), *value),
                            Self::System(_) => none,
                        })
                        .collect();
                    let destinations = accounts(calls.iter().map(|call| call.1));
                    let amounts = decimals(calls.iter().map(|call| call.2));
                    let tags = calls.iter().map(|call| call.0).collect();
                    vec![variants(inner, tags, |_, _| {
                        vec![Arc::clone(&destinations), Arc::clone(&amounts)]
                    })]
                }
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

/// An enum's column as the decoder lays it out: each row's variant index, and each variant's
/// payload, `payload(arm, its field)`, null in the rows that chose another.
fn variants<F: Fn(usize, &Field) -> Vec<ArrayRef>>(
    field: &Field,
    tags: Vec<u8>,
    payload: F,
) -> ArrayRef {
    let arms = &members(field)[1];
    let payloads = members(arms)
        .iter()
        .enumerate()
        .map(|(arm, field)| {
            let chosen = NullBuffer::from_iter(tags.iter().map(|tag| usize::from(*tag) == arm));
            structure(field, payload(arm, field), Some(chosen))
        })
        .collect();
    let tags: ArrayRef = Arc::new(UInt8Array::from(tags));
    structure(field, vec![tags, structure(arms, payloads, None)], None)
}

fn accounts<'a>(accounts: impl Iterator<Item = &'a [u8]>) -> ArrayRef {
    Arc::new(FixedSizeBinaryArray::try_from_iter(accounts).unwrap())
}

fn decimals(values: impl Iterator<Item = u128>) -> ArrayRef {
    let values = values.map(|value| i256::from_parts(value, 0));
    Arc::new(Decimal256Array::from_iter_values(values).with_precision_and_scale(39, 0).unwrap())
}
