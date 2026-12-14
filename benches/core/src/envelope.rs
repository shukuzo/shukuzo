//! Borrowed signers and preamble/account projections across signed, bare, general and mixed
//! body rows, beside the codec, frame-decode and direct Arrow construction.

use core::hint;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, FixedSizeBinaryBuilder, StructArray, UInt8Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Fields};
use frame_decode::extrinsics::ExtrinsicType;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v16};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use sp_core::crypto::AccountId32;
use sp_runtime::MultiAddress;
use sp_runtime::generic::Preamble;

type Address = MultiAddress<AccountId32, u32>;
type Envelope = Preamble<Address, [u8; 64], u16>;

const ROWS: usize = 1024;

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod calls;

use calls::{Call, SystemCall};

pub(crate) fn run() {
    let metadata = metadata();
    let identity = sp_crypto_hashing::blake2_256(&metadata.encode());
    let table = Table::try_new(Arc::clone(&metadata), &identity).unwrap().unwrap();
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("portable V16 metadata") };
    let DataType::Struct(fields) = table.field().data_type() else {
        panic!("extrinsics form a struct")
    };
    let selections: Vec<_> = [(0, "preamble"), (5, "signed account")]
        .into_iter()
        .map(|(index, member)| {
            let paths = [vec![index]];
            let selection = table.selection(&paths).unwrap();
            let fields: Fields = vec![Arc::clone(&fields[index])].into();
            (index, member, paths, selection, fields)
        })
        .collect();
    for bytes in [0, 32, 4096] {
        let call = call(bytes);
        let encode = |envelope: Envelope| {
            let mut payload = envelope.encode();
            payload.extend_from_slice(&call);
            payload.encode()
        };
        let signed = |address| encode(Envelope::Signed(address, [17; 64], 19));
        let samples = [
            ("Id", signed(Address::Id(AccountId32::new([13; 32])))),
            ("Raw", signed(Address::Raw(vec![13; 40]))),
            ("short Raw", signed(Address::Raw(vec![13; 31]))),
            ("Address32", signed(Address::Address32([13; 32]))),
            ("Address20", signed(Address::Address20([13; 20]))),
            ("Index", signed(Address::Index(7))),
            ("bare", encode(Envelope::Bare(4))),
            ("general", encode(Envelope::General(0, 19))),
        ];
        let mut cases = Vec::new();
        if bytes == 32 {
            cases.extend(
                samples.iter().map(|(name, encoded)| (*name, vec![Some(encoded.as_slice())])),
            );
        }
        let mixed: Vec<_> =
            samples.iter().map(|(_, encoded)| Some(encoded.as_slice())).chain([None]).collect();
        cases.push(("mixed", mixed));
        for (kind, samples) in cases {
            for count in [1, 16, 256] {
                let inputs: Vec<_> = samples.iter().copied().cycle().take(count).collect();
                for &input in inputs.iter().flatten() {
                    assert_eq!(
                        table.signed_account(input, &mut Charge::default()).unwrap(),
                        codec_account(input)
                    );
                    assert_eq!(
                        table.signed_account(input, &mut Charge::default()).unwrap(),
                        frame_account(input, native)
                    );
                }
                let iterations = (ROWS / count) as u32;
                let name = format!("{count} {kind} body rows with {bytes} call bytes");
                shukuzo_test_utils::bench::bench(
                    &format!("read signed accounts from {name}"),
                    iterations,
                    || {
                        let mut found = 0;
                        for &input in inputs.iter().flatten() {
                            if let Some(account) = hint::black_box(
                                table.signed_account(input, &mut Charge::default()).unwrap(),
                            ) {
                                found += account.len();
                            }
                        }
                        found
                    },
                );
                shukuzo_test_utils::bench::bench(
                    &format!("read signed accounts from {name} with the codec"),
                    iterations,
                    || {
                        let mut found = 0;
                        for &input in inputs.iter().flatten() {
                            if let Some(account) = hint::black_box(codec_account(input)) {
                                found += account.len();
                            }
                        }
                        found
                    },
                );
                shukuzo_test_utils::bench::bench(
                    &format!("read signed accounts from {name} with frame-decode"),
                    iterations,
                    || {
                        let mut found = 0;
                        for &input in inputs.iter().flatten() {
                            if let Some(account) = hint::black_box(frame_account(input, native)) {
                                found += account.len();
                            }
                        }
                        found
                    },
                );
                for (index, member, paths, selection, fields) in &selections {
                    let library = || library(&inputs, native, fields, *index == 5);
                    let expected = library();
                    let prepared = || {
                        table.rows_selection(&inputs, selection, &mut Charge::default()).unwrap()
                    };
                    let selected = || {
                        table
                            .selection(paths)
                            .and_then(|selection| {
                                table.rows_selection(&inputs, &selection, &mut Charge::default())
                            })
                            .unwrap()
                    };
                    assert_eq!(prepared().as_ref(), expected.as_ref());
                    assert_eq!(selected().as_ref(), expected.as_ref());
                    shukuzo_test_utils::bench::bench(
                        &format!("decode {name} selecting {member}"),
                        iterations,
                        prepared,
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("select and decode {member} from {name}"),
                        iterations,
                        selected,
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("parse {name} selecting {member} with frame-decode and Arrow"),
                        iterations,
                        library,
                    );
                }
            }
        }
    }
}

fn codec_account(mut bytes: &[u8]) -> Option<&[u8]> {
    let Compact(length) = Compact::<u32>::decode(&mut bytes).unwrap();
    assert_eq!(length as usize, bytes.len());
    match Preamble::<(), (), ()>::decode(&mut bytes).unwrap() {
        Preamble::Signed(..) => account(bytes),
        Preamble::Bare(_) | Preamble::General(..) => None,
    }
}

fn account(mut address: &[u8]) -> Option<&[u8]> {
    match u8::decode(&mut address).unwrap() {
        0 | 3 => Some(&address[..32]),
        2 => {
            let Compact(length) = Compact::<u32>::decode(&mut address).unwrap();
            address[..length as usize].get(..32)
        }
        1 | 4 => None,
        5..=u8::MAX => unreachable!("the SDK address has five variants"),
    }
}

fn frame_account<'a>(bytes: &'a [u8], metadata: &v16::RuntimeMetadataV16) -> Option<&'a [u8]> {
    let parsed =
        frame_decode::extrinsics::decode_extrinsic(&mut &bytes[..], metadata, &metadata.types)
            .unwrap();
    parsed.signature_payload().and_then(|signature| account(&bytes[signature.address_range()]))
}

fn library(
    inputs: &[Option<&[u8]>],
    metadata: &v16::RuntimeMetadataV16,
    fields: &Fields,
    signer: bool,
) -> ArrayRef {
    let mut values = if signer {
        Values::Accounts(Box::new(FixedSizeBinaryBuilder::with_capacity(inputs.len(), 32)))
    } else {
        Values::Preamble(Vec::with_capacity(inputs.len()))
    };
    for &input in inputs {
        let parsed = input.map(|bytes| {
            (
                bytes,
                frame_decode::extrinsics::decode_extrinsic(
                    &mut &bytes[..],
                    metadata,
                    &metadata.types,
                )
                .unwrap(),
            )
        });
        match &mut values {
            Values::Preamble(headers) => {
                headers.push(parsed.map(|(_, parsed)| {
                    let tag = match parsed.ty() {
                        ExtrinsicType::Bare => 0,
                        ExtrinsicType::Signed => 0x80,
                        ExtrinsicType::General => 0x40,
                    };
                    parsed.version() | tag
                }));
            }
            Values::Accounts(accounts) => {
                let account = parsed.as_ref().and_then(|(bytes, parsed)| {
                    parsed
                        .signature_payload()
                        .and_then(|signature| account(&bytes[signature.address_range()]))
                });
                match account {
                    Some(account) => accounts.append_value(account).unwrap(),
                    None => accounts.append_null(),
                }
            }
        }
    }
    let present = NullBuffer::from(inputs.iter().map(Option::is_some).collect::<Vec<_>>());
    let column: ArrayRef = match values {
        Values::Accounts(mut accounts) => Arc::new(accounts.finish()),
        Values::Preamble(headers) => Arc::new(UInt8Array::from(headers)),
    };
    Arc::new(StructArray::new(fields.clone(), vec![column], Some(present)))
}

enum Values {
    Preamble(Vec<Option<u8>>),
    Accounts(Box<FixedSizeBinaryBuilder>),
}

pub(crate) fn call(bytes: usize) -> Vec<u8> {
    Call::System(SystemCall::Remark { remark: vec![0xAB; bytes] }).encode()
}

pub(crate) fn metadata() -> Arc<RuntimeMetadataPrefixed> {
    let unit = scale_info::meta_type::<()>();
    let metadata = v16::RuntimeMetadataV16::new(
        vec![v16::PalletMetadata {
            name: "System",
            storage: None,
            calls: Some(v16::PalletCallMetadata {
                ty: scale_info::meta_type::<SystemCall>(),
                deprecation_info: v16::EnumDeprecationInfo::nothing_deprecated(),
            }),
            event: None,
            constants: Vec::new(),
            error: None,
            associated_types: Vec::new(),
            view_functions: Vec::new(),
            index: 7,
            docs: Vec::new(),
            deprecation_info: v16::ItemDeprecationInfo::NotDeprecated,
        }],
        v16::ExtrinsicMetadata {
            versions: vec![4, 5],
            address_ty: scale_info::meta_type::<Address>(),
            signature_ty: scale_info::meta_type::<[u8; 64]>(),
            call_ty: scale_info::meta_type::<Call>(),
            transaction_extensions_by_version: BTreeMap::from([(0, vec![Compact(0)])]),
            transaction_extensions: vec![v16::TransactionExtensionMetadata {
                identifier: "Nonce",
                ty: scale_info::meta_type::<u16>(),
                implicit: unit,
            }],
        },
        Vec::new(),
        v16::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: unit,
            error_enum_ty: unit,
        },
        v16::CustomMetadata { map: BTreeMap::new() },
    );
    Arc::new(metadata.into())
}
