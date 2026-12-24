//! Signers and the preamble read from signed, bare, general and mixed body rows, beside the
//! codec, and frame-decode with arrow.

use core::iter;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, StructArray, UInt8Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::Fields;
use frame_decode::extrinsics::ExtrinsicType;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v16};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use shukuzo_core::memory::Charge;
use sp_core::crypto::AccountId32;
use sp_runtime::MultiAddress;
use sp_runtime::generic::Preamble;

use crate::support::extrinsic::Body;
use crate::{columns, finney, payload_cases};

type Address = MultiAddress<AccountId32, u32>;
type Envelope = Preamble<Address, [u8; 64], u16>;

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod calls;

use calls::{Call, SystemCall};

pub(crate) fn run() {
    let metadata = metadata(1, 1);
    let native = finney::v16(&metadata);
    let body = Body::try_new(&metadata.1).unwrap();
    let preamble = Fields::from(vec![Arc::clone(&body.selected[0])]);
    let selected = body.compile_selected(preamble.clone());
    for bytes in payload_cases::BYTE_WIDTHS {
        let call = Call::System(SystemCall::Remark { remark: vec![0xAB; bytes] });
        let encode = |envelope: Envelope| [envelope.encode(), call.encode()].concat().encode();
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
        let mixed = samples.iter().map(|(_, encoded)| Some(encoded.as_slice())).chain([None]);
        let mut cases = vec![("mixed", mixed.collect())];
        if bytes == 32 {
            cases.extend(
                samples.iter().map(|(kind, encoded)| (*kind, vec![Some(encoded.as_slice())])),
            );
        }
        for (kind, samples) in cases {
            for count in payload_cases::BATCHES {
                let inputs: Vec<_> = samples.iter().copied().cycle().take(count).collect();
                let iterations = columns::iterations(count);
                let name = format!("{count} {kind} body rows with {bytes} call bytes");

                let encoded = || inputs.iter().copied().flatten();
                let signers = || {
                    encoded()
                        .map(|input| body.signed_account(input, &mut Charge::default()).unwrap())
                        .collect::<Vec<_>>()
                };
                let codec = || encoded().map(account).collect::<Vec<_>>();
                assert_eq!(signers(), codec(), "{name}");
                let signed = format!("read signed accounts from {name}");
                shukuzo_test_utils::bench::bench(&signed, iterations, signers);
                shukuzo_test_utils::bench::bench(
                    &format!("{signed} with the codec"),
                    iterations,
                    codec,
                );

                let preambles = || selected.decode(&inputs, &mut Charge::default()).unwrap();
                let library = || library(&inputs, native, &preamble);
                assert_eq!(preambles().as_ref(), library().as_ref(), "{name}");
                let decoded = format!("decode the preambles of {name}");
                shukuzo_test_utils::bench::bench(&decoded, iterations, preambles);
                shukuzo_test_utils::bench::bench(
                    &format!("{decoded} with frame-decode and Arrow"),
                    iterations,
                    library,
                );
            }
        }
    }
}

fn account(mut bytes: &[u8]) -> Option<&[u8]> {
    let Compact(length) = Compact::<u32>::decode(&mut bytes).unwrap();
    assert_eq!(length as usize, bytes.len());
    match Preamble::<(), (), ()>::decode(&mut bytes).unwrap() {
        // The address's first variant is the only one that names an account.
        Preamble::Signed(..) => (bytes[0] == 0).then(|| &bytes[1..33]),
        Preamble::Bare(_) | Preamble::General(..) => None,
    }
}

fn library(
    inputs: &[Option<&[u8]>],
    metadata: &v16::RuntimeMetadataV16,
    fields: &Fields,
) -> ArrayRef {
    let mut headers = Vec::with_capacity(inputs.len());
    for &input in inputs {
        let parsed = input.map(|bytes| {
            frame_decode::extrinsics::decode_extrinsic(&mut &bytes[..], metadata, &metadata.types)
                .unwrap()
        });
        headers.push(parsed.map(|parsed| {
            let tag = match parsed.ty() {
                ExtrinsicType::Bare => 0,
                ExtrinsicType::Signed => 0x80,
                ExtrinsicType::General => 0x40,
            };
            parsed.version() | tag
        }));
    }
    let present = NullBuffer::from(inputs.iter().map(Option::is_some).collect::<Vec<_>>());
    let column: ArrayRef = Arc::new(UInt8Array::from(headers));
    Arc::new(StructArray::new(fields.clone(), vec![column], Some(present)))
}

/// A runtime whose extrinsic declares `versions` extension versions, each of the same `count`
/// extensions.
pub(crate) fn metadata(count: usize, versions: u8) -> RuntimeMetadataPrefixed {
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
            transaction_extensions_by_version: (0..versions)
                .map(|version| (version, (0..count as u32).map(Compact).collect()))
                .collect(),
            transaction_extensions: iter::repeat_n(
                v16::TransactionExtensionMetadata {
                    identifier: "Extension",
                    ty: scale_info::meta_type::<u16>(),
                    implicit: unit,
                },
                count,
            )
            .collect(),
        },
        Vec::new(),
        v16::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: unit,
            error_enum_ty: unit,
        },
        v16::CustomMetadata { map: BTreeMap::new() },
    );
    let mut metadata = RuntimeMetadataPrefixed::from(metadata);
    let RuntimeMetadata::V16(native) = &mut metadata.1 else { panic!("the metadata is V16") };
    for (index, extension) in native.extrinsic.transaction_extensions.iter_mut().enumerate() {
        extension.identifier = format!("Extension{index}");
    }
    metadata
}
