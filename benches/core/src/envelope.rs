//! Borrowed signers and preamble/account projections across signed, bare, general and mixed
//! body rows, beside the codec, frame-decode and direct Arrow construction.

use core::hint;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, StructArray, UInt8Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, Fields};
use frame_decode::extrinsics::ExtrinsicType;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v16};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::extrinsic;
use shukuzo_core::extrinsic::table::{self, DeclaredBody, Signer};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::{Compiler, Runtime, Tree, Wire};
use sp_core::crypto::AccountId32;
use sp_runtime::MultiAddress;
use sp_runtime::generic::Preamble;

type Address = MultiAddress<AccountId32, u32>;
type Envelope = Preamble<Address, [u8; 64], u16>;

const ROWS: usize = 1024;

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod calls;

use calls::{Call, SystemCall};

pub(crate) struct Extrinsics {
    pub wire: Wire<extrinsic::Envelope<Tree>>,
    pub outer: [Option<Arc<Wire<Tree>>>; 2],
    pub selected: Fields,
    pub body: DeclaredBody,
    pub signer: Signer,
}

impl Extrinsics {
    pub(crate) fn from_metadata(metadata: &RuntimeMetadata) -> Self {
        let runtime = Runtime::read(metadata).unwrap();
        Self::from_runtime(&runtime)
    }

    pub(crate) fn from_runtime(runtime: &Runtime<'_>) -> Self {
        let raw = table::envelope(runtime).unwrap();
        let mut compiler = Compiler::new(runtime);
        let (address_tree, address_info) = compiler.address(raw.components[0]).unwrap();
        let sig_tree = compiler.tree(raw.components[1]).unwrap();
        let call_tree = compiler.tree(raw.components[2]).unwrap();
        let mut versions = Vec::with_capacity(raw.versions.len());
        for (version, members) in &raw.versions {
            let mut trees = Vec::with_capacity(members.len());
            for (name, id) in members {
                trees.push((name.clone(), compiler.tree(*id).unwrap()));
            }
            versions.push((*version, trees));
        }
        let wire = compiler
            .finish(extrinsic::Envelope {
                general: raw.general,
                components: [address_tree, sig_tree, call_tree],
                versions,
            })
            .unwrap();
        let outer = [
            runtime.outer()[0].map(|id| Arc::new(runtime.outer_tree(id).unwrap())),
            runtime.outer()[1].map(|id| Arc::new(runtime.outer_tree(id).unwrap())),
        ];
        let outer_refs = [outer[0].as_ref(), outer[1].as_ref()];
        let mut charge = Charge::default();
        let field_for = |name: &str, tree: &Tree, nullable: bool, charge: &mut Charge| {
            let decl = Declaration::bound(
                name,
                &Binding { tree, definitions: &wire.definitions, outer: outer_refs },
                charge,
            )
            .unwrap();
            let field = Domain::new_charged(core::slice::from_ref(&decl), charge)
                .unwrap()
                .field()
                .as_ref()
                .clone();
            if nullable { field.with_nullable(true) } else { field }
        };
        let address_field = field_for("address", &wire.root.components[0], true, &mut charge);
        let signature_field = field_for("signature", &wire.root.components[1], true, &mut charge);
        let call_field = field_for("call", &wire.root.components[2], false, &mut charge);
        let extensions_field = if wire.root.versions.is_empty() {
            Field::new("extensions", DataType::Null, true)
        } else {
            let mut fields = vec![Field::new("tag", DataType::Utf8View, false)];
            for (version, declared) in &wire.root.versions {
                let record = Tree::Record(
                    declared.iter().map(|(name, ty)| (Some(name.clone()), ty.clone())).collect(),
                );
                let label = version.to_string();
                fields.push(field_for(&label, &record, true, &mut charge));
            }
            Field::new("extensions", DataType::Struct(Fields::from(fields)), true)
        };
        let selected = Fields::from(vec![
            Field::new("preamble", DataType::UInt8, false),
            address_field,
            signature_field,
            call_field,
            extensions_field,
        ]);
        let body =
            DeclaredBody::compile(&wire, outer_refs, selected.clone(), None, &mut charge).unwrap();
        let address_binding = Binding {
            tree: &wire.root.components[0],
            definitions: &wire.definitions,
            outer: outer_refs,
        };
        let signer = Signer::try_new(
            &wire.root,
            address_info.signer().map(|_| &address_binding),
            &mut charge,
        )
        .unwrap();
        Self { wire, outer, selected, body, signer }
    }

    pub(crate) fn select(&self, selected: Fields) -> DeclaredBody {
        let outer_refs = [self.outer[0].as_ref(), self.outer[1].as_ref()];
        DeclaredBody::compile(&self.wire, outer_refs, selected, None, &mut Charge::default())
            .unwrap()
    }
}

pub(crate) fn run() {
    let metadata = metadata();
    let extrinsics = Extrinsics::from_metadata(&metadata.1);
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("portable V16 metadata") };
    let preamble_fields: Fields = vec![Arc::clone(&extrinsics.selected[0])].into();
    let preamble_body = extrinsics.select(preamble_fields.clone());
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
                    let read = extrinsics
                        .signer
                        .account(
                            &mut table::Payload::encoded(input).unwrap(),
                            &mut Charge::default(),
                        )
                        .unwrap();
                    assert_eq!(read, codec_account(input));
                    assert_eq!(read, frame_account(input, native));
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
                                extrinsics
                                    .signer
                                    .account(
                                        &mut table::Payload::encoded(input).unwrap(),
                                        &mut Charge::default(),
                                    )
                                    .unwrap(),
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
                let library = || library(&inputs, native, &preamble_fields);
                let expected = library();
                let prepared = || preamble_body.decode(&inputs, &mut Charge::default()).unwrap();
                let selected = || {
                    extrinsics
                        .select(preamble_fields.clone())
                        .decode(&inputs, &mut Charge::default())
                        .unwrap()
                };
                assert_eq!(prepared().as_ref(), expected.as_ref());
                assert_eq!(selected().as_ref(), expected.as_ref());
                shukuzo_test_utils::bench::bench(
                    &format!("decode {name} selecting preamble"),
                    iterations,
                    prepared,
                );
                shukuzo_test_utils::bench::bench(
                    &format!("select and decode preamble from {name}"),
                    iterations,
                    selected,
                );
                shukuzo_test_utils::bench::bench(
                    &format!("parse {name} selecting preamble with frame-decode and Arrow"),
                    iterations,
                    library,
                );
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
