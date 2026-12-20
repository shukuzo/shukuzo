#![expect(
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive casts each variant index"
)]

use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, AsArray as _, StructArray};
use arrow::datatypes::{DataType, Fields};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v15, v16};
use parity_scale_codec::{Compact, DecodeAll as _, Encode};
use scale_info::{MetaType, TypeDef, TypeInfo};
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::error::ErrorKind;
use shukuzo_core::extrinsic::table::DeclaredBody;
use shukuzo_core::extrinsic::{Envelope, ExtrinsicError};
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use shukuzo_core::schema::declaration::{self, Tree, Wire};
use shukuzo_core::ss58;
use shukuzo_test_utils::{allocations, vectors};
use sp_core::crypto::AccountId32;
use sp_runtime::MultiAddress;
use sp_runtime::generic::Preamble;

use crate::support::extrinsic::Body;

pub(crate) mod table;

/// A runtime's call enum: each variant wraps one pallet's calls at that pallet's index.
#[derive(Encode, TypeInfo)]
enum Call {
    #[codec(index = 7)]
    Ledger(Ledger),
    #[codec(index = 255)]
    Utility(Utility),
}

#[derive(Encode, TypeInfo)]
enum Ledger {
    #[codec(index = 0)]
    Empty,
    #[codec(index = 128)]
    Value(u64),
}

#[derive(Encode, TypeInfo)]
enum Utility {
    #[codec(index = 3)]
    Batch(Vec<Call>),
}

fn empty() -> Call {
    Call::Ledger(Ledger::Empty)
}

fn amount(value: u64) -> Call {
    Call::Ledger(Ledger::Value(value))
}

fn batch(calls: Vec<Call>) -> Call {
    Call::Utility(Utility::Batch(calls))
}

#[derive(Encode, TypeInfo)]
enum Account {
    Empty,
    Data(Vec<u8>),
    Next(Box<Self>),
}

#[derive(Encode, TypeInfo)]
struct Unit;

#[derive(Encode, TypeInfo)]
struct Account20([u8; 20]);

#[derive(Encode, TypeInfo)]
struct Empty([u8; 0]);

#[derive(TypeInfo)]
enum Void {}

fn metadata(address: MetaType) -> RuntimeMetadata {
    let unit = scale_info::meta_type::<()>();
    RuntimeMetadata::V16(v16::RuntimeMetadataV16::new(
        Vec::new(),
        v16::ExtrinsicMetadata {
            versions: vec![4, 5],
            address_ty: address,
            signature_ty: scale_info::meta_type::<[u8; 64]>(),
            call_ty: scale_info::meta_type::<Call>(),
            transaction_extensions_by_version: BTreeMap::from([
                (0, vec![Compact(0)]),
                (3, Vec::new()),
                (7, vec![Compact(1), Compact(0)]),
            ]),
            transaction_extensions: vec![
                v16::TransactionExtensionMetadata {
                    identifier: "Sequence",
                    ty: scale_info::meta_type::<u16>(),
                    implicit: unit,
                },
                v16::TransactionExtensionMetadata {
                    identifier: "Mode",
                    ty: scale_info::meta_type::<u32>(),
                    implicit: unit,
                },
            ],
        },
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: unit,
            error_enum_ty: unit,
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    ))
}

fn body(metadata: RuntimeMetadata) -> Body {
    Body::try_new(&metadata).unwrap().unwrap()
}

fn round_trip(table: &Body, payload: Vec<u8>, named: bool) -> ArrayRef {
    let bytes = payload.encode();

    let row = table.decode(&[Some(&bytes)], &mut Charge::default()).unwrap();
    assert_eq!(table.encode(row.as_ref(), 0).unwrap(), bytes);
    if !table.has_signer() {
        assert!(!named);
        return row;
    }
    let account = table.signed_account(&bytes, &mut Charge::default()).unwrap();
    assert_eq!(account.is_some(), named);
    row
}

#[test]
fn extrinsic_rows_match_bodies() {
    let table = body(metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>()));
    assert!(table.has_signer());
    for version in [4, 5] {
        let mut payload = Preamble::<(), (), ()>::Bare(version).encode();
        payload.extend(empty().encode());
        assert_eq!(table.signed_account(&payload.encode(), &mut Charge::default()).unwrap(), None);
        let _ = round_trip(&table, payload, false);
    }
    let check = |table: &Body, payload: Vec<u8>, expected: Option<Vec<u8>>| {
        if let Some(expected) = expected {
            assert_eq!(
                table.signed_account(&payload.encode(), &mut Charge::default()).unwrap(),
                Some(expected.as_slice())
            );
            let _ = round_trip(table, payload, true);
        } else {
            let _ = round_trip(table, payload, false);
        }
    };
    let id = core::array::from_fn(|index| index as u8);
    for (address, account) in [
        (MultiAddress::Id(AccountId32::new(id)), Some(id.to_vec())),
        (MultiAddress::Raw(id.to_vec()), None),
        (MultiAddress::Raw([id, [23; 32]].concat()), None),
        (MultiAddress::Raw(vec![19; 31]), None),
        (MultiAddress::Raw(Vec::new()), None),
        (MultiAddress::Address32(id), None),
        (MultiAddress::Address20([19; 20]), None),
        (MultiAddress::Index(23_u32), None),
    ] {
        let mut payload = Preamble::<_, _, _>::Signed(address, [29_u8; 64], 31_u16).encode();
        payload.extend(batch(vec![amount(37), batch(vec![empty()])]).encode());
        check(&table, payload, account);
    }
    let narrow = body(metadata(scale_info::meta_type::<MultiAddress<Account20, u32>>()));
    assert!(!narrow.has_signer());
    for address in [
        MultiAddress::<_, u32>::Id(Account20([19; 20])),
        MultiAddress::Address20([19; 20]),
        MultiAddress::Raw(id.to_vec()),
        MultiAddress::Address32([19; 32]),
    ] {
        let mut payload = Preamble::<_, _, _>::Signed(address, [29_u8; 64], 31_u16).encode();
        payload.extend(empty().encode());
        let _ = round_trip(&narrow, payload, false);
    }
    for version in [0, 3, 7] {
        let mut payload = Preamble::<(), (), ()>::General(0, ()).encode();
        payload[1] = version;
        if version == 7 {
            payload.extend(41_u32.encode());
        }
        if version != 3 {
            payload.extend(43_u16.encode());
        }
        payload.extend(amount(47).encode());
        assert_eq!(table.signed_account(&payload.encode(), &mut Charge::default()).unwrap(), None);
        let _ = round_trip(&table, payload, false);
    }

    let walked = body(metadata(scale_info::meta_type::<MultiAddress<Account, u32>>()));
    assert!(!walked.has_signer());
    for account in [
        Account::Empty,
        Account::Next(Box::new(Account::Next(Box::new(Account::Empty)))),
        Account::Data(vec![13; 20_000]),
    ] {
        let mut payload =
            Preamble::<_, _, _>::Signed(MultiAddress::<_, u32>::Id(account), [17_u8; 64], 19_u16)
                .encode();
        payload.extend(empty().encode());
        let _ = round_trip(&walked, payload, false);
    }
    for address in [
        MultiAddress::<Account, u32>::Raw(vec![13; 40]),
        MultiAddress::Address32([13; 32]),
        MultiAddress::Address20([13; 20]),
    ] {
        let mut payload = Preamble::<_, _, _>::Signed(address, [17_u8; 64], 19_u16).encode();
        payload.extend(empty().encode());
        let _ = round_trip(&walked, payload, false);
    }
    let table = body(metadata(scale_info::meta_type::<MultiAddress<Unit, u32>>()));
    let mut payload =
        Preamble::<_, _, _>::Signed(MultiAddress::<_, u32>::Id(Unit), [23_u8; 64], 29_u16).encode();
    payload.extend(empty().encode());
    assert!(!table.has_signer());
    let _ = round_trip(&table, payload, false);
    let table = body(metadata(scale_info::meta_type::<MultiAddress<Empty, u32>>()));
    assert!(!table.has_signer());
    for address in [MultiAddress::<_, u32>::Id(Empty([])), MultiAddress::Raw(vec![23])] {
        let mut payload = Preamble::<_, _, _>::Signed(address, [23_u8; 64], 29_u16).encode();
        payload.extend(empty().encode());
        let _ = round_trip(&table, payload, false);
    }
    let table = body(metadata(scale_info::meta_type::<MultiAddress<Void, u32>>()));
    let mut payload = Preamble::<(), (), ()>::Bare(4).encode();
    payload.extend(empty().encode());
    assert_eq!(table.signed_account(&payload.encode(), &mut Charge::default()).unwrap(), None);
    let _ = round_trip(&table, payload, false);
}

/// A signed account the input ends inside is refused, whichever address form holds it.
#[test]
fn a_signed_account_cut_short_is_refused() {
    let fixed = body(metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>()));
    for address in [&[0_u8, 19][..], &[3, 19], &[2, 8, 19]] {
        let mut payload = Preamble::<(), (), ()>::Signed((), (), ()).encode();
        payload.extend_from_slice(address);
        let encoded = payload.encode();
        let refused = fixed.signed_account(&encoded, &mut Charge::default());
        assert!(
            matches!(
                refused,
                Err(ExtrinsicError::InvalidComponent(ref error))
                    if matches!(crate::support::decode::cause(error), DecodeError::UnexpectedEnd)
            ),
            "{address:?}: {refused:?}"
        );
    }
    let unfixed = body(metadata(scale_info::meta_type::<MultiAddress<Account, u32>>()));
    let mut payload = Preamble::<(), (), ()>::Signed((), (), ()).encode();
    payload.extend_from_slice(&[0, 1]);
    let encoded = payload.encode();
    let refused = unfixed.decode(&[Some(&encoded)], &mut Charge::default());
    assert!(matches!(refused, Err(ExtrinsicError::InvalidComponent(_))), "{refused:?}");
}

/// An account declared through itself: its address type is recursive.
#[derive(Encode, TypeInfo)]
struct Nested(Box<MultiAddress<Self, u32>>);

#[test]
fn an_opaque_address_names_no_account_and_keeps_its_bytes() {
    let table = body(metadata(scale_info::meta_type::<MultiAddress<Nested, u32>>()));
    assert!(!table.has_signer());
    for address in [
        MultiAddress::Id(Nested(Box::new(MultiAddress::Index(3)))),
        MultiAddress::Raw(vec![19; 32]),
        MultiAddress::Address32([19; 32]),
        MultiAddress::Index(23_u32),
    ] {
        let mut payload = Preamble::<_, _, _>::Signed(&address, [29_u8; 64], 31_u16).encode();
        payload.extend(empty().encode());
        assert!(matches!(
            table.signed_account(&payload.encode(), &mut Charge::default()),
            Err(ExtrinsicError::UnsupportedSignedAddress)
        ));
        let row = round_trip(&table, payload, false);
        let row = row.as_any().downcast_ref::<StructArray>().unwrap();
        let encoded = row.column_by_name("address").unwrap().as_binary::<i32>();
        assert_eq!(encoded.value(0), address.encode());
    }
}

#[test]
fn kept_extrinsics_reconstruct() {
    let metadata = RuntimeMetadataPrefixed::decode_all(
        &mut &vectors::protected("shapes/finney/metadata.scale")[..],
    )
    .unwrap();
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("kept V16 metadata") };
    let table = Body::try_new(&metadata.1).unwrap().unwrap();
    let mut count = 0;
    for (number, sample) in [(8_870_129, Some(17)), (8_870_204, Some(11)), (8_874_603, None)] {
        let vector: serde_json::Value =
            serde_json::from_slice(&vectors::protected(format!("shapes/finney/{number}.json")))
                .unwrap();
        let body_vec = vector["body"].as_array().unwrap();
        if let Some(index) = sample {
            assert!(index < body_vec.len());
        }
        for (index, bytes) in body_vec.iter().enumerate() {
            let bytes = hex::decode(bytes.as_str().unwrap()).unwrap();
            let decoded = frame_decode::extrinsics::decode_extrinsic(
                &mut bytes.as_slice(),
                native,
                &native.types,
            )
            .unwrap();
            let expected = decoded.signature_payload().map(|payload| {
                let address = &bytes[payload.address_range()];
                assert_eq!(address[0], 0, "{number}/{index}: MultiAddress::Id");
                &address[1..]
            });
            let row = table
                .decode(&[Some(&bytes)], &mut Charge::default())
                .map_err(|error| format!("{number}/{index}: {error}"))
                .unwrap();
            if sample == Some(index) {
                let call_col = row.as_struct().column_by_name("call").unwrap().as_struct();
                assert_eq!(
                    call_col.column_by_name("pallet").unwrap().as_string::<i32>().value(0),
                    decoded.pallet_name()
                );
                assert_eq!(
                    call_col.column_by_name("name").unwrap().as_string::<i32>().value(0),
                    decoded.call_name()
                );
                assert_eq!(
                    call_col.column_by_name("encoded").unwrap().as_binary::<i32>().value(0),
                    &bytes[decoded.call_data_range()]
                );
            }
            assert_eq!(table.encode(row.as_ref(), 0).unwrap(), bytes);
            assert_eq!(
                table.signed_account(&bytes, &mut Charge::default()).unwrap(),
                expected,
                "{number}/{index}"
            );
            count += 1;
        }
    }
    assert!(count > 40);
}

#[test]
fn extrinsic_extension_versions_cover_the_byte_domain() {
    let RuntimeMetadata::V16(mut metadata) = metadata(scale_info::meta_type::<[u8; 32]>()) else {
        unreachable!()
    };
    metadata.extrinsic.transaction_extensions_by_version = (0..=255)
        .map(|version| (version, if version % 2 == 0 { vec![] } else { vec![Compact(0)] }))
        .collect();
    let table = body(RuntimeMetadata::V16(metadata));
    for version in 0..=255 {
        let mut payload = Preamble::<(), (), ()>::General(0, ()).encode();
        payload[1] = version;
        if version % 2 != 0 {
            payload.extend(u16::from(version).encode());
        }
        payload.extend(empty().encode());
        assert_eq!(table.signed_account(&payload.encode(), &mut Charge::default()).unwrap(), None);
        let _ = round_trip(&table, payload, false);
    }
}

#[test]
fn extrinsic_ranges_bind_the_envelope() {
    let first = body(metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>()));
    let same = body(metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>()));
    assert_eq!(first.wire, same.wire);
    let RuntimeMetadata::V16(mut changed) =
        metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>())
    else {
        panic!("unexpected metadata version")
    };
    let _ = changed.extrinsic.transaction_extensions_by_version.remove(&3);
    let _ = changed.extrinsic.transaction_extensions_by_version.insert(5, Vec::new());
    let changed = body(RuntimeMetadata::V16(changed));
    assert_ne!(first.wire, changed.wire);
}

fn legacy(address: MetaType) -> RuntimeMetadata {
    let unit = scale_info::meta_type::<()>();
    RuntimeMetadata::V15(v15::RuntimeMetadataV15::new(
        Vec::new(),
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: address,
            signature_ty: scale_info::meta_type::<[u8; 64]>(),
            call_ty: scale_info::meta_type::<Call>(),
            extra_ty: scale_info::meta_type::<u16>(),
            signed_extensions: vec![v15::SignedExtensionMetadata {
                identifier: "Sequence",
                ty: scale_info::meta_type::<u16>(),
                additional_signed: unit,
            }],
        },
        unit,
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: unit,
            error_enum_ty: unit,
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    ))
}

#[test]
fn extrinsic_identity_is_metadata_bound() {
    let address = AccountId32::new([53; 32]);
    let mut payload = Preamble::<_, _, _>::Signed(address.clone(), [59_u8; 64], 61_u16).encode();
    payload.extend(empty().encode());
    let canonical = legacy(scale_info::meta_type::<AccountId32>());
    let canonical_table = body(canonical);
    let row = round_trip(&canonical_table, payload.clone(), true);
    let bytes = canonical_table.encode(row.as_ref(), 0).unwrap();
    assert_eq!(
        canonical_table.signed_account(&bytes, &mut Charge::default()).unwrap().unwrap(),
        address.encode()
    );
    let signer =
        row.as_any().downcast_ref::<StructArray>().unwrap().column_by_name("address").unwrap();
    let mut expected_buf = [0_u8; 50];
    let expected_ss58 = ss58::Format::bind(42).unwrap().encode(&[53; 32], &mut expected_buf);
    assert_eq!(signer.as_string::<i32>().value(0), expected_ss58);
    let _ = round_trip(&body(legacy(scale_info::meta_type::<[u8; 32]>())), payload.clone(), false);
    let RuntimeMetadata::V15(mut renamed) = legacy(scale_info::meta_type::<AccountId32>()) else {
        unreachable!()
    };
    renamed.types.types[renamed.extrinsic.address_ty.id as usize].ty.path.segments =
        vec!["custom".into(), "AccountId32".into()];
    let renamed_table = body(RuntimeMetadata::V15(renamed));
    let _ = round_trip(&renamed_table, payload, false);
    assert_ne!(canonical_table.wire, renamed_table.wire);

    let canonical = legacy(scale_info::meta_type::<MultiAddress<AccountId32, u32>>());
    let RuntimeMetadata::V15(mut reordered) =
        legacy(scale_info::meta_type::<MultiAddress<AccountId32, u32>>())
    else {
        unreachable!()
    };
    let TypeDef::Variant(variants) =
        &mut reordered.types.types[reordered.extrinsic.address_ty.id as usize].ty.type_def
    else {
        unreachable!()
    };
    variants.variants.reverse();
    let mut payload =
        Preamble::<_, _, _>::Signed(MultiAddress::<_, u32>::Id(address), [67_u8; 64], 71_u16)
            .encode();
    payload.extend(empty().encode());
    let _ = round_trip(&body(RuntimeMetadata::V15(reordered)), payload.clone(), true);
    let RuntimeMetadata::V15(mut malformed) = canonical else { unreachable!() };
    let TypeDef::Variant(variants) =
        &mut malformed.types.types[malformed.extrinsic.address_ty.id as usize].ty.type_def
    else {
        unreachable!()
    };
    variants.variants.iter_mut().find(|variant| variant.index == 0).unwrap().name = "Custom".into();
    let _ = round_trip(&body(RuntimeMetadata::V15(malformed)), payload, true);
}

#[test]
fn extrinsic_errors_are_exact() {
    let RuntimeMetadata::V16(mut invalid) = metadata(scale_info::meta_type::<[u8; 32]>()) else {
        unreachable!()
    };
    invalid.extrinsic.transaction_extensions_by_version.get_mut(&7).unwrap().push(Compact(17));
    let invalid = RuntimeMetadata::V16(invalid);
    assert!(matches!(
        Body::try_new(&invalid),
        Err(ExtrinsicError::UnknownExtension { version: 7, index: 17 })
    ));

    let metadata = metadata(scale_info::meta_type::<[u8; 32]>());
    let table = body(metadata);
    assert!(matches!(
        table.decode(&[Some(&[1])], &mut Charge::default()),
        Err(ExtrinsicError::Decode(_))
    ));
    assert!(matches!(
        table.decode(&[Some(&[0, 4, 7])], &mut Charge::default()),
        Err(ExtrinsicError::LengthMismatch { declared: 0, available: 2 })
    ));
    // Index bytes the metadata does not declare are refused at the call column.
    for call in [&[6_u8][..], &[7, 1], &[200, 0]] {
        let refused = table
            .decode(&[Some(&[&[4_u8][..], call].concat().encode())], &mut Charge::default())
            .unwrap_err();
        assert!(
            matches!(
                refused,
                ExtrinsicError::InvalidComponent(ref error)
                    if matches!(
                        crate::support::decode::cause(error),
                        DecodeError::UnknownVariant { index: _ }
                    )
            ),
            "{call:?}: {refused:?}"
        );
    }
    for header in 0..=255_u8 {
        if [4, 5, 0x84, 0x45].contains(&header) {
            continue;
        }
        assert!(
            matches!(
                table.decode(&[Some(&vec![header, 0, 7].encode())], &mut Charge::default()),
                Err(ExtrinsicError::Decode(_))
            ),
            "header {header}"
        );
    }
    assert!(matches!(
        table.decode(&[Some(&vec![0x45_u8, 255, 7].encode())], &mut Charge::default()),
        Err(ExtrinsicError::UnknownVersion { version: 255 })
    ));
    let legacy = body(legacy(scale_info::meta_type::<[u8; 32]>()));
    assert!(matches!(
        legacy.decode(&[Some(&vec![0x45_u8, 0, 0, 0, 7].encode())], &mut Charge::default()),
        Err(ExtrinsicError::UnknownVersion { version: 0 })
    ));
}

#[test]
fn extrinsic_batches_preserve_envelopes() {
    let table = body(metadata(scale_info::meta_type::<MultiAddress<Account, u32>>()));
    let account = |number: u8| {
        let nested = Account::Next(Box::new(Account::Data(vec![number; 3])));
        if number == 7 { nested } else { Account::Next(Box::new(nested)) }
    };
    let mut encoded = Vec::new();
    for version in [4, 5] {
        let mut payload = Preamble::<(), (), ()>::Bare(version).encode();
        payload.extend(empty().encode());
        encoded.push(Some(payload.encode()));
    }
    encoded.push(None);
    for number in [7_u8, 11] {
        let mut payload = Preamble::<_, _, _>::Signed(
            MultiAddress::<_, u32>::Id(account(number)),
            [number; 64],
            u16::from(number),
        )
        .encode();
        payload.extend(batch(vec![amount(u64::from(number)), batch(vec![empty()])]).encode());
        let _ = round_trip(&table, payload.clone(), false);
        encoded.push(Some(payload.encode()));
    }
    for version in [0, 3, 7] {
        let mut payload = Preamble::<(), (), ()>::General(0, ()).encode();
        payload[1] = version;
        if version == 7 {
            payload.extend(17_u32.encode());
        }
        if version != 3 {
            payload.extend(19_u16.encode());
        }
        payload.extend(batch(vec![amount(u64::from(version)), empty()]).encode());
        encoded.push(Some(payload.encode()));
    }
    encoded.push(None);

    let input: Vec<_> = encoded.iter().map(Option::as_deref).collect();
    let rows = table.decode(&input, &mut Charge::default()).unwrap();
    assert_eq!(rows.len(), encoded.len());
    for (row, original) in encoded.iter().enumerate() {
        if let Some(original) = original {
            assert_eq!(table.encode(rows.as_ref(), row).unwrap(), *original);
        } else {
            assert!(rows.is_null(row));
        }
    }
    assert!(!table.has_signer());
    let sliced = rows.slice(3, 5);
    for row in 0..5 {
        assert_eq!(
            table.encode(sliced.as_ref(), row).unwrap(),
            *encoded[row + 3].as_ref().unwrap()
        );
    }
    let mut invalid = input.clone();
    invalid[4] = Some(&[1]);
    let _ = table.decode(&invalid, &mut Charge::default()).unwrap_err();
}

#[test]
fn nested_calls_close_to_runtime_depth() {
    let owner = RuntimeMetadataPrefixed::decode_all(
        &mut &vectors::protected("shapes/finney/metadata.scale")[..],
    )
    .unwrap();
    let RuntimeMetadata::V16(metadata) = &owner.1 else { panic!("pinned Finney metadata version") };
    let pallets = metadata
        .pallets
        .iter()
        .map(|pallet| {
            (pallet.name.clone(), pallet.index, pallet.calls.as_ref().map(|calls| calls.ty.id))
        })
        .collect::<Vec<_>>();
    let types = &metadata.types;
    let call = |pallet: &str, name: &str| -> [u8; 2] {
        let (_, index, ty) = pallets.iter().find(|(found, _, _)| found == pallet).unwrap();
        let TypeDef::Variant(calls) = &types.resolve(ty.unwrap()).unwrap().type_def else {
            panic!("{pallet} calls")
        };
        [*index, calls.variants.iter().find(|call| call.name == name).unwrap().index]
    };
    let batch = call("Utility", "batch");
    let remark = call("System", "remark");
    let table = body(RuntimeMetadata::V16(metadata.clone()));
    let runtime = declaration::Runtime::read(&owner.1).unwrap();
    let call_wire = runtime.tree(metadata.extrinsic.call_ty.id).unwrap();
    let outer_call = crate::support::schema::store_outer(
        shukuzo_core::schema::OuterEnum::Call,
        &runtime.outer_tree(runtime.outer()[0].unwrap()).unwrap(),
        |_| Ok(Vec::new()),
    );
    let binding = Binding {
        tree: &call_wire.root,
        definitions: &call_wire.definitions,
        outer: [Some(&outer_call), None],
    };
    let mut charge = Charge::default();
    let call_decl = Declaration::bound("call", &binding, &mut charge).unwrap();
    let call_domain = Domain::new_charged(&[call_decl], &mut charge).unwrap();
    let call_program = Program::declared(&binding, &call_domain.selection(), &mut charge).unwrap();
    let nested = |depth: usize| {
        let mut encoded = remark.to_vec();
        encoded.push(0);
        for _ in 0..depth {
            encoded = [batch.as_slice(), &[4], &encoded].concat();
        }
        encoded
    };
    let body_bytes = |depth| [&[4_u8][..], &nested(depth)].concat().encode();
    // The walk delimiting a call stops at the runtime's nested call depth.
    assert!(matches!(
        crate::support::decode::cause(
            &call_program
                .decoder(1, &mut charge)
                .unwrap()
                .append(&nested(257), &mut charge)
                .unwrap_err()
        ),
        DecodeError::RecursionTooDeep
    ));
    // A body's call is the rest of the body, read without a walk.
    let row = table.decode(&[Some(&body_bytes(257))], &mut Charge::default()).unwrap();
    assert_eq!(
        row.as_struct()
            .column_by_name("call")
            .unwrap()
            .as_struct()
            .column_by_name("encoded")
            .unwrap()
            .as_binary::<i32>()
            .value(0),
        nested(257)
    );
    for depth in [21, 256] {
        let encoded = nested(depth);
        let (decoder, rest) =
            call_program.decoder(1, &mut charge).unwrap().append(&encoded, &mut charge).unwrap();
        assert_eq!(rest, [0_u8; 0]);
        let column = decoder.finish(&mut charge).unwrap();
        assert_eq!(
            column
                .value()
                .as_struct()
                .column_by_name("encoded")
                .unwrap()
                .as_binary::<i32>()
                .value(0),
            encoded
        );
        let bytes = body_bytes(depth);
        let row = table
            .decode(&[Some(&bytes)], &mut Charge::default())
            .map_err(|error| format!("depth {depth}: {error}"))
            .unwrap();
        assert_eq!(table.encode(row.as_ref(), 0).unwrap(), bytes, "depth {depth}");
    }
}

#[test]
fn recursive_addresses_keep_each_rows_bytes_and_metadata() {
    let table = body(metadata(scale_info::meta_type::<MultiAddress<Account, u32>>()));
    let accounts = [
        Account::Next(Box::new(Account::Data(vec![7, 11]))),
        Account::Next(Box::new(Account::Next(Box::new(Account::Data(vec![13]))))),
    ];
    let expected: Vec<_> = accounts.iter().map(Encode::encode).collect();
    let signed = |address: MultiAddress<Account, u32>| {
        let mut payload = Preamble::<_, _, _>::Signed(address, [17_u8; 64], 19_u16).encode();
        payload.extend(empty().encode());
        payload.encode()
    };
    let mut encoded: Vec<_> =
        accounts.into_iter().map(|account| Some(signed(MultiAddress::Id(account)))).collect();
    let mut bare = Preamble::<(), (), ()>::Bare(4).encode();
    bare.extend(empty().encode());
    encoded.push(Some(bare.encode()));
    encoded.push(None);
    encoded.push(Some(signed(MultiAddress::Raw(vec![23; 32]))));
    let input: Vec<_> = encoded.iter().map(Option::as_deref).collect();
    let (_, addr_field) = table.selected.find("address").unwrap();
    let selected_body = table.compile_selected(Fields::from(vec![Arc::clone(addr_field)]));
    let complete = table.decode(&input, &mut Charge::default()).unwrap();
    let selected = selected_body.decode_with(&input, None, &mut Charge::default()).unwrap();
    assert_eq!(selected.as_struct().num_columns(), 1);
    for rows in [complete, selected] {
        assert_eq!(rows.len(), 5);
        assert!(rows.is_null(3));
        let address = rows.as_struct().column_by_name("address").unwrap().as_struct();
        let raw = address.column_by_name("Raw").unwrap().as_binary::<i32>();
        assert!(raw.is_valid(4));
        assert_eq!(raw.value(4), &[23; 32]);
        let id = address.column_by_name("Id").unwrap().as_binary::<i32>();
        assert!(id.is_null(4));
        for (row, expected) in expected.iter().map(Some).chain([None, None, None]).enumerate() {
            assert_eq!(id.is_null(row), expected.is_none(), "row {row}");
            if let Some(expected) = expected {
                assert_eq!(id.value(row), expected.as_slice());
            }
        }
    }
}

#[test]
fn extrinsic_allocation_refusals_preserve_the_cause_and_stop_allocating() {
    let table = body(metadata(scale_info::meta_type::<MultiAddress<Account, u32>>()));
    let encoded: Vec<_> = [7_u8, 11]
        .into_iter()
        .map(|number| {
            let account = Account::Next(Box::new(Account::Data(vec![number; 32])));
            let mut payload = Preamble::<_, _, _>::Signed(
                MultiAddress::<_, u32>::Id(account),
                [number; 64],
                u16::from(number),
            )
            .encode();
            payload.extend(empty().encode());
            payload.encode()
        })
        .collect();
    let input: Vec<_> = encoded.iter().map(|bytes| Some(bytes.as_slice())).collect();
    let reservation = Budget::with_reservation(64, |size| {
        if size <= 1 {
            Ok(())
        } else {
            Err(MemoryError::Reservation(Box::new(std::io::Error::from(
                std::io::ErrorKind::OutOfMemory,
            ))))
        }
    })
    .unwrap();
    let mut external = Arc::new(reservation).charge(1).unwrap();
    let error = table.decode(&input, &mut external).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    let ExtrinsicError::InvalidComponent(DecodeError::Memory(MemoryError::Reservation(source))) =
        error
    else {
        panic!("expected the original reservation error, got {error:?}")
    };
    assert_eq!(
        source.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::OutOfMemory
    );
    assert_eq!(external.bytes(), 1);
    let (_, addr_field) = table.selected.find("address").unwrap();
    let selected_body = table.compile_selected(Fields::from(vec![Arc::clone(addr_field)]));
    for selected in [false, true] {
        let run = |input: &[Option<&[u8]>], admit: &mut Charge| {
            if selected {
                selected_body.decode_with(input, None, admit)
            } else {
                table.decode(input, admit)
            }
        };
        let (mut charge, sizes) = crate::support::decode::reservations(1_000_000);
        let error = run(&[input[0], Some(&[1])], &mut charge).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source);
        let before_second = sizes.lock().unwrap().len() - 1;
        let (mut charge, sizes) = crate::support::decode::reservations(1_000_000);
        let rows = run(&input, &mut charge).unwrap();
        assert_eq!(rows.len(), 2);
        let sizes = sizes.lock().unwrap();
        assert!(before_second > 0);
        assert!(sizes.len() - 1 > before_second);
        let peak = *sizes.iter().max().unwrap();
        for (denied, pair) in sizes.windows(2).enumerate() {
            let [prior, next] = *pair else { unreachable!() };
            if next <= prior {
                continue;
            }
            let seen = Arc::new(AtomicUsize::new(0));
            let calls = Arc::clone(&seen);
            let refused_at = Arc::new(AtomicU64::new(0));
            let allocation = Arc::clone(&refused_at);
            let budget = Arc::new(
                Budget::with_reservation(peak, move |size| {
                    // The first resize opens the charge at zero bytes.
                    if calls.fetch_add(1, Ordering::Relaxed) == denied + 1 {
                        assert_eq!(size, next);
                        allocation.store(allocations::thread().unwrap().bytes, Ordering::Relaxed);
                        return Err(MemoryError::Exhausted);
                    }
                    Ok(())
                })
                .unwrap(),
            );
            let mut charge = budget.charge(0).unwrap();
            let before = allocations::thread().unwrap();
            let result = run(&input, &mut charge);
            let after = allocations::thread().unwrap();
            let Err(error) = result else {
                panic!("extrinsic output escaped refused request {denied}");
            };
            assert_eq!(charge.bytes(), prior);
            assert_eq!(seen.load(Ordering::Relaxed), denied + 2);
            assert_eq!(after.bytes, refused_at.load(Ordering::Relaxed));
            if denied == 0 {
                assert_eq!(after.allocations - before.allocations, 0);
            }
            assert_eq!(error.kind(), ErrorKind::Exhausted);
            assert!(matches!(error, ExtrinsicError::InvalidComponent(
                DecodeError::InsufficientMemory { requested }) if requested == next - prior));
        }
    }
}

#[test]
fn declared_body_decodes_account_address_as_ss58_and_refuses_missing_format() {
    let envelope = Wire {
        root: Envelope {
            general: false,
            components: [Tree::Account, Tree::Bytes(Some(64)), Tree::Record(Vec::new())],
            versions: vec![(0, Vec::new())],
        },
        definitions: Vec::new(),
    };
    let selected = Fields::from(vec![
        Arc::new(arrow::datatypes::Field::new("preamble", DataType::UInt8, true)),
        Arc::new(arrow::datatypes::Field::new("address", DataType::Utf8, true)),
    ]);
    let mut charge = Charge::default();
    let refused =
        DeclaredBody::compile(&envelope, [None, None], selected.clone(), None, &mut charge);
    assert!(matches!(refused, Err(AlignmentError::MissingSs58Format)));

    let format = ss58::Format::bind(42).unwrap();
    let body = DeclaredBody::compile(&envelope, [None, None], selected, Some(format), &mut charge)
        .unwrap();
    let account = [7_u8; 32];
    let signed = {
        let mut inner = vec![0x84_u8];
        inner.extend_from_slice(&account);
        inner.extend_from_slice(&[9_u8; 64]);
        inner.encode()
    };
    let bare = vec![4_u8].encode();
    let rows = body
        .decode_with(&[Some(signed.as_slice()), Some(bare.as_slice()), None], None, &mut charge)
        .unwrap();
    let addresses = rows.as_struct().column_by_name("address").unwrap().as_string::<i32>();
    assert_eq!(addresses.value(0), "5CDvHBym6RLoxTdX9MS1acpaDbNxaFagqM5LpBiFGjWT6o1n");
    assert!(addresses.is_null(1) && addresses.is_null(2));
}
