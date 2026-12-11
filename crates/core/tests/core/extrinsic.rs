#![expect(
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive casts each variant index"
)]

use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, AsArray as _, FixedSizeBinaryArray, StructArray};
use arrow::datatypes::DataType;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v15, v16};
use parity_scale_codec::{Compact, DecodeAll as _, Encode};
use scale_info::{MetaType, TypeDef, TypeInfo, meta_type};
use shukuzo_core::decode::DecodeError;
use shukuzo_core::encode::EncodeError;
use shukuzo_core::error::ErrorKind;
use shukuzo_core::extrinsic::ExtrinsicError;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::schema::SchemaError;
use shukuzo_test_utils::allocations;
use shukuzo_test_utils::vectors::protected;
use sp_core::crypto::AccountId32;
use sp_runtime::MultiAddress;
use sp_runtime::generic::Preamble;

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

#[test]
fn index_signers_reconstruct() {
    let table = table(metadata(meta_type::<MultiAddress<Account, u32>>()));
    for account in [
        Account::Empty,
        Account::Next(Box::new(Account::Next(Box::new(Account::Empty)))),
        Account::Data(vec![13; 20_000]),
    ] {
        let expected = account.encode();
        let mut payload =
            Preamble::<_, _, _>::Signed(MultiAddress::<_, u32>::Id(account), [17_u8; 64], 19_u16)
                .encode();
        payload.extend(empty().encode());
        let row = round_trip(&table, payload, true);
        let bytes = crate::support::extrinsic::encode(&table, row.as_ref()).unwrap()(0).unwrap();
        let (_, path) = table.account().unwrap();
        assert_eq!(
            table.signed_account(&bytes, &mut Charge::default()).unwrap().unwrap(),
            expected
        );
        assert_eq!(
            path.segments.iter().map(String::as_str).collect::<Vec<_>>(),
            Account::type_info().path.segments
        );
    }
    // An account without a fixed width is named by `Id` alone.
    for address in [
        MultiAddress::<Account, u32>::Raw(vec![13; 40]),
        MultiAddress::Address32([13; 32]),
        MultiAddress::Address20([13; 20]),
    ] {
        let mut payload = Preamble::<_, _, _>::Signed(address, [17_u8; 64], 19_u16).encode();
        payload.extend(empty().encode());
        unnamed(&table, &payload);
    }
    let table = crate::extrinsic::table(metadata(meta_type::<MultiAddress<Unit, u32>>()));
    let mut payload =
        Preamble::<_, _, _>::Signed(MultiAddress::<_, u32>::Id(Unit), [23_u8; 64], 29_u16).encode();
    payload.extend(empty().encode());
    let row = round_trip(&table, payload, true);
    let bytes = crate::support::extrinsic::encode(&table, row.as_ref()).unwrap()(0).unwrap();
    assert_eq!(table.signed_account(&bytes, &mut Charge::default()).unwrap().unwrap(), [0_u8; 0]);
    // An account of no bytes or no values is named by `Id` alone, and its rows still decode.
    let table = crate::extrinsic::table(metadata(meta_type::<MultiAddress<Empty, u32>>()));
    for (address, named) in
        [(MultiAddress::<_, u32>::Id(Empty([])), true), (MultiAddress::Raw(vec![23]), false)]
    {
        let mut payload = Preamble::<_, _, _>::Signed(address, [23_u8; 64], 29_u16).encode();
        payload.extend(empty().encode());
        if named {
            let _ = round_trip(&table, payload, true);
        } else {
            unnamed(&table, &payload);
        }
    }
    let table = crate::extrinsic::table(metadata(meta_type::<MultiAddress<Void, u32>>()));
    let mut payload = Preamble::<(), (), ()>::Bare(4).encode();
    payload.extend(empty().encode());
    assert_eq!(table.signed_account(&payload.encode(), &mut Charge::default()).unwrap(), None);
    let _ = round_trip(&table, payload, false);
}

fn metadata(address: MetaType) -> RuntimeMetadata {
    let unit = meta_type::<()>();
    RuntimeMetadata::V16(v16::RuntimeMetadataV16::new(
        Vec::new(),
        v16::ExtrinsicMetadata {
            versions: vec![4, 5],
            address_ty: address,
            signature_ty: meta_type::<[u8; 64]>(),
            call_ty: meta_type::<Call>(),
            transaction_extensions_by_version: BTreeMap::from([
                (0, vec![Compact(0)]),
                (3, Vec::new()),
                (7, vec![Compact(1), Compact(0)]),
            ]),
            transaction_extensions: vec![
                v16::TransactionExtensionMetadata {
                    identifier: "Sequence",
                    ty: meta_type::<u16>(),
                    implicit: unit,
                },
                v16::TransactionExtensionMetadata {
                    identifier: "Mode",
                    ty: meta_type::<u32>(),
                    implicit: meta_type::<u128>(),
                },
            ],
        },
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: meta_type::<Call>(),
            event_enum_ty: unit,
            error_enum_ty: unit,
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    ))
}

fn prepared(metadata: RuntimeMetadata) -> Arc<RuntimeMetadataPrefixed> {
    Arc::new(RuntimeMetadataPrefixed(frame_metadata::META_RESERVED, metadata))
}

fn table(metadata: RuntimeMetadata) -> Table {
    Table::new(prepared(metadata), &crate::support::schema::IDENTITY).unwrap().unwrap()
}

/// A Signed payload whose address names no account: the account reader and a row decode that
/// selects the account both refuse it.
fn unnamed(table: &Table, payload: &[u8]) {
    let bytes = payload.encode();
    let decoded = table.rows(&[Some(&bytes)], &mut Charge::default());
    assert!(matches!(decoded, Err(ExtrinsicError::UnsupportedSignedAddress)), "{decoded:?}");
    let account = table.signed_account(&bytes, &mut Charge::default());
    assert!(matches!(account, Err(ExtrinsicError::UnsupportedSignedAddress)), "{account:?}");
}

fn round_trip(table: &Table, payload: Vec<u8>, named: bool) -> ArrayRef {
    let bytes = payload.encode();

    let row = table.rows(&[Some(&bytes)], &mut Charge::default()).unwrap();
    assert_eq!(crate::support::extrinsic::encode(table, row.as_ref()).unwrap()(0).unwrap(), bytes);
    let native =
        arrow::compute::cast(&row, shukuzo_core::schema::view(table.field()).data_type()).unwrap();
    assert_eq!(
        crate::support::extrinsic::encode(table, native.as_ref()).unwrap()(0).unwrap(),
        bytes
    );
    let accounts = row
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap()
        .column_by_name("signed_account")
        .unwrap();
    assert_eq!(accounts.logical_null_count() == 0, named);
    if named {
        let account = table.signed_account(&bytes, &mut Charge::default()).unwrap().unwrap();
        if let Some(accounts) = accounts.as_any().downcast_ref::<FixedSizeBinaryArray>() {
            assert_eq!(accounts.value(0), account);
        }
    }
    row
}

#[test]
fn extrinsic_rows_match_bodies() {
    let table = table(metadata(meta_type::<MultiAddress<AccountId32, u32>>()));
    let DataType::Struct(fields) = table.field().data_type() else { panic!("extrinsic fields") };
    let (account, _) = table.account().unwrap();
    assert_eq!(fields[5], *account);
    assert_eq!(account.name(), "signed_account");
    assert_eq!(account.data_type(), &DataType::FixedSizeBinary(32));
    for version in [4, 5] {
        let mut payload = Preamble::<(), (), ()>::Bare(version).encode();
        payload.extend(empty().encode());
        assert_eq!(table.signed_account(&payload.encode(), &mut Charge::default()).unwrap(), None);
        let _ = round_trip(&table, payload, false);
    }
    let (_, path) = table.account().unwrap();
    assert_eq!(
        path.segments.iter().map(String::as_str).collect::<Vec<_>>(),
        AccountId32::type_info().path.segments
    );
    for (address, account) in [
        (MultiAddress::Id(AccountId32::new([19; 32])), Some(vec![19; 32])),
        (MultiAddress::Raw(vec![19; 32]), Some(vec![19; 32])),
        (MultiAddress::Raw([[19; 32], [23; 32]].concat()), Some(vec![19; 32])),
        (MultiAddress::Raw(vec![19; 31]), None),
        (MultiAddress::Raw(Vec::new()), None),
        (MultiAddress::Address32([19; 32]), Some(vec![19; 32])),
        (MultiAddress::Address20([19; 20]), None),
        (MultiAddress::Index(23_u32), None),
    ] {
        let mut payload = Preamble::<_, _, _>::Signed(address, [29_u8; 64], 31_u16).encode();
        payload.extend(batch(vec![amount(37), batch(vec![empty()])]).encode());
        match account {
            Some(account) => {
                let row = round_trip(&table, payload, true);
                let bytes =
                    crate::support::extrinsic::encode(&table, row.as_ref()).unwrap()(0).unwrap();
                assert_eq!(
                    table.signed_account(&bytes, &mut Charge::default()).unwrap(),
                    Some(account.as_slice())
                );
            }
            None => unnamed(&table, &payload),
        }
    }
    let narrow = crate::extrinsic::table(metadata(meta_type::<MultiAddress<Account20, u32>>()));
    for (address, account) in [
        (MultiAddress::<_, u32>::Id(Account20([19; 20])), Some(vec![19; 20])),
        (MultiAddress::Address20([19; 20]), Some(vec![19; 20])),
        (MultiAddress::Raw(vec![19; 32]), Some(vec![19; 20])),
        (MultiAddress::Address32([19; 32]), None),
    ] {
        let mut payload = Preamble::<_, _, _>::Signed(address, [29_u8; 64], 31_u16).encode();
        payload.extend(empty().encode());
        match account {
            Some(account) => {
                let row = round_trip(&narrow, payload, true);
                let bytes =
                    crate::support::extrinsic::encode(&narrow, row.as_ref()).unwrap()(0).unwrap();
                assert_eq!(
                    narrow.signed_account(&bytes, &mut Charge::default()).unwrap(),
                    Some(account.as_slice())
                );
            }
            None => unnamed(&narrow, &payload),
        }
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
}

/// A signed account the input ends inside is refused, whichever address form holds it.
#[test]
fn a_signed_account_cut_short_is_refused() {
    let fixed = table(metadata(meta_type::<MultiAddress<AccountId32, u32>>()));
    for address in [&[0_u8, 19][..], &[3, 19], &[2, 8, 19]] {
        let mut payload = Preamble::<(), (), ()>::Signed((), (), ()).encode();
        payload.extend_from_slice(address);
        let encoded = payload.encode();
        let refused = fixed.signed_account(&encoded, &mut Charge::default());
        assert!(matches!(refused, Err(ExtrinsicError::UnexpectedEnd)), "{address:?}: {refused:?}");
    }
    let unfixed = table(metadata(meta_type::<MultiAddress<Account, u32>>()));
    let mut payload = Preamble::<(), (), ()>::Signed((), (), ()).encode();
    payload.extend_from_slice(&[0, 1]);
    let encoded = payload.encode();
    let refused = unfixed.signed_account(&encoded, &mut Charge::default());
    assert!(matches!(refused, Err(ExtrinsicError::InvalidComponent(_))), "{refused:?}");
}

/// An account declared through itself: its address type is recursive.
#[derive(Encode, TypeInfo)]
struct Nested(Box<MultiAddress<Self, u32>>);

#[test]
fn an_opaque_address_names_no_account_and_keeps_its_bytes() {
    let table = table(metadata(meta_type::<MultiAddress<Nested, u32>>()));
    assert!(table.account().is_none());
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
        let opaque =
            row.column_by_name("address").unwrap().as_any().downcast_ref::<StructArray>().unwrap();
        let encoded = opaque.column_by_name("encoded").unwrap();
        assert_eq!(
            encoded.as_any().downcast_ref::<arrow::array::BinaryArray>().unwrap().value(0),
            address.encode()
        );
        assert_eq!(row.column_by_name("signed_account").unwrap().logical_null_count(), 1);
    }
}

#[test]
fn kept_extrinsics_reconstruct() {
    let metadata =
        RuntimeMetadataPrefixed::decode_all(&mut &protected("shapes/finney/metadata.scale")[..])
            .unwrap();
    let owner = Arc::new(metadata);
    let RuntimeMetadata::V16(metadata) = &owner.1 else { panic!("kept V16 metadata") };
    let calls = shukuzo_core::schema::Schema::new(
        Arc::clone(&owner),
        &crate::support::schema::IDENTITY,
        &[("value", metadata.extrinsic.call_ty.id)],
    )
    .unwrap();
    let table = Table::new(Arc::clone(&owner), &crate::support::schema::IDENTITY).unwrap().unwrap();
    let mut count = 0;
    for number in [8_870_129, 8_870_204, 8_874_603] {
        let vector: serde_json::Value =
            serde_json::from_slice(&protected(format!("shapes/finney/{number}.json"))).unwrap();
        let index = match number {
            8_870_129 => Some(17),
            8_870_204 => Some(11),
            _ => None,
        };
        if let Some(index) = index {
            let bytes = hex::decode(vector["body"][index].as_str().unwrap()).unwrap();
            let extrinsic = frame_decode::extrinsics::decode_extrinsic(
                &mut bytes.as_slice(),
                metadata,
                &metadata.types,
            )
            .unwrap();
            let call = &bytes[extrinsic.call_data_range()];
            let mut cursor = call;
            let row = crate::support::decode::column(&calls, 0, &mut cursor).unwrap();
            assert_eq!(cursor, [0_u8; 0]);
            assert_eq!(
                crate::outer::members(row.value(), 0),
                (
                    extrinsic.pallet_name().to_owned(),
                    extrinsic.call_name().to_owned(),
                    call.to_vec(),
                    crate::support::schema::IDENTITY
                )
            );
        }
        for (index, bytes) in vector["body"].as_array().unwrap().iter().enumerate() {
            let bytes = hex::decode(bytes.as_str().unwrap()).unwrap();

            let row = table
                .rows(&[Some(&bytes)], &mut Charge::default())
                .map_err(|error| format!("{number}/{index}: {error}"))
                .unwrap();
            assert_eq!(
                crate::support::extrinsic::encode(&table, row.as_ref()).unwrap()(0).unwrap(),
                bytes
            );
            count += 1;
        }
    }
    assert!(count > 40);
}

#[test]
fn extrinsic_extension_versions_cover_the_byte_domain() {
    let RuntimeMetadata::V16(mut metadata) = metadata(meta_type::<[u8; 32]>()) else {
        unreachable!()
    };
    metadata.extrinsic.transaction_extensions_by_version = (0..=255)
        .map(|version| (version, if version % 2 == 0 { vec![] } else { vec![Compact(0)] }))
        .collect();
    let table = table(RuntimeMetadata::V16(metadata));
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
    let original = metadata(meta_type::<MultiAddress<AccountId32, u32>>());
    let first = table(original);
    let same = table(metadata(meta_type::<MultiAddress<AccountId32, u32>>()));
    assert!(first.compatible(&same));
    let RuntimeMetadata::V16(mut changed) = metadata(meta_type::<MultiAddress<AccountId32, u32>>())
    else {
        panic!("unexpected metadata version")
    };
    let _ = changed.extrinsic.transaction_extensions_by_version.remove(&3);
    let _ = changed.extrinsic.transaction_extensions_by_version.insert(5, Vec::new());
    let changed = table(RuntimeMetadata::V16(changed));

    assert!(!first.compatible(&changed));
    let RuntimeMetadata::V16(mut renamed) = metadata(meta_type::<MultiAddress<AccountId32, u32>>())
    else {
        panic!("unexpected metadata version")
    };
    for ty in &mut renamed.types.types {
        if ty.ty.path.segments.last().is_some_and(|name| name == "MultiAddress") {
            ty.ty.path.segments[0] = "other".into();
        }
    }
    let renamed = table(RuntimeMetadata::V16(renamed));
    assert!(!first.compatible(&renamed));
    assert!(!same.compatible(&changed));
    assert!(!changed.compatible(&renamed));
}

fn legacy(address: MetaType) -> RuntimeMetadata {
    let unit = meta_type::<()>();
    RuntimeMetadata::V15(v15::RuntimeMetadataV15::new(
        Vec::new(),
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: address,
            signature_ty: meta_type::<[u8; 64]>(),
            call_ty: meta_type::<Call>(),
            extra_ty: meta_type::<u16>(),
            signed_extensions: vec![v15::SignedExtensionMetadata {
                identifier: "Sequence",
                ty: meta_type::<u16>(),
                additional_signed: unit,
            }],
        },
        unit,
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: meta_type::<Call>(),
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
    let canonical = legacy(meta_type::<AccountId32>());
    let canonical_table = table(canonical);
    let row = round_trip(&canonical_table, payload.clone(), true);
    let bytes =
        crate::support::extrinsic::encode(&canonical_table, row.as_ref()).unwrap()(0).unwrap();
    assert_eq!(
        canonical_table.signed_account(&bytes, &mut Charge::default()).unwrap().unwrap(),
        address.encode()
    );
    let signer =
        row.as_any().downcast_ref::<StructArray>().unwrap().column_by_name("address").unwrap();
    assert_eq!(signer.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(0), &[53; 32]);
    let _ = round_trip(&table(legacy(meta_type::<[u8; 32]>())), payload.clone(), false);
    let RuntimeMetadata::V15(mut renamed) = legacy(meta_type::<AccountId32>()) else {
        unreachable!()
    };
    renamed.types.types[renamed.extrinsic.address_ty.id as usize].ty.path.segments =
        vec!["custom".into(), "AccountId32".into()];
    let renamed_table = table(RuntimeMetadata::V15(renamed));
    let _ = round_trip(&renamed_table, payload, false);
    assert!(!canonical_table.compatible(&renamed_table));

    let canonical = legacy(meta_type::<MultiAddress<AccountId32, u32>>());
    let RuntimeMetadata::V15(mut reordered) = legacy(meta_type::<MultiAddress<AccountId32, u32>>())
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
    let _ = round_trip(&table(RuntimeMetadata::V15(reordered)), payload.clone(), true);
    let RuntimeMetadata::V15(mut malformed) = canonical else { unreachable!() };
    let TypeDef::Variant(variants) =
        &mut malformed.types.types[malformed.extrinsic.address_ty.id as usize].ty.type_def
    else {
        unreachable!()
    };
    variants.variants.iter_mut().find(|variant| variant.index == 0).unwrap().name = "Custom".into();
    let _ = round_trip(&table(RuntimeMetadata::V15(malformed)), payload, false);
}

#[test]
fn extrinsic_errors_are_exact() {
    let RuntimeMetadata::V16(mut invalid) = metadata(meta_type::<[u8; 32]>()) else {
        unreachable!()
    };
    invalid.extrinsic.transaction_extensions_by_version.get_mut(&7).unwrap().push(Compact(17));
    let invalid = RuntimeMetadata::V16(invalid);
    assert!(matches!(
        Table::new(prepared(invalid), &crate::support::schema::IDENTITY),
        Err(ExtrinsicError::UnknownExtension { version: 7, index: 17 })
    ));

    let RuntimeMetadata::V16(mut duplicate) = metadata(meta_type::<[u8; 32]>()) else {
        unreachable!()
    };
    duplicate.extrinsic.transaction_extensions[1].identifier = "Sequence".into();
    let duplicate = RuntimeMetadata::V16(duplicate);
    assert!(matches!(
        Table::new(prepared(duplicate), &crate::support::schema::IDENTITY),
        Err(ExtrinsicError::InvalidSchema(SchemaError::DuplicateColumn { .. }))
    ));
    let metadata = metadata(meta_type::<[u8; 32]>());

    let table = table(metadata);
    assert!(matches!(
        table.rows(&[Some(&[1])], &mut Charge::default()),
        Err(ExtrinsicError::Decode(_))
    ));
    assert!(matches!(
        table.rows(&[Some(&[0, 4, 7])], &mut Charge::default()),
        Err(ExtrinsicError::LengthMismatch { declared: 0, available: 2 })
    ));
    // Index bytes the metadata does not declare still give a row: the call stays opaque, and
    // encoding it again refuses.
    for call in [&[6_u8][..], &[7, 1], &[200, 0]] {
        let row = table
            .rows(&[Some(&[&[4_u8][..], call].concat().encode())], &mut Charge::default())
            .unwrap();
        assert!(matches!(
            crate::support::extrinsic::encode(&table, row.as_ref()).and_then(|encode| encode(0)),
            Err(EncodeError::InvalidOpaque { .. })
        ));
    }
    // A body's call is the rest of its bytes, which the body's length prefix delimits and its
    // chain accepted; encoding proves the value complete.
    let row = table.rows(&[Some(&vec![4_u8, 7, 0, 9].encode())], &mut Charge::default()).unwrap();
    assert!(matches!(
        crate::support::extrinsic::encode(&table, row.as_ref()).and_then(|encode| encode(0)),
        Err(EncodeError::UnexpectedBytes { count: 1, .. })
    ));
    for header in 0..=255_u8 {
        if [4, 5, 0x84, 0x45].contains(&header) {
            continue;
        }
        assert!(
            matches!(
                table.rows(&[Some(&vec![header, 0, 7].encode())], &mut Charge::default()),
                Err(ExtrinsicError::Decode(_))
            ),
            "header {header}"
        );
    }
    assert!(matches!(
        table.rows(&[Some(&vec![0x45_u8, 255, 7].encode())], &mut Charge::default()),
        Err(ExtrinsicError::UnknownVersion { version: 255 })
    ));
    let legacy = crate::extrinsic::table(legacy(meta_type::<[u8; 32]>()));
    assert!(matches!(
        legacy.rows(&[Some(&vec![0x45_u8, 0, 0, 0, 7].encode())], &mut Charge::default()),
        Err(ExtrinsicError::UnknownVersion { version: 0 })
    ));
}

#[test]
fn recursive_accounts_and_calls_round_trip_as_opaque_values() {
    let table = table(metadata(meta_type::<MultiAddress<Account, u32>>()));
    let account = Account::Next(Box::new(Account::Next(Box::new(Account::Data(vec![73])))));
    let mut payload =
        Preamble::<_, _, _>::Signed(MultiAddress::<_, u32>::Id(account), [79_u8; 64], 83_u16)
            .encode();
    payload.extend(batch(vec![empty(), amount(89)]).encode());
    let _ = round_trip(&table, payload, true);
}

#[test]
fn extrinsic_batches_preserve_envelopes() {
    let table = table(metadata(meta_type::<MultiAddress<Account, u32>>()));
    let account = |number: u8| Account::Next(Box::new(Account::Data(vec![number; 3])));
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
    let rows = table.rows(&input, &mut Charge::default()).unwrap();
    assert_eq!(rows.len(), encoded.len());
    let encode = crate::support::extrinsic::encode(&table, rows.as_ref()).unwrap();
    for (row, original) in encoded.iter().enumerate() {
        if let Some(original) = original {
            assert_eq!(encode(row).unwrap(), *original);
        } else {
            assert!(rows.is_null(row));
        }
    }
    for (row, number) in [(3, 7_u8), (4, 11)] {
        let bytes = encode(row).unwrap();
        assert_eq!(
            table.signed_account(&bytes, &mut Charge::default()).unwrap().unwrap(),
            account(number).encode()
        );
    }
    let sliced = rows.slice(3, 5);
    for row in 0..5 {
        assert_eq!(
            crate::support::extrinsic::encode(&table, sliced.as_ref()).unwrap()(row).unwrap(),
            *encoded[row + 3].as_ref().unwrap()
        );
    }
    let mut invalid = input.clone();
    invalid[4] = Some(&[1]);
    let _ = table.rows(&invalid, &mut Charge::default()).unwrap_err();
}

#[test]
fn nested_calls_close_to_runtime_depth() {
    let owner = Arc::new(
        RuntimeMetadataPrefixed::decode_all(&mut &protected("shapes/finney/metadata.scale")[..])
            .unwrap(),
    );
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
    let table = table(RuntimeMetadata::V16(metadata.clone()));
    let calls = shukuzo_core::schema::Schema::new(
        Arc::clone(&owner),
        &crate::support::schema::IDENTITY,
        &[("call", metadata.extrinsic.call_ty.id)],
    )
    .unwrap();
    let nested = |depth: usize| {
        let mut encoded = remark.to_vec();
        encoded.push(0);
        for _ in 0..depth {
            encoded = [batch.as_slice(), &[4], &encoded].concat();
        }
        encoded
    };
    let body = |depth| [&[4_u8][..], &nested(depth)].concat().encode();
    // The walk delimiting a call stops at the runtime's nested call depth.
    assert!(matches!(
        crate::support::decode::column(&calls, 0, &mut nested(257).as_slice()),
        Err(DecodeError::RecursionTooDeep)
    ));
    // A body's call is the rest of the body, read without a walk; encoding walks it.
    let row = table.rows(&[Some(&body(257))], &mut Charge::default()).unwrap();
    assert!(matches!(
        crate::support::extrinsic::encode(&table, row.as_ref()).and_then(|encode| encode(0)),
        Err(EncodeError::InvalidOpaque { source: DecodeError::RecursionTooDeep, .. })
    ));
    for depth in [21, 256] {
        let encoded = nested(depth);
        let mut input = encoded.as_slice();
        let column = crate::support::decode::column(&calls, 0, &mut input).unwrap();
        assert_eq!(input, [0_u8; 0]);
        assert_eq!(crate::outer::members(column.value(), 0).2, encoded);
        let bytes = body(depth);
        let row = table
            .rows(&[Some(&bytes)], &mut Charge::default())
            .map_err(|error| format!("depth {depth}: {error}"))
            .unwrap();
        assert_eq!(
            crate::support::extrinsic::encode(&table, row.as_ref()).unwrap()(0).unwrap(),
            bytes,
            "depth {depth}"
        );
    }
}

#[test]
fn wide_envelope_fits_its_decoded_allocation_budget() {
    const BUDGET: usize = 10 * 1024 * 1024;
    /// An address widened below to 128 variants of 32 fields each.
    #[derive(TypeInfo)]
    #[expect(dead_code, reason = "only the declaration is widened and decoded")]
    enum Wide {
        Template(u64),
    }
    let RuntimeMetadata::V16(mut metadata) = metadata(meta_type::<Wide>()) else {
        panic!("v16 test metadata")
    };
    let address_id = metadata.extrinsic.address_ty.id;
    let address = metadata.types.types.iter_mut().find(|ty| ty.id == address_id).unwrap();
    let TypeDef::Variant(address) = &mut address.ty.type_def else { panic!("address variants") };
    let template = address.variants[0].clone();
    address.variants = (0..128_u8)
        .map(|index| {
            let mut variant = template.clone();
            variant.name = format!("Address{index}");
            variant.index = index;
            variant.fields = (0..32)
                .map(|at| {
                    let mut field = template.fields[0].clone();
                    field.name = Some(format!("arg{at}"));
                    field
                })
                .collect();
            variant
        })
        .collect();
    let table = table(RuntimeMetadata::V16(metadata));
    let mut payload = Preamble::<(), (), ()>::Signed((), (), ()).encode();
    payload.push(0);
    payload.extend([0_u64; 32].encode());
    payload.extend([0_u8; 64].encode());
    payload.extend(0_u16.encode());
    payload.extend(empty().encode());
    let encoded = payload.encode();
    let mut charge = crate::support::decode::limited(BUDGET);
    let row = table.rows(&[Some(&encoded)], &mut charge).unwrap();
    assert_eq!(row.len(), 1);
    assert_eq!(
        crate::support::extrinsic::encode(&table, row.as_ref()).unwrap()(0).unwrap(),
        encoded
    );
    assert!(matches!(
        table.signed_account(&encoded, &mut Charge::default()),
        Err(ExtrinsicError::UnsupportedSignedAddress)
    ));
    assert!(charge.bytes() <= BUDGET);
}

#[test]
fn recursive_signed_accounts_keep_each_rows_bytes_and_metadata() {
    let table = table(metadata(meta_type::<MultiAddress<Account, u32>>()));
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
    let input: Vec<_> = encoded.iter().map(Option::as_deref).collect();
    let raw = signed(MultiAddress::Raw(vec![23; 32]));
    let with_raw: Vec<_> = input.iter().copied().chain([Some(raw.as_slice())]).collect();
    let selection = table.selection(&[vec![5]]).unwrap();

    for refused in [
        table.rows(&with_raw, &mut Charge::default()),
        table.rows_selection(&with_raw, &selection, &mut Charge::default()),
    ] {
        assert!(matches!(refused, Err(ExtrinsicError::UnsupportedSignedAddress)), "{refused:?}");
    }
    let complete = table.rows(&input, &mut Charge::default()).unwrap();
    let selected = table.rows_selection(&input, &selection, &mut Charge::default()).unwrap();
    assert_eq!(selected.as_struct().num_columns(), 1);
    for rows in [complete, selected] {
        assert_eq!(rows.len(), 4);
        assert!(rows.is_null(3));
        let signers = rows.as_struct().column_by_name("signed_account").unwrap().as_struct();
        let bytes = signers.column_by_name("encoded").unwrap().as_binary::<i32>();
        let identities =
            signers.column_by_name("metadata_identity").unwrap().as_fixed_size_binary();
        for (row, expected) in expected.iter().map(Some).chain([None, None]).enumerate() {
            assert_eq!(signers.is_null(row), expected.is_none(), "row {row}");
            if let Some(expected) = expected {
                assert!(bytes.is_valid(row));
                assert!(identities.is_valid(row));
                assert_eq!(bytes.value(row), expected.as_slice());
                assert_eq!(identities.value(row), crate::support::schema::IDENTITY);
            }
        }
    }
}

#[test]
fn extrinsic_allocation_refusals_preserve_the_cause_and_stop_allocating() {
    let table = table(metadata(meta_type::<MultiAddress<Account, u32>>()));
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
    let error = table.rows(&input, &mut external).unwrap_err();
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
    let selection = table.selection(&[vec![5]]).unwrap();
    for selected in [false, true] {
        let run = |input: &[Option<&[u8]>], admit: &mut Charge| {
            if selected {
                table.rows_selection(input, &selection, admit)
            } else {
                table.rows(input, admit)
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
        if !selected {
            assert_eq!(sizes[3] - sizes[2], 3 * (6 + 8) * size_of::<ArrayRef>());
        }
        for (denied, pair) in sizes.windows(2).enumerate() {
            let [prior, next] = *pair else { unreachable!() };
            let seen = Arc::new(AtomicUsize::new(0));
            let calls = Arc::clone(&seen);
            let refused_at = Arc::new(AtomicU64::new(0));
            let allocation = Arc::clone(&refused_at);
            let budget = Arc::new(
                Budget::with_reservation(next.max(1), move |size| {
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

    let signer =
        MultiAddress::<_, u32>::Id(Account::Next(Box::new(Account::Data(vec![7; 32])))).encode();
    let program = shukuzo_core::decode::program::Program::new(table.types(), 0).unwrap();
    for count in [1_usize, 2, 17] {
        let mut charge = crate::support::decode::limited(1_000_000);
        let decoder = program.decoder(count, count * signer.len(), &mut charge).unwrap();
        let mut inputs = vec![signer.as_slice(); count];
        let held = charge.bytes();
        let _other = charge.budget().unwrap().charge(1_000_000 - held).unwrap();
        let before = allocations::thread().unwrap();
        let error = decoder.extend(&mut inputs, &mut charge).unwrap_err();
        let allocated = allocations::thread().unwrap().since(before);
        assert_eq!(charge.bytes(), held);
        assert_eq!(allocated.allocations, 0, "scratch rows {count}");
        assert_eq!(allocated.bytes, 0, "scratch rows {count}");
        assert_eq!(error.kind(), ErrorKind::Exhausted);
        assert!(
            matches!(error, DecodeError::InsufficientMemory { requested } if requested == 3 * count * size_of::<usize>())
        );
    }
}
