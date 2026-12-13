use core::ops::RangeInclusive;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;

use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{Compact, CompactAs, Encode};
use redb::{ReadableDatabase as _, ReadableTable as _, Value as _};
use sc_client_api::backend::NewBlockState;
use scale_info::TypeInfo;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use sp_core::crypto::AccountId32;
use sp_runtime::MultiAddress;
use sp_runtime::generic::Preamble;
use sp_runtime::traits::Hash as _;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;

use crate::file::raw::Presence;
use crate::file::{Kind, Range, Row, Storage};
use crate::import::Occurrence;
use crate::{IndexInput, StoreError};

use super::{
    RuntimeEvent, UnkeyedRuntimeEvent, admission, body, body_row, entry, evented, extraction,
    identity_of, metadata, path, prefixed, row, schema, storage, storage_key,
};

fn event_rows(
    metadata: &crate::runtime::Metadata,
    index: &Entry,
    bytes: &[u8],
) -> Result<Vec<Row>, StoreError> {
    let Entry::Index(path) = index else { unreachable!("an index path") };
    let source = metadata.events().ok_or_else(|| {
        extraction::at_input(10, IndexInput::Event(None), StoreError::MissingEventDeclaration)
    })?;
    let declarations = schema(metadata, index)?.ok_or(StoreError::UnknownIndex { block: 10 })?;
    let (storage, _) = declarations.get(source).unwrap();
    let types = storage
        .types()
        .registry()
        .types
        .iter()
        .filter(|ty| ty.ty.path == *path)
        .map(|ty| ty.id)
        .collect::<BTreeSet<_>>();
    let mut admit = admission();
    let events = extraction::Events::new(storage, &types, &mut admit)?;
    let mut rows = Vec::new();
    assert!(events.values(&types, source, 10, bytes, &mut admit, |row| {
        let presence = if row.value.is_some() { Presence::Present } else { Presence::Absent };
        rows.push(crate::file::raw::presence(row.key, row.block, presence));
        Ok(true)
    })?);
    Ok(rows)
}

#[test]
fn late_event_decode_error_refuses_the_event_source() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = evented::<RuntimeEvent>(false, true, false);
    let alice = [3; 32];
    let bytes = [vec![8, 1, 0, 0], alice.to_vec(), vec![0, 1, 9, 0]].concat();
    assert!(matches!(
        event_rows(&metadata, &index, &bytes),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(Some(1)), cause })
            if matches!(cause.as_ref(), StoreError::InvalidValue(_))
    ));
}

#[test]
fn trailing_event_bytes_refuse_the_event_source() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = evented::<RuntimeEvent>(false, true, false);
    assert!(matches!(
        event_rows(&metadata, &index, &[0, 9]),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(None), cause })
            if matches!(cause.as_ref(), StoreError::InvalidScale(
                shukuzo_core::scale::ScaleError::UnexpectedBytes { count: 1 }
            ))
    ));
}

#[test]
fn malformed_storage_key_refuses_the_region() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let declaration = schema(&metadata(false), &index).unwrap().unwrap();
    let entry = entry("First");
    let (schema, positions) = &declaration[&entry];
    let good = storage_key(&entry, &[1; 32]);
    let bad = storage_key(&entry, &[2; 31]);
    let mut charge = admission();
    assert_eq!(
        extraction::storage_members(schema, positions, &entry, &good, 10, &mut charge)
            .unwrap()
            .len(),
        1
    );
    assert!(matches!(
        extraction::storage_members(schema, positions, &entry, &bad, 10, &mut charge),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Key(key), cause })
            if key.as_ref() == bad && matches!(cause.as_ref(), StoreError::InvalidStorageKey(_))
    ));
}

#[test]
fn a_concat_hash_must_match_the_reversible_bytes() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let declaration = schema(&metadata(false), &index).unwrap().unwrap();
    let entry = entry("Second");
    let (schema, positions) = &declaration[&entry];
    let alice = [3_u8; 32];
    let mut hash = sp_crypto_hashing::twox_64(&alice);
    hash[0] ^= 1;
    let key = storage_key(&entry, &[hash.as_slice(), &alice].concat());
    assert!(matches!(
        extraction::storage_members(schema, positions, &entry, &key, 10, &mut admission()),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Key(found), cause })
            if found.as_ref() == key && matches!(
                cause.as_ref(),
                StoreError::InvalidStorageKey(shukuzo_core::storage::StorageError::HashMismatch {
                    part: 0
                })
            )
    ));
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
struct AccountTopics<E: TypeInfo + 'static> {
    phase: super::Phase,
    event: E,
    topics: Vec<AccountId32>,
}

#[test]
fn an_indexed_value_only_in_topics_has_no_event_posting() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = topic_metadata();
    let account = [3; 32];
    let bytes = [vec![4, 1, 0, 0], account.to_vec(), vec![4], vec![5; 32]].concat();
    assert_eq!(
        event_rows(&metadata, &index, &bytes).unwrap(),
        [row(&account, "Events", &[0, 0, 0], 10, true)]
    );
}

#[derive(CompactAs, Encode, TypeInfo)]
struct Number(u16);

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum NumberEvent {
    Moved(Compact<Number>),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum NumberRuntimeEvent {
    Keys(NumberEvent),
}

#[derive(Encode, TypeInfo)]
struct Nested(Vec<Self>);

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum NestedEvent {
    Moved(Nested),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum NestedRuntimeEvent {
    Keys(NestedEvent),
}

fn with_indexed_key<E: TypeInfo + 'static, K: TypeInfo + 'static>() -> crate::runtime::Metadata {
    let mut metadata = prefixed::<E, K>(false, true, false);
    let RuntimeMetadata::V15(ref mut v15) = metadata.1 else { unreachable!() };
    for entry in &mut v15.pallets[0].storage.as_mut().unwrap().entries[..2] {
        let frame_metadata::v15::StorageEntryType::Map { key, .. } = &mut entry.ty else {
            unreachable!()
        };
        *key = v15.extrinsic.address_ty;
    }
    crate::tests::prepared::decoded(metadata)
}

#[test]
fn a_compact_member_uses_the_plain_key_encoding() {
    let index = Entry::Index(path(Number::type_info()));
    let metadata = with_indexed_key::<NumberRuntimeEvent, Number>();
    for value in [7_u16, 65, 16_384, u16::MAX] {
        let mut bytes = vec![4, 1, 0, 0];
        bytes.extend(Compact(value).encode());
        bytes.push(0);
        assert_eq!(
            event_rows(&metadata, &index, &bytes).unwrap(),
            [row(&value.to_le_bytes(), "Events", &[0, 0, 0], 10, true)]
        );
    }
}

#[test]
fn nested_members_of_the_same_type_are_all_indexed() {
    let index = Entry::Index(path(Nested::type_info()));
    let metadata = with_indexed_key::<NestedRuntimeEvent, Nested>();
    let bytes = [4, 1, 0, 0, 4, 0, 0];
    let rows = event_rows(&metadata, &index, &bytes).unwrap();
    assert_eq!(
        rows,
        [row(&[0], "Events", &[0, 0, 0], 10, true), row(&[4, 0], "Events", &[0, 0, 0], 10, true)]
    );
}

#[test]
fn an_unsupported_event_arm_refuses_the_event_source() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = evented::<UnkeyedRuntimeEvent>(false, true, false);
    assert!(matches!(
        event_rows(&metadata, &index, &[4, 2, 10, 0]),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(Some(0)), cause })
            if matches!(cause.as_ref(), StoreError::UnsupportedEventShape)
    ));
}

#[test]
fn an_ambiguous_event_source_refuses_derivation() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let mut metadata = prefixed::<RuntimeEvent, MultiAddress<AccountId32, u32>>(false, true, false);
    let RuntimeMetadata::V15(ref mut v15) = metadata.1 else { unreachable!() };
    let entries = &mut v15.pallets[0].storage.as_mut().unwrap().entries;
    let mut duplicate = entries.last().unwrap().clone();
    duplicate.name = String::from("DuplicateEvents");
    entries.push(duplicate);
    let metadata = crate::tests::prepared::decoded(metadata);
    assert!(matches!(
        event_rows(&metadata, &index, &[0]),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(None), cause })
            if matches!(cause.as_ref(), StoreError::MissingEventDeclaration)
    ));
}

#[test]
fn an_unmappable_signed_address_refuses_signer_derivation() {
    let (identity, metadata) = identity_of(&metadata(false)).unwrap();
    let table = Table::new(metadata, &identity).unwrap().unwrap();
    let signed = body(Preamble::Signed(MultiAddress::Index(5), [37; 64], ()));
    assert!(matches!(
        extraction::signer(Some(&table), &signed, 19, 3, &mut admission()),
        Err(StoreError::InvalidIndexInput { block: 19, input: IndexInput::Signer(3), cause })
            if matches!(cause.as_ref(), StoreError::InvalidExtrinsic(shukuzo_core::extrinsic::ExtrinsicError::UnsupportedSignedAddress))
    ));
}

#[test]
fn absent_extrinsic_declaration_refuses_signer_derivation() {
    let signed = body(Preamble::Signed(MultiAddress::Id(AccountId32::new([31; 32])), [37; 64], ()));
    assert!(matches!(
        extraction::signer(None, &signed, 19, 3, &mut admission()),
        Err(StoreError::InvalidIndexInput { block: 19, input: IndexInput::Signer(3), cause })
            if matches!(cause.as_ref(), StoreError::UnsupportedMetadata)
    ));
}

#[test]
fn a_broken_signed_envelope_refuses_signer_derivation() {
    let (identity, metadata) = identity_of(&metadata(false)).unwrap();
    let table = Table::new(metadata, &identity).unwrap().unwrap();
    let signed = [12, 0x84, 0, 31];
    assert!(matches!(
        extraction::signer(Some(&table), &signed, 19, 3, &mut admission()),
        Err(StoreError::InvalidIndexInput { block: 19, input: IndexInput::Signer(3), cause })
            if matches!(cause.as_ref(), StoreError::InvalidExtrinsic(shukuzo_core::extrinsic::ExtrinsicError::UnexpectedEnd))
    ));
}

#[test]
fn index_terms_preserve_the_encoded_source_and_ordinal() {
    let account = [31_u8; 32];
    let index = Entry::Index(path(AccountId32::type_info()));
    let (identity, metadata) = identity_of(&metadata(false)).unwrap();
    let table = Arc::new(Table::new(metadata, &identity).unwrap().unwrap());
    let signed = body(Preamble::Signed(MultiAddress::Id(AccountId32::new(account)), [37; 64], ()));
    let signer = body_row(&index, Some(&table), &signed, 19, 64).unwrap().unwrap();
    assert_eq!(signer.key(), [&[0x80][..], &account, &[4, 8, 1, 1]].concat());
    assert_eq!(signer.block, 19);

    let runtime = evented::<RuntimeEvent>(false, true, false);
    let bytes = [vec![4, 1, 0, 0], account.to_vec(), vec![0]].concat();
    let event = event_rows(&runtime, &index, &bytes).unwrap().remove(0);
    let prefix = frame_decode::storage::encode_storage_key_prefix("Keys", "Events");
    assert_eq!(event.key(), [&[0x80][..], &account, &[0], &prefix, &[12, 0, 0, 0]].concat());
    let storage_prefix = frame_decode::storage::encode_storage_key_prefix("Keys", "First");
    let keys = BTreeMap::from([
        (entry("First"), BTreeSet::from([account.to_vec()])),
        (entry("Second"), BTreeSet::new()),
        (entry("Repeated"), BTreeSet::new()),
    ]);
    let declaration = schema(&runtime, &index).unwrap().map(|mut sources| {
        sources.retain(|_, (_, positions)| !positions.is_empty());
        sources
    });
    let storage = storage(
        &Storage::Snapshot(index),
        &(19..=19),
        &[(19..=19, declaration)],
        keys,
        BTreeMap::new(),
        &mut admission(),
    )
    .unwrap()
    .remove(0);
    assert_eq!(
        storage.key(),
        [&[0x80][..], &account, &[0], &storage_prefix, &[0x80], &account].concat()
    );
    let present = crate::file::raw::storage(
        storage.key(),
        19,
        Some(shukuzo_core::merkle::StorageBytes::inline(&[][..])),
        usize::MAX,
    )
    .unwrap();
    let absent = crate::file::raw::storage(storage.key(), 20, None, usize::MAX).unwrap();
    assert_eq!(present.payload(), [1, 0, 0, 0, 0]);
    assert_eq!(absent.payload(), [0]);
}

#[test]
fn index_catalogue_and_packed_bindings_encode_the_revision() {
    use crate::file::packed::{self, Binding, RegionKey};

    let entry = Entry::Index(scale_info::Path { segments: vec!["keys".into(), "T".into()] });
    let genesis = [7_u8; 32];
    let block = 32;
    for (storage, range, tag, role, file_range) in [
        (
            Storage::Changes(entry.clone()),
            Range::Changes(32..=63),
            0,
            5,
            vec![1, 32, 0, 0, 0, 63, 0, 0, 0],
        ),
        (Storage::Snapshot(entry.clone()), Range::Snapshot(32), 1, 6, vec![0, 32, 0, 0, 0]),
    ] {
        let kind = Kind::Storage(storage);
        let keys = (kind.clone(), block);
        assert_eq!(
            <(Kind, u32)>::as_bytes(&keys),
            [11, tag, 5, 8, 16, b'k', b'e', b'y', b's', 4, b'T', 2, 32, 0, 0, 0]
        );
        let binding =
            Binding { chain: genesis.into(), kind: packed::Kind::of(&kind), range: range.clone() };
        assert_eq!(
            binding.bytes(32),
            [&genesis[..], &[5, 2], &file_range, &[32, 0, 0, 0]].concat()
        );
        assert_eq!(
            RegionKey::of(&kind, &range).encode(),
            [1, 5, 8, 16, b'k', b'e', b'y', b's', 4, b'T', role, 32, 0, 0, 0]
        );
    }
}

#[test]
fn a_concat_part_outside_the_selection_still_has_its_hash_checked() {
    let mut metadata = prefixed::<RuntimeEvent, MultiAddress<AccountId32, u32>>(false, true, false);
    let RuntimeMetadata::V15(ref mut v15) = metadata.1 else { unreachable!() };
    let entries = &mut v15.pallets[0].storage.as_mut().unwrap().entries;
    let frame_metadata::v15::StorageEntryType::Map { hashers, .. } = &mut entries[2].ty else {
        unreachable!()
    };
    hashers[1] = frame_metadata::v15::StorageHasher::Twox64Concat;
    let metadata = crate::tests::prepared::decoded(metadata);
    let index = Entry::Index(path(AccountId32::type_info()));
    let sources = schema(&metadata, &index).unwrap().unwrap();
    let entry = entry("Repeated");
    let (schema, _) = &sources[&entry];
    let alice = [3_u8; 32];
    let bob = [5_u8; 32];
    let mut hash = sp_crypto_hashing::twox_64(&bob);
    let key = storage_key(&entry, &[alice.as_slice(), &hash, &bob].concat());
    let members =
        extraction::storage_members(schema, &[0], &entry, &key, 10, &mut admission()).unwrap();
    assert_eq!(members.iter().map(|(_, value)| *value).collect::<Vec<_>>(), [alice.as_slice()]);
    hash[0] ^= 1;
    let bad_key = storage_key(&entry, &[alice.as_slice(), &hash, &bob].concat());
    assert!(matches!(
        extraction::storage_members(schema, &[0], &entry, &bad_key, 10, &mut admission()),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Key(found), cause })
            if found.as_ref() == bad_key && matches!(cause.as_ref(),
                StoreError::InvalidStorageKey(shukuzo_core::storage::StorageError::HashMismatch { part: 1 })
            )
    ));
}

#[test]
fn an_untouched_key_has_the_members_each_declaration_gives_it() {
    let account = [19_u8; 32];
    let entry = entry("First");
    let key = storage_key(&entry, &account);
    let before = metadata(false);
    let after = metadata(true);
    let index = Entry::Index(path(AccountId32::type_info()));
    for (metadata, point, present) in [(&before, 0, true), (&after, 1, false)] {
        let declarations = schema(metadata, &index).unwrap().unwrap();
        let members = declarations
            .get(&entry)
            .map(|(declared, positions)| {
                extraction::storage_members(
                    declared,
                    positions,
                    &entry,
                    &key,
                    point,
                    &mut admission(),
                )
                .unwrap()
            })
            .unwrap_or_default();
        assert_eq!(
            members.iter().map(|(_, member)| *member).collect::<Vec<_>>(),
            if present { vec![account.as_slice()] } else { Vec::new() }
        );
    }
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum TextEvent {
    Written(AccountId32, String),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum TextRuntimeEvent {
    Keys(TextEvent),
}

#[test]
fn a_nonindexed_payload_field_must_also_decode() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = evented::<TextRuntimeEvent>(false, true, false);
    let account = [3_u8; 32];
    let bytes = [vec![4, 1, 0, 0], account.to_vec(), vec![4, 0xFF, 0]].concat();
    assert!(matches!(
        event_rows(&metadata, &index, &bytes),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(Some(0)), cause })
            if matches!(cause.as_ref(), StoreError::InvalidValue(_))
    ));
}

fn topic_metadata() -> crate::runtime::Metadata {
    let mut metadata = prefixed::<RuntimeEvent, AccountTopics<RuntimeEvent>>(false, true, false);
    let RuntimeMetadata::V15(ref mut v15) = metadata.1 else { unreachable!() };
    let topics = v15.extrinsic.address_ty;
    let registry = &mut v15.types;
    let event_record = registry
        .types
        .iter_mut()
        .find_map(|ty| {
            if ty.id != topics.id {
                return None;
            }
            let scale_info::TypeDef::Composite(record) = &ty.ty.type_def else { return None };
            Some(record.fields[2].ty)
        })
        .unwrap();
    let records = v15.pallets[0].storage.as_ref().unwrap().entries[4].ty.clone();
    let frame_metadata::v15::StorageEntryType::Plain(records) = records else { unreachable!() };
    let Some(scale_info::TypeDef::Sequence(records)) =
        registry.resolve(records.id).map(|ty| &ty.type_def)
    else {
        unreachable!()
    };
    let id = records.type_param.id;
    let scale_info::TypeDef::Composite(record) = &mut registry.types[id as usize].ty.type_def
    else {
        unreachable!()
    };
    record.fields[2].ty = event_record;
    crate::tests::prepared::decoded(metadata)
}

fn prepared_rows(
    metadata: &crate::runtime::Metadata,
    entry: &Entry,
    occurrence: Occurrence,
    key: &[u8],
    value: &[u8],
    member: &[u8],
) -> Result<Vec<Row>, StoreError> {
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_core::scale::decode_all(&metadata.original().encode())?,
    );
    let mut chain =
        crate::store::tests::Signed::bootstrapped(vec![(None, vec![(CODE.to_vec(), Some(code))])]);
    chain.headers[0].number = 1;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let parent =
        shukuzo_test_support::history::child(&chain.headers[0], chain.headers[0].state_root);
    crate::store::tests::import(&store, &parent, Vec::new(), Vec::new(), NewBlockState::Final)?;
    let (header, writes) = chain.child(&store, &parent, (key, value.to_vec()), &[]);
    crate::store::tests::import(&store, &header, writes, Vec::new(), NewBlockState::Final)?;
    store.close_all()?;
    let head = store.finalized(None)?.unwrap();
    assert_eq!(head.header().number, 3);
    let blocks = 3..=3;
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let history = Arc::new(store.history(
        &head,
        &[crate::import::Requested {
            entries: Some(BTreeSet::from([entry.clone()])),
            blocks: blocks.clone(),
        }],
        Some(&budget),
    )?);
    let expected = occurrence.entry(entry)?;
    let pinned =
        store.prepare_lookup(history, entry.clone(), occurrence, blocks, &[&[]], &budget, &|| true);
    if pinned.is_err() {
        let physical = Kind::Storage(Storage::Changes(expected));
        let published = store.core().published.load_full();
        assert!(!published.published.catalogue.contains_key(&(physical, 3)));
        return pinned.map(|_| unreachable!());
    }
    let pinned = pinned.unwrap();
    assert!(pinned.files().all(|(kind, _)| kind == &Storage::Changes(expected.clone())));
    let mut charge = Charge::default();
    if member.len() == size_of::<AccountId32>() {
        let value =
            arrow::array::FixedSizeBinaryArray::try_from_iter(core::iter::once(member)).unwrap();
        assert_eq!(
            pinned.prefixes(occurrence, 3, &value, 0, &mut charge)?,
            [None, Some(member.encode())]
        );
    }
    let prefix = member.encode();
    pinned.rows(&prefix, 4, &mut charge, &|| true)?.collect()
}

#[test]
fn prepared_lookup_finds_a_valid_event() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = evented::<RuntimeEvent>(false, true, false);
    let key = storage_key(&entry("Events"), &[]);
    let alice = [3_u8; 32];
    let valid = [vec![4, 1, 0, 0], alice.to_vec(), vec![0]].concat();
    let rows = prepared_rows(&metadata, &index, Occurrence::Events, &key, &valid, &alice).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key(), row(&alice, "Events", &[0, 0, 0], 3, true).key());
    assert_eq!(rows[0].block, 3);
}

#[test]
fn prepared_lookup_refuses_a_late_event_error_even_for_a_no_hit_value() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = evented::<RuntimeEvent>(false, true, false);
    let key = storage_key(&entry("Events"), &[]);
    let alice = [3_u8; 32];
    let bytes = [vec![8, 1, 0, 0], alice.to_vec(), vec![0, 1, 9, 0]].concat();
    let hit = prepared_rows(&metadata, &index, Occurrence::Events, &key, &bytes, &alice);
    let miss = prepared_rows(&metadata, &index, Occurrence::Events, &key, &bytes, &[5; 32]);
    for refused in [hit, miss] {
        assert!(
            matches!(refused, Err(StoreError::InvalidIndexInput { block: 3, .. })),
            "{refused:?}"
        );
    }
}

#[test]
fn prepared_lookup_refuses_a_malformed_key() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = metadata(false);
    let key = storage_key(&entry("First"), &[3; 31]);
    let result =
        prepared_rows(&metadata, &index, Occurrence::Keys, &key, &0_u32.encode(), &[3; 32]);
    assert!(matches!(result, Err(StoreError::InvalidIndexInput { block: 3, .. })), "{result:?}");
}

#[test]
fn prepared_lookup_refuses_a_bad_concat_hash() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = metadata(false);
    let alice = [3_u8; 32];
    let mut hash = sp_crypto_hashing::twox_64(&alice);
    hash[0] ^= 1;
    let key = storage_key(&entry("Second"), &[hash.as_slice(), &alice].concat());
    let result = prepared_rows(&metadata, &index, Occurrence::Keys, &key, &0_u32.encode(), &alice);
    assert!(matches!(result, Err(StoreError::InvalidIndexInput { block: 3, .. })), "{result:?}");
}

#[test]
fn prepared_lookup_excludes_topics() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = topic_metadata();
    let key = storage_key(&entry("Events"), &[]);
    let alice = [3_u8; 32];
    let bob = [5_u8; 32];
    let bytes = [vec![4, 1, 0, 0], alice.to_vec(), vec![4], bob.to_vec()].concat();
    assert_eq!(
        prepared_rows(&metadata, &index, Occurrence::Events, &key, &bytes, &alice).unwrap().len(),
        1
    );
    let rows = prepared_rows(&metadata, &index, Occurrence::Events, &key, &bytes, &bob).unwrap();
    assert!(rows.is_empty(), "{rows:?}");
}

#[test]
fn prepared_lookup_matches_plain_and_compact_members() {
    let metadata = with_indexed_key::<NumberRuntimeEvent, Number>();
    let index = Entry::Index(path(Number::type_info()));
    let key = storage_key(&entry("Events"), &[]);
    let bytes = [4, 1, 0, 0, 28, 0];
    let rows = prepared_rows(&metadata, &index, Occurrence::Events, &key, &bytes, &[7, 0]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key(), row(&[7, 0], "Events", &[0, 0, 0], 3, true).key());
}

#[test]
fn prepared_lookup_matches_nested_members() {
    let metadata = with_indexed_key::<NestedRuntimeEvent, Nested>();
    let index = Entry::Index(path(Nested::type_info()));
    let key = storage_key(&entry("Events"), &[]);
    let bytes = [4, 1, 0, 0, 4, 0, 0];
    let rows = prepared_rows(&metadata, &index, Occurrence::Events, &key, &bytes, &[0]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key(), row(&[0], "Events", &[0, 0, 0], 3, true).key());
}

fn open_chunk_source(
    directory: &Path,
    bad: Option<u8>,
    create: bool,
) -> (Arc<crate::Store>, Entry) {
    let metadata = evented::<RuntimeEvent>(false, true, false);
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_core::scale::decode_all(&metadata.original().encode()).unwrap(),
    );
    let mut chain =
        crate::store::tests::Signed::bootstrapped(vec![(None, vec![(CODE.to_vec(), Some(code))])]);
    chain.headers[0].number = 1;
    let index = Entry::Index(path(AccountId32::type_info()));
    if !create {
        return (chain.reopen_pruned(directory, crate::pruning::Pruning::default()), index);
    }
    let store = chain.open(directory, None);
    let mut parent = chain.headers[0].clone();
    let key = storage_key(&entry("Events"), &[]);
    for number in 2_u8..=35 {
        let account = [number; 32];
        let record = [vec![1, 0, 0], account.to_vec(), vec![0]].concat();
        let count = if number == 32 && bad.is_some() { crate::file::PAGE_ROWS + 1 } else { 1 };
        let mut value = Compact(count).encode();
        for _ in 0..count {
            value.extend_from_slice(&record);
        }
        if bad == Some(number) {
            value.push(0xFF);
        }
        let (header, changed) = chain.child(&store, &parent, (&key, value), &[]);
        crate::store::tests::import(&store, &header, changed, Vec::new(), NewBlockState::Final)
            .unwrap();
        parent = header;
        if number == 31 {
            store.close_all().unwrap();
        }
    }
    (store, index)
}

/// The catalogue keys of `index`'s files of `occurrences` in the closed range.
fn closed_keys(
    store: &crate::Store,
    index: &Entry,
    occurrences: &[Occurrence],
) -> Vec<(Kind, u32)> {
    let published = store.core().facts();
    let mut keys = Vec::new();
    for &occurrence in occurrences {
        let path = occurrence.entry(index).unwrap();
        let kind = Kind::Storage(Storage::Changes(path));
        let closed = published.catalogue.range(&kind, ..=31).map(|(key, _)| key.clone());
        let before = keys.len();
        keys.extend(closed);
        assert_ne!(keys.len(), before, "closing wrote no {occurrence:?} file");
    }
    keys
}

/// Removes the files `keys` name from the catalogue, as damage or a version before 6 leaves a
/// closed range.
fn forget(store: &crate::Store, keys: &[(Kind, u32)]) {
    let mut published = store.core().facts();
    let write = store.core().db.begin_write().unwrap();
    let mut table = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
    for key in keys {
        assert!(table.remove(key).unwrap().is_some());
        published.remove(key);
    }
    drop(table);
    store.commit_flushed(write, published).unwrap();
}

/// An index file's catalogue key, blocks and logical writes.
type IndexFile = ((Kind, u32), (u32, u32), crate::file::LogicalWrites);

/// Each index file of `logical` the catalogue holds.
fn index_files(store: &crate::Store, logical: &Entry) -> Vec<IndexFile> {
    let published = store.core().published.load_full();
    let mut files = Vec::new();
    for occurrence in Occurrence::ALL {
        let physical = occurrence.entry(logical).unwrap();
        let kinds = [Storage::Snapshot(physical.clone()), Storage::Changes(physical)];
        for kind in kinds.map(Kind::Storage) {
            for (key, row) in published.published.catalogue.range(&kind, ..) {
                let record = row.record();
                files.push((
                    key.clone(),
                    record.range.blocks().into_inner(),
                    record.writes.clone(),
                ));
            }
        }
    }
    files
}

/// Every path under `directory`, directories included.
fn listing(directory: &Path) -> BTreeSet<std::path::PathBuf> {
    let mut found = BTreeSet::new();
    let mut unread = vec![directory.to_path_buf()];
    while let Some(next) = unread.pop() {
        for row in std::fs::read_dir(next).unwrap() {
            let row = row.unwrap();
            if row.file_type().unwrap().is_dir() {
                unread.push(row.path());
            }
            let _ = found.insert(row.path());
        }
    }
    found
}

/// Derives the index files closing wants that the store lacks, as closing a validated range does.
fn fill(store: &Arc<crate::Store>) -> Result<(), StoreError> {
    let _closing_guard = store.closing().lock();
    crate::import::index::fill::fill(store, &(0..=u32::MAX))
}

/// The first block the fill after an upgrade has not reached.
fn unfilled(store: &crate::Store) -> Option<u32> {
    crate::import::index::fill::mark(&store.core().published.load_full()).unwrap()
}

/// Runs the fill after an upgrade to its end, a unit a step after closing, as the closing worker
/// does.
fn filled(store: &Arc<crate::Store>) {
    store.close_all().unwrap();
    while store.fill().unwrap().is_some() {}
    assert_eq!(unfilled(store), None);
}

fn chunk_history(store: &Arc<crate::Store>, entry: &Entry) -> Arc<crate::import::History> {
    let head = store.finalized(None).unwrap().unwrap();
    Arc::new(
        store
            .history(
                &head,
                &[crate::import::Requested {
                    entries: Some(BTreeSet::from([entry.clone()])),
                    blocks: 31..=35,
                }],
                None,
            )
            .unwrap(),
    )
}

fn ready_chunks(store: &crate::Store, logical: &Entry) -> Vec<(u32, u32)> {
    let physical = Occurrence::Events.entry(logical).unwrap();
    let kind = Kind::Storage(Storage::Changes(physical));
    let published = store.core().published.load_full();
    published
        .published
        .catalogue
        .range(&kind, ..)
        .map(|(_, row)| row.record().range.blocks().into_inner())
        .collect()
}

fn lookup(
    store: &Arc<crate::Store>,
    history: &Arc<crate::import::History>,
    index: &Entry,
    occurrence: Occurrence,
    budget: &Arc<Budget>,
    active: &dyn Fn() -> bool,
) -> Result<crate::import::Index, StoreError> {
    store.prepare_lookup(
        Arc::clone(history),
        index.clone(),
        occurrence,
        31..=35,
        &[&[]],
        budget,
        active,
    )
}

fn all_rows(index: &crate::import::Index) -> usize {
    index.rows(&[], 5, &mut admission(), &|| true).unwrap().map(Result::unwrap).count()
}

#[test]
fn a_later_source_error_refuses_the_open_blocks_and_keeps_the_closed_range() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), Some(35), true);
    let before = store.revision();
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let error =
        lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap_err();
    assert!(matches!(error, StoreError::InvalidIndexInput { block: 35, .. }), "{error}");
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), before);
    let signers = lookup(&store, &history, &index, Occurrence::Signers, &budget, &|| true).unwrap();
    assert!(signers.rows(&[], 0, &mut admission(), &|| true).unwrap().next().is_none());
}

/// A closed range whose index file the catalogue lacks, though its derivation succeeds, is
/// damage, and the lookup that finds it writes nothing.
#[test]
fn a_closed_range_without_its_index_file_is_damage() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    forget(&store, &closed_keys(&store, &index, &[Occurrence::Events, Occurrence::Signers]));
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let (files, revision, held) =
        (listing(directory.path()), store.revision(), index_files(&store, &index));
    for occurrence in [Occurrence::Events, Occurrence::Signers] {
        let error = lookup(&store, &history, &index, occurrence, &budget, &|| true).unwrap_err();
        assert!(matches!(error, StoreError::MissingRecord), "{occurrence:?}: {error}");
        assert_eq!(error.kind(), crate::ErrorKind::Damaged);
    }
    assert_eq!(listing(directory.path()), files);
    assert_eq!(store.revision(), revision);
    assert_eq!(index_files(&store, &index), held);
}

/// A range whose index file closing refused has none after the upgrade either: a lookup over it
/// returns the derivation's refusal, before the fill and after it, which passes the range and so
/// reaches its end. Before the fill the lookup publishes, as a fill step does, the Keys snapshot
/// at the first history point and the range's other files, which the upgrade forgot.
#[test]
fn a_range_closing_refused_keeps_its_refusal_through_the_upgrade() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), Some(20), true);
    assert_eq!(ready_chunks(&store, &index), []);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let refused = |store: &Arc<crate::Store>| {
        let history = chunk_history(store, &index);
        let error =
            lookup(store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap_err();
        assert!(matches!(error, StoreError::InvalidIndexInput { block: 20, .. }), "{error}");
    };
    let (files, revision) = (listing(directory.path()), store.revision());
    refused(&store);
    assert_eq!(listing(directory.path()), files);
    assert_eq!(store.revision(), revision);
    record_version(&store, crate::format::DECLARED);
    drop(store);
    let (store, index) = open_chunk_source(directory.path(), None, false);
    assert_eq!(unfilled(&store), Some(0));
    let revision = store.revision();
    refused(&store);
    assert_eq!((ready_chunks(&store, &index), store.revision()), (Vec::new(), revision + 2));
    filled(&store);
    assert_eq!(ready_chunks(&store, &index), []);
    refused(&store);
}

/// A version 6 store whose closed range lacks the index files closing writes has them once the fill
/// after its open ends, as closing wrote them, and a second open does no work.
#[test]
fn an_earlier_version_derives_the_index_files_of_its_closed_ranges_after_open() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    let closed = index_files(&store, &index);
    drop(store);
    // An open gives the rows of one kind naming one file and range one record, which holds all
    // of their logical writes.
    let (store, index) = open_chunk_source(directory.path(), None, false);
    let reopened = index_files(&store, &index);
    forget(&store, &closed_keys(&store, &index, &Occurrence::ALL));
    assert_eq!(ready_chunks(&store, &index), []);
    record_version(&store, crate::format::DECLARED);
    drop(store);
    let (store, index) = open_chunk_source(directory.path(), None, false);
    assert_eq!((ready_chunks(&store, &index), unfilled(&store)), (Vec::new(), Some(0)));
    filled(&store);
    assert_eq!(index_files(&store, &index), closed);
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
    assert_eq!(all_rows(&pinned), 5);
    let (files, revision) = (listing(directory.path()), store.revision());
    drop((pinned, history, store));
    let (store, index) = open_chunk_source(directory.path(), None, false);
    assert_eq!(store.revision(), revision);
    assert_eq!(index_files(&store, &index), reopened);
    // reason: an open empties the scratch directory the upgrade's writes left, and adds nothing.
    assert!(listing(directory.path()).is_subset(&files));
}

/// A version 7 store, whose chain row holds index alias groups, keeps its row in this binary's
/// form and forgets on open every index file the fill derives again, and once the fill after the
/// open ends holds byte for byte the files closing writes: genesis's in its own file, then one
/// file for each closed range.
#[test]
fn an_upgrade_from_version_7_derives_its_index_files_again() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (document, index) = genesis_chain();
    let store = genesis_open(directory.path(), &document);
    let chain = crate::store::tests::Signed::new();
    let key = storage_key(&entry("Events"), &[]);
    let mut parent = store.chain().genesis().clone();
    for number in 1_u8..=63 {
        let record = [vec![1, 0, 0], [number; 32].to_vec(), vec![0]].concat();
        let value = [Compact(1_u32).encode(), record].concat();
        let (header, changed) = chain.child(&store, &parent, (&key, value), &[]);
        crate::store::tests::import(&store, &header, changed, Vec::new(), NewBlockState::Final)
            .unwrap();
        store.close_all().unwrap();
        parent = header;
    }
    let held = catalogued(&store);
    let events = Kind::Storage(Storage::Changes(Occurrence::Events.entry(&index).unwrap()));
    let file = |from| held.iter().find(|(key, _)| *key == (events.clone(), from)).unwrap();
    assert_ne!(file(0).1.file.hash(), file(1).1.file.hash(), "{held:?}");
    record_metadata(&store, 0, 7);
    let kept = chain_row(&store);
    drop(store);
    let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
    let group = BTreeSet::from([
        scale_info::Path::<scale_info::form::PortableForm> {
            segments: vec!["a".into(), "Key".into()],
        },
        scale_info::Path { segments: vec!["b".into(), "Key".into()] },
    ]);
    let write = db.begin_write().unwrap();
    crate::testing::of_earlier_inputs(&write, &[group]);
    write.commit().unwrap();
    drop(db);
    let store = genesis_open(directory.path(), &document);
    assert_eq!(chain_row(&store), kept);
    let version = crate::store::metadata_row(store.core().published.load().metadata().unwrap(), 0);
    assert_eq!((version.unwrap(), unfilled(&store)), (Some(crate::format::STORE), Some(0)));
    assert!(catalogued(&store).iter().all(|((kind, _), _)| kind.derived().is_none()));
    filled(&store);
    assert_eq!(catalogued(&store), held);
}

/// The chain row `store` keeps.
fn chain_row(store: &crate::Store) -> Vec<u8> {
    let read = store.core().db.begin_read().unwrap();
    let table = read.open_table(crate::store::CHAIN).unwrap();
    table.get(0).unwrap().unwrap().value().to_vec()
}

/// Each catalogued region with its record.
fn catalogued(store: &crate::Store) -> Vec<((Kind, u32), crate::file::Record)> {
    let read = store.core().db.begin_read().unwrap();
    let table = read.open_table(crate::store::FILES).unwrap();
    let rows = table.iter().unwrap();
    rows.map(|row| row.map(|(key, record)| (key.value(), record.value())).unwrap()).collect()
}

/// The fill writes a closed range's Index file as its closing wrote it, byte for byte.
#[test]
fn a_filled_range_has_the_index_file_its_closing_wrote() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    let events = closed_keys(&store, &index, &[Occurrence::Events]);
    let held = catalogued(&store);
    let file = held.iter().find(|(key, _)| *key == events[0]).unwrap().1.file.hash();
    let written: Vec<_> =
        held.into_iter().filter(|(_, record)| record.file.hash() == file).collect();
    assert!(written.len() > 1, "{written:?}");
    forget(&store, &written.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>());
    fill(&store).unwrap();
    let filled = catalogued(&store).into_iter().filter(|(_, record)| record.file.hash() == file);
    assert_eq!(filled.collect::<Vec<_>>(), written);
}

#[test]
fn a_derive_error_fails_the_fill_and_the_next_fill_derives() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    forget(&store, &closed_keys(&store, &index, &[Occurrence::Events]));
    let before = store.revision();
    store.inject(crate::store::Site::Derive, || {});
    let error = fill(&store).unwrap_err();
    assert!(matches!(error, StoreError::Read(_)), "{error}");
    assert_eq!(error.kind(), crate::ErrorKind::Backend);
    assert_eq!(ready_chunks(&store, &index), []);
    assert_eq!(store.revision(), before);
    fill(&store).unwrap();
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), before + 1);
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
    assert_eq!(all_rows(&pinned), 5);
}

/// Records `version`, one before [`crate::format::INPUTS`], as the store's, with the chain row in
/// the form its binary wrote.
fn record_version(store: &crate::Store, version: u32) {
    let write = store.core().db.begin_write().unwrap();
    let _ = write.open_table(crate::store::METADATA).unwrap().insert(0, version).unwrap();
    crate::testing::of_earlier_inputs(&write, &[]);
    store.commit_flushed(write, store.core().facts()).unwrap();
}

/// Records `value` under the metadata `key`, as an execution's history head or validated prefix.
fn record_metadata(store: &crate::Store, key: u8, value: u32) {
    let write = store.core().db.begin_write().unwrap();
    let _ = write.open_table(crate::store::METADATA).unwrap().insert(key, value).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
}

#[test]
fn an_unvalidated_range_is_unavailable_until_validation_reaches_it() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    forget(&store, &closed_keys(&store, &index, &[Occurrence::Events]));
    record_metadata(&store, crate::store::HISTORY_HEAD, 33);
    assert_eq!(store.core().published.load().published.unvalidated, Some(0..=32));
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let waiting = store.revision();
    let error =
        lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Unavailable, "{error}");
    fill(&store).unwrap();
    assert_eq!(ready_chunks(&store, &index), []);
    assert_eq!(store.revision(), waiting);
    let write = store.core().db.begin_write().unwrap();
    let _ = write.open_table(crate::execution::EXECUTED).unwrap().insert(0, 32).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    store.refresh_validated().unwrap();
    assert_eq!(store.core().published.load().published.unvalidated, None);
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
    assert_eq!(all_rows(&pinned), 5);
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum PairEvent {
    Moved(AccountId32),
    Counted(Number),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum PairRuntimeEvent {
    Keys(PairEvent),
}

/// Metadata declaring an `AccountId32` index over `First`, `Second` and `Repeated` and a `Number`
/// index over `Numbered` and `Renumbered`.
fn paired() -> frame_metadata::RuntimeMetadataPrefixed {
    let mut metadata = prefixed::<PairRuntimeEvent, Number>(false, true, false);
    let RuntimeMetadata::V15(ref mut v15) = metadata.1 else { unreachable!() };
    let number = v15.extrinsic.address_ty;
    let entries = &mut v15.pallets[0].storage.as_mut().unwrap().entries;
    for name in ["Numbered", "Renumbered"] {
        let mut keyed = entries[1].clone();
        keyed.name = name.into();
        let frame_metadata::v15::StorageEntryType::Map { key, .. } = &mut keyed.ty else {
            unreachable!()
        };
        *key = number;
        entries.push(keyed);
    }
    metadata
}

/// A store keeping the last 40 states, whose four accounts each block writes again, reads its
/// indices from the pruning floor, above its first history point, through the Keys snapshot
/// pruning kept below the floor. A version 6 store without its index files has the Keys snapshot
/// at the floor once the fill after the upgrade ends, from which an index proof of the block after
/// it verifies against the chain's roots.
#[test]
fn an_upgrade_derives_the_keys_snapshot_at_the_pruning_floor() {
    let directory = shukuzo_test_utils::directory::scratch();
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, paired());
    let mut chain =
        crate::store::tests::Signed::bootstrapped(vec![(None, vec![(CODE.to_vec(), Some(code))])]);
    chain.headers[0].number = 1;
    let window = core::num::NonZeroU32::new(40);
    let pruning = crate::pruning::Pruning { states: window, blocks: window };
    let store = chain.open_pruned(directory.path(), pruning.clone());
    let mut parent = chain.headers[0].clone();
    let mut held = Vec::new();
    for number in 2_u8..=95 {
        let key = storage_key(&entry("First"), &[number % 4; 32]);
        let change = (key.as_slice(), u32::from(number).encode());
        let (header, changed) = chain.child(&store, &parent, change, &[]);
        crate::store::tests::import(&store, &header, changed, Vec::new(), NewBlockState::Best)
            .unwrap();
        parent = header.clone();
        held.push(header);
        if number % 32 == 31 {
            let route: Vec<_> = held.iter().collect();
            crate::store::tests::finalize(&store, &route, chain.justify(&parent), Vec::new())
                .unwrap();
            held.clear();
            store.close_all().unwrap();
        }
    }
    let floor = store.core().facts().first_kept;
    assert!(floor > store.first_history_point().unwrap(), "{floor}");
    let index = Entry::Index(path(AccountId32::type_info()));
    let snapshot =
        (Kind::Storage(Storage::Snapshot(Occurrence::Keys.entry(&index).unwrap())), floor);
    let held = index_files(&store, &index);
    assert!(held.iter().all(|(key, _, _)| *key != snapshot), "{held:?}");
    forget(&store, &held.into_iter().map(|(key, _, _)| key).collect::<Vec<_>>());
    record_version(&store, crate::format::DECLARED);
    drop(store);
    let store = chain.reopen_pruned(directory.path(), pruning);
    filled(&store);
    let held = index_files(&store, &index);
    assert!(held.iter().any(|(key, _, _)| *key == snapshot), "{held:?}");
    let budget = crate::store::tests::budget();
    let indices = BTreeSet::from([index]);
    let proof = crate::proof::produce::interval(&store, floor + 1..=floor + 1, &indices, None);
    let _ = proof.unwrap().verify(store.chain(), &budget).unwrap();
}

/// A store whose blocks from 2 through `last` each emit one event of each index of [`paired`],
/// closed at each file range end.
fn paired_store(directory: &Path, last: u8) -> Arc<crate::Store> {
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, paired());
    let mut chain =
        crate::store::tests::Signed::bootstrapped(vec![(None, vec![(CODE.to_vec(), Some(code))])]);
    chain.headers[0].number = 1;
    let store = chain.open(directory, None);
    let mut parent = chain.headers[0].clone();
    let key = storage_key(&entry("Events"), &[]);
    for number in 2_u8..=last {
        let records = [
            [vec![1, 0, 0], [number; 32].to_vec(), vec![0]].concat(),
            [vec![1, 0, 1], u16::from(number).to_le_bytes().to_vec(), vec![0]].concat(),
        ];
        let value = [Compact(2_u32).encode(), records.concat()].concat();
        let (header, changed) = chain.child(&store, &parent, (key.as_slice(), value), &[]);
        crate::store::tests::import(&store, &header, changed, Vec::new(), NewBlockState::Final)
            .unwrap();
        parent = header;
        if number % 32 == 31 {
            store.close_all().unwrap();
        }
    }
    store
}

/// A fill stopped within a range resumes at its mark: the next step writes that range's Index file
/// and removes the mark in one commit, rewriting nothing of the range before it, so the files are
/// those closing wrote.
#[test]
fn an_interrupted_fill_resumes_at_its_mark_and_rewrites_nothing_below() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = paired_store(directory.path(), 66);
    let held = catalogued(&store);
    let mut files = BTreeSet::new();
    for index in [AccountId32::type_info(), Number::type_info()].map(|ty| Entry::Index(path(ty))) {
        for occurrence in Occurrence::ALL {
            let physical = occurrence.entry(&index).unwrap();
            let kind = Kind::Storage(Storage::Changes(physical));
            let changes = held.iter().filter(|((held, _), _)| *held == kind);
            files.extend(changes.map(|(_, record)| record.file.hash()));
        }
    }
    let written: Vec<_> =
        held.into_iter().filter(|(_, record)| files.contains(&record.file.hash())).collect();
    assert_eq!(files.len(), 2, "one Index file for each closed range: {written:?}");
    forget(&store, &written.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>());
    record_metadata(&store, crate::store::UNFILLED, 0);
    store.close_all().unwrap();
    assert_eq!(store.fill().unwrap(), Some(32..=63));
    assert_eq!(unfilled(&store), Some(32));
    store.inject(crate::store::Site::Derive, || {});
    let _ = store.fill().unwrap_err();
    assert_eq!(unfilled(&store), Some(32));
    let revision = store.revision();
    assert_eq!(store.fill().unwrap(), None);
    assert_eq!((store.revision(), unfilled(&store)), (revision + 1, None));
    let filled =
        catalogued(&store).into_iter().filter(|(_, record)| files.contains(&record.file.hash()));
    assert_eq!(filled.collect::<Vec<_>>(), written);
}

/// A fill takes no step while closing has work, here the drain of the blocks committed after the
/// last closing, and steps once closing has done it.
#[test]
fn no_fill_step_runs_while_closing_has_work() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = paired_store(directory.path(), 66);
    record_metadata(&store, crate::store::UNFILLED, 0);
    let (files, revision) = (listing(directory.path()), store.revision());
    assert_eq!((store.fill().unwrap(), unfilled(&store)), (None, Some(0)));
    assert_eq!((listing(directory.path()), store.revision()), (files, revision));
    store.close_all().unwrap();
    assert_eq!((store.fill().unwrap(), unfilled(&store)), (Some(32..=63), Some(32)));
}

/// The Events lookup of the `AccountId32` index over `blocks` at the finalized head.
fn events_at(
    store: &Arc<crate::Store>,
    blocks: RangeInclusive<u32>,
) -> Result<crate::import::Index, StoreError> {
    let index = Entry::Index(path(AccountId32::type_info()));
    let head = store.finalized(None).unwrap().unwrap();
    let requested =
        crate::import::Requested { entries: Some(BTreeSet::from([index.clone()])), blocks };
    let blocks = requested.blocks.clone();
    let history = store.history(&head, &[requested], None)?;
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    store.prepare_lookup(
        Arc::new(history),
        index,
        Occurrence::Events,
        blocks,
        &[&[]],
        &budget,
        &|| true,
    )
}

/// While the fill after an upgrade has not reached block 32, a lookup lacking an index file at or
/// above it derives and publishes the file, as version 6 did, and one lacking a file below it
/// finds damage and writes nothing.
#[test]
fn a_lookup_derives_a_missing_file_from_the_mark_and_finds_one_below_it_damaged() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = paired_store(directory.path(), 98);
    let index = Entry::Index(path(AccountId32::type_info()));
    let physical = Occurrence::Events.entry(&index).unwrap();
    let events = Kind::Storage(Storage::Changes(physical));
    let catalogue = store.core().facts().catalogue;
    let keys: Vec<_> = catalogue.range(&events, ..).map(|(key, _)| key.clone()).collect();
    assert_eq!(keys.len(), 3, "{keys:?}");
    forget(&store, &keys);
    record_metadata(&store, crate::store::UNFILLED, 32);
    let (files, revision) = (listing(directory.path()), store.revision());
    let error = events_at(&store, 10..=12).unwrap_err();
    assert!(matches!(error, StoreError::MissingRecord), "{error}");
    assert_eq!((listing(directory.path()), store.revision()), (files, revision));
    assert_eq!(all_rows(&events_at(&store, 40..=44).unwrap()), 5);
    assert_eq!(all_rows(&events_at(&store, 70..=74).unwrap()), 5);
    assert_eq!(ready_chunks(&store, &index), [(32, 63), (64, 95)]);
    assert_eq!(unfilled(&store), Some(32));
}

/// A reader of a store with closed files, blocks above its last close and an earlier version's
/// Index records derives runtime metadata, checks block times and runs a lookup without changing
/// a byte or a modification time under the store.
#[test]
fn a_reader_leaves_the_store_byte_identical() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    let chain = Arc::clone(store.chain());
    drop(store);
    let _ = crate::store::tests::legacy_index_records(directory.path());
    let before = crate::store::tests::tree(directory.path());
    let store = crate::store::tests::reader(directory.path(), chain).unwrap();
    let _ = store.block_time_order().unwrap();
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
    assert_eq!(all_rows(&pinned), 5);
    drop((pinned, history, store));
    assert!(crate::store::tests::tree(directory.path()) == before, "the reader changed the store");
}

/// While the fill has not reached block 32, a reader's lookup lacking an index file at or above it
/// refuses, naming the fill, and one lacking a file below it finds damage, and neither writes.
#[test]
fn a_reader_refuses_a_lookup_the_fill_has_not_reached() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = paired_store(directory.path(), 98);
    let index = Entry::Index(path(AccountId32::type_info()));
    let events = Kind::Storage(Storage::Changes(Occurrence::Events.entry(&index).unwrap()));
    let keys: Vec<_> =
        store.core().facts().catalogue.range(&events, ..).map(|(key, _)| key.clone()).collect();
    forget(&store, &keys);
    record_metadata(&store, crate::store::UNFILLED, 32);
    let chain = Arc::clone(store.chain());
    drop(store);
    let before = crate::store::tests::tree(directory.path());
    let store = crate::store::tests::reader(directory.path(), chain).unwrap();
    let error = events_at(&store, 40..=44).unwrap_err();
    assert!(matches!(error, StoreError::FillingIndex { mark: 32, block: 40 }), "{error}");
    let error = events_at(&store, 10..=12).unwrap_err();
    assert!(matches!(error, StoreError::MissingRecord), "{error}");
    drop(store);
    assert!(crate::store::tests::tree(directory.path()) == before, "the reader changed the store");
}

#[test]
fn process_stop_between_index_file_sync_and_catalogue_commit() {
    const TEST: &str = "import::index::tests::readiness::process_stop_between_index_file_sync_and_catalogue_commit";
    const READY: &str = "INDEX_FILE_READY";
    fn content(directory: &Path) -> BTreeSet<std::ffi::OsString> {
        std::fs::read_dir(directory)
            .unwrap()
            .map(|row| row.unwrap().file_name())
            .filter(|name| {
                name.to_str().is_some_and(|name| {
                    name.len() == 64 && name.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
            })
            .collect()
    }

    if let Some(root) = shukuzo_test_utils::process::handed_directory() {
        let directory = root.join("store");
        let (store, _) = open_chunk_source(&directory, None, false);
        let ready = root.join("file-ready");
        store.inject(crate::store::Site::Written, move || {
            std::fs::write(ready, "ready").unwrap();
            println!("{READY}");
            loop {
                std::thread::park();
            }
        });
        let _ = fill(&store);
        panic!("the fill should reach the stop point");
    }

    let root = shukuzo_test_utils::directory::scratch();
    let directory = root.path().join("store");
    let (store, index) = open_chunk_source(&directory, None, true);
    forget(&store, &closed_keys(&store, &index, &[Occurrence::Events]));
    let initial = content(&directory);
    let revision = store.revision();
    drop(store);
    let mut child = shukuzo_test_utils::process::test_command_in(TEST, root.path())
        .unwrap()
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    // A child that exits first closes its stdout, and the wait fails on that as on its bound.
    shukuzo_test_utils::wait::stdout(
        &mut child,
        "the derived index file reaches its publication cut",
        Duration::from_secs(20),
        |line| line.contains(READY),
    );
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    assert!(root.path().join("file-ready").exists(), "the file did not reach its publication cut");
    assert_eq!(content(&directory).difference(&initial).count(), 1);
    let (store, index) = open_chunk_source(&directory, None, false);
    assert_eq!(ready_chunks(&store, &index), []);
    assert_eq!(store.revision(), revision);
    fill(&store).unwrap();
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), revision + 1);
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
    assert_eq!(all_rows(&pinned), 5);
}

#[test]
fn a_lookup_budget_refusal_publishes_nothing_and_returns_the_budget() {
    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    forget(&store, &closed_keys(&store, &index, &[Occurrence::Events]));
    let before = store.revision();
    let decline = Arc::new(AtomicBool::new(false));
    let declined = Arc::clone(&decline);
    let attempts = Arc::new(AtomicUsize::new(0));
    let growth = Arc::clone(&attempts);
    let remaining = AtomicUsize::new(0);
    let budget = Arc::new(
        Budget::with_reservation(64 << 20, move |used| {
            let previous = remaining.swap(used, Ordering::Relaxed);
            if used > previous
                && declined.load(Ordering::Relaxed)
                && growth.fetch_add(1, Ordering::Relaxed) >= 1
            {
                remaining.store(previous, Ordering::Relaxed);
                return Err(MemoryError::Reservation(Box::new(std::io::Error::other(
                    "lookup memory refused",
                ))));
            }
            Ok(())
        })
        .unwrap(),
    );
    let head = store.finalized(None).unwrap().unwrap();
    let history = Arc::new(
        store
            .history(
                &head,
                &[crate::import::Requested {
                    entries: Some(BTreeSet::from([index.clone()])),
                    blocks: 31..=35,
                }],
                Some(&budget),
            )
            .unwrap(),
    );
    let admitted = budget.remaining();
    decline.store(true, Ordering::Relaxed);
    let error =
        lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap_err();
    let StoreError::MemoryAdmission(cause) = error else {
        panic!("the lookup must preserve the reservation refusal: {error}");
    };
    assert_eq!(cause.to_string(), "lookup memory refused");
    assert!(attempts.load(Ordering::Relaxed) > 1);
    assert_eq!(ready_chunks(&store, &index), []);
    assert_eq!(store.revision(), before);
    assert_eq!(budget.remaining(), admitted);

    decline.store(false, Ordering::Relaxed);
    fill(&store).unwrap();
    assert_eq!(budget.remaining(), admitted);
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
    let active = || true;
    let mut charge = budget.charge(0).unwrap();
    assert_eq!(
        pinned
            .rows(&[], 5, &mut charge, &active)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len(),
        5
    );
    assert_eq!(
        pinned
            .rows_in(Occurrence::Events, 33..=34, &[], 2, &mut charge, &active)
            .unwrap()
            .map(|row| row.unwrap().block)
            .collect::<Vec<_>>(),
        [33, 34]
    );
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), before + 1);
    drop((charge, pinned));
    assert_eq!(budget.remaining(), admitted);
    drop(history);
    assert_eq!(budget.remaining(), budget.limit());
}

/// The chain document whose genesis holds the evented runtime and `First` at an account, its
/// authority the signed fixtures' key, with the index of account ids.
fn genesis_chain() -> (Vec<u8>, Entry) {
    let metadata = evented::<RuntimeEvent>(false, true, false);
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_core::scale::decode_all(&metadata.original().encode()).unwrap(),
    );
    let top = vec![(CODE.to_vec(), code), (storage_key(&entry("First"), &[3; 32]), 7_u32.encode())];
    let root = sp_runtime::traits::BlakeTwo256::trie_root(top.clone(), StateVersion::V1);
    let genesis = shukuzo_test_support::history::header(0, sp_core::H256::zero(), root);
    let fork = sc_consensus_grandpa::AuthoritySetHardFork {
        block: (genesis.hash(), 0),
        ..crate::store::tests::keyed_genesis()
    };
    let document = shukuzo_test_support::spec::document("generated", top, &[fork]);
    (serde_json::to_vec(&document).unwrap(), Entry::Index(path(AccountId32::type_info())))
}

/// Opens the store at `directory` over the chain `document` declares, bootstrapping it at
/// genesis on its first open.
fn genesis_open(directory: &Path, document: &[u8]) -> Arc<crate::Store> {
    let executor = shukuzo_test_support::runtime::executor();
    let blocks_per_file = core::num::NonZeroU32::new(32);
    let (chain, storage) =
        crate::chain::Request::new(document, &executor, blocks_per_file, None).unwrap();
    let store = crate::Store::open(
        directory,
        chain,
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 64 << 20_u32 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    if store.head().is_none() {
        let genesis = store.chain().genesis().clone();
        let finalized =
            store.authority_set().advance(core::slice::from_ref(&genesis), None).unwrap().unwrap();
        let _import = store.import_lock().write();
        let rows = crate::genesis::rows(storage, StateVersion::V1).map(Ok);
        let _ = store.bootstrap(rows, &finalized, None).unwrap();
    }
    store
}

/// The rows a Keys lookup of `index` at `block` returns.
fn keys_at(store: &Arc<crate::Store>, index: &Entry, block: u32) -> usize {
    let head = store.finalized(None).unwrap().unwrap();
    let blocks = block..=block;
    let requested =
        crate::import::Requested { entries: Some(BTreeSet::from([index.clone()])), blocks };
    let history = Arc::new(store.history(&head, &[requested], None).unwrap());
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let pinned = store
        .prepare_lookup(
            history,
            index.clone(),
            Occurrence::Keys,
            block..=block,
            &[&[]],
            &budget,
            &|| true,
        )
        .unwrap();
    all_rows(&pinned)
}

/// The first close of a from-genesis store writes genesis's index files, the Keys snapshot of
/// the state it starts from included, with no lookup; a version 6 store without them derives
/// them in the fill after its open.
#[test]
fn a_from_genesis_store_holds_its_genesis_index_files_after_its_first_close() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (document, index) = genesis_chain();
    let store = genesis_open(directory.path(), &document);
    assert_eq!(index_files(&store, &index), []);
    store.close_all().unwrap();
    let genesis = index_files(&store, &index);
    let keys = Occurrence::Keys.entry(&index).unwrap();
    let snapshot = (Kind::Storage(Storage::Snapshot(keys)), 0);
    assert!(genesis.iter().any(|(key, blocks, _)| *key == snapshot && *blocks == (0, 0)));
    assert!(genesis.iter().all(|(_, blocks, _)| *blocks == (0, 0)), "{genesis:?}");
    assert_eq!(keys_at(&store, &index, 0), 1);
    forget(&store, &genesis.iter().map(|(key, _, _)| key.clone()).collect::<Vec<_>>());
    record_version(&store, crate::format::DECLARED);
    drop(store);
    let store = genesis_open(directory.path(), &document);
    filled(&store);
    assert_eq!(index_files(&store, &index), genesis);
    assert_eq!(keys_at(&store, &index, 0), 1);
}
