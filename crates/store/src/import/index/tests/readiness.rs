use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;

use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{Compact, CompactAs, Encode};
use sc_client_api::backend::NewBlockState;
use scale_info::TypeInfo;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use sp_core::crypto::AccountId32;
use sp_runtime::MultiAddress;
use sp_runtime::generic::Preamble;
use sp_storage::well_known_keys::CODE;

use crate::file::raw::Presence;
use crate::file::{Kind, Range, Row, Storage};
use crate::import::Occurrence;
use crate::{IndexInput, StoreError};

use super::{
    RuntimeEvent, UnkeyedRuntimeEvent, admission, body, body_row, entry, evented, extension,
    extraction, identity_of, metadata, path, prefixed, row, schema, storage, storage_key,
};

fn event_rows(
    metadata: &crate::runtime::Metadata,
    index: &Entry,
    aliases: &crate::chain::extension::Extension,
    bytes: &[u8],
) -> Result<Vec<Row>, StoreError> {
    let Entry::Index(path) = index else { unreachable!("an index path") };
    let source = metadata.events().ok_or_else(|| {
        extraction::at_input(10, IndexInput::Event(None), StoreError::MissingEventDeclaration)
    })?;
    let declarations =
        schema(metadata, aliases, index)?.ok_or(StoreError::UnknownIndex { block: 10 })?;
    let (storage, _) = declarations.get(source).unwrap();
    let types = storage
        .types()
        .registry()
        .types
        .iter()
        .filter(|ty| aliases.index_path(&ty.ty.path) == path)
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
        event_rows(&metadata, &index, &extension(false), &bytes),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(Some(1)), cause })
            if matches!(cause.as_ref(), StoreError::InvalidValue(_))
    ));
}

#[test]
fn trailing_event_bytes_refuse_the_event_source() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = evented::<RuntimeEvent>(false, true, false);
    assert!(matches!(
        event_rows(&metadata, &index, &extension(false), &[0, 9]),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(None), cause })
            if matches!(cause.as_ref(), StoreError::InvalidScale(
                shukuzo_core::scale::ScaleError::UnexpectedBytes { count: 1 }
            ))
    ));
}

#[test]
fn malformed_storage_key_refuses_the_region() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let declaration = schema(&metadata(false), &extension(false), &index).unwrap().unwrap();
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
    let declaration = schema(&metadata(false), &extension(false), &index).unwrap().unwrap();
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
        event_rows(&metadata, &index, &extension(false), &bytes).unwrap(),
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
            event_rows(&metadata, &index, &extension(false), &bytes).unwrap(),
            [row(&value.to_le_bytes(), "Events", &[0, 0, 0], 10, true)]
        );
    }
}

#[test]
fn nested_members_of_the_same_type_are_all_indexed() {
    let index = Entry::Index(path(Nested::type_info()));
    let metadata = with_indexed_key::<NestedRuntimeEvent, Nested>();
    let bytes = [4, 1, 0, 0, 4, 0, 0];
    let rows = event_rows(&metadata, &index, &extension(false), &bytes).unwrap();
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
        event_rows(&metadata, &index, &extension(false), &[4, 2, 10, 0]),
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
        event_rows(&metadata, &index, &extension(false), &[0]),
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
    let table = Table::new(metadata, &identity).unwrap().unwrap();
    let signed = body(Preamble::Signed(MultiAddress::Id(AccountId32::new(account)), [37; 64], ()));
    let signer =
        body_row(&index, &extension(false), Some(&table), &signed, 19, 64).unwrap().unwrap();
    assert_eq!(signer.key(), [&[0x80][..], &account, &[4, 8, 1, 1]].concat());
    assert_eq!(signer.block, 19);

    let runtime = evented::<RuntimeEvent>(false, true, false);
    let bytes = [vec![4, 1, 0, 0], account.to_vec(), vec![0]].concat();
    let event = event_rows(&runtime, &index, &extension(false), &bytes).unwrap().remove(0);
    let prefix = frame_decode::storage::encode_storage_key_prefix("Keys", "Events");
    assert_eq!(event.key(), [&[0x80][..], &account, &[0], &prefix, &[12, 0, 0, 0]].concat());
    let storage_prefix = frame_decode::storage::encode_storage_key_prefix("Keys", "First");
    let keys = BTreeMap::from([
        (entry("First"), BTreeSet::from([account.to_vec()])),
        (entry("Second"), BTreeSet::new()),
        (entry("Repeated"), BTreeSet::new()),
    ]);
    let declaration = schema(&runtime, &extension(false), &index).unwrap().map(|mut sources| {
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
    use redb::Value as _;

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
    let sources = schema(&metadata, &extension(false), &index).unwrap().unwrap();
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
    for joins in [false, true] {
        let extension = extension(joins);
        let path = path(AccountId32::type_info());
        let index = Entry::Index(extension.index_path(&path).clone());
        for (metadata, point, present) in [(&before, 0, true), (&after, 1, joins)] {
            let declarations = schema(metadata, &extension, &index).unwrap().unwrap();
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
        event_rows(&metadata, &index, &extension(false), &bytes),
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
    let expected = store.core().interpretation.entry(occurrence, entry)?;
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

fn open_chunk_source(directory: &Path, bad: bool, create: bool) -> (Arc<crate::Store>, Entry) {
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
        let count = if number == 32 && bad { crate::file::PAGE_ROWS + 1 } else { 1 };
        let mut value = Compact(count).encode();
        for _ in 0..count {
            value.extend_from_slice(&record);
        }
        if number == 35 && bad {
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
    let path = store.core().interpretation.entry(Occurrence::Events, &index).unwrap();
    let kind = Kind::Storage(Storage::Changes(path));
    let mut published = store.core().facts();
    let old = published
        .catalogue
        .range((kind.clone(), 0)..=(kind, 31))
        .map(|(key, _)| key.clone())
        .collect::<Vec<_>>();
    assert_ne!(old, []);
    let write = store.core().db.begin_write().unwrap();
    let mut table = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
    for key in &old {
        let _ = table.remove(key).unwrap();
        published.remove(key);
    }
    drop(table);
    store.commit_flushed(write, published).unwrap();
    drop(store);
    (chain.reopen_pruned(directory, crate::pruning::Pruning::default()), index)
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
    let physical = store.core().interpretation.entry(Occurrence::Events, logical).unwrap();
    let kind = Kind::Storage(Storage::Changes(physical));
    let published = store.core().published.load_full();
    published
        .published
        .catalogue
        .range((kind.clone(), 0)..=(kind, u32::MAX))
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
fn a_later_source_error_refuses_the_open_blocks_and_keeps_the_derived_range() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), true, true);
    let before = store.revision();
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    for _ in 0..2 {
        let error =
            lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap_err();
        assert!(matches!(error, StoreError::InvalidIndexInput { block: 35, .. }), "{error}");
        assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
        assert_eq!(store.revision(), before + 1);
    }
    let signers = lookup(&store, &history, &index, Occurrence::Signers, &budget, &|| true).unwrap();
    assert!(signers.rows(&[], 0, &mut admission(), &|| true).unwrap().next().is_none());
    drop((signers, history, store));
    let (store, index) = open_chunk_source(directory.path(), true, false);
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
}

#[test]
fn concurrent_lookups_derive_a_missing_file_once_and_a_cancelled_one_publishes_nothing() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), false, true);
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let before = store.revision();
    let error =
        lookup(&store, &history, &index, Occurrence::Events, &budget, &|| false).unwrap_err();
    assert!(matches!(error, StoreError::QueryClosed), "{error}");
    store.close_all().unwrap();
    assert_eq!(ready_chunks(&store, &index), []);
    assert_eq!(store.revision(), before);
    std::thread::scope(|scope| {
        let read = || {
            let pinned =
                lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
            assert_eq!(all_rows(&pinned), 5);
        };
        let other = scope.spawn(read);
        read();
        other.join().unwrap();
    });
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    let derived = store.revision();
    assert_eq!(derived, before + 1);
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
    assert_eq!(all_rows(&pinned), 5);
    assert_eq!(store.revision(), derived);
    drop((pinned, history, store));
    let (store, index) = open_chunk_source(directory.path(), false, false);
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), derived);
}

#[test]
fn a_derive_error_reaches_the_lookup_and_the_next_lookup_derives() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), false, true);
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let before = store.revision();
    store.inject(crate::store::Site::Derive, || {});
    let error =
        lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap_err();
    assert!(matches!(error, StoreError::Read(_)), "{error}");
    assert_eq!(error.kind(), crate::ErrorKind::Backend);
    assert_eq!(ready_chunks(&store, &index), []);
    assert_eq!(store.revision(), before);
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
    assert_eq!(all_rows(&pinned), 5);
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), before + 1);
}

/// Records `value` under the metadata `key`, as an execution's history head or validated prefix.
fn record_metadata(store: &crate::Store, key: u8, value: u32) {
    let write = store.core().db.begin_write().unwrap();
    let _ = write.open_table(crate::store::METADATA).unwrap().insert(key, value).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
}

#[test]
fn an_unvalidated_range_refuses_until_validation_reaches_it() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), false, true);
    record_metadata(&store, crate::store::HISTORY_HEAD, 33);
    assert_eq!(store.core().published.load().published.unvalidated, Some(0..=32));
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let waiting = store.revision();
    for _ in 0..2 {
        let error =
            lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Unavailable, "{error}");
        assert_eq!(ready_chunks(&store, &index), []);
        assert_eq!(store.revision(), waiting);
    }
    record_metadata(&store, crate::store::VALIDATED, 32);
    assert_eq!(store.core().published.load().published.unvalidated, None);
    let validated = store.revision();
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
    assert_eq!(all_rows(&pinned), 5);
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), validated + 1);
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
        let (store, index) = open_chunk_source(&directory, false, false);
        let history = chunk_history(&store, &index);
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let ready = root.join("file-ready");
        store.inject(crate::store::Site::Written, move || {
            std::fs::write(ready, "ready").unwrap();
            println!("{READY}");
            loop {
                std::thread::park();
            }
        });
        let _ = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true);
        panic!("the derive should reach the stop point");
    }

    let root = shukuzo_test_utils::directory::scratch();
    let directory = root.path().join("store");
    let (store, index) = open_chunk_source(&directory, false, true);
    assert_eq!(ready_chunks(&store, &index), []);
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
    let (store, index) = open_chunk_source(&directory, false, false);
    assert_eq!(ready_chunks(&store, &index), []);
    assert_eq!(store.revision(), revision);
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget, &|| true).unwrap();
    assert_eq!(all_rows(&pinned), 5);
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), revision + 1);
}

#[test]
fn lookup_budget_refusal_publishes_nothing_and_the_derive_charges_no_query_memory() {
    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), false, true);
    let before = store.revision();
    let work = Arc::clone(&store);
    let decline = Arc::new(AtomicBool::new(false));
    let declined = Arc::clone(&decline);
    let attempts = Arc::new(AtomicUsize::new(0));
    let growth = Arc::clone(&attempts);
    let remaining = AtomicUsize::new(0);
    let budget = Arc::new(
        Budget::with_reservation(64 << 20, move |used| {
            let previous = remaining.swap(used, Ordering::Relaxed);
            // Growth under the closing slot is the derive's, which must not charge the query.
            if used > previous
                && (work.closing().is_locked()
                    || declined.load(Ordering::Relaxed)
                        && growth.fetch_add(1, Ordering::Relaxed) >= 1)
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
    let admitted = budget.remaining_shared();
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
    assert_eq!(budget.remaining_shared(), admitted);

    decline.store(false, Ordering::Relaxed);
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
    assert_eq!(budget.remaining_shared(), admitted);
    drop(history);
    assert_eq!(budget.remaining_shared(), budget.limit());
}
