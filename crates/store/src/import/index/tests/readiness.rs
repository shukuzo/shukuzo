use core::ops::RangeInclusive;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use sp_core::crypto::AccountId32;
use sp_runtime::MultiAddress;
use sp_runtime::generic::Preamble;
use sp_runtime::traits::Hash as _;
use sp_storage::StateVersion;

use crate::file::packed::{self, Binding, RegionKey};
use crate::file::{Kind, Range, Row, Storage};
use crate::import::Occurrence;
use crate::import::index::tests::{self, RuntimeEvent};
use crate::import::index::{Source, extract, prepare};
use crate::{IndexInput, StoreError};

mod recording;

fn event_rows(
    metadata: &crate::runtime::Metadata,
    index: &Entry,
    bytes: &[u8],
) -> Result<Vec<Row>, StoreError> {
    let source = metadata.resolution().as_ref().unwrap().event().ok_or_else(|| {
        extract::at_input(10, IndexInput::Event(None), StoreError::UnsupportedMetadata)
    })?;
    let run = tests::schema(metadata, index)?.ok_or(StoreError::UnknownIndex { block: 10 })?;
    let Some(Source::Events { storage }) = run.sources.get(&source) else {
        return Err(extract::at_input(
            10,
            IndexInput::Event(None),
            StoreError::UnsupportedMetadata,
        ));
    };
    let domain = run.domain()?;
    let mut admit = tests::admission();
    let events = extract::Events::try_new(storage, &[(0, run.index.domain(), domain)], &mut admit)?;
    let mut rows = Vec::new();
    assert!(events.values(&source, 10, bytes, &[0], &mut admit, |_, row| {
        rows.push(row?);
        Ok(true)
    })?);
    Ok(rows)
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
struct AccountTopics<E: TypeInfo + 'static> {
    phase: tests::Phase,
    event: E,
    topics: Vec<AccountId32>,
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
    let mut metadata = tests::prefixed::<E, K>(false, true, false);
    let RuntimeMetadata::V15(ref mut v15) = metadata.1 else { unreachable!() };
    for entry in &mut v15.pallets[0].storage.as_mut().unwrap().entries[..2] {
        let frame_metadata::v15::StorageEntryType::Map { key, hashers: _, value: _ } =
            &mut entry.ty
        else {
            unreachable!()
        };
        *key = v15.extrinsic.address_ty;
    }
    crate::tests::prepared::decoded(metadata)
}

#[test]
fn an_ambiguous_event_source_refuses_derivation() {
    let index = Entry::Index(tests::path(AccountId32::type_info()));
    let mut metadata =
        tests::prefixed::<RuntimeEvent, MultiAddress<AccountId32, u32>>(false, true, false);
    let RuntimeMetadata::V15(ref mut v15) = metadata.1 else { unreachable!() };
    let entries = &mut v15.pallets[0].storage.as_mut().unwrap().entries;
    let mut duplicate = entries.last().unwrap().clone();
    duplicate.name = String::from("DuplicateEvents");
    entries.push(duplicate);
    let metadata = crate::tests::prepared::decoded(metadata);
    assert!(matches!(
        event_rows(&metadata, &index, &[0]),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(None), cause })
            if matches!(cause.as_ref(), StoreError::UnsupportedMetadata)
    ));
}

#[test]
fn index_terms_preserve_the_encoded_source_and_ordinal() {
    let account = [31_u8; 32];
    let index = Entry::Index(tests::path(AccountId32::type_info()));
    let table = tests::signer_of(&tests::metadata(false)).unwrap();
    let signed =
        tests::body(Preamble::Signed(MultiAddress::Id(AccountId32::new(account)), [37; 64], ()));
    let signer = tests::body_row(&index, Some(&table), &signed, 19, 64).unwrap().unwrap();
    assert_eq!(signer.key(), [&[0x80][..], &account, &[4, 8, 1, 1]].concat());
    assert_eq!(signer.block, 19);

    let runtime = tests::evented::<RuntimeEvent>(false, true, false);
    let bytes = [vec![4, 1, 0, 0], account.to_vec(), vec![0]].concat();
    let event = event_rows(&runtime, &index, &bytes).unwrap().remove(0);
    let prefix = frame_decode::storage::encode_storage_key_prefix("Keys", "Events");
    assert_eq!(event.key(), [&[0x80][..], &account, &[0], &prefix, &[12, 0, 0, 0]].concat());
    let storage_prefix = frame_decode::storage::encode_storage_key_prefix("Keys", "First");
    let keys = BTreeMap::from([
        (tests::entry("First"), BTreeSet::from([account.to_vec()])),
        (tests::entry("Second"), BTreeSet::new()),
        (tests::entry("Repeated"), BTreeSet::new()),
    ]);
    let declaration = tests::schema(&runtime, &index).unwrap().map(|mut run| {
        run.sources.retain(|_, source| {
            matches!(source, Source::Keys { storage: _, positions: _, keys: _ })
        });
        run
    });
    let storage = tests::storage(
        &Storage::Snapshot(index),
        &(19..=19),
        &[(19..=19, declaration)],
        keys,
        BTreeMap::new(),
        &mut tests::admission(),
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
            [10, tag, 5, 8, 16, b'k', b'e', b'y', b's', 4, b'T', 32, 0, 0, 0]
        );
        let binding =
            Binding { chain: genesis.into(), kind: packed::Kind::of(&kind), range: range.clone() };
        assert_eq!(binding.bytes(32), [&genesis[..], &[5], &file_range, &[32, 0, 0, 0]].concat());
        assert_eq!(
            RegionKey::of(&kind, &range).encode(),
            [1, 5, 8, 16, b'k', b'e', b'y', b's', 4, b'T', role, 32, 0, 0, 0]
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
    let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
    )]);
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
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let history = Arc::new(store.history(
        &head,
        &[crate::import::Requested {
            entries: BTreeSet::from([entry.clone()]),
            blocks: blocks.clone(),
        }],
        Some(&budget),
    )?);
    let expected = occurrence.entry(entry)?;
    let pinned = store.prepare_lookup(
        history,
        entry.clone(),
        occurrence,
        blocks,
        crate::import::Direction::Forward,
        &budget,
    );
    if pinned.is_err() {
        let physical = Kind::Storage(Storage::Changes(expected));
        let published = store.core().published.load_full();
        assert!(!published.published.catalogue.contains_key(&(physical, 3)));
        return pinned.map(|_| unreachable!());
    }
    let (pinned, refusal) = pinned.unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    assert!(
        prepare::tests::files(&pinned, 3..=3)
            .all(|(kind, _)| kind == &Storage::Changes(expected.clone()))
    );
    let mut charge = Charge::default();
    if member.len() == size_of::<AccountId32>() {
        let value =
            arrow::array::FixedSizeBinaryArray::try_from_iter(core::iter::once(member)).unwrap();
        assert_eq!(
            pinned.history().lookup_encoding(entry, occurrence, 3, &mut charge)?.prefixes(
                &value,
                0,
                None,
                &mut charge
            )?,
            [None, Some(member.encode())]
        );
    }
    let prefix = if member.is_empty() { Vec::new() } else { member.encode() };
    prepare::tests::collect(&pinned, &prefix, 4, &mut charge)
}

#[test]
fn prepared_lookup_refuses_a_late_event_error_even_for_a_no_hit_value() {
    let index = Entry::Index(tests::path(AccountId32::type_info()));
    let metadata = tests::evented::<RuntimeEvent>(false, true, false);
    let key = tests::storage_key(&tests::entry("Events"), &[]);
    let alice = [3_u8; 32];
    let bytes = [vec![8, 1, 0, 0], alice.to_vec(), vec![0, 1, 9, 0]].concat();
    let hit = prepared_rows(&metadata, &index, Occurrence::Events, &key, &bytes, &alice);
    let miss = prepared_rows(&metadata, &index, Occurrence::Events, &key, &bytes, &[5; 32]);
    assert!(matches!(
        event_rows(&metadata, &index, &[0, 9]),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(None), cause })
            if matches!(cause.as_ref(), StoreError::InvalidScale(
                shukuzo_core::scale::ScaleError::UnexpectedBytes { count: 1 }
            ))
    ));

    assert!(matches!(
        prepared_rows(&metadata, &index, Occurrence::Events, &key, &[0, 9], &alice),
        Err(StoreError::MissingIndexRows { index: Occurrence::Events, block: 3 })
    ));
    let text = tests::evented::<TextRuntimeEvent>(false, true, false);
    let invalid = [vec![4, 1, 0, 0], alice.to_vec(), vec![4, 0xFF, 0]].concat();
    assert!(matches!(
        event_rows(&text, &index, &invalid),
        Err(StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(Some(0)), cause })
            if matches!(cause.as_ref(), StoreError::InvalidValue(_))
    ));

    assert!(matches!(
        prepared_rows(&text, &index, Occurrence::Events, &key, &invalid, &alice),
        Err(StoreError::MissingIndexRows { index: Occurrence::Events, block: 3 })
    ));
    for refused in [hit, miss] {
        assert!(
            matches!(
                refused,
                Err(StoreError::MissingIndexRows { index: Occurrence::Events, block: 3 })
            ),
            "{refused:?}"
        );
    }
}

#[test]
fn prepared_lookup_refuses_a_bad_concat_hash() {
    let index = Entry::Index(tests::path(AccountId32::type_info()));
    let metadata = tests::metadata(false);
    let alice = [3_u8; 32];
    let mut hash = sp_crypto_hashing::twox_64(&alice);
    hash[0] ^= 1;
    for key in [
        tests::storage_key(&tests::entry("First"), &[3; 31]),
        tests::storage_key(&tests::entry("Second"), &[hash.as_slice(), &alice].concat()),
    ] {
        let result =
            prepared_rows(&metadata, &index, Occurrence::Keys, &key, &0_u32.encode(), &alice);
        assert!(
            matches!(
                result,
                Err(StoreError::MissingIndexRows { index: Occurrence::Keys, block: 3 })
            ),
            "{result:?}"
        );
    }
    let mut metadata =
        tests::prefixed::<RuntimeEvent, MultiAddress<AccountId32, u32>>(false, true, false);
    let RuntimeMetadata::V15(ref mut v15) = metadata.1 else { unreachable!() };
    let entries = &mut v15.pallets[0].storage.as_mut().unwrap().entries;
    let frame_metadata::v15::StorageEntryType::Map { key: alias, hashers: _, value: _ } =
        entries[3].ty
    else {
        unreachable!()
    };
    let frame_metadata::v15::StorageEntryType::Map { hashers, key, value: _ } = &mut entries[2].ty
    else {
        unreachable!()
    };
    hashers[1] = frame_metadata::v15::StorageHasher::Twox64Concat;
    let scale_info::TypeDef::Tuple(pair) = &mut v15.types.types[key.id as usize].ty.type_def else {
        unreachable!()
    };
    pair.fields[1] = alias;
    let metadata = crate::tests::prepared::decoded(metadata);
    let bob = [5_u8; 32];
    let mut hash = sp_crypto_hashing::twox_64(&bob);
    let lookup =
        |key: &[u8]| prepared_rows(&metadata, &index, Occurrence::Keys, key, &0_u32.encode(), &[]);
    let suffix = [alice.as_slice(), &hash, &bob].concat();
    let key = tests::storage_key(&tests::entry("Repeated"), &suffix);
    assert_eq!(lookup(&key).unwrap(), [tests::row(&alice, "Repeated", &suffix, 3, true)]);
    hash[0] ^= 1;
    let bad_key =
        tests::storage_key(&tests::entry("Repeated"), &[alice.as_slice(), &hash, &bob].concat());
    let source = tests::entry("Repeated");
    let run = tests::schema(&metadata, &index).unwrap().unwrap();
    let Some(Source::Keys { storage, keys, positions }) = run.sources.get(&source) else {
        unreachable!()
    };
    assert!(matches!(
        extract::storage_members(storage, keys, positions, &source, &bad_key, 3, &mut tests::admission()),
        Err(StoreError::InvalidIndexInput { block: 3, input: IndexInput::Key(found), cause })
            if found.as_ref() == bad_key && matches!(cause.as_ref(),
                StoreError::InvalidStorageKey(shukuzo_core::storage::StorageError::HashMismatch { part: 1 })
            )
    ));

    assert!(matches!(
        lookup(&bad_key),
        Err(StoreError::MissingIndexRows { index: Occurrence::Keys, block: 3 })
    ));
}

#[test]
fn prepared_lookup_excludes_topics() {
    let index = Entry::Index(tests::path(AccountId32::type_info()));
    let metadata = {
        let mut metadata =
            tests::prefixed::<RuntimeEvent, AccountTopics<RuntimeEvent>>(false, true, false);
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
    };
    let key = tests::storage_key(&tests::entry("Events"), &[]);
    let alice = [3_u8; 32];
    let valid = [vec![4, 1, 0, 0], alice.to_vec(), vec![0]].concat();
    let rows = prepared_rows(
        &tests::evented::<RuntimeEvent>(false, true, false),
        &index,
        Occurrence::Events,
        &key,
        &valid,
        &alice,
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key(), tests::row(&alice, "Events", &[0, 0, 0], 3, true).key());
    assert_eq!(rows[0].block, 3);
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
    let index = Entry::Index(tests::path(Number::type_info()));
    let key = tests::storage_key(&tests::entry("Events"), &[]);
    let bytes = [4, 1, 0, 0, 28, 0];
    let rows = prepared_rows(&metadata, &index, Occurrence::Events, &key, &bytes, &[7, 0]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key(), tests::row(&[7, 0], "Events", &[0, 0, 0], 3, true).key());

    let metadata = tests::evented::<()>(false, false, true);
    let path = tests::path(tests::Blob::type_info());
    let index = Entry::Index(path.clone());
    let declaration = tests::schema(&metadata, &index).unwrap().unwrap();
    let repeated = tests::entry("Repeated");
    let Source::Keys { storage, positions, keys: programs } = &declaration.sources[&repeated]
    else {
        panic!("Repeated is a key source");
    };
    let first = tests::Blob(vec![3; 62]);
    let second = tests::Blob(vec![5; 63]);
    for padding in [64 << 10, 128 << 10, 256 << 10] {
        for other in [&second, &first] {
            let suffix = (first.clone(), other.clone(), vec![0x5A_u8; padding]).encode();
            let key = tests::storage_key(&repeated, &suffix);
            let budget = Arc::new(Budget::try_new(3 * suffix.len() + (64 << 10)).unwrap());
            let mut charge = budget.charge(0).unwrap();
            let (members, copies) = crate::tests::allocations_of(key.len(), || {
                extract::storage_members(
                    storage,
                    programs,
                    positions,
                    &repeated,
                    &key,
                    3,
                    &mut charge,
                )
                .unwrap()
            });
            assert_eq!(copies, 0);
            assert_eq!(
                members.iter().map(|member| member.bytes).collect::<Vec<_>>(),
                [first.encode(), other.encode()]
            );
            let rows =
                prepared_rows(&metadata, &index, Occurrence::Keys, &key, &0_u32.encode(), &[])
                    .unwrap();
            let mut expected = vec![tests::row(&first.encode(), "Repeated", &suffix, 3, true)];
            if first.encode() != other.encode() {
                expected.push(tests::row(&other.encode(), "Repeated", &suffix, 3, true));
            }
            tests::sort(&mut expected);
            assert_eq!(rows, expected);
        }
    }
}

#[test]
fn prepared_lookup_matches_nested_members() {
    let metadata = with_indexed_key::<NestedRuntimeEvent, Nested>();
    let index = Entry::Index(tests::path(Nested::type_info()));
    let key = tests::storage_key(&tests::entry("Events"), &[]);
    let bytes = [4, 1, 0, 0, 4, 0, 0];
    let rows = prepared_rows(&metadata, &index, Occurrence::Events, &key, &bytes, &[0]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key(), tests::row(&[0], "Events", &[0, 0, 0], 3, true).key());
}

fn open_chunk_source(
    directory: &Path,
    bad: Option<u8>,
    create: bool,
) -> (Arc<crate::Store>, Entry) {
    let metadata = tests::evented::<RuntimeEvent>(false, true, false);
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_core::scale::decode_all(&metadata.original().encode()).unwrap(),
    );
    let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
    )]);
    chain.headers[0].number = 1;
    let index = Entry::Index(tests::path(AccountId32::type_info()));
    if !create {
        return (chain.reopen_pruned(directory, crate::pruning::Pruning::default()), index);
    }
    let store = chain.open(directory, None);
    let mut parent = chain.headers[0].clone();
    let key = tests::storage_key(&tests::entry("Events"), &[]);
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

fn chunk_history(store: &Arc<crate::Store>, entry: &Entry) -> Arc<crate::import::History> {
    let head = store.finalized(None).unwrap().unwrap();
    Arc::new(
        store
            .history(
                &head,
                &[crate::import::Requested {
                    entries: BTreeSet::from([entry.clone()]),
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
) -> Result<crate::import::Index, StoreError> {
    let (index, refusal) = store.prepare_lookup(
        Arc::clone(history),
        index.clone(),
        occurrence,
        31..=35,
        crate::import::Direction::Forward,
        budget,
    )?;
    refusal.map(Err).unwrap_or(Ok(index))
}

fn all_rows(index: &crate::import::Index) -> usize {
    prepare::tests::collect(index, &[], 5, &mut tests::admission()).unwrap().len()
}

#[test]
fn a_later_source_error_refuses_the_open_blocks_and_keeps_the_closed_range() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), Some(35), true);
    let before = store.revision();
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let error = lookup(&store, &history, &index, Occurrence::Events, &budget).unwrap_err();
    assert!(
        matches!(error, StoreError::MissingIndexRows { index: Occurrence::Events, block: 35 }),
        "{error}"
    );
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), before);
    let signers = lookup(&store, &history, &index, Occurrence::Signers, &budget).unwrap();
    assert_eq!(prepare::tests::collect(&signers, &[], 0, &mut tests::admission()).unwrap(), []);
}

#[test]
fn the_first_read_refuses_an_index_file_without_its_catalogued_region() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    let key = closed_keys(&store, &index, &[Occurrence::Events]).remove(0);
    let missing = Entry::Index(scale_info::Path { segments: vec![String::from("Absent")] });
    let kind = Kind::Storage(Storage::Changes(Occurrence::Events.entry(&missing).unwrap()));
    let write = store.core().db.begin_write().unwrap();
    let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
    let record = files.remove(&key).unwrap().unwrap().value();
    assert!(files.insert((kind.clone(), key.1), &record).unwrap().is_none());
    drop(files);
    write.commit().unwrap();
    drop(store);

    let (store, _) = open_chunk_source(directory.path(), None, false);
    let pin = store.pin(&kind, key.1).unwrap();
    assert!(matches!(pin.region(), Err(StoreError::MalformedFile { file }) if file == record.file));
}

/// A lookup of a missing interval reports its first block and writes nothing.
#[test]
fn missing_interval_refuses_lookup() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    crate::store::tests::forget(
        &store,
        &closed_keys(&store, &index, &[Occurrence::Events, Occurrence::Signers]),
    );
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let (files, revision, held) =
        (listing(directory.path()), store.revision(), index_files(&store, &index));
    for occurrence in [Occurrence::Events, Occurrence::Signers] {
        let error = lookup(&store, &history, &index, occurrence, &budget).unwrap_err();
        assert!(
            matches!(error, StoreError::MissingIndexRows { index, block: 31 } if index == occurrence),
            "{occurrence:?}: {error}"
        );
        assert_eq!(error.kind(), crate::ErrorKind::Unavailable);
    }
    assert_eq!(listing(directory.path()), files);
    assert_eq!(store.revision(), revision);
    assert_eq!(index_files(&store, &index), held);
}

#[test]
fn a_gap_refuses_its_block_and_keeps_the_next_interval() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), Some(20), true);
    assert_eq!(ready_chunks(&store, &index), [(2, 19), (21, 31)]);
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let refused = |store: &Arc<crate::Store>| {
        let head = store.finalized(None).unwrap().unwrap();
        let history = Arc::new(
            store
                .history(
                    &head,
                    &[crate::import::Requested {
                        entries: BTreeSet::from([index.clone()]),
                        blocks: 19..=35,
                    }],
                    None,
                )
                .unwrap(),
        );
        for (direction, blocks) in [
            (crate::import::Direction::Forward, 19..=19),
            (crate::import::Direction::Reverse, 21..=21),
        ] {
            let (covered, refusal) = store
                .prepare_lookup(
                    Arc::clone(&history),
                    index.clone(),
                    Occurrence::Events,
                    19..=21,
                    direction,
                    &budget,
                )
                .unwrap();
            assert_eq!(covered.blocks(), blocks);
            let error = refusal.unwrap();
            assert!(
                matches!(
                    error,
                    StoreError::MissingIndexRows { index: Occurrence::Events, block: 20 }
                ),
                "{error}"
            );
        }
        let (after, refusal) = store
            .prepare_lookup(
                history,
                index.clone(),
                Occurrence::Events,
                21..=31,
                crate::import::Direction::Forward,
                &budget,
            )
            .unwrap();
        assert!(refusal.is_none(), "{refusal:?}");
        assert_eq!(
            prepare::tests::collect(&after, &[], 11, &mut tests::admission()).unwrap().len(),
            11
        );
    };
    let (files, revision) = (listing(directory.path()), store.revision());
    refused(&store);
    assert_eq!(listing(directory.path()), files);
    assert_eq!(store.revision(), revision);
    drop(store);
    let (store, index) = open_chunk_source(directory.path(), None, false);
    assert_eq!(ready_chunks(&store, &index), [(2, 19), (21, 31)]);
    refused(&store);
}

/// Each catalogued region with its record.
fn catalogued(store: &crate::Store) -> Vec<((Kind, u32), crate::file::Record)> {
    let read = store.core().db.begin_read().unwrap();
    let table = read.open_table(crate::store::FILES).unwrap();
    let rows = table.iter().unwrap();
    rows.map(|row| row.map(|(key, record)| (key.value(), record.value())).unwrap()).collect()
}

#[test]
fn open_lookup_uses_committed_rows() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    let head = store.finalized(None).unwrap().unwrap();
    let before = store
        .history(
            &head,
            &[crate::import::Requested {
                entries: BTreeSet::from([index.clone()]),
                blocks: 0..=35,
            }],
            None,
        )
        .unwrap();
    let waiting = store.revision();
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let error = store
        .prepare_lookup(
            Arc::new(before),
            index.clone(),
            Occurrence::Events,
            0..=35,
            crate::import::Direction::Forward,
            &budget,
        )
        .unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Unavailable, "{error}");
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), waiting);
    let history = chunk_history(&store, &index);
    let publication = store.core().published.load_full();
    let held = publication.read.open_table(crate::import::index::OCCURRENCES).unwrap();
    assert!(held.get(31).unwrap().is_none());
    let rows = held.get(35).unwrap().unwrap();
    let batch: crate::import::index::Block = shukuzo_core::scale::decode_all(rows.value()).unwrap();
    let events = Occurrence::Events.entry(&index).unwrap();
    assert!(
        matches!(&batch.0[&events],crate::import::index::Rows::Ready(rows) if rows.contains_key(&vec![35_u8; 32].encode()))
    );
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget).unwrap();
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
    let mut metadata = tests::prefixed::<PairRuntimeEvent, Number>(false, true, false);
    let RuntimeMetadata::V15(ref mut v15) = metadata.1 else { unreachable!() };
    let number = v15.extrinsic.address_ty;
    let entries = &mut v15.pallets[0].storage.as_mut().unwrap().entries;
    for name in ["Numbered", "Renumbered"] {
        let mut keyed = entries[1].clone();
        keyed.name = name.into();
        let frame_metadata::v15::StorageEntryType::Map { key, hashers: _, value: _ } =
            &mut keyed.ty
        else {
            unreachable!()
        };
        *key = number;
        entries.push(keyed);
    }
    metadata
}

fn pruned(
    directory: &Path,
    metadata: frame_metadata::RuntimeMetadataPrefixed,
    body: &[sp_runtime::OpaqueExtrinsic],
) -> (crate::store::tests::Signed, Arc<crate::Store>, crate::pruning::Pruning) {
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, metadata);
    let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
    )]);
    chain.headers[0].number = 1;
    let window = core::num::NonZeroU32::new(40);
    let pruning = crate::pruning::Pruning { states: window, blocks: window };
    let store = chain.open_pruned(directory, pruning.clone());
    let mut parent = chain.headers[0].clone();
    let mut held = Vec::new();
    for number in 2_u8..=95 {
        let key = tests::storage_key(&tests::entry("First"), &[number % 4; 32]);
        let change = (key.as_slice(), u32::from(number).encode());
        let (header, changed) = chain.child(&store, &parent, change, body);
        crate::store::tests::import(&store, &header, changed, body.to_vec(), NewBlockState::Best)
            .unwrap();
        parent = header.clone();
        held.push(header);
        if number % 32 == 31 {
            let route: Vec<_> = held.iter().collect();
            crate::store::backend::tests::finalize(
                &store,
                &route,
                chain.justify(&parent),
                Vec::new(),
            )
            .unwrap();
            held.clear();
            store.close_all().unwrap();
        }
    }
    (chain, store, pruning)
}

#[test]
fn a_pruned_store_answers_and_proves_its_first_kept_interval() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, store, pruning) = pruned(directory.path(), paired(), &[]);
    let floor = store.core().facts().first_kept;
    assert!(floor > store.first_history_point().unwrap(), "{floor}");
    let index = Entry::Index(tests::path(AccountId32::type_info()));
    let snapshot =
        (Kind::Storage(Storage::Snapshot(Occurrence::Keys.entry(&index).unwrap())), floor);
    let held = index_files(&store, &index);
    assert!(held.iter().all(|(key, _, _)| *key != snapshot), "{held:?}");
    drop(store);
    let store = chain.reopen_pruned(directory.path(), pruning);
    assert_eq!(index_files(&store, &index), held);
    assert_eq!(keys_at(&store, &index, floor), 0);
    let budget = crate::store::tests::budget();
    let indices = BTreeSet::from([index]);
    let proof = crate::proof::produce::interval(&store, floor + 1..=floor + 1, &indices, None);
    let _ = proof.unwrap().verify(store.chain(), &budget).unwrap();
}

/// A store whose blocks from 2 through `last` each emit one event of each index of [`paired`],
/// closed at each file range end.
fn paired_store(directory: &Path, last: u8) -> Arc<crate::Store> {
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, paired());
    let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
    )]);
    chain.headers[0].number = 1;
    let store = chain.open(directory, None);
    let mut parent = chain.headers[0].clone();
    let key = tests::storage_key(&tests::entry("Events"), &[]);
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

/// The Events lookup of the `AccountId32` index over `blocks` at the finalized head.
fn events_at(
    store: &Arc<crate::Store>,
    blocks: RangeInclusive<u32>,
) -> Result<crate::import::Index, StoreError> {
    let index = Entry::Index(tests::path(AccountId32::type_info()));
    let head = store.finalized(None).unwrap().unwrap();
    let requested = crate::import::Requested { entries: BTreeSet::from([index.clone()]), blocks };
    let blocks = requested.blocks.clone();
    let history = store.history(&head, &[requested], None)?;
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let (index, refusal) = store.prepare_lookup(
        Arc::new(history),
        index,
        Occurrence::Events,
        blocks,
        crate::import::Direction::Forward,
        &budget,
    )?;
    refusal.map(Err).unwrap_or(Ok(index))
}

/// A lookup lacking an index file in any closed range refuses it and writes nothing.
#[test]
fn a_lookup_refuses_each_missing_index_file_and_writes_nothing() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = paired_store(directory.path(), 98);
    let index = Entry::Index(tests::path(AccountId32::type_info()));
    let physical = Occurrence::Events.entry(&index).unwrap();
    let events = Kind::Storage(Storage::Changes(physical));
    let catalogue = store.core().facts().catalogue;
    let keys: Vec<_> = catalogue.range(&events, ..).map(|(key, _)| key.clone()).collect();
    assert_eq!(keys.len(), 3, "{keys:?}");
    crate::store::tests::forget(&store, &keys);
    let (files, revision) = (listing(directory.path()), store.revision());
    for span in [10..=12, 40..=44, 70..=74] {
        let error = events_at(&store, span.clone()).unwrap_err();
        assert!(
            matches!(error, StoreError::MissingIndexRows { index: Occurrence::Events, block } if block == *span.start()),
            "{span:?}: {error}"
        );
    }
    assert_eq!((listing(directory.path()), store.revision()), (files, revision));
    assert_eq!(ready_chunks(&store, &index), []);
}

/// A reader of a store with closed files and blocks above its last close derives runtime metadata,
/// checks block times and runs a lookup without changing a byte or a modification time under the
/// store.
#[test]
fn a_reader_leaves_the_store_byte_identical() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
    let chain = Arc::clone(store.chain());
    drop(store);
    let before = crate::store::tests::tree(directory.path());
    let store =
        crate::store::tests::reader(directory.path(), crate::chain::Request::from(chain)).unwrap();
    let _ = store.read_view().clock().unwrap();
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget).unwrap();
    assert_eq!(all_rows(&pinned), 5);
    drop((pinned, history, store));
    assert!(crate::store::tests::tree(directory.path()) == before, "the reader changed the store");
}

const TEST: &str = "import::index::tests::readiness::reopen_before_drain_keeps_occurrences";
const READY: &str = "INDEX_ROWS_READY";

#[test]
fn reopen_before_drain_keeps_occurrences() {
    if let Some(root) = shukuzo_test_utils::process::handed_directory() {
        let (store, index) = open_chunk_source(&root.join("store"), None, true);
        let history = chunk_history(&store, &index);
        let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
        let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget).unwrap();
        assert_eq!(all_rows(&pinned), 5);
        let held = store
            .core()
            .published
            .load_full()
            .read
            .open_table(crate::import::index::OCCURRENCES)
            .unwrap();
        let batch = held.get(35).unwrap().unwrap();
        std::fs::write(root.join("batch"), batch.value()).unwrap();
        println!("{READY}");
        loop {
            std::thread::park();
        }
    }
    let root = shukuzo_test_utils::directory::scratch();
    let mut child = shukuzo_test_utils::process::test_command_in(TEST, root.path())
        .unwrap()
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    shukuzo_test_utils::wait::stdout(
        &mut child,
        "the open generation is durable",
        Duration::from_secs(20),
        |line| line.contains(READY),
    );
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    let (store, index) = open_chunk_source(&root.path().join("store"), None, false);
    let held = store
        .core()
        .published
        .load_full()
        .read
        .open_table(crate::import::index::OCCURRENCES)
        .unwrap();
    assert_eq!(
        held.get(35).unwrap().unwrap().value(),
        std::fs::read(root.path().join("batch")).unwrap()
    );
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    let history = chunk_history(&store, &index);
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget).unwrap();
    assert_eq!(all_rows(&pinned), 5);
}

#[test]
fn a_lookup_budget_refusal_publishes_nothing_and_returns_the_budget() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = open_chunk_source(directory.path(), None, true);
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
                    entries: BTreeSet::from([index.clone()]),
                    blocks: 31..=35,
                }],
                Some(&budget),
            )
            .unwrap(),
    );
    let admitted = budget.remaining();
    decline.store(true, Ordering::Relaxed);
    let error = lookup(&store, &history, &index, Occurrence::Events, &budget).unwrap_err();
    let StoreError::MemoryAdmission(cause) = error else {
        panic!("the lookup must preserve the reservation refusal: {error}");
    };
    assert_eq!(cause.to_string(), "lookup memory refused");
    assert!(attempts.load(Ordering::Relaxed) > 1);
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), before);
    assert_eq!(budget.remaining(), admitted);

    decline.store(false, Ordering::Relaxed);
    assert_eq!(budget.remaining(), admitted);
    let pinned = lookup(&store, &history, &index, Occurrence::Events, &budget).unwrap();
    let mut charge = budget.charge(0).unwrap();
    assert_eq!(prepare::tests::collect(&pinned, &[], 5, &mut charge).unwrap().len(), 5);
    let mut cursor =
        pinned.cursor_in(33..=34, &[], crate::import::Direction::Forward, 2, &charge).unwrap();
    let blocks = core::iter::from_fn(|| cursor.advance(&pinned, &charge))
        .map(|row| row.unwrap().0.block)
        .collect::<Vec<_>>();
    assert_eq!(blocks, [33, 34]);
    drop(cursor);
    assert_eq!(ready_chunks(&store, &index), [(2, 31)]);
    assert_eq!(store.revision(), before);
    drop((charge, pinned));
    assert_eq!(budget.remaining(), admitted);
    drop(history);
    assert_eq!(budget.remaining(), budget.limit());
}

/// The chain document whose genesis holds the evented runtime and `First` at an account, its
/// authority the signed fixtures' key, with the index of account ids.
fn genesis_chain() -> (Vec<u8>, Entry) {
    let metadata = tests::evented::<RuntimeEvent>(false, true, false);
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_core::scale::decode_all(&metadata.original().encode()).unwrap(),
    );
    let top = vec![
        (sp_storage::well_known_keys::CODE.to_vec(), code),
        (tests::storage_key(&tests::entry("First"), &[3; 32]), 7_u32.encode()),
    ];
    let root = sp_runtime::traits::BlakeTwo256::trie_root(top.clone(), StateVersion::V1);
    let genesis = shukuzo_test_support::history::header(0, sp_core::H256::zero(), root);
    let fork = sc_consensus_grandpa::AuthoritySetHardFork {
        block: (genesis.hash(), 0),
        ..crate::store::tests::keyed_genesis()
    };
    let document = shukuzo_test_support::spec::document("generated", top, &[fork]);
    (serde_json::to_vec(&document).unwrap(), Entry::Index(tests::path(AccountId32::type_info())))
}

/// Opens the store at `directory` over the chain `document` declares, bootstrapping it at
/// genesis on its first open.
fn genesis_open(directory: &Path, document: &[u8]) -> Arc<crate::Store> {
    let executor = shukuzo_test_support::runtime::executor();
    let blocks_per_file = core::num::NonZeroU32::new(32);
    let (chain, storage) =
        crate::chain::Request::try_new(document, &executor, blocks_per_file, None).unwrap();
    let store = crate::testing::open(
        directory,
        chain,
        Some(crate::pruning::Pruning::default()),
        crate::sync::testing::observed,
    );
    if store.head().is_none() {
        let genesis = store.chain().genesis().clone();
        let finalized =
            store.authority_set().advance(core::slice::from_ref(&genesis), None).unwrap().unwrap();
        let _import = store.import_lock().write();
        let rows = crate::genesis::rows(storage, StateVersion::V1).map(Ok);
        let _ = store.bootstrap(rows, finalized.header(), None).unwrap();
    }
    store
}

/// The rows a Keys lookup of `index` at `block` returns.
fn keys_at(store: &Arc<crate::Store>, index: &Entry, block: u32) -> usize {
    let head = store.finalized(None).unwrap().unwrap();
    let blocks = block..=block;
    let requested = crate::import::Requested { entries: BTreeSet::from([index.clone()]), blocks };
    let history = Arc::new(store.history(&head, &[requested], None).unwrap());
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let (pinned, refusal) = store
        .prepare_lookup(
            history,
            index.clone(),
            Occurrence::Keys,
            block..=block,
            crate::import::Direction::Forward,
            &budget,
        )
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    all_rows(&pinned)
}

/// The first close writes the Keys snapshot of genesis.
#[test]
fn a_from_genesis_store_holds_its_genesis_index_files_after_its_first_close() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (document, index) = genesis_chain();
    let store = genesis_open(directory.path(), &document);
    let initial = index_files(&store, &index);
    assert_eq!(initial.len(), 2);
    for family in [Occurrence::Events, Occurrence::Signers] {
        let key = (Kind::Storage(Storage::Changes(family.entry(&index).unwrap())), 0);
        assert!(initial.iter().any(|(at, range, _)| *at == key && *range == (0, 0)));
    }
    store.close_all().unwrap();
    let genesis = index_files(&store, &index);
    let keys = Occurrence::Keys.entry(&index).unwrap();
    let snapshot = (Kind::Storage(Storage::Snapshot(keys)), 0);
    assert!(genesis.iter().any(|(key, blocks, _)| *key == snapshot && *blocks == (0, 0)));
    assert!(genesis.iter().all(|(_, blocks, _)| *blocks == (0, 0)), "{genesis:?}");
    assert_eq!(keys_at(&store, &index, 0), 1);
    drop(store);
    let store = genesis_open(directory.path(), &document);
    assert_eq!(index_files(&store, &index), genesis);
    assert_eq!(keys_at(&store, &index, 0), 1);
}
