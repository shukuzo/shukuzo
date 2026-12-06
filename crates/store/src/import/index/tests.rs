const BLOCKS_PER_FILE: u32 = 32;

use core::ops::RangeInclusive;
use core::sync::atomic::{self, AtomicUsize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read as _, Write as _};
use std::sync::Arc;

use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v15};
use parity_scale_codec::{Compact, Encode};
use redb::ReadableDatabase as _;
use scale_info::form::PortableForm;
use scale_info::{Path, TypeInfo, meta_type};
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::StateVersion;

use crate::chain::extension::Extension;
use crate::file::raw::{Presence, presence};
use crate::file::{Row, Storage};
use crate::import::index;
use crate::{ErrorKind, StoreError};

pub(crate) type Keys = BTreeMap<Entry, BTreeSet<Vec<u8>>>;

fn identity_of(
    metadata: &crate::runtime::Metadata,
) -> Option<([u8; super::METADATA_HASH_LEN], Arc<RuntimeMetadataPrefixed>)> {
    let _ = shukuzo_core::schema::registry(&metadata.original().1)?;
    Some((metadata.identity(), Arc::clone(metadata.original())))
}

/// One key's membership rows over the fold's points from its presence before them and its writes.
fn changes_for_key(
    present: bool,
    changes: impl Iterator<Item = (u32, bool)>,
    fold: &mut index::KeyFold<'_, '_>,
) -> Result<(), StoreError> {
    let point = fold.points.start().saturating_sub(1);
    let mut folded = index::Folded::new(if present { Presence::Present } else { Presence::Absent });
    for (block, present) in changes {
        let presence = if present { Presence::Present } else { Presence::Absent };
        folded.write(block, presence, point, fold)?;
    }
    folded.end(fold)
}

fn sort(rows: &mut [Row]) {
    rows.sort_unstable_by(|left, right| {
        left.key().cmp(right.key()).then_with(|| left.block.cmp(&right.block))
    });
}

/// One run builder per wanted Index changes file, as closing gives its pass.
pub(crate) fn builders(
    store: &crate::Store,
    wanted: &[index::Wanted<'_>],
) -> Vec<parking_lot::Mutex<index::RunBuilder>> {
    wanted
        .iter()
        .map(|index::Wanted { blocks, .. }| {
            let lease = Arc::new({
                let _files = store.core().files.read();
                store.core().lease(*blocks.start())
            });
            parking_lot::Mutex::new(
                index::RunBuilder::new(store, *blocks.start(), None, lease).unwrap(),
            )
        })
        .collect()
}

/// The rows a closing pass emitted into each builder, in key and block order.
pub(crate) fn emitted(builders: Vec<parking_lot::Mutex<index::RunBuilder>>) -> Vec<Vec<Row>> {
    builders
        .into_iter()
        .map(|builder| {
            let source = builder.into_inner().finish().unwrap();
            source
                .indexed_rows(source.maximum(), None)
                .unwrap()
                .map(|row| {
                    let row = row.unwrap();
                    presence(
                        row.row.key().to_vec(),
                        row.row.block,
                        if row.membership { Presence::Present } else { Presence::Absent },
                    )
                })
                .collect()
        })
        .collect()
}

fn storage_key(entry: &Entry, suffix: &[u8]) -> Vec<u8> {
    // reason: index storage sources are main-storage entries.
    let Entry::Main(prefix) = entry else { unreachable!("main storage source") };
    [prefix.bytes(), suffix].concat()
}

pub(crate) fn storage(
    kind: &Storage,
    range: &RangeInclusive<u32>,
    schemas: &[(RangeInclusive<u32>, Option<index::Sources>)],
    mut keys: Keys,
    mut writes: BTreeMap<Entry, Vec<(Vec<u8>, u32, bool)>>,
    allocate: &mut Charge,
) -> Result<Vec<Row>, StoreError> {
    let index::Selection { runs: schemas, required } =
        index::declarations(kind, range, schemas, allocate)?;
    let point = if matches!(kind, Storage::Snapshot(_)) {
        *range.start()
    } else {
        // reason: declarations validated the changes range's preceding point.
        range.start() - 1
    };
    let points = range.clone();
    for entry in &required {
        if !keys.contains_key(entry) {
            return Err(StoreError::MissingHistory { block: point });
        }
    }
    if matches!(kind, Storage::Snapshot(_)) {
        let members = membership(schemas[0].sources, &keys, allocate)?;
        allocate.grow(3 * members.len() * size_of::<Row>())?;
        return Ok(members
            .into_iter()
            .map(|key| presence(key, point, Presence::Present))
            .collect());
    }
    // Each term includes its source entry and suffix, so different source keys never share a
    // membership. Fold one key's writes and declaration boundaries before the next key.
    let mut output = Vec::new();
    for entry in &required {
        // reason: every required source's keys were checked above.
        let initial = keys.remove(entry).expect("required source keys");
        let mut written = Vec::new();
        if let Some(rows) = writes.remove(entry) {
            written = rows;
        }
        written.retain(|(_, block, _)| points.contains(block));
        let sorted = crate::import::charge(
            allocate.budget(),
            written.len() * size_of::<(Vec<u8>, u32, bool)>(),
        )?;
        // Stable ordering preserves the final write when a key is repeated at the same block.
        written.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
        drop(sorted);
        let mut initial = initial.iter().peekable();
        let mut at = 0;
        while initial.peek().is_some() || at < written.len() {
            let key = match (initial.peek(), written.get(at)) {
                (Some(key), Some(row)) => (*key).as_slice().min(row.0.as_slice()),
                (Some(key), None) => (*key).as_slice(),
                (None, Some(row)) => row.0.as_slice(),
                (None, None) => break,
            };
            let present = initial.next_if(|next| next.as_slice() == key).is_some();
            let end = at + written[at..].partition_point(|row| row.0.as_slice() == key);
            changes_for_key(
                present,
                written[at..end].iter().map(|row| (row.1, row.2)),
                &mut index::KeyFold {
                    domains: None,
                    schemas: &schemas,
                    points: &points,
                    entry,
                    key: &storage_key(entry, key),
                    output: &mut output,
                    admit: allocate,
                },
            )?;
            at = end;
        }
    }
    sort(&mut output);
    Ok(output)
}

fn membership(
    sources: Option<&index::Sources>,
    keys: &Keys,
    allocate: &mut Charge,
) -> Result<BTreeSet<Vec<u8>>, StoreError> {
    let mut output = BTreeSet::new();
    for (entry, (schema, positions)) in sources.into_iter().flatten() {
        // reason: storage checks the union of all declared source keys before deriving membership.
        for suffix in keys.get(entry).expect("required source keys") {
            let key = storage_key(entry, suffix);
            for (_, member) in index::members_in(schema, positions, &key, allocate)? {
                let term = (member, entry, suffix.as_slice());
                let bytes = term.encoded_size();
                allocate.grow(bytes + crate::availability::tree_bytes::<Vec<u8>>(2)?)?;
                let mut encoded = Vec::with_capacity(bytes);
                term.encode_to(&mut encoded);
                let _ = output.insert(encoded);
            }
        }
    }
    Ok(output)
}

#[derive(Clone, Encode, TypeInfo)]
pub(crate) struct Blob(pub Vec<u8>);

#[derive(Encode, TypeInfo)]
struct Alias([u8; 32]);

/// A runtime's call enum: one pallet's calls at that pallet's index.
#[derive(TypeInfo)]
enum Call {
    Keys(KeysCall),
}

impl Encode for Call {
    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        let Self::Keys(call) = self;
        dest.push_byte(0);
        call.encode_to(dest);
    }
}

#[derive(TypeInfo)]
enum KeysCall {
    Read(u32),
}

impl Encode for KeysCall {
    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        let Self::Read(height) = self;
        dest.push_byte(0);
        height.encode_to(dest);
    }
}

/// Each lookup of `index` at `head`, prepared and read in full: its row count, or the kind and
/// error of its refusal.
pub(crate) fn lookup_outcomes(
    store: &Arc<crate::Store>,
    head: &crate::finality::Finalized,
    index: &Entry,
    lookups: &[(crate::import::Occurrence, RangeInclusive<u32>)],
) -> Vec<String> {
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let active = || true;
    let refusal = |error: StoreError| format!("{:?} {error:?}", error.kind());
    let mut outcomes = Vec::new();
    for (occurrence, blocks) in lookups {
        let requested = crate::import::Requested {
            entries: Some(BTreeSet::from([index.clone()])),
            blocks: blocks.clone(),
        };
        let prepared = store.history(head, &[requested], Some(&budget)).and_then(|history| {
            let history = Arc::new(history);
            store.prepare_lookup(
                history,
                index.clone(),
                *occurrence,
                blocks.clone(),
                &[&[]],
                &budget,
                &active,
            )
        });
        let mut admission = Charge::default();
        let outcome = match prepared {
            Ok(prepared) => match prepared
                .rows(&[], usize::MAX, &mut admission, &active)
                .and_then(|rows| rows.collect::<Result<Vec<_>, _>>())
            {
                Ok(rows) => format!("{} rows", rows.len()),
                Err(error) => refusal(error),
            },
            Err(error) => refusal(error),
        };
        outcomes.push(format!("{occurrence:?} {blocks:?}: {outcome}"));
    }
    outcomes
}

pub(crate) fn path(ty: scale_info::Type) -> Path<PortableForm> {
    Path { segments: ty.path.segments.into_iter().map(str::to_owned).collect() }
}

pub(crate) fn entry(name: &str) -> Entry {
    Entry::Main(Entry::of(&encode_storage_key_prefix("Keys", name)).into_owned())
}

pub(crate) fn extension(aliases: bool) -> Extension {
    Extension::new(
        Vec::new(),
        None,
        if aliases {
            vec![BTreeSet::from([path(AccountId32::type_info()), path(Alias::type_info())])]
        } else {
            Vec::new()
        },
    )
    .unwrap()
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum Phase {
    ApplyExtrinsic(u32),
    Finalization,
    Initialization,
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
struct EventRecord<E: TypeInfo + 'static> {
    phase: Phase,
    event: E,
    topics: Vec<[u8; 32]>,
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum KeysEvent {
    Moved(AccountId32),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum RuntimeEvent {
    Keys(KeysEvent),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum UpgradedKeysEvent {
    Moved(AccountId32),
    Counted(u32),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum UpgradedRuntimeEvent {
    Keys(UpgradedKeysEvent),
}

pub(crate) fn metadata(upgraded: bool) -> crate::runtime::Metadata {
    evented::<()>(upgraded, false, false)
}

/// `metadata(upgraded)`, with a `Keys.Events` entry of records of `E` when `events` is set.
pub(crate) fn evented<E: TypeInfo + 'static>(
    upgraded: bool,
    events: bool,
    padded: bool,
) -> crate::runtime::Metadata {
    crate::tests::prepared::decoded(prefixed::<E, MultiAddress<AccountId32, u32>>(
        upgraded, events, padded,
    ))
}

/// The runtime metadata `evented` decodes.
fn prefixed<E: TypeInfo + 'static, Address: TypeInfo + 'static>(
    upgraded: bool,
    events: bool,
    padded: bool,
) -> RuntimeMetadataPrefixed {
    let mut entries: Vec<_> = [
        (
            "First",
            if padded {
                meta_type::<Blob>()
            } else if upgraded {
                meta_type::<Alias>()
            } else {
                meta_type::<AccountId32>()
            },
            vec![v15::StorageHasher::Identity],
        ),
        (
            "Second",
            if padded { meta_type::<Blob>() } else { meta_type::<AccountId32>() },
            vec![v15::StorageHasher::Twox64Concat],
        ),
        (
            "Repeated",
            if padded {
                meta_type::<(Blob, Blob, Vec<u8>)>()
            } else {
                meta_type::<(AccountId32, AccountId32)>()
            },
            vec![v15::StorageHasher::Identity; if padded { 3 } else { 2 }],
        ),
        ("Alias", meta_type::<Alias>(), vec![v15::StorageHasher::Identity]),
    ]
    .into_iter()
    .map(|(name, key, hashers)| v15::StorageEntryMetadata {
        name,
        modifier: v15::StorageEntryModifier::Default,
        ty: v15::StorageEntryType::Map { hashers, key, value: meta_type::<u32>() },
        default: 0_u32.encode(),
        docs: Vec::new(),
    })
    .collect();
    if events {
        entries.push(v15::StorageEntryMetadata {
            name: "Events",
            modifier: v15::StorageEntryModifier::Default,
            ty: v15::StorageEntryType::Plain(meta_type::<Vec<EventRecord<E>>>()),
            default: vec![0],
            docs: Vec::new(),
        });
    }
    v15::RuntimeMetadataV15::new(
        vec![v15::PalletMetadata {
            name: "Pallet",
            storage: Some(v15::PalletStorageMetadata { prefix: "Keys", entries }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 0,
            docs: Vec::new(),
        }],
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: meta_type::<Address>(),
            call_ty: meta_type::<Call>(),
            signature_ty: meta_type::<[u8; 64]>(),
            extra_ty: meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: meta_type::<Call>(),
            event_enum_ty: meta_type::<E>(),
            error_enum_ty: meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    )
    .into()
}

fn row(value: &[u8], source: &str, suffix: &[u8], block: u32, present: bool) -> Row {
    presence(
        (value, entry(source), suffix).encode(),
        block,
        if present { Presence::Present } else { Presence::Absent },
    )
}

pub(crate) fn schema(
    metadata: &crate::runtime::Metadata,
    extension: &Extension,
    entry: &Entry,
) -> Result<Option<index::Sources>, StoreError> {
    let runtimes = crate::runtime::Cache::new(
        &crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]),
        std::sync::Weak::new(),
        BTreeMap::new(),
    );
    let budget = Arc::new(Budget::new(1 << 24).unwrap());
    Ok(index::schemas(
        &runtimes,
        metadata,
        extension,
        Some(&BTreeSet::from([entry.clone()])),
        &mut budget.charge(0)?,
    )?
    .remove(entry))
}

#[test]
fn index_members_do_not_retain_each_encoded_suffix() {
    let index = Entry::Index(path(Blob::type_info()));
    let extension = extension(false);
    let metadata = evented::<()>(false, false, true);
    let declaration = schema(&metadata, &extension, &index).unwrap();
    let first = Blob(vec![3; 62]);
    let second = Blob(vec![5; 63]);
    for other in [&second, &first] {
        let suffix = (first.clone(), other.clone(), vec![0x5A_u8; 256 << 10]).encode();
        let keys = declaration
            .as_ref()
            .unwrap()
            .keys()
            .map(|entry| (entry.clone(), BTreeSet::new()))
            .collect();
        let writes = BTreeMap::from([(entry("Repeated"), vec![(suffix.clone(), 11, true)])]);
        let budget = Arc::new(Budget::new(3 * suffix.len() + (64 << 10)).unwrap());
        let mut charge = budget.charge(0).unwrap();
        let actual = storage(
            &Storage::Changes(index.clone()),
            &(11..=11),
            &[(10..=11, declaration.clone())],
            keys,
            writes,
            &mut charge,
        )
        .expect("member derivation must not retain an encoded suffix for each key position");
        let mut expected = vec![row(&first.encode(), "Repeated", &suffix, 11, true)];
        if first.encode() != other.encode() {
            expected.push(row(&other.encode(), "Repeated", &suffix, 11, true));
        }
        sort(&mut expected);
        assert_eq!(actual, expected, "member derivation must preserve native terms and duplicates");
        assert!(charge.bytes() <= 3 * suffix.len() + (64 << 10));
    }
}

#[test]
fn index_members_follow_canonical_scale_length_order() {
    let index = Entry::Index(path(Blob::type_info()));
    let extension = extension(false);
    let metadata = evented::<()>(false, false, true);
    let declaration = schema(&metadata, &extension, &index).unwrap().unwrap();
    let repeated = entry("Repeated");
    let (storage, positions) = &declaration[&repeated];
    let first = Blob(vec![3; 62]);
    let second = Blob(vec![5; 63]);
    for other in [&second, &first] {
        let suffix = (first.clone(), other.clone(), vec![0x5A_u8; 64 << 10]).encode();
        let key = storage_key(&repeated, &suffix);
        let members = index::members_in(storage, positions, &key, &mut admission()).unwrap();
        let actual: Vec<Vec<u8>> = members
            .into_iter()
            .map(|(_, member)| (member, &repeated, suffix.as_slice()).encode())
            .collect();
        let mut expected = vec![row(&first.encode(), "Repeated", &suffix, 11, true).key().to_vec()];
        if first.encode() != other.encode() {
            expected.push(row(&other.encode(), "Repeated", &suffix, 11, true).key().to_vec());
        }
        expected.sort_unstable();
        assert_eq!(
            actual, expected,
            "borrowed members must preserve canonical SCALE length ordering and duplicates"
        );
    }
}

#[test]
fn index_member_decoding_key_allocations() {
    let index = Entry::Index(path(Blob::type_info()));
    let declaration =
        schema(&evented::<()>(false, false, true), &extension(false), &index).unwrap().unwrap();
    let (storage, positions) = &declaration[&entry("Repeated")];
    let first = Blob(vec![3; 62]);
    let second = Blob(vec![5; 63]);
    let expected = [first.encode(), second.encode()];
    for padding in [64 << 10, 128 << 10] {
        let suffix = (first.clone(), second.clone(), vec![0x5A_u8; padding]).encode();
        let key = storage_key(&entry("Repeated"), &suffix);
        for _ in 0..2 {
            let mut charge = admission();
            let (members, copies) = crate::tests::allocations_of(key.len(), || {
                index::members_in(storage, positions, &key, &mut charge).unwrap()
            });
            assert_eq!(copies, 0);
            assert_eq!(members.len(), expected.len());
            for member in &expected {
                assert!(members.iter().any(|(_, bytes)| *bytes == member.as_slice()));
            }
        }
    }
}

#[test]
fn index_membership_is_derived() {
    let aliases = extension(true);
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let before = metadata(false);
    let after = metadata(true);
    let alice = [3_u8; 32];
    let bob = [5_u8; 32];
    let second = [sp_crypto_hashing::twox_64(&bob).as_slice(), &bob].concat();
    let repeated = [alice.as_slice(), &alice].concat();
    let pair = [alice.as_slice(), &bob].concat();
    let keys = BTreeMap::from([
        (entry("First"), BTreeSet::from([alice.to_vec()])),
        (entry("Second"), BTreeSet::from([second.clone()])),
        (entry("Repeated"), BTreeSet::from([repeated.clone()])),
    ]);

    let mut expected = vec![
        row(&alice, "First", &alice, 10, true),
        row(&bob, "Second", &second, 10, true),
        row(&alice, "Repeated", &repeated, 10, true),
    ];
    sort(&mut expected);
    assert_eq!(
        storage(
            &Storage::Snapshot(index.clone()),
            &(10..=10),
            &[(10..=10, schema(&before, &extension, &index).unwrap())],
            keys.clone(),
            BTreeMap::new(),
            &mut admission()
        )
        .unwrap(),
        expected
    );
    let schemas = vec![
        (10..=13, schema(&before, &extension, &index).unwrap()),
        (14..=15, schema(&after, &extension, &index).unwrap()),
    ];
    let writes = BTreeMap::from([
        (
            entry("First"),
            vec![
                (alice.to_vec(), 11, false),
                (alice.to_vec(), 11, true),
                (bob.to_vec(), 11, true),
                (bob.to_vec(), 11, false),
                (bob.to_vec(), 11, true),
                (alice.to_vec(), 12, false),
            ],
        ),
        (
            entry("Repeated"),
            vec![
                (pair.clone(), 12, true),
                (pair.clone(), 13, false),
                (pair.clone(), 13, true),
                (pair.clone(), 13, false),
            ],
        ),
    ]);
    let mut expected = vec![
        row(&bob, "First", &bob, 11, true),
        row(&alice, "First", &alice, 12, false),
        row(&alice, "Repeated", &pair, 12, true),
        row(&bob, "Repeated", &pair, 12, true),
        row(&alice, "Repeated", &pair, 13, false),
        row(&bob, "Repeated", &pair, 13, false),
        row(&bob, "First", &bob, 14, false),
    ];
    sort(&mut expected);
    assert_eq!(
        storage(
            &Storage::Changes(index.clone()),
            &(11..=15),
            &schemas,
            keys.clone(),
            writes,
            &mut admission()
        )
        .unwrap(),
        expected
    );
    // reason: an unwritten key holds no member its declaration does not decode, and an unchanged
    // declaration derives no membership.
    let mut unwritten = keys.clone();
    let _ = unwritten.get_mut(&entry("Second")).unwrap().insert(vec![0xFF]);
    let declaration = schemas[0].1.clone();
    for split in [
        vec![(10..=13, declaration.clone())],
        vec![(10..=11, declaration.clone()), (12..=13, declaration.clone())],
    ] {
        assert_eq!(
            storage(
                &Storage::Changes(index.clone()),
                &(11..=13),
                &split,
                unwritten.clone(),
                BTreeMap::new(),
                &mut admission()
            )
            .unwrap(),
            []
        );
    }
    let mut missing = keys.clone();
    let _ = missing.remove(&entry("Second"));
    assert!(matches!(
        storage(
            &Storage::Changes(index.clone()),
            &(11..=15),
            &schemas,
            missing,
            BTreeMap::new(),
            &mut admission()
        ),
        Err(StoreError::MissingHistory { block: 10 })
    ));
    let birth = vec![(10..=10, None), (11..=11, schema(&before, &extension, &index).unwrap())];
    let mut expected = vec![
        row(&alice, "First", &alice, 11, true),
        row(&bob, "Second", &second, 11, true),
        row(&alice, "Repeated", &repeated, 11, true),
    ];
    sort(&mut expected);
    assert_eq!(
        storage(
            &Storage::Changes(index.clone()),
            &(11..=11),
            &birth,
            keys.clone(),
            BTreeMap::new(),
            &mut admission()
        )
        .unwrap(),
        expected
    );
    assert!(matches!(
        storage(
            &Storage::Snapshot(index.clone()),
            &(10..=10),
            &[(10..=10, None)],
            keys.clone(),
            BTreeMap::new(),
            &mut admission()
        ),
        Err(StoreError::UnknownIndex { block: 10 })
    ));
    assert!(matches!(
        storage(
            &Storage::Changes(index.clone()),
            &(11..=11),
            &[(10..=11, None)],
            keys.clone(),
            BTreeMap::new(),
            &mut admission()
        ),
        Err(StoreError::UnknownIndex { block: 11 })
    ));
    assert!(matches!(
        storage(
            &Storage::Changes(index.clone()),
            &(11..=11),
            &birth[..1],
            keys.clone(),
            BTreeMap::new(),
            &mut admission()
        ),
        Err(StoreError::MissingMetadata { block: 10 })
    ));

    let alias_index = Entry::Index(path(AccountId32::type_info()).min(path(Alias::type_info())));
    let mut keys = keys;
    let _ = keys.insert(entry("Alias"), BTreeSet::from([alice.to_vec()]));
    let rows = storage(
        &Storage::Snapshot(alias_index.clone()),
        &(10..=10),
        &[(10..=10, schema(&before, &aliases, &alias_index).unwrap())],
        keys,
        BTreeMap::new(),
        &mut admission(),
    )
    .unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows.contains(&row(&alice, "Alias", &alice, 10, true)));
}

#[test]
fn event_type_change_keeps_written_membership() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let before = evented::<RuntimeEvent>(false, true, false);
    let after = evented::<UpgradedRuntimeEvent>(false, true, false);
    let events = before.events().unwrap().clone();
    assert_eq!(after.events(), Some(&events));
    let schemas = vec![
        (10..=11, schema(&before, &extension, &index).unwrap()),
        (12..=13, schema(&after, &extension, &index).unwrap()),
    ];
    let selected = index::declarations(
        &Storage::Changes(index.clone()),
        &(11..=13),
        &schemas,
        &mut admission(),
    )
    .unwrap();
    assert_eq!(selected.runs.len(), 1);
    assert!(schemas[0].1.as_ref().unwrap().contains_key(&events));
    // reason: an event type change alone derives from the written keys only.
    let keys = BTreeMap::from([
        (entry("First"), BTreeSet::new()),
        (entry("Second"), BTreeSet::from([vec![0xFF]])),
        (entry("Repeated"), BTreeSet::new()),
        (events, BTreeSet::from([Vec::new()])),
    ]);
    let alice = [3_u8; 32];
    let writes = BTreeMap::from([(entry("First"), vec![(alice.to_vec(), 12, true)])]);
    assert_eq!(
        storage(
            &Storage::Changes(index.clone()),
            &(11..=13),
            &schemas,
            keys,
            writes,
            &mut admission()
        )
        .unwrap(),
        vec![row(&alice, "First", &alice, 12, true)]
    );
}

#[test]
fn storage_key_its_metadata_does_not_decode_has_no_index_row() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let declaration = schema(&metadata(false), &extension(false), &index).unwrap();
    let alice = [3_u8; 32];
    // Keys a hasher or key-type migration leaves behind: too short for an account under `First`
    // and `Second`, and a trailing byte after two accounts under `Repeated`.
    let keys = BTreeMap::from([
        (entry("First"), BTreeSet::from([alice.to_vec(), vec![1; 5]])),
        (entry("Second"), BTreeSet::from([vec![1; 9]])),
        (entry("Repeated"), BTreeSet::from([[alice.as_slice(), &alice, &[0]].concat()])),
    ]);
    assert_eq!(
        storage(
            &Storage::Snapshot(index.clone()),
            &(10..=10),
            &[(10..=10, declaration.clone())],
            keys.clone(),
            BTreeMap::new(),
            &mut admission()
        )
        .unwrap(),
        vec![row(&alice, "First", &alice, 10, true)]
    );
    assert_eq!(
        storage(
            &Storage::Changes(index.clone()),
            &(11..=11),
            &[(10..=10, None), (11..=11, declaration.clone())],
            keys.clone(),
            BTreeMap::new(),
            &mut admission()
        )
        .unwrap(),
        vec![row(&alice, "First", &alice, 11, true)]
    );
    let writes = BTreeMap::from([(
        entry("First"),
        vec![(vec![2; 5], 11, true), (alice.to_vec(), 12, false)],
    )]);
    assert_eq!(
        storage(
            &Storage::Changes(index.clone()),
            &(11..=12),
            &[(10..=12, declaration)],
            keys,
            writes,
            &mut admission()
        )
        .unwrap(),
        vec![row(&alice, "First", &alice, 12, false)]
    );
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum UnkeyedRuntimeEvent {
    Keys(KeysEvent),
    #[codec(index = 9)]
    Loose(AccountId32),
    #[codec(index = 10)]
    Bare,
}

#[test]
fn event_variant_wrapping_no_single_variant_type_has_no_index_rows() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let metadata = evented::<UnkeyedRuntimeEvent>(false, true, false);
    let source = metadata.events().unwrap().clone();
    let declaration = schema(&metadata, &extension, &index).unwrap();
    assert!(declaration.as_ref().unwrap().contains_key(&source));
    let declarations = [(10..=12, declaration)];
    let mut admit = admission();
    let selected =
        index::events(&index, &extension, &declarations, &(10..=12), &mut admit).unwrap();
    let mut occurrences = index::Occurrences {
        events: Arc::from(vec![selected]),
        scanners: BTreeMap::new(),
        compilation: admission(),
    };
    let alice = [3_u8; 32];
    let bob = [5_u8; 32];
    // `ApplyExtrinsic(1)` then `Keys(Moved(alice))`; `Finalization` then `Loose(bob)` at variant
    // index 9; `Initialization` then `Bare` at index 10; each with no topics.
    let keyed = [vec![0, 1, 0, 0, 0, 0, 0], alice.to_vec(), vec![0]].concat();
    let loose = [vec![1, 9], bob.to_vec(), vec![0]].concat();
    let bare = vec![2, 10, 0];
    for (block, value, position) in [
        (11, [Compact(1_u32).encode(), keyed.clone()].concat(), 0_u32),
        (12, [Compact(3_u32).encode(), loose, bare, keyed].concat(), 2),
    ] {
        let mut rows = Vec::new();
        assert!(
            occurrences
                .values(&[0], &source, block, &value, &mut admit, &mut |at, row| {
                    rows.push((at, row));
                    Ok(true)
                })
                .unwrap()
        );
        assert_eq!(
            rows,
            [(
                0,
                row(
                    &alice,
                    "Events",
                    &[vec![0, 0], Compact(position).encode()].concat(),
                    block,
                    true
                )
            )]
        );
    }
}

#[test]
fn event_value_its_metadata_does_not_decode_keeps_earlier_occurrences() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let metadata = evented::<RuntimeEvent>(false, true, false);
    let source = metadata.events().unwrap().clone();
    let declarations = [(10..=10, schema(&metadata, &extension, &index).unwrap())];
    let mut admit = admission();
    let selected =
        index::events(&index, &extension, &declarations, &(10..=10), &mut admit).unwrap();
    let mut occurrences = index::Occurrences {
        events: Arc::from(vec![selected]),
        scanners: BTreeMap::new(),
        compilation: admission(),
    };
    let alice = [3_u8; 32];
    // `Keys(Moved(alice))` in `Finalization`, then a record whose event index no variant has.
    let value = [Compact(2_u32).encode(), vec![1, 0, 0], alice.to_vec(), vec![0, 1, 9, 0]].concat();
    let mut rows = Vec::new();
    assert!(
        occurrences
            .values(&[0], &source, 10, &value, &mut admit, &mut |at, row| {
                rows.push((at, row));
                Ok(true)
            })
            .unwrap()
    );
    assert_eq!(rows, [(0, row(&alice, "Events", &[0, 0, 0], 10, true))]);
}

fn body(preamble: Preamble<MultiAddress<AccountId32, u32>, [u8; 64], ()>) -> Vec<u8> {
    let mut bytes = preamble.encode();
    bytes.extend(Call::Keys(KeysCall::Read(7)).encode());
    bytes.encode()
}

/// The index row of one stored body under `index`, as one pass derives it for that index alone.
fn body_row(
    index: &Entry,
    extension: &Extension,
    table: Option<&Table>,
    encoded: &[u8],
    block: u32,
    position: u32,
) -> Result<Option<Row>, StoreError> {
    let mut rows = vec![Vec::new()];
    let _ = index::bodies_of(
        &[0],
        &[index],
        extension,
        table,
        &index::Body { encoded, block, position },
        &mut admission(),
        &mut |at, row| {
            rows[at].push(row);
            Ok(true)
        },
    )?;
    Ok(rows.pop().unwrap().pop())
}

#[test]
fn index_membership_is_derived_from_signers() {
    let metadata = metadata(false);
    let (identity, metadata) = identity_of(&metadata).unwrap();
    let table = Table::new(Arc::clone(&metadata), &identity).unwrap().unwrap();
    let index = Entry::Index(path(AccountId32::type_info()));
    let aliases = extension(true);
    let extension = extension(false);
    let signed = body(Preamble::Signed(MultiAddress::Id(AccountId32::new([31; 32])), [37; 64], ()));
    let row = body_row(&index, &extension, Some(&table), &signed, 19, 3).unwrap().unwrap();
    assert_eq!(
        row,
        presence(
            (vec![31_u8; 32], Entry::Extrinsics, Compact(3_u32).encode()).encode(),
            19,
            Presence::Present
        )
    );
    let unsigned = body(Preamble::Bare(4));
    assert!(body_row(&index, &extension, Some(&table), &unsigned, 19, 0).unwrap().is_none());
    // A byte payload holding the account's width names the account its leading bytes spell, with
    // the key of an `Id` signer; an address that names none has no row and is no refusal.
    for (address, account) in [
        (MultiAddress::Raw(vec![31; 32]), Some([31_u8; 32])),
        (MultiAddress::Raw([[31; 32], [41; 32]].concat()), Some([31; 32])),
        (MultiAddress::Address32([31; 32]), Some([31; 32])),
        (MultiAddress::Raw(vec![31; 31]), None),
        (MultiAddress::Address20([31; 20]), None),
        (MultiAddress::Index(5), None),
    ] {
        let signed = body(Preamble::Signed(address, [37; 64], ()));
        assert_eq!(
            body_row(&index, &extension, Some(&table), &signed, 19, 4).unwrap(),
            account.map(|account| {
                let key = (account.to_vec(), Entry::Extrinsics, Compact(4_u32).encode()).encode();
                presence(key, 19, Presence::Present)
            })
        );
    }
    for raw in [&unsigned, &signed] {
        assert!(body_row(&index, &extension, None, raw, 19, 4).unwrap().is_none());
    }
    assert!(
        body_row(&Entry::Index(path(Alias::type_info())), &extension, Some(&table), &signed, 19, 3)
            .unwrap()
            .is_none()
    );
    let mut both = vec![Vec::new(), Vec::new()];
    let other = Entry::Index(path(Alias::type_info()));
    let _ = index::bodies_of(
        &[0, 1],
        &[&index, &other],
        &extension,
        Some(&table),
        &index::Body { encoded: &signed, block: 19, position: 3 },
        &mut admission(),
        &mut |at, row| {
            both[at].push(row);
            Ok(true)
        },
    )
    .unwrap();
    assert_eq!(both, [vec![row.clone()], Vec::new()]);
    let mut both = vec![Vec::new(), Vec::new()];
    let other = Entry::Index(path(Alias::type_info()));
    let _ = index::bodies_of(
        &[0, 1],
        &[&index, &other],
        &extension,
        Some(&table),
        &index::Body { encoded: &signed, block: 19, position: 3 },
        &mut admission(),
        &mut |at, row| {
            both[at].push(row);
            Ok(true)
        },
    )
    .unwrap();
    assert_eq!(both, [vec![row.clone()], Vec::new()]);
    let mut delivered = 0;
    assert!(
        !index::bodies_of(
            &[0, 1],
            &[&index, &index],
            &extension,
            Some(&table),
            &index::Body { encoded: &signed, block: 19, position: 3 },
            &mut admission(),
            &mut |_, emitted| {
                delivered += 1;
                assert_eq!(emitted, row);
                Ok(false)
            },
        )
        .unwrap()
    );
    assert_eq!(delivered, 1);
    let alias_index = Entry::Index(path(AccountId32::type_info()).min(path(Alias::type_info())));
    assert_eq!(
        body_row(&alias_index, &aliases, Some(&table), &signed, 19, 3).unwrap().unwrap(),
        row
    );
}

#[test]
fn walked_signer_preserves_its_decoder_reservation_error() {
    #[derive(TypeInfo, Encode)]
    struct Signer(Vec<Self>);
    let metadata = prefixed::<(), MultiAddress<Signer, u32>>(false, false, false);
    let table = Table::new(Arc::new(metadata), &[0; 32]).unwrap().unwrap();
    let index = Entry::Index(path(Signer::type_info()));
    let signer = Signer(vec![Signer(Vec::new())]);
    let expected = signer.encode();
    let mut payload =
        Preamble::Signed(MultiAddress::<_, u32>::Id(signer), [37_u8; 64], ()).encode();
    payload.extend(Call::Keys(KeysCall::Read(7)).encode());
    let encoded = payload.encode();
    let extension = extension(false);
    let row = body_row(&index, &extension, Some(&table), &encoded, 19, 3).unwrap().unwrap();
    assert_eq!(row.key(), (expected, Entry::Extrinsics, Compact(3_u32).encode()).encode());

    let budget = Arc::new(
        Budget::with_reservation(32 << 20, |bytes| {
            if bytes == 0 {
                return Ok(());
            }
            Err(MemoryError::Reservation(Box::new(io::Error::other("signer walk refused"))))
        })
        .unwrap(),
    );
    let error = index::bodies_of(
        &[0],
        &[&index],
        &extension,
        Some(&table),
        &index::Body { encoded: &encoded, block: 19, position: 3 },
        &mut budget.charge(0).unwrap(),
        &mut |_, _| panic!("a refused signer emits no rows"),
    )
    .unwrap_err();
    let StoreError::MemoryAdmission(cause) = error else {
        panic!("original signer decoder error: {error}")
    };
    assert_eq!(cause.downcast_ref::<io::Error>().unwrap().to_string(), "signer walk refused");
    assert_eq!(budget.remaining_shared(), budget.limit());
}

/// Finney block 9,495,815's extrinsic 9 is signed with a `MultiAddress::Raw` address: the account
/// index has its row under the account its first 32 bytes spell, keyed as every other signed
/// extrinsic of the block is under its `Id` account.
#[test]
fn finalized_raw_address_signer_has_its_index_row() {
    use shukuzo_test_support::raw_signer;
    let (_, extrinsics, metadata) = raw_signer::block();
    let table = Table::new(Arc::new(metadata), &[0; 32]).unwrap().unwrap();
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let mut rows = Vec::new();
    for (position, encoded) in extrinsics.iter().enumerate() {
        let row = body_row(
            &index,
            &extension,
            Some(&table),
            encoded,
            raw_signer::NUMBER,
            position as u32,
        )
        .unwrap();
        let mut payload = &encoded[..];
        let _ = <Compact<u32> as parity_scale_codec::Decode>::decode(&mut payload).unwrap();
        assert_eq!(row.is_some(), payload[0] == 0x84, "extrinsic {position}");
        if position == raw_signer::RAW {
            assert_eq!(payload[..2], [0x84, 2]);
        }
        rows.extend(row.map(|row| (position, row)));
    }
    assert_eq!(
        rows.iter().map(|(position, _)| *position).collect::<Vec<_>>(),
        [3, 4, 5, 6, 7, 8, 9, 10, 11]
    );
    for (position, row) in rows {
        let encoded = &extrinsics[position];
        let account = table.signed_account(encoded, &mut admission()).unwrap().unwrap();
        assert_eq!(
            extraction::signer(
                Some(&table),
                encoded,
                raw_signer::NUMBER,
                position as u32,
                &mut admission()
            )
            .unwrap(),
            Some(account)
        );
        if position == raw_signer::RAW {
            assert_eq!(account, raw_signer::ACCOUNT);
        }
        let key = (account, Entry::Extrinsics, Compact(position as u32).encode()).encode();
        assert_eq!(row, presence(key, raw_signer::NUMBER, Presence::Present));
    }
}

#[test]
fn signer_the_declaration_does_not_decode_has_no_index_row() {
    let metadata = metadata(false);
    let (identity, metadata) = identity_of(&metadata).unwrap();
    let table = Table::new(Arc::clone(&metadata), &identity).unwrap().unwrap();
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    // A signed preamble of an extrinsic version the SDK does not know, a signed `Id` address
    // shorter than an account, a `Raw` address longer than the extrinsic and a variant
    // `MultiAddress` does not declare.
    for payload in [
        [
            vec![0x86, 0],
            [31; 32].to_vec(),
            [37; 64].to_vec(),
            Call::Keys(KeysCall::Read(7)).encode(),
        ]
        .concat(),
        vec![0x84, 0, 31, 31, 31, 31, 31],
        [vec![0x84, 2], Compact(64_u32).encode(), [31; 40].to_vec()].concat(),
        [vec![0x84, 5], [31; 32].to_vec(), [37; 64].to_vec()].concat(),
    ] {
        assert_eq!(
            body_row(&index, &extension, Some(&table), &payload.encode(), 19, 3).unwrap(),
            None
        );
    }
}

fn admission() -> Charge {
    Arc::new(Budget::new(32 << 20).unwrap()).charge(0).unwrap()
}

#[test]
fn index_derivation_admits_before_metadata_workspace() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let mut charge = Arc::new(Budget::new(1).unwrap()).charge(0).unwrap();
    let result = storage(
        &Storage::Snapshot(index),
        &(10..=10),
        &[(10..=10, None)],
        BTreeMap::new(),
        BTreeMap::new(),
        &mut charge,
    );
    assert_eq!(result.map(|_| ()).unwrap_err().kind(), ErrorKind::Exhausted);
}

#[test]
fn flat_snapshot_keeps_only_its_native_workspace_charged() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let index = Entry::Index(path(AccountId32::type_info()));
    let declaration = schema(&metadata(false), &extension(false), &index).unwrap();
    let mut keys: Keys = declaration
        .as_ref()
        .unwrap()
        .keys()
        .map(|entry| (entry.clone(), BTreeSet::new()))
        .collect();
    let merkle = crate::store::tests::stated(&store, |write| {
        let mut flat = crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap();
        for number in 0..128_u32 {
            let mut account = [0_u8; 32];
            account[..4].copy_from_slice(&number.to_le_bytes());
            let mut other = account;
            if number % 2 == 1 {
                other[31] = 1;
            }
            for (name, suffix) in [
                ("First", account.to_vec()),
                ("Second", [sp_crypto_hashing::twox_64(&account).as_slice(), &account].concat()),
                ("Repeated", [account.as_slice(), &other].concat()),
            ] {
                let key = [encode_storage_key_prefix("Keys", name).as_slice(), &suffix].concat();
                crate::state::flat::tests::set(
                    &mut flat,
                    &key.as_slice(),
                    Some(StorageBytes::inline([0_u8; 4].as_slice())),
                    crate::state::flat::History::at(0),
                );
                let _ = keys.get_mut(&entry(name)).unwrap().insert(suffix);
            }
        }
        drop(flat);
        crate::state::tests::merkle(
            &crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap(),
        )
        .unwrap()
        .0
    });
    let write = store.core().db.begin_write().unwrap();
    let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (10, [0; 32])).unwrap();
    {
        let mut metadata = write.open_table(crate::store::METADATA).unwrap();
        let _ = metadata.insert(crate::store::HISTORY_HEAD, 10).unwrap();
        crate::store::write_metadata(&mut metadata, crate::store::COMPLETE, Some(10)).unwrap();
    }
    store.commit_flushed(write, store.core().facts()).unwrap();
    crate::store::tests::overlay(&store, merkle);
    let schemas = [(10..=10, declaration)];
    let expected = storage(
        &Storage::Snapshot(index.clone()),
        &(10..=10),
        &schemas,
        keys.clone(),
        BTreeMap::new(),
        &mut admission(),
    )
    .unwrap();
    assert_eq!(expected.len(), 448);
    let state = crate::store::tests::state(&store).unwrap();
    let budget = Arc::new(Budget::new(32 << 20).unwrap());
    let snapshot =
        index::snapshot(&store, Some(&state), &index, &schemas, 10, Some(&budget), None).unwrap();
    let actual = index::Rows::Snapshot { snapshot: &snapshot, active: None }
        .native(crate::file::READ_BYTES)
        .unwrap()
        .map(|row| {
            let row = row.unwrap();
            assert_eq!(row.payload(), [1, 0, 0, 0, 0]);
            row
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
    assert_eq!(snapshot.charge().bytes(), snapshot.held());
    let mut publication = store.core().facts();
    let write = store.core().db.begin_write().unwrap();
    {
        let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
        for (entry, suffixes) in &keys {
            // reason: the generated declaration has only the three FRAME main-storage sources.
            let Entry::Main(prefix) = entry else { panic!("generated main storage source") };
            let rows = suffixes
                .iter()
                .map(|suffix| {
                    crate::file::raw::storage(
                        &[prefix.bytes(), suffix].concat(),
                        10,
                        Some(StorageBytes::inline(&[0_u8; 4])),
                        crate::file::READ_BYTES,
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>();
            let kind = crate::file::Kind::Storage(Storage::Snapshot(entry.clone()));
            let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
            let identity = crate::file::write_test(
                output.as_file_mut(),
                shukuzo_test_utils::directory::scratch().path(),
                store.chain(),
                &kind,
                &crate::file::Range::Snapshot(10),
                &rows,
                32 << 20,
            )
            .unwrap();
            let _ = output.persist(store.core().directory.join(identity.name())).unwrap();
            let record = crate::file::tests::record(&store, identity, &kind, 10);
            publication.insert(store.core(), &(kind.clone(), 10), &record).unwrap();
            let _ = files.insert((kind, 10), record).unwrap();
        }
    }
    let removed = [encode_storage_key_prefix("Keys", "First").as_slice(), &[0_u8; 32]].concat();
    store.commit_flushed(write, publication).unwrap();
    crate::store::tests::stated(&store, |write| {
        let _ = crate::state::flat::Trie::open(write, &crate::state::flat::MAIN)
            .unwrap()
            .head
            .remove(removed.as_slice())
            .unwrap();
    });
    let held = index::snapshot(&store, None, &index, &schemas, 10, Some(&budget), None).unwrap();
    let from_files = index::Rows::Snapshot { snapshot: &held, active: None }
        .native(crate::file::READ_BYTES)
        .unwrap()
        .map(|row| {
            let row = row.unwrap();
            assert_eq!(row.payload(), [1, 0, 0, 0, 0]);
            row
        })
        .collect::<Vec<_>>();
    assert_eq!(from_files, expected);
    assert_eq!(held.charge().bytes(), held.held());
    let before = budget.remaining_shared();
    let checks = core::cell::Cell::new(0_usize);
    let active = || {
        let checked = checks.get();
        checks.set(checked + 1);
        checked < 64
    };
    let cancelled =
        index::snapshot(&store, None, &index, &schemas, 10, Some(&budget), Some(&active));
    let error = match cancelled {
        Err(error) => error,
        Ok(_) => panic!("Index snapshot source rows must observe the received liveness predicate"),
    };
    assert_eq!(error.kind(), ErrorKind::Request);
    assert!(checks.get() >= 65);
    assert_eq!(budget.remaining_shared(), before);
    let held_directory = held.directory().path().to_path_buf();
    let directory = snapshot.directory().path().to_path_buf();
    let kind = crate::file::Kind::Storage(Storage::Snapshot(index.clone()));
    let mut original = tempfile::NamedTempFile::new().unwrap();
    let mut bounded = tempfile::NamedTempFile::new().unwrap();
    let mut reconstructed = tempfile::NamedTempFile::new().unwrap();
    let slice = expected
        .iter()
        .map(|row| crate::import::Row {
            key: row.key().to_vec(),
            block: row.block,
            value: row.clone().into_stored().unwrap(),
        })
        .collect::<Vec<_>>();
    for (rows, output) in [
        (index::Rows::Slice(&slice), original.as_file_mut()),
        (index::Rows::Snapshot { snapshot: &snapshot, active: None }, bounded.as_file_mut()),
        (index::Rows::Snapshot { snapshot: &held, active: None }, reconstructed.as_file_mut()),
    ] {
        assert!(
            crate::close::write(
                &store,
                &state,
                crate::close::Region { kind: &kind, rows: Some(&rows) },
                crate::file::Range::Snapshot(10),
                output,
                None
            )
            .unwrap()
            .is_some()
        );
    }
    assert_eq!(std::fs::read(original.path()).unwrap(), std::fs::read(bounded.path()).unwrap());
    assert_eq!(
        std::fs::read(original.path()).unwrap(),
        std::fs::read(reconstructed.path()).unwrap()
    );
    drop(held);
    drop(snapshot);
    assert!(!held_directory.exists());
    assert!(!directory.exists());
    assert_eq!(budget.remaining_shared(), budget.limit());
    assert_eq!(
        index::snapshot(&store, Some(&state), &index, &[], 10, Some(&budget), None)
            .err()
            .unwrap()
            .kind(),
        ErrorKind::Unavailable
    );
    assert_eq!(budget.remaining_shared(), budget.limit());
    let small = Arc::new(Budget::new(1024).unwrap());
    assert_eq!(
        index::snapshot(&store, Some(&state), &index, &schemas, 10, Some(&small), None)
            .err()
            .unwrap()
            .kind(),
        ErrorKind::Exhausted
    );
    assert_eq!(small.remaining_shared(), small.limit());
    let write = store.core().db.begin_write().unwrap();
    let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (20, [0; 32])).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    let gap = [(11..=11, schemas[0].1.clone())];
    assert!(matches!(
        index::snapshot(&store, None, &index, &gap, 11, Some(&budget), None),
        Err(error) if error.kind() == ErrorKind::Unavailable
    ));
    assert_eq!(budget.remaining_shared(), budget.limit());
}

#[test]
fn repeated_presence_keeps_only_live_index_rows_charged() {
    index_changes_resource_case(false);
}

#[test]
fn event_decodes_keep_only_live_index_rows_charged() {
    index_changes_resource_case(true);
}

#[test]
fn unchanged_source_values_do_not_accumulate_index_workspace() {
    index_changes_resource_rows(false, 8);
}

fn index_changes_resource_case(with_events: bool) {
    index_changes_resource_rows(with_events, 1);
}

fn index_changes_resource_rows(with_events: bool, key_count: u32) {
    index_closing_source_rows(with_events, key_count, false, false);
}

#[test]
fn closing_metadata_boundary_includes_unwritten_members() {
    index_closing_source_rows(false, 8, true, false);
}

#[test]
fn closing_first_history_point_keeps_carried_event_occurrences() {
    index_closing_source_rows(true, 1, false, true);
}

fn index_closing_source_rows(with_events: bool, key_count: u32, birth: bool, carried: bool) {
    let end = if birth || carried { 4 } else { BLOCKS_PER_FILE - 1 };
    {
        let directory = shukuzo_test_utils::directory::scratch();
        let source = entry(if with_events { "Events" } else { "First" });
        let source_key =
            encode_storage_key_prefix("Keys", if with_events { "Events" } else { "First" });
        let account = [7_u8; 32];
        let (initial_key, initial_value) = if carried {
            (
                source_key.to_vec(),
                [Compact(1_u32).encode(), vec![1, 0, 0], account.to_vec(), vec![0]].concat(),
            )
        } else if with_events {
            (b"unrelated".to_vec(), vec![1])
        } else {
            ([source_key.as_slice(), &account].concat(), 0_u32.encode())
        };
        let initial_hashed = StateVersion::V1
            .state_value_threshold()
            .is_some_and(|threshold| initial_value.len() >= threshold as usize);
        let initial_keys = (0..key_count)
            .map(|number| {
                let mut key = initial_key.clone();
                if number != 0 {
                    let start = key.len() - 4;
                    key[start..].copy_from_slice(&number.to_le_bytes());
                }
                key
            })
            .collect::<Vec<_>>();
        let mut state = sp_state_machine::new_in_mem::<BlakeTwo256>();
        state.insert(
            vec![(
                None,
                initial_keys.iter().map(|key| (key.clone(), Some(initial_value.clone()))).collect(),
            )],
            StateVersion::V1,
        );
        let header = shukuzo_core::block::Header {
            number: 1,
            state_root: *state.root(),
            extrinsics_root: Default::default(),
            parent_hash: Default::default(),
            digest: Default::default(),
        };
        let forks = [shukuzo_test_support::spec::fork(0, (header.hash(), 1))];
        let finalized = crate::finality::tests::authority_set(&forks)
            .unwrap()
            .advance(&[header], None)
            .unwrap()
            .unwrap();
        let store = crate::store::tests::open(directory.path(), &forks);
        {
            let _import = store.import_lock().write();
            let _ = store
                .bootstrap(
                    initial_keys.iter().map(|key| {
                        Ok(crate::Row {
                            child: None,
                            key: key.clone(),
                            value: StorageBytes {
                                hashed: initial_hashed,
                                bytes: initial_value.clone(),
                            },
                        })
                    }),
                    &finalized,
                    None,
                )
                .unwrap();
        }
        let metadata = evented::<RuntimeEvent>(false, with_events, false);
        let index = Entry::Index(path(AccountId32::type_info()));
        let mut declaration = schema(&metadata, &extension(false), &index).unwrap();
        declaration.as_mut().unwrap().retain(|entry, _| entry == &source);
        let rows = (if carried { 3 } else { 2 }..=end)
            .filter(|_| !birth)
            .flat_map(|block| initial_keys.iter().map(move |key| (block, key)))
            .map(|(block, key)| {
                let value = if with_events {
                    let mut account = [0_u8; 32];
                    account[..4].copy_from_slice(&block.to_be_bytes());
                    [Compact(1_u32).encode(), vec![1, 0, 0], account.to_vec(), vec![0]].concat()
                } else {
                    block.encode()
                };
                crate::file::raw::storage(
                    if with_events { source_key.as_slice() } else { key.as_slice() },
                    block,
                    Some(StorageBytes::inline(&value)),
                    crate::file::READ_BYTES,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let bodies = (2..=end)
            .map(|block| {
                crate::file::raw::body(block, StateVersion::V1, &[&[0]], crate::file::READ_BYTES)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let write = store.core().db.begin_write().unwrap();
        let mut publication = store.core().facts();
        {
            let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
            for (entry, mut rows) in [(source.clone(), rows), (Entry::Extrinsics, bodies)] {
                rows.sort_by(|left, right| {
                    left.key().cmp(right.key()).then_with(|| left.block.cmp(&right.block))
                });
                if rows.is_empty() {
                    continue;
                }
                let kind = crate::file::Kind::Storage(Storage::Changes(entry));
                let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
                let identity = crate::file::write_test(
                    output.as_file_mut(),
                    shukuzo_test_utils::directory::scratch().path(),
                    store.chain(),
                    &kind,
                    &crate::file::Range::Changes(2..=end),
                    &rows,
                    32 << 20,
                )
                .unwrap();
                let _ = output.persist(store.core().directory.join(identity.name())).unwrap();
                let record = crate::file::tests::record(&store, identity, &kind, 2);
                publication.insert(store.core(), &(kind.clone(), 2), &record).unwrap();
                let _ = files.insert((kind, 2), record).unwrap();
            }
        }
        store.commit_flushed(write, publication).unwrap();
        let schemas = if birth {
            vec![(1..=2, None), (3..=end, declaration)]
        } else {
            vec![(1..=end, declaration)]
        };
        let declarations = [(1..=end, None)];
        let wanted =
            [index::Wanted::new(&index, schemas.as_slice(), if birth { 3 } else { 2 }..=end)];
        let budget = Arc::new(Budget::new(2 << 20).unwrap());
        let builders = builders(&store, &wanted);
        let mut preparation = index::closing::Preparation::new(
            &store,
            &wanted,
            &declarations,
            index::closing::Points {
                base: 1,
                history: index::first_point(
                    &store
                        .core()
                        .db
                        .begin_read()
                        .unwrap()
                        .open_table(crate::store::METADATA)
                        .unwrap(),
                )
                .unwrap(),
            },
            store.core().published.load_full(),
            Some(&budget),
        )
        .unwrap();
        for entry in [&source, &Entry::Extrinsics] {
            let kind = crate::file::Kind::Storage(Storage::Changes(entry.clone()));
            let mut closing = preparation.partition(entry).unwrap().unwrap().bind(&builders);
            if !(birth && *entry == source) {
                let pin = store.pin(&kind, 2).unwrap();
                let input_charge = budget.charge(2 * crate::file::READ_BYTES).unwrap();
                let mut input = pin.scan_keys(crate::file::READ_BYTES, 2..=end, None).unwrap();
                while let Some(required) = input.required().unwrap() {
                    assert!(
                        required <= input_charge.bytes(),
                        "native test page exceeds admitted input"
                    );
                    let rows = input.read(required).unwrap().unwrap();
                    for row in rows {
                        closing.row(&kind, &row).unwrap();
                    }
                }
                drop(input);
                drop(input_charge);
            }
            closing.end(&kind).unwrap();
            closing.finish().unwrap();
        }
        let retained = if with_events { 1 << 20 } else { 128 << 10 };
        assert!(budget.limit() - budget.remaining_shared() < retained);
        preparation.prepared().bind(&builders).finish().unwrap();
        let actual = emitted(builders);
        let expected = if birth {
            initial_keys
                .iter()
                .map(|key| {
                    row(&key[source_key.len()..], "First", &key[source_key.len()..], 3, true)
                })
                .collect::<Vec<_>>()
        } else if with_events {
            (2..=end)
                .map(|block| {
                    let mut account = [0_u8; 32];
                    if carried && block == 2 {
                        account = [7; 32];
                    } else {
                        account[..4].copy_from_slice(&block.to_be_bytes());
                    }
                    row(&account, "Events", &[0, 0, 0], block, true)
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let mut expected = expected;
        sort(&mut expected);
        assert_eq!(actual, [expected]);
        assert_eq!(budget.remaining_shared(), budget.limit());
    }
}

#[test]
fn repeated_membership_transitions_release_temporary_workspace() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let declaration = schema(&metadata(false), &extension(false), &index).unwrap();
    let mut keys: Keys = declaration
        .as_ref()
        .unwrap()
        .keys()
        .map(|entry| (entry.clone(), BTreeSet::new()))
        .collect();
    let mut writes = Vec::new();
    let mut expected = Vec::new();
    for number in 0..8_u32 {
        let mut account = [7_u8; 32];
        account[..4].copy_from_slice(&number.to_le_bytes());
        let _ = keys.get_mut(&entry("First")).unwrap().insert(account.to_vec());
        for block in 2..BLOCKS_PER_FILE {
            let present = block % 2 != 0;
            writes.push((account.to_vec(), block, present));
            expected.push(row(&account, "First", &account, block, present));
        }
    }
    sort(&mut expected);
    let budget = Arc::new(Budget::new(32 << 20).unwrap());
    {
        let mut charge = budget.charge(0).unwrap();
        let actual = storage(
            &Storage::Changes(index),
            &(2..=BLOCKS_PER_FILE - 1),
            &[(1..=BLOCKS_PER_FILE - 1, declaration)],
            keys,
            BTreeMap::from([(entry("First"), writes)]),
            &mut charge,
        )
        .unwrap();
        assert_eq!(actual, expected);
        let live =
            actual.capacity() * size_of::<Row>() + actual.iter().map(Row::capacity).sum::<usize>();
        assert!(charge.bytes() >= live);
        drop(actual);
    }
    assert_eq!(budget.remaining_shared(), budget.limit());
}

#[test]
fn membership_output_capacity_and_scratch_share_bounded_admission() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let declaration = schema(&metadata(false), &extension(false), &index).unwrap();
    let sources =
        [index::Declaration { blocks: 1..=BLOCKS_PER_FILE - 1, sources: declaration.as_ref() }];
    let budget = Arc::new(Budget::new(8 << 20).unwrap());
    {
        let mut charge = budget.charge(0).unwrap();
        let mut actual = Vec::new();
        for number in 0..8_u32 {
            let mut account = [7_u8; 32];
            account[..4].copy_from_slice(&number.to_le_bytes());
            changes_for_key(
                true,
                (2..BLOCKS_PER_FILE).map(|block| (block, block % 2 != 0)),
                &mut index::KeyFold {
                    domains: None,
                    schemas: &sources,
                    points: &(2..=BLOCKS_PER_FILE - 1),
                    entry: &entry("First"),
                    key: &storage_key(&entry("First"), &account),
                    output: &mut actual,
                    admit: &mut charge,
                },
            )
            .expect("membership output must retain vector capacity, not every allocation peak");
        }
        assert_eq!(actual.len(), 8 * (BLOCKS_PER_FILE as usize - 2));
        let mut actual_rows = actual.iter();
        for number in 0..8_u32 {
            let mut account = [7_u8; 32];
            account[..4].copy_from_slice(&number.to_le_bytes());
            for block in 2..BLOCKS_PER_FILE {
                assert_eq!(
                    actual_rows.next(),
                    Some(&row(&account, "First", &account, block, block % 2 != 0)),
                );
            }
        }
        assert!(actual_rows.next().is_none());
        let live =
            actual.capacity() * size_of::<Row>() + actual.iter().map(Row::capacity).sum::<usize>();
        assert_eq!(charge.bytes(), live);
        drop(actual);
    }
    assert_eq!(budget.remaining_shared(), budget.limit());
}

#[test]
fn v14_bodies_resolve_their_signers() {
    use shukuzo_test_utils::vectors::protected;

    let vector: serde_json::Value =
        serde_json::from_slice(&protected("v14-bodies/bodies.json")).unwrap();
    let runtimes = vector["runtimes"].as_array().unwrap();
    assert_eq!(runtimes.len(), 43);
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let cache = crate::runtime::Cache::new(
        &crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]),
        std::sync::Weak::new(),
        BTreeMap::new(),
    );
    for runtime in runtimes {
        let spec = runtime["spec_version"].as_u64().unwrap();
        let mut bytes = Vec::new();
        let _ = flate2::read::GzDecoder::new(
            &protected(format!("v14-bodies/metadata/{spec}.scale.gz"))[..],
        )
        .read_to_end(&mut bytes)
        .unwrap();
        let metadata = crate::runtime::Metadata::new(&bytes).unwrap();
        let RuntimeMetadata::V14(declared) = &metadata.original().1 else { panic!("V14 metadata") };
        let table = cache.table(&metadata.identity(), || Ok(Some(metadata.clone()))).unwrap();
        let mut signed = 0;
        for block in runtime["blocks"].as_array().unwrap() {
            let number = u32::try_from(block["number"].as_u64().unwrap()).unwrap();
            let extrinsics: Vec<Vec<u8>> = block["extrinsics"]
                .as_array()
                .unwrap()
                .iter()
                .map(|extrinsic| hex::decode(&extrinsic.as_str().unwrap()[2..]).unwrap())
                .collect();
            assert_eq!(
                format!(
                    "{:?}",
                    BlakeTwo256::ordered_trie_root(extrinsics.clone(), StateVersion::V0)
                ),
                block["extrinsics_root"].as_str().unwrap()
            );
            for (position, encoded) in extrinsics.iter().enumerate() {
                let position = u32::try_from(position).unwrap();
                let row = body_row(&index, &extension, table.as_deref(), encoded, number, position)
                    .unwrap();
                let decoded = frame_decode::extrinsics::decode_extrinsic(
                    &mut &encoded[..],
                    declared,
                    &declared.types,
                )
                .unwrap();
                let signer = extraction::signer(
                    table.as_deref(),
                    encoded,
                    number,
                    position,
                    &mut admission(),
                )
                .unwrap();
                let Some(payload) = decoded.signature_payload() else {
                    assert!(row.is_none());
                    assert!(signer.is_none());
                    continue;
                };
                // MultiAddress::Id is SCALE variant zero, one byte before the account.
                let account = &encoded[payload.address_range()][1..];
                assert_eq!(
                    signer,
                    Some(account),
                    "spec {spec} block {number} extrinsic {position}"
                );
                assert_eq!(
                    row,
                    Some(presence(
                        (account, Entry::Extrinsics, Compact(position).encode()).encode(),
                        number,
                        Presence::Present
                    )),
                    "spec {spec} block {number} extrinsic {position}"
                );
                signed += 1;
            }
        }
        assert!(signed > 0, "spec {spec} signed bodies");
    }
}

#[test]
fn earlier_declaration_change_rederives_snapshot() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let base = schema(&metadata(false), &extension, &index).unwrap();
    let changed = schema(&metadata(true), &extension, &index).unwrap();
    let files = crate::store::Catalogue::new_sync();
    let kind = crate::file::Kind::Storage(Storage::Snapshot(index.clone()));
    let record = crate::close::tests::native_record(
        &store,
        &kind,
        crate::file::Range::Snapshot(4095),
        Vec::new(),
    );
    let kept = {
        let _files = store.core().files.read();
        crate::pin::Kept::new(store.core(), &(kind, 4095), record).unwrap()
    };
    let previous = crate::close::snapshot::Previous { block: 4095, kept: &kept };
    let writing = crate::close::Writing::new(&store).unwrap();
    let lease = Arc::new({
        let _files = store.core().files.read();
        store.core().lease(4095)
    });
    let account = [3_u8; 32];
    let mut state = sp_state_machine::new_in_mem::<BlakeTwo256>();
    state.insert(
        vec![(
            None,
            vec![(
                [encode_storage_key_prefix("Keys", "First").as_slice(), &account].concat(),
                Some(0_u32.encode()),
            )],
        )],
        StateVersion::V1,
    );
    for (case, declarations) in [
        vec![(4095..=5000, base.clone()), (5001..=8191, changed.clone())],
        vec![(4095..=5000, None), (5001..=8191, base.clone())],
        vec![(4095..=5000, base.clone()), (5001..=6000, changed), (6001..=8191, base.clone())],
    ]
    .into_iter()
    .enumerate()
    {
        assert!(!index::declarations_stable(&declarations, 4095, 8191));
        let mode = index::SnapshotMode::new(Some(&declarations), Some(previous), &files, 8191)
            .unwrap()
            .unwrap();
        assert!(matches!(&mode, index::SnapshotMode::Full(_)));
        let snapshot = mode
            .snapshot(
                index::Writer { writing: &writing, lease: &lease },
                &state,
                &index,
                8191,
                &BTreeMap::new(),
            )
            .unwrap();
        let actual = snapshot
            .indexed_rows(snapshot.maximum(), None, index::snapshot::Removals::Included)
            .unwrap()
            .map(|row| {
                let row = row.unwrap();
                (row.row.key().to_vec(), row.row.block, row.membership)
            })
            .collect::<Vec<_>>();
        let expected = if case == 0 {
            Vec::new()
        } else {
            vec![((account.as_slice(), entry("First"), account.as_slice()).encode(), 8191, true)]
        };
        assert_eq!(actual, expected);
    }
    let declarations = vec![(4095..=8191, base)];
    assert!(index::declarations_stable(&declarations, 4095, 8191));
    assert!(matches!(
        index::SnapshotMode::new(Some(&declarations), Some(previous), &files, 8191).unwrap(),
        Some(index::SnapshotMode::Merged { .. })
    ));
}

#[test]
fn declaration_removal_rederives_snapshot_content() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let declaration = schema(&metadata(false), &extension, &index).unwrap().map(|mut sources| {
        sources.retain(|source, _| *source == entry("First"));
        sources
    });
    let keys: Keys = declaration
        .iter()
        .flatten()
        .map(|(entry, _)| (entry.clone(), BTreeSet::from([vec![3; 32]])))
        .collect();
    let mut charge = admission();
    let present = membership(declaration.as_ref(), &keys, &mut charge).unwrap();
    let removed = membership(None, &keys, &mut charge).unwrap();
    assert!(!present.is_empty());
    assert_eq!(
        present,
        BTreeSet::from([([3_u8; 32].as_slice(), entry("First"), [3_u8; 32].as_slice()).encode()])
    );
    assert!(removed.is_empty());
    let declarations = vec![(4095..=5000, declaration), (5001..=8191, None)];
    assert!(!index::declarations_stable(&declarations, 4095, 8191));
    let kind = crate::file::Kind::Storage(Storage::Snapshot(index.clone()));
    let record = crate::close::tests::native_record(
        &store,
        &kind,
        crate::file::Range::Snapshot(4095),
        Vec::new(),
    );
    let kept = {
        let _files = store.core().files.read();
        crate::pin::Kept::new(store.core(), &(kind, 4095), record).unwrap()
    };
    let previous = crate::close::snapshot::Previous { block: 4095, kept: &kept };
    assert!(
        index::SnapshotMode::new(
            Some(&declarations),
            Some(previous),
            &crate::store::Catalogue::new_sync(),
            8191,
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn index_occurrence_exclusions_are_per_index() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let declaration = schema(&metadata(false), &extension, &index).unwrap();
    let mut other = declaration.clone();
    for (_, (_, positions)) in other.iter_mut().flatten() {
        positions.clear();
    }
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let subject =
        index::occurrence_exclusions(&[(4095..=8191, declaration)], 8191, Some(&budget)).unwrap();
    let other = index::occurrence_exclusions(&[(4095..=8191, other)], 8191, Some(&budget)).unwrap();
    let first = entry("First");
    assert!(!subject.0.contains(&first));
    assert!(other.0.contains(&first));
}

/// Closing's pass and the derivation from the kept files give equal Index rows over two ranges
/// of one closing: 4092..=4095 from the first history point, where `First` and `Second` have
/// snapshot files and `Repeated` is absent, and 4094..=4095, whose parent state 4093 is
/// reconstructed through kept history. `First` has no changes and leaves the index at the
/// declaration change at 4094; the event value of the first history point is carried into it.
/// Every derived Index file is deleted, so neither path can read one.
#[test]
fn closing_and_kept_file_index_rows_are_equal() {
    use sp_storage::well_known_keys::CODE;
    use sp_trie::{LayoutV1, TrieConfiguration as _};

    let prefix = |name| encode_storage_key_prefix("Keys", name).to_vec();
    let first = |account: u8| [prefix("First"), vec![account; 32]].concat();
    let second = |account: u8| {
        let account = [account; 32];
        [prefix("Second"), sp_core::hashing::twox_64(&account).to_vec(), account.to_vec()].concat()
    };
    let repeated =
        |left: u8, right: u8| [prefix("Repeated"), vec![left; 32], vec![right; 32]].concat();
    let record =
        |account: u8| [Compact(1_u32).encode(), vec![1, 0, 0], vec![account; 32], vec![0]].concat();
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        prefixed::<RuntimeEvent, MultiAddress<AccountId32, u32>>(false, true, false),
    );
    let bootstrap = BTreeMap::from([
        (CODE.to_vec(), code.clone()),
        (first(1), 0_u32.encode()),
        (first(2), 0_u32.encode()),
        (second(3), 0_u32.encode()),
        (second(4), 0_u32.encode()),
        (prefix("Events"), record(7)),
    ]);
    let mut states = vec![bootstrap.clone(), bootstrap];
    let edits = [
        vec![
            (second(3), None),
            (second(4), Some(5_u32.encode())),
            (repeated(8, 9), Some(1_u32.encode())),
            (prefix("Events"), Some(record(10))),
        ],
        vec![(second(5), Some(6_u32.encode())), (repeated(9, 9), Some(1_u32.encode()))],
        vec![
            (second(5), None),
            (second(3), Some(7_u32.encode())),
            (repeated(8, 9), None),
            (prefix("Events"), Some(record(11))),
        ],
    ];
    for edit in edits {
        let mut state = states.last().unwrap().clone();
        for (key, value) in edit {
            let _ = match value {
                Some(value) => state.insert(key, value),
                None => state.remove(&key),
            };
        }
        states.push(state);
    }
    let signed = |account: u8| {
        OpaqueExtrinsic::from_bytes(&body(Preamble::Signed(
            MultiAddress::Id(AccountId32::new([account; 32])),
            [37; 64],
            (),
        )))
        .unwrap()
    };
    let bare = OpaqueExtrinsic::from_bytes(&body(Preamble::Bare(4))).unwrap();
    let bodies = [Vec::new(), Vec::new(), vec![signed(20), bare], Vec::new(), vec![signed(21)]];
    let headers = shukuzo_test_support::history::headers(
        4091,
        sp_core::H256::zero(),
        states.iter().zip(&bodies).map(|(state, bodies)| {
            (
                LayoutV1::<BlakeTwo256>::trie_root(state),
                BlakeTwo256::ordered_trie_root(
                    bodies.iter().map(Encode::encode).collect(),
                    StateVersion::V1,
                ),
            )
        }),
    );
    let forks: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(position, header)| {
            shukuzo_test_support::spec::fork(position as u64, (header.hash(), header.number))
        })
        .collect();
    let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
        "generated",
        [(CODE.to_vec(), code)],
        &forks,
    ))
    .unwrap();
    let chain = crate::chain::Request::new(
        &document,
        &crate::chain::tests::executor(),
        Some(core::num::NonZeroU32::new(BLOCKS_PER_FILE).unwrap()),
    )
    .unwrap()
    .0;
    let mut authority = chain.authority_set();
    let directory = shukuzo_test_utils::directory::scratch();
    let pool = || Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    let store = crate::Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(crate::pruning::Pruning { states: None, blocks: None }),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: pool(),
                closing: pool(),
                sync: crate::sync::testing::observed,
            },
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let finalized = authority.advance(&headers[..1], None).unwrap().unwrap();
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(
            states[0].iter().map(|(key, value)| {
                Ok(crate::Row {
                    child: None,
                    key: key.clone(),
                    value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                })
            }),
            &finalized,
            None,
        )
    }
    .unwrap();
    let close = |closed| {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(closed));
    };
    close(4091..=4091);
    for at in 1..states.len() {
        let finalized = authority.advance(&headers[at..=at], None).unwrap().unwrap();

        let _ = {
            let _import = store.import_lock().write();
            store.commit(
                crate::Candidate {
                    changes: crate::Unfinalized::new(
                        headers[at].clone(),
                        shukuzo_test_support::history::changes(&states[at - 1], &states[at]),
                        Vec::new(),
                        StateVersion::V1,
                        crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                    ),
                    body: bodies[at].encode(),
                    version: StateVersion::V1,
                },
                &finalized,
            )
        }
        .unwrap();
        if at == 1 {
            close(4092..=4092);
        }
    }
    close(4093..=4095);
    let history = index::first_point(
        &store.core().db.begin_read().unwrap().open_table(crate::store::METADATA).unwrap(),
    )
    .unwrap();
    assert_eq!(history, 4092);
    let published = store.core().published.load_full();
    let snapshot = |source: &str, point| {
        published
            .published
            .catalogue
            .contains_key(&(crate::file::Kind::Storage(Storage::Snapshot(entry(source))), point))
    };
    assert!(snapshot("First", 4092) && snapshot("Second", 4092));
    assert!(!snapshot("Second", 4093));
    let inventory = |point| {
        crate::state::kept::merkle(
            &crate::state::kept::Publication::new(store.core(), Arc::clone(&published)),
            point,
            None,
            &store.chain().genesis_hash(),
        )
        .unwrap()
        .0
    };
    let Entry::Main(absent) = entry("Repeated") else { unreachable!("main storage source") };
    assert!(inventory(4092).position(absent.bytes()).is_none());
    assert!(inventory(4093).position(absent.bytes()).is_some());
    let derived: BTreeMap<_, _> = published
        .published
        .catalogue
        .iter()
        .filter(|((kind, _), _)| {
            matches!(
                kind,
                crate::file::Kind::Storage(
                    Storage::Changes(Entry::Index(_)) | Storage::Snapshot(Entry::Index(_))
                )
            )
        })
        .map(|(_, record)| (record.record().file.hash(), record.record().file))
        .collect();
    assert_ne!(derived.len(), 0);
    for (_, file) in derived {
        std::fs::remove_file(store.core().directory.join(file.name())).unwrap();
    }

    let index = Entry::Index(path(AccountId32::type_info()));
    let declared = |upgraded| {
        schema(&evented::<RuntimeEvent>(upgraded, true, false), &extension(false), &index).unwrap()
    };
    let schemas = vec![(4091..=4093, declared(false)), (4094..=4095, declared(true))];
    assert!(schemas[0].1.as_ref().unwrap().contains_key(&entry("First")));
    assert!(!schemas[1].1.as_ref().unwrap().contains_key(&entry("First")));
    let (_, decoded) = identity_of(&evented::<RuntimeEvent>(false, true, false)).unwrap();
    let declarations = [(
        4091..=4095,
        Some(crate::schema::FileSchema::Extrinsics {
            table: Arc::new(Table::new(decoded, &[0; 32]).unwrap().unwrap()),
        }),
    )];
    let ranges = [4092..=4095, 4094..=4095];
    let wanted =
        ranges.clone().map(|blocks| index::Wanted::new(&index, schemas.as_slice(), blocks));
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let builders = builders(&store, &wanted);
    let mut closing = index::closing::Preparation::new(
        &store,
        &wanted,
        &declarations,
        index::closing::Points { base: 4091, history },
        store.core().published.load_full(),
        Some(&budget),
    )
    .unwrap();
    let sources: Vec<_> = closing.entries().iter().cloned().chain([Entry::Extrinsics]).collect();
    for source in ["First", "Second", "Repeated", "Events"] {
        assert!(sources.contains(&entry(source)), "{source} is a source");
    }
    for source in sources {
        let kind = crate::file::Kind::Storage(Storage::Changes(source.clone()));
        let mut rows = Vec::new();
        for ((held, from), _) in published.published.catalogue.iter() {
            if *held != kind {
                continue;
            }
            let mut input = store
                .pin(&kind, *from)
                .unwrap()
                .into_scan_keys(crate::file::READ_BYTES, 4092..=4095, None)
                .unwrap();
            while let Some(required) = input.required().unwrap() {
                rows.extend(input.read(required).unwrap().unwrap());
            }
        }
        rows.sort_by(|left, right| {
            left.key().cmp(right.key()).then_with(|| left.block.cmp(&right.block))
        });
        let mut observer = closing.partition(&source).unwrap().unwrap().bind(&builders);
        for row in &rows {
            observer.row(&kind, row).unwrap();
        }
        observer.end(&kind).unwrap();
        observer.finish().unwrap();
    }
    closing.prepared().bind(&builders).finish().unwrap();
    drop(published);
    let closed = emitted(builders);

    let member = |value: &[u8], source: &str, key: &[u8], block, present| {
        row(value, source, &key[32..], block, present)
    };
    let events = |account: u8, block| row(&[account; 32], "Events", &[0, 0, 0], block, true);
    let signer = |account: u8, block| {
        presence(
            (vec![account; 32], Entry::Extrinsics, Compact(0_u32).encode()).encode(),
            block,
            Presence::Present,
        )
    };
    for (rows, expected) in closed.iter().zip([
        vec![
            member(&[1; 32], "First", &first(1), 4094, false),
            member(&[3; 32], "Second", &second(3), 4093, false),
            member(&[3; 32], "Second", &second(3), 4095, true),
            member(&[8; 32], "Repeated", &repeated(8, 9), 4093, true),
            member(&[9; 32], "Repeated", &repeated(9, 9), 4094, true),
            events(7, 4092),
            events(10, 4093),
            events(11, 4095),
            signer(20, 4093),
            signer(21, 4095),
        ],
        vec![
            member(&[2; 32], "First", &first(2), 4094, false),
            member(&[5; 32], "Second", &second(5), 4094, true),
            member(&[5; 32], "Second", &second(5), 4095, false),
            member(&[8; 32], "Repeated", &repeated(8, 9), 4095, false),
            signer(21, 4095),
        ],
    ]) {
        for row in expected {
            assert!(rows.contains(&row), "closing emitted {row:?}: {rows:#?}");
        }
    }
    for (blocks, mut closed) in ranges.into_iter().zip(closed) {
        let mut derived = Vec::new();
        index::stream::rows(
            store.core(),
            None,
            store.chain(),
            index::Wanted::new(&index, &schemas, blocks),
            &declarations,
            history,
            Some(&budget),
            2,
            None,
            &mut |rows, _charge| {
                assert!(rows.len() <= 2);
                derived.extend(rows.into_iter().map(|row| {
                    let presence_of = if crate::file::storage(row.payload()).unwrap().is_some() {
                        Presence::Present
                    } else {
                        Presence::Absent
                    };
                    presence(row.key().to_vec(), row.block, presence_of)
                }));
                Ok(true)
            },
        )
        .unwrap();
        sort(&mut closed);
        sort(&mut derived);
        assert_eq!(derived, closed);
    }
}

#[test]
fn event_scanner_compilation_refuses_refunds_and_retains_only_its_program() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let metadata = evented::<RuntimeEvent>(false, true, false);
    let source = metadata.events().unwrap().clone();
    let declarations = [(10..=10, schema(&metadata, &extension, &index).unwrap())];
    let mut admit = admission();
    let selected =
        index::events(&index, &extension, &declarations, &(10..=10), &mut admit).unwrap();
    let storage = selected.first().unwrap().storage;
    let events = Arc::from(vec![selected]);
    let occurrences = |budget: &Arc<Budget>| index::Occurrences {
        events: Arc::clone(&events),
        scanners: BTreeMap::new(),
        compilation: crate::import::charge(Some(budget), 0).unwrap(),
    };
    let value = [Compact(1_u32).encode(), vec![1, 0, 0], vec![7; 32], vec![0]].concat();
    let expected = [(0, row(&[7; 32], "Events", &[0, 0, 0], 10, true))];
    let peak = Arc::new(parking_lot::Mutex::new(0));
    let observed = Arc::clone(&peak);
    let budget = Arc::new(
        Budget::with_reservation(32 << 20, move |bytes| {
            let mut maximum = observed.lock();
            *maximum = (*maximum).max(bytes);
            Ok(())
        })
        .unwrap(),
    );
    let before = budget.remaining_shared();
    let mut scanner = occurrences(&budget);
    let (compiled, heap) =
        crate::tests::allocated(|| scanner.scanner(storage).map(|(program, _)| program.size()));
    let program = compiled.unwrap();
    let retained = scanner.compilation.bytes();
    assert_eq!(
        retained,
        program
            + crate::availability::tree_bytes::<(
                [u8; super::METADATA_HASH_LEN],
                (shukuzo_core::decode::program::Program, [bool; super::PALLET_COUNT])
            )>(2)
            .unwrap()
    );
    let peak = *peak.lock();
    assert!(retained > 0);
    assert!(peak > retained, "compilation workspace precedes the finished program");
    assert!(peak >= heap, "compiler allocated {heap} bytes with only {peak} reserved");
    assert_eq!(budget.remaining_shared(), before - retained);

    let mut rows = Vec::new();
    let _ = scanner
        .values(&[0], &source, 10, &value, &mut admit, &mut |at, row| {
            rows.push((at, row));
            Ok(true)
        })
        .unwrap();
    assert_eq!(rows, expected);
    rows.clear();
    let _ = scanner
        .values(&[0], &source, 10, &value, &mut admit, &mut |at, row| {
            rows.push((at, row));
            Ok(true)
        })
        .unwrap();
    assert_eq!(rows, expected);
    assert_eq!(scanner.scanners.len(), 1);
    assert_eq!(budget.remaining_shared(), before - retained);
    drop(scanner);
    assert_eq!(budget.remaining_shared(), before);
    writeln!(
        io::stderr(),
        "event scanner compilation: peak={peak} retained={retained} released={retained}"
    )
    .unwrap();

    for limit in [1, peak - 1] {
        let refused = Arc::new(Budget::new(limit).unwrap());
        let mut scanner = occurrences(&refused);
        let mut rows = Vec::new();
        let error = scanner
            .values(&[0], &source, 10, &value, &mut admit, &mut |at, row| {
                rows.push((at, row));
                Ok(true)
            })
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Exhausted);
        assert_eq!(rows, []);
        assert!(scanner.scanners.is_empty());
        assert_eq!(refused.remaining_shared(), limit);
        scanner.compilation = crate::import::charge(Some(&budget), 0).unwrap();
        let _ = scanner
            .values(&[0], &source, 10, &value, &mut admit, &mut |at, row| {
                rows.push((at, row));
                Ok(true)
            })
            .unwrap();
        assert_eq!(rows, expected);
        assert_eq!(budget.remaining_shared(), before - retained);
        drop(scanner);
        assert_eq!(budget.remaining_shared(), before);
    }
}

#[test]
fn event_scanner_checks_its_budget_before_allocating() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let metadata = evented::<RuntimeEvent>(false, true, false);
    let source = metadata.events().unwrap();
    let declaration = schema(&metadata, &extension(false), &index).unwrap().unwrap();
    let (storage, _) = declaration.get(source).unwrap();
    let budget = Arc::new(Budget::new(1).unwrap());
    let mut occurrences = index::Occurrences {
        events: Arc::from([]),
        scanners: BTreeMap::new(),
        compilation: crate::import::charge(Some(&budget), 0).unwrap(),
    };

    let (result, peak) = crate::tests::allocated(|| occurrences.scanner(storage).map(|_| ()));
    assert!(matches!(
        result,
        Err(StoreError::InvalidValue(shukuzo_core::decode::DecodeError::InsufficientMemory {
            requested: _,
        }))
    ));
    assert_eq!(peak, 0);
    assert_eq!(crate::tests::calls(), 0);
    assert!(occurrences.scanners.is_empty());
    assert_eq!(budget.remaining_shared(), 1);
}

#[test]
fn event_occurrences_preserve_output_refusals_and_stop() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let metadata = evented::<RuntimeEvent>(false, true, false);
    let source = metadata.events().unwrap().clone();
    let declarations = [(10..=10, schema(&metadata, &extension, &index).unwrap())];
    let mut admit = admission();
    let selected =
        index::events(&index, &extension, &declarations, &(10..=10), &mut admit).unwrap();
    let events = Arc::from(vec![selected]);
    let occurrences = || index::Occurrences {
        events: Arc::clone(&events),
        scanners: BTreeMap::new(),
        compilation: admission(),
    };
    let mut value = Compact(3_u32).encode();
    for member in [3_u8, 5, 7] {
        value.extend([1, 0, 0]);
        value.extend([member; 32]);
        value.push(0);
    }
    let expected = [
        (0, row(&[3; 32], "Events", &[0, 0, 0], 10, true)),
        (0, row(&[5; 32], "Events", &[0, 0, 4], 10, true)),
        (0, row(&[7; 32], "Events", &[0, 0, 8], 10, true)),
    ];
    let mut rows = Vec::new();
    assert!(
        occurrences()
            .values(&[0], &source, 10, &value, &mut admit, &mut |at, row| {
                rows.push((at, row));
                Ok(true)
            })
            .unwrap()
    );
    assert_eq!(rows, expected);
    let observed = Arc::new(AtomicUsize::new(0));
    let used = Arc::clone(&observed);
    let failing = Arc::new(
        Budget::with_reservation(32 << 20, move |bytes| {
            let previous = used.load(atomic::Ordering::Relaxed);
            if bytes.checked_sub(previous) == Some(3) {
                return Err(MemoryError::Reservation(Box::new(io::Error::other(
                    "event walk refused",
                ))));
            }
            used.store(bytes, atomic::Ordering::Relaxed);
            Ok(())
        })
        .unwrap(),
    );
    let error = occurrences()
        .values(&[0], &source, 10, &value, &mut failing.charge(0).unwrap(), &mut |_, _| {
            panic!("a refused scan emits no rows")
        })
        .unwrap_err();
    let StoreError::MemoryAdmission(cause) = error else {
        panic!("original scanner error: {error}")
    };
    assert_eq!(cause.downcast_ref::<io::Error>().unwrap().to_string(), "event walk refused");
    assert_eq!(failing.remaining_shared(), failing.limit());

    let output_bytes = expected[0].1.bytes() + 3 * size_of::<Row>();
    for refused in 0..=1 {
        let reservations = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&reservations);
        let mut charge = Arc::new(
            Budget::with_reservation(32 << 20, {
                let previous = AtomicUsize::new(0);
                move |bytes| {
                    let used = previous.load(atomic::Ordering::Relaxed);
                    if bytes.checked_sub(used) == Some(output_bytes)
                        && counted.fetch_add(1, atomic::Ordering::Relaxed) == refused
                    {
                        return Err(MemoryError::Reservation(Box::new(io::Error::other(
                            "index row refused",
                        ))));
                    }
                    previous.store(bytes, atomic::Ordering::Relaxed);
                    Ok(())
                }
            })
            .unwrap(),
        )
        .charge(0)
        .unwrap();
        let mut rows = Vec::new();
        let error = occurrences()
            .values(&[0], &source, 10, &value, &mut charge, &mut |at, row| {
                rows.push((at, row));
                Ok(true)
            })
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Exhausted, "{error}");
        let StoreError::MemoryAdmission(cause) = error else {
            panic!("row reservation cause: {error}")
        };
        assert_eq!(cause.to_string(), "index row refused");
        assert_eq!(reservations.load(atomic::Ordering::Relaxed), refused + 1);
        assert_eq!(rows, expected[..refused]);
    }
    for fail in [false, true] {
        let mut rows = Vec::new();
        let result = occurrences().values(&[0], &source, 10, &value, &mut admit, &mut |at, row| {
            rows.push((at, row));
            if rows.len() == 2 {
                if fail {
                    Err(StoreError::Write(io::Error::other("occurrence receiver refused")))
                } else {
                    Ok(false)
                }
            } else {
                Ok(true)
            }
        });
        if fail {
            let error = result.unwrap_err();
            let StoreError::Write(cause) = error else { panic!("the receiver's error: {error}") };
            assert_eq!(cause.to_string(), "occurrence receiver refused");
        } else {
            assert!(!result.unwrap());
        }
        assert_eq!(rows, expected[..2]);
    }
}

mod extraction;
mod readiness;

mod boundary;
