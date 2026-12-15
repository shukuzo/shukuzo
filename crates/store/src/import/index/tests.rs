use shukuzo_test_support::raw_signer;
const BLOCKS_PER_FILE: u32 = 32;

use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read as _};
use std::sync::Arc;

use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v15};
use parity_scale_codec::{Compact, Encode};
use redb::ReadableDatabase as _;
use scale_info::form::PortableForm;
use scale_info::{Path, TypeInfo};
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::StateVersion;
use sp_trie::TrieConfiguration as _;

use crate::file::raw::{Presence, presence};
use crate::file::{Row, Storage};
use crate::import::index;
use crate::import::index::identity::Occurrence;
use crate::{ErrorKind, IndexInput, StoreError};

pub(crate) type Keys = BTreeMap<Entry, BTreeSet<Vec<u8>>>;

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
        .map(|index::Wanted { blocks, index: _, occurrence: _, declarations: _, prefixes: _ }| {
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
                .indexed_rows(usize::MAX)
                .unwrap()
                .map(|row| {
                    let row = row.unwrap();
                    let present = crate::file::storage(row.payload()).unwrap().is_some();
                    presence(
                        row.key().to_vec(),
                        row.block,
                        if present { Presence::Present } else { Presence::Absent },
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
    schemas: &[(RangeInclusive<u32>, Option<index::IndexRun>)],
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
        let mut members = BTreeSet::new();
        let run = schemas[0].sources.ok_or(StoreError::UnsupportedMetadata)?;
        let domain = run.domain()?;
        for (entry, source) in &run.sources {
            let index::Source::Keys { storage, positions, keys: programs } = source else {
                continue;
            };
            // reason: storage checks the union of all declared source keys before deriving membership.
            for suffix in keys.get(entry).expect("required source keys") {
                let key = storage_key(entry, suffix);
                for member in index::extract::storage_members(
                    storage, programs, positions, entry, &key, point, allocate,
                )? {
                    let bytes = domain
                        .encoded(member.declaration, member.bytes, allocate)
                        .map_err(index::extract::alignment_error)?;
                    let term = (bytes.as_ref(), entry, suffix.as_slice());
                    let bytes = term.encoded_size();
                    allocate.grow(bytes + crate::availability::tree_bytes::<Vec<u8>>(2)?)?;
                    let mut encoded = Vec::with_capacity(bytes);
                    term.encode_to(&mut encoded);
                    let _ = members.insert(encoded);
                }
            }
        }
        allocate.grow(3 * members.len() * size_of::<Row>())?;
        return Ok(members
            .into_iter()
            .map(|key| presence(key, point, Presence::Present))
            .collect());
    }
    // Each term includes its source entry and suffix, so different source keys never share a
    // membership. Fold one key's writes and declaration boundaries before the next key.
    let domains = index::membership::Domains::new(&schemas, allocate)?;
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
            let fold = &mut index::KeyFold {
                domains: &domains,
                schemas: &schemas,
                points: &points,
                entry,
                key: &storage_key(entry, key),
                output: &mut output,
                admit: allocate,
            };
            let mut folded =
                index::Folded::new(if present { Presence::Present } else { Presence::Absent });
            for &(_, block, present) in &written[at..end] {
                let presence = if present { Presence::Present } else { Presence::Absent };
                folded.write(block, presence, point, fold)?;
            }
            folded.end(fold)?;
            at = end;
        }
    }
    sort(&mut output);
    Ok(output)
}

#[derive(Clone, Encode, TypeInfo)]
pub(crate) struct Blob(pub Vec<u8>);

#[derive(Encode, TypeInfo)]
pub(crate) struct Alias([u8; 32]);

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
    lookups: &[(Occurrence, RangeInclusive<u32>)],
) -> Vec<String> {
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let active = || true;
    let refusal = |error: StoreError| format!("{:?} {error:?}", error.kind());
    let mut outcomes = Vec::new();
    for (occurrence, blocks) in lookups {
        let requested = crate::import::Requested {
            entries: BTreeSet::from([index.clone()]),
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
                .and_then(Iterator::collect::<Result<Vec<_>, _>>)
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
    Entry::Main(
        Entry::of(&frame_decode::storage::encode_storage_key_prefix("Keys", name)).into_owned(),
    )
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
pub(crate) enum KeysEvent {
    Moved(AccountId32),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
pub(crate) enum RuntimeEvent {
    Keys(KeysEvent),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
pub(crate) enum UnkeyedRuntimeEvent {
    Keys(KeysEvent),
    #[codec(index = 9)]
    Loose(AccountId32),
    #[codec(index = 10)]
    Bare,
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
                scale_info::meta_type::<Blob>()
            } else if upgraded {
                scale_info::meta_type::<Alias>()
            } else {
                scale_info::meta_type::<AccountId32>()
            },
            vec![v15::StorageHasher::Identity],
        ),
        (
            "Second",
            if padded {
                scale_info::meta_type::<Blob>()
            } else {
                scale_info::meta_type::<AccountId32>()
            },
            vec![v15::StorageHasher::Twox64Concat],
        ),
        (
            "Repeated",
            if padded {
                scale_info::meta_type::<(Blob, Blob, Vec<u8>)>()
            } else {
                scale_info::meta_type::<(AccountId32, AccountId32)>()
            },
            vec![v15::StorageHasher::Identity; if padded { 3 } else { 2 }],
        ),
        ("Alias", scale_info::meta_type::<Alias>(), vec![v15::StorageHasher::Identity]),
    ]
    .into_iter()
    .map(|(name, key, hashers)| v15::StorageEntryMetadata {
        name,
        modifier: v15::StorageEntryModifier::Default,
        ty: v15::StorageEntryType::Map { hashers, key, value: scale_info::meta_type::<u32>() },
        default: 0_u32.encode(),
        docs: Vec::new(),
    })
    .collect();
    if events {
        entries.push(v15::StorageEntryMetadata {
            name: "Events",
            modifier: v15::StorageEntryModifier::Default,
            ty: v15::StorageEntryType::Plain(scale_info::meta_type::<Vec<EventRecord<E>>>()),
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
            address_ty: scale_info::meta_type::<Address>(),
            call_ty: scale_info::meta_type::<Call>(),
            signature_ty: scale_info::meta_type::<[u8; 64]>(),
            extra_ty: scale_info::meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: scale_info::meta_type::<E>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    )
    .into()
}

pub(crate) fn row(value: &[u8], source: &str, suffix: &[u8], block: u32, present: bool) -> Row {
    presence(
        (value, entry(source), suffix).encode(),
        block,
        if present { Presence::Present } else { Presence::Absent },
    )
}

pub(crate) fn schema(
    metadata: &crate::runtime::Metadata,
    entry: &Entry,
) -> Result<Option<index::IndexRun>, StoreError> {
    let budget = Arc::new(Budget::new(1 << 24).unwrap());
    let mut point = crate::code::declared::reader::Point::fresh(metadata)?;
    Ok(index::schemas(&mut point, Some(&BTreeSet::from([entry.clone()])), &mut budget.charge(0)?)?
        .remove(entry))
}

pub(crate) fn signer_of(
    metadata: &crate::runtime::Metadata,
) -> Option<Arc<shukuzo_core::extrinsic::table::Signer>> {
    let mut point = crate::code::declared::reader::Point::fresh(metadata).unwrap();
    point.signer(&mut admission()).unwrap()
}

#[test]
fn event_type_change_keeps_written_membership() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let before = evented::<RuntimeEvent>(false, true, false);
    let after = evented::<UpgradedRuntimeEvent>(false, true, false);
    let events = before.resolution().as_ref().unwrap().event().unwrap();
    assert_eq!(after.resolution().as_ref().unwrap().event(), Some(events.clone()));
    let schemas = vec![
        (10..=11, schema(&before, &index).unwrap()),
        (12..=13, schema(&after, &index).unwrap()),
    ];
    let selected = index::declarations(
        &Storage::Changes(index.clone()),
        &(11..=13),
        &schemas,
        &mut admission(),
    )
    .unwrap();
    assert_eq!(selected.runs.len(), 1);
    assert!(schemas[0].1.as_ref().unwrap().sources.contains_key(&events));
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

fn body(preamble: Preamble<MultiAddress<AccountId32, u32>, [u8; 64], ()>) -> Vec<u8> {
    let mut bytes = preamble.encode();
    bytes.extend(Call::Keys(KeysCall::Read(7)).encode());
    bytes.encode()
}

/// Folds one stored body for one signer region per index, `encoded` standing at `position` after
/// bare extrinsics.
fn fold_body(
    indexes: &[&Entry],
    signer: Option<&Arc<shukuzo_core::extrinsic::table::Signer>>,
    encoded: &[u8],
    block: u32,
    position: u32,
    emit: &mut index::fold::Emit<'_>,
) -> Result<bool, StoreError> {
    let wanted: Vec<_> = indexes
        .iter()
        .map(|index| index::Wanted::new(index, &[], block..=block, Occurrence::Signers))
        .collect();
    let declarations = [(block..=block, signer.cloned())];
    let bare = body(Preamble::Bare(4));
    let count = Compact(position + 1).encode();
    let mut parts = vec![count.as_slice()];
    parts.extend((0..position).map(|_| bare.as_slice()));
    parts.push(encoded);
    let row = crate::file::raw::body(block, StateVersion::V0, &parts, usize::MAX)?;
    let mut fold = index::fold::Fold::new(&wanted, &declarations, 0, admission(), 1)?;
    assert!(fold.begin(&Entry::Extrinsics)?.is_none());
    Ok(fold.body(&row, emit)? && fold.finish(emit)?)
}

/// The index row of one stored body under `index`, as one pass derives it for that index alone.
fn body_row(
    index: &Entry,
    signer: Option<&Arc<shukuzo_core::extrinsic::table::Signer>>,
    encoded: &[u8],
    block: u32,
    position: u32,
) -> Result<Option<Row>, StoreError> {
    let mut rows = Vec::new();
    let mut refused = None;
    let _ = fold_body(&[index], signer, encoded, block, position, &mut |_, batch| {
        match batch {
            index::fold::Batch::Rows { rows: emitted, charge: _ } => rows.extend(emitted),
            index::fold::Batch::Refused(error) => refused = Some(error),
        }
        Ok(true)
    })?;
    if let Some(error) = refused {
        return Err(error);
    }
    assert!(rows.len() <= 1, "one extrinsic has at most one signer");
    Ok(rows.pop())
}

#[test]
fn index_membership_is_derived_from_signers() {
    let metadata = metadata(false);
    let table = signer_of(&metadata).unwrap();
    let index = Entry::Index(path(AccountId32::type_info()));
    let signed = body(Preamble::Signed(MultiAddress::Id(AccountId32::new([31; 32])), [37; 64], ()));
    let row = body_row(&index, Some(&table), &signed, 19, 3).unwrap().unwrap();
    assert_eq!(
        row,
        presence(
            (vec![31_u8; 32], Entry::Extrinsics, Compact(3_u32).encode()).encode(),
            19,
            Presence::Present
        )
    );
    let unsigned = body(Preamble::Bare(4));
    assert!(body_row(&index, Some(&table), &unsigned, 19, 0).unwrap().is_none());
    for address in [
        MultiAddress::Raw(vec![31; 32]),
        MultiAddress::Raw([[31; 32], [41; 32]].concat()),
        MultiAddress::Address32([31; 32]),
        MultiAddress::Raw(vec![31; 31]),
        MultiAddress::Address20([31; 20]),
        MultiAddress::Index(5),
    ] {
        let signed = body(Preamble::Signed(address, [37; 64], ()));
        assert_eq!(body_row(&index, Some(&table), &signed, 19, 4).unwrap(), None);
    }
    for raw in [&unsigned, &signed] {
        assert!(matches!(
            body_row(&index, None, raw, 19, 4),
            Err(StoreError::InvalidIndexInput { block: 19, input: _, cause: _ })
        ));
    }
    assert!(
        body_row(&Entry::Index(path(Alias::type_info())), Some(&table), &signed, 19, 3)
            .unwrap()
            .is_none()
    );
    let mut both = vec![Vec::new(), Vec::new()];
    let other = Entry::Index(path(Alias::type_info()));
    assert!(
        fold_body(&[&index, &other], Some(&table), &signed, 19, 3, &mut |at, batch| {
            let index::fold::Batch::Rows { rows, charge: _ } = batch else {
                panic!("a signed body refuses no region")
            };
            // reason: the fold emits only for its two regions.
            both.get_mut(at).expect("one of two regions").extend(rows);
            Ok(true)
        })
        .unwrap()
    );
    assert_eq!(both, [vec![row.clone()], Vec::new()]);
    let mut delivered = 0;
    assert!(
        !fold_body(&[&index, &index], Some(&table), &signed, 19, 3, &mut |_, batch| {
            delivered += 1;
            let index::fold::Batch::Rows { rows, charge: _ } = batch else {
                panic!("a signed body refuses no region")
            };
            assert_eq!(rows, core::slice::from_ref(&row));
            Ok(false)
        })
        .unwrap()
    );
    assert_eq!(delivered, 1);
}

/// A signer is decoded once, for its account type's index alone: an address no account decodes
/// from refuses that index's region and leaves another index's region empty, and with no
/// extrinsic declaration every signer region refuses.
#[test]
fn undecodable_signer_refuses_only_its_account_index() {
    let metadata = metadata(false);
    let table = signer_of(&metadata).unwrap();
    let index = Entry::Index(path(AccountId32::type_info()));
    let other = Entry::Index(path(Alias::type_info()));
    let signed = vec![0x84_u8, 0, 31].encode();
    for (table, refused) in [(Some(&table), vec![0]), (None, vec![0, 1])] {
        let mut refusals = Vec::new();
        let folded = fold_body(&[&index, &other], table, &signed, 19, 3, &mut |at, batch| {
            let index::fold::Batch::Refused(error) = batch else {
                panic!("an undecodable signer has no row")
            };
            refusals.push((at, error));
            Ok(true)
        });
        assert!(folded.unwrap());
        assert_eq!(refusals.iter().map(|(at, _)| *at).collect::<Vec<_>>(), refused);
        assert!(refusals.iter().all(|(_, error)| matches!(
            error,
            StoreError::InvalidIndexInput { block: 19, input: IndexInput::Signer(_), cause: _ }
        )));
    }
}

#[test]
fn signer_preserves_its_decoder_reservation_error() {
    let metadata = crate::runtime::Metadata::try_new(
        &prefixed::<(), MultiAddress<AccountId32, u32>>(false, false, false).encode(),
    )
    .unwrap();
    let table = signer_of(&metadata).unwrap();
    let index = Entry::Index(path(AccountId32::type_info()));
    let signer = AccountId32::new([17; 32]);
    let expected = signer.encode();
    let encoded = body(Preamble::Signed(MultiAddress::Id(signer), [37; 64], ()));
    let row = body_row(&index, Some(&table), &encoded, 19, 3).unwrap().unwrap();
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
    let error =
        index::extract::signer(Some(&*table), &encoded, 19, 3, &mut budget.charge(0).unwrap())
            .unwrap_err();
    let StoreError::MemoryAdmission(cause) = error else {
        panic!("original signer decoder error: {error}")
    };
    assert_eq!(cause.downcast_ref::<io::Error>().unwrap().to_string(), "signer walk refused");
    assert_eq!(budget.remaining(), budget.limit());
}

#[test]
fn signer_the_declaration_does_not_decode_refuses_its_region() {
    let metadata = metadata(false);
    let table = signer_of(&metadata).unwrap();
    let index = Entry::Index(path(AccountId32::type_info()));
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
        assert!(matches!(
            body_row(&index, Some(&table), &payload.encode(), 19, 3),
            Err(StoreError::InvalidIndexInput {
                block: 19,
                input: IndexInput::Signer(3),
                cause: _
            })
        ));
    }
}

/// Finney block 9,495,815 has Id signers and one Raw address, which has no signer posting.
#[test]
fn finalized_raw_address_has_no_signer_posting() {
    let (_, extrinsics, metadata) = raw_signer::block();
    let metadata = crate::runtime::Metadata::try_new(&metadata.encode()).unwrap();
    let table = signer_of(&metadata).unwrap();
    let index = Entry::Index(path(AccountId32::type_info()));
    let mut rows = Vec::new();
    for (position, encoded) in extrinsics.iter().enumerate() {
        let row =
            body_row(&index, Some(&table), encoded, raw_signer::NUMBER, position as u32).unwrap();
        let mut payload = &encoded[..];
        let _ = <Compact<u32> as parity_scale_codec::Decode>::decode(&mut payload).unwrap();
        assert_eq!(row.is_some(), payload[..2] == [0x84, 0], "extrinsic {position}");
        if position == raw_signer::RAW {
            assert_eq!(payload[..2], [0x84, 2]);
            assert_eq!(table.signed_account(encoded, &mut admission()).unwrap(), None);
            assert_eq!(
                index::extract::signer(
                    Some(&table),
                    encoded,
                    raw_signer::NUMBER,
                    position as u32,
                    &mut admission()
                )
                .unwrap(),
                None
            );
        }
        rows.extend(row.map(|row| (position, row)));
    }
    assert_eq!(
        rows.iter().map(|(position, _)| *position).collect::<Vec<_>>(),
        [3, 4, 5, 6, 7, 8, 10, 11]
    );
    for (position, row) in rows {
        let encoded = &extrinsics[position];
        let account = table.signed_account(encoded, &mut admission()).unwrap().unwrap();
        assert_eq!(
            index::extract::signer(
                Some(&*table),
                encoded,
                raw_signer::NUMBER,
                position as u32,
                &mut admission()
            )
            .unwrap(),
            Some(account)
        );
        let mut payload = &encoded[..];
        let _ = <Compact<u32> as parity_scale_codec::Decode>::decode(&mut payload).unwrap();
        assert_eq!(&payload[2..34], account);
        let key = (account, Entry::Extrinsics, Compact(position as u32).encode()).encode();
        assert_eq!(row, presence(key, raw_signer::NUMBER, Presence::Present));
    }
}

pub(crate) fn admission() -> Charge {
    Arc::new(Budget::new(32 << 20).unwrap()).charge(0).unwrap()
}

#[test]
fn flat_snapshot_keeps_only_its_native_workspace_charged() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let index = Entry::Index(path(AccountId32::type_info()));
    let declaration = schema(&metadata(false), &index).unwrap();
    let mut keys: Keys = declaration
        .as_ref()
        .unwrap()
        .sources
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
                let key = [
                    frame_decode::storage::encode_storage_key_prefix("Keys", name).as_slice(),
                    &suffix,
                ]
                .concat();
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
    let snapshot = from_state(&store, &state, &index, &schemas, &budget, None).unwrap();
    let actual = index::Rows::Runs { runs: &snapshot }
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
    let directory = snapshot.directory().path().to_path_buf();
    let kind = crate::file::Kind::Storage(Storage::Snapshot(index.clone()));
    let mut original = tempfile::NamedTempFile::new().unwrap();
    let mut bounded = tempfile::NamedTempFile::new().unwrap();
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
        (index::Rows::Runs { runs: &snapshot }, bounded.as_file_mut()),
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
    drop(snapshot);
    assert!(!directory.exists());
    assert_eq!(budget.remaining(), budget.limit());
    assert_eq!(
        from_state(&store, &state, &index, &[], &budget, None).err().unwrap().kind(),
        ErrorKind::Unavailable
    );
    assert_eq!(budget.remaining(), budget.limit());
    let small = Arc::new(Budget::new(1024).unwrap());
    assert_eq!(
        from_state(&store, &state, &index, &schemas, &small, None).err().unwrap().kind(),
        ErrorKind::Exhausted
    );
    assert_eq!(small.remaining(), small.limit());
    let checks = core::cell::Cell::new(0_usize);
    let cancelled = from_state(
        &store,
        &state,
        &index,
        &schemas,
        &budget,
        Some(&|| {
            let checked = checks.get();
            checks.set(checked + 1);
            checked < 64
        }),
    );
    assert_eq!(cancelled.err().unwrap().kind(), ErrorKind::Request);
    assert!(checks.get() >= 65);
    assert_eq!(budget.remaining(), budget.limit());
}

/// The snapshot at block 10 of `index` from the flat rows `state` holds, as closing derives it, or
/// as a lookup derives it under `active`.
fn from_state(
    store: &crate::Store,
    state: &crate::BlockTrie,
    index: &Entry,
    schemas: &[(RangeInclusive<u32>, Option<index::IndexRun>)],
    budget: &Arc<Budget>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<index::Runs, StoreError> {
    let lease = {
        let _files_guard = store.core().files.read();
        store.core().lease(10)
    };
    let builder = index::RunBuilder::new(store, 10, Some(budget), Arc::new(lease))?;
    index::snapshot_from_state(builder, state, index, schemas, Some(budget), active)
}

#[test]
fn event_decodes_keep_only_live_index_rows_charged() {
    index_changes_resource_rows(true, 1);
}

#[test]
fn unchanged_source_values_do_not_accumulate_index_workspace() {
    for keys in [1, 8] {
        index_changes_resource_rows(false, keys);
    }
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
        let source_key = frame_decode::storage::encode_storage_key_prefix(
            "Keys",
            if with_events { "Events" } else { "First" },
        );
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
                    finalized.header(),
                    None,
                )
                .unwrap();
        }
        let metadata = evented::<RuntimeEvent>(false, with_events, false);
        let index = Entry::Index(path(AccountId32::type_info()));
        let mut declaration = schema(&metadata, &index).unwrap();
        declaration.as_mut().unwrap().sources.retain(|entry, _| entry == &source);
        let mut rows = (if carried { 3 } else { 2 }..=end)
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
        let write = store.core().db.begin_write().unwrap();
        let mut publication = store.core().facts();
        {
            let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
            rows.sort_by(|left, right| {
                left.key().cmp(right.key()).then_with(|| left.block.cmp(&right.block))
            });
            if !rows.is_empty() {
                let kind = crate::file::Kind::Storage(Storage::Changes(source.clone()));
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
        let occurrence = if with_events { Occurrence::Events } else { Occurrence::Keys };
        let wanted = [index::Wanted::new(
            &index,
            schemas.as_slice(),
            if birth { 3 } else { 2 }..=end,
            occurrence,
        )];
        let budget = Arc::new(Budget::new(2 << 20).unwrap());
        let builders = builders(&store, &wanted);
        let mut preparation = index::closing::Preparation::new(
            &store,
            &wanted,
            &[],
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
        {
            let kind = crate::file::Kind::Storage(Storage::Changes(source.clone()));
            let mut closing = preparation.partition(&source).unwrap().unwrap().bind(&builders);
            if !birth {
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
        assert!(budget.limit() - budget.remaining() < retained);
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
        assert_eq!(budget.remaining(), budget.limit());
    }
}

#[test]
fn v14_bodies_resolve_their_signers() {
    let vector: serde_json::Value =
        serde_json::from_slice(&shukuzo_test_utils::vectors::protected("v14-bodies/bodies.json"))
            .unwrap();
    let runtimes = vector["runtimes"].as_array().unwrap();
    assert_eq!(runtimes.len(), 43);
    let index = Entry::Index(path(AccountId32::type_info()));
    for runtime in runtimes {
        let spec = runtime["spec_version"].as_u64().unwrap();
        let mut bytes = Vec::new();
        let _ = flate2::read::GzDecoder::new(
            &shukuzo_test_utils::vectors::protected(format!("v14-bodies/metadata/{spec}.scale.gz"))
                [..],
        )
        .read_to_end(&mut bytes)
        .unwrap();
        let metadata = crate::runtime::Metadata::try_new(&bytes).unwrap();
        let RuntimeMetadata::V14(declared) = &metadata.original().1 else { panic!("V14 metadata") };
        let table = signer_of(&metadata);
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
                let row = body_row(&index, table.as_ref(), encoded, number, position).unwrap();
                let decoded = frame_decode::extrinsics::decode_extrinsic(
                    &mut &encoded[..],
                    declared,
                    &declared.types,
                )
                .unwrap();
                let signer = index::extract::signer(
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
    let base = schema(&metadata(false), &index).unwrap();
    let changed = schema(&metadata(true), &index).unwrap();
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
                [
                    frame_decode::storage::encode_storage_key_prefix("Keys", "First").as_slice(),
                    &account,
                ]
                .concat(),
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
        let builder =
            index::RunBuilder::new_in(writing.scratch().unwrap(), 8191, None, Arc::clone(&lease))
                .unwrap();
        let snapshot =
            index::snapshot_from_state(builder, &state, &index, &declarations, None, None).unwrap();
        let actual = snapshot
            .indexed_rows(usize::MAX)
            .unwrap()
            .map(|row| {
                let row = row.unwrap();
                (
                    row.key().to_vec(),
                    row.block,
                    crate::file::storage(row.payload()).unwrap().is_some(),
                )
            })
            .collect::<Vec<_>>();
        let expected = if case == 0 {
            Vec::new()
        } else {
            vec![((account.as_slice(), entry("First"), account.as_slice()).encode(), 8191, true)]
        };
        assert_eq!(actual, expected);
    }
}

/// Closing's pass and the derivation from the kept files give equal Index rows over two ranges
/// of one closing: 4092..=4095 from the first history point, where `First` and `Second` have
/// snapshot files and `Repeated` is absent, and 4094..=4095, whose parent state 4093 is
/// reconstructed through kept history. `First` has no changes and leaves the index at the
/// declaration change at 4094; the event value of the first history point is carried into it.
/// Every derived Index file is deleted, so neither path can read one.
#[test]
fn closing_and_kept_file_index_rows_are_equal() {
    let prefix = |name| frame_decode::storage::encode_storage_key_prefix("Keys", name).to_vec();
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
        (sp_storage::well_known_keys::CODE.to_vec(), code.clone()),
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
                sp_trie::LayoutV1::<BlakeTwo256>::trie_root(state),
                BlakeTwo256::ordered_trie_root(
                    bodies.iter().map(Encode::encode).collect(),
                    StateVersion::V0,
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
        [(sp_storage::well_known_keys::CODE.to_vec(), code)],
        &forks,
    ))
    .unwrap();
    let chain = crate::chain::Request::new(
        &document,
        &shukuzo_test_support::runtime::executor(),
        Some(core::num::NonZeroU32::new(BLOCKS_PER_FILE).unwrap()),
        None,
    )
    .unwrap()
    .0;
    let mut authority = chain.authority_set();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::testing::open(
        directory.path(),
        chain,
        Some(crate::pruning::Pruning { states: None, blocks: None }),
        crate::sync::testing::observed,
    );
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
            finalized.header(),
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

        {
            let _import = store.import_lock().write();
            store.commit(
                crate::Materialized::received(
                    &store.state().unwrap(),
                    headers[at].clone(),
                    shukuzo_test_support::history::changes(&states[at - 1], &states[at]),
                    Vec::new(),
                )
                .unwrap(),
                bodies[at].encode(),
                finalized.justification(),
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
    let declared =
        |upgraded| schema(&evented::<RuntimeEvent>(upgraded, true, false), &index).unwrap();
    let schemas = vec![(4091..=4093, declared(false)), (4094..=4095, declared(true))];
    assert!(schemas[0].1.as_ref().unwrap().sources.contains_key(&entry("First")));
    assert!(!schemas[1].1.as_ref().unwrap().sources.contains_key(&entry("First")));
    let declarations = [(4091..=4095, signer_of(&evented::<RuntimeEvent>(false, true, false)))];
    let occurrences = [Occurrence::Keys, Occurrence::Events, Occurrence::Signers];
    let regions: Vec<_> = [4092..=4095, 4094..=4095]
        .into_iter()
        .flat_map(|blocks| occurrences.map(|occurrence| (blocks.clone(), occurrence)))
        .collect();
    let wanted: Vec<_> = regions
        .iter()
        .map(|(blocks, occurrence)| {
            index::Wanted::new(&index, schemas.as_slice(), blocks.clone(), *occurrence)
        })
        .collect();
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
    for (rows, expected) in closed.chunks(occurrences.len()).zip([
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
            assert!(
                rows.iter().any(|region| region.contains(&row)),
                "closing emitted {row:?}: {rows:#?}"
            );
        }
    }
    for ((blocks, occurrence), mut closed) in regions.into_iter().zip(closed) {
        let mut derived = Vec::new();
        index::stream::rows(
            store.core(),
            None,
            store.chain(),
            &[index::Wanted::new(&index, &schemas, blocks, occurrence)],
            &declarations,
            history,
            Some(&budget),
            2,
            None,
            &mut index::stream::rows_sink(&mut |rows, _charge| {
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
            }),
        )
        .unwrap();
        sort(&mut closed);
        sort(&mut derived);
        assert_eq!(derived, closed);
    }
}

#[expect(trivial_numeric_casts, reason = "the Encode derive casts variant indices to usize")]
#[test]
fn a_trailing_unit_outside_the_event_arm_is_not_posted() {
    #[derive(Encode, TypeInfo)]
    struct TrailingUnit;
    #[derive(Encode, TypeInfo)]
    enum UnitPhase {
        ApplyExtrinsic(u32),
        Finalization,
    }
    #[derive(Encode, TypeInfo)]
    enum UnitEvent {
        With(TrailingUnit),
        Empty,
    }
    #[derive(Encode, TypeInfo)]
    enum UnitOuter {
        Keys(UnitEvent),
    }
    #[derive(Encode, TypeInfo)]
    struct TrailingRecord {
        phase: UnitPhase,
        event: UnitOuter,
        trailing: TrailingUnit,
    }
    let metadata: RuntimeMetadataPrefixed = v15::RuntimeMetadataV15::new(
        vec![v15::PalletMetadata {
            name: "Pallet",
            storage: Some(v15::PalletStorageMetadata {
                prefix: "Keys",
                entries: vec![
                    v15::StorageEntryMetadata {
                        name: "First",
                        modifier: v15::StorageEntryModifier::Default,
                        ty: v15::StorageEntryType::Map {
                            hashers: vec![v15::StorageHasher::Identity],
                            key: scale_info::meta_type::<TrailingUnit>(),
                            value: scale_info::meta_type::<u32>(),
                        },
                        default: 0_u32.encode(),
                        docs: Vec::new(),
                    },
                    v15::StorageEntryMetadata {
                        name: "Second",
                        modifier: v15::StorageEntryModifier::Default,
                        ty: v15::StorageEntryType::Map {
                            hashers: vec![v15::StorageHasher::Identity],
                            key: scale_info::meta_type::<TrailingUnit>(),
                            value: scale_info::meta_type::<u32>(),
                        },
                        default: 0_u32.encode(),
                        docs: Vec::new(),
                    },
                    v15::StorageEntryMetadata {
                        name: "Events",
                        modifier: v15::StorageEntryModifier::Default,
                        ty: v15::StorageEntryType::Plain(scale_info::meta_type::<
                            Vec<TrailingRecord>,
                        >()),
                        default: vec![0],
                        docs: Vec::new(),
                    },
                ],
            }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 0,
            docs: Vec::new(),
        }],
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            call_ty: scale_info::meta_type::<Call>(),
            signature_ty: scale_info::meta_type::<[u8; 64]>(),
            extra_ty: scale_info::meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: scale_info::meta_type::<UnitOuter>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    )
    .into();
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, metadata);
    let events_key = frame_decode::storage::encode_storage_key_prefix("Keys", "Events").to_vec();
    let encoded_events = vec![
        TrailingRecord {
            phase: UnitPhase::ApplyExtrinsic(0),
            event: UnitOuter::Keys(UnitEvent::With(TrailingUnit)),
            trailing: TrailingUnit,
        },
        TrailingRecord {
            phase: UnitPhase::Finalization,
            event: UnitOuter::Keys(UnitEvent::Empty),
            trailing: TrailingUnit,
        },
    ]
    .encode();
    let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
    )]);
    chain.headers[0].number = 1;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let parent =
        shukuzo_test_support::history::child(&chain.headers[0], chain.headers[0].state_root);
    crate::store::tests::import(
        &store,
        &parent,
        Vec::new(),
        Vec::new(),
        sc_client_api::backend::NewBlockState::Final,
    )
    .unwrap();
    let (header, writes) = chain.child(&store, &parent, (&events_key, encoded_events), &[]);
    crate::store::tests::import(
        &store,
        &header,
        writes,
        Vec::new(),
        sc_client_api::backend::NewBlockState::Final,
    )
    .unwrap();
    store.close_all().unwrap();
    let head = store.finalized(None).unwrap().unwrap();
    let block = head.header().number;
    let index = Entry::Index(path(TrailingUnit::type_info()));
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let history = store
        .history(
            &head,
            &[crate::import::Requested {
                entries: BTreeSet::from([index.clone()]),
                blocks: block..=block,
            }],
            Some(&budget),
        )
        .unwrap();
    let prepared = store
        .prepare_lookup(
            Arc::new(history),
            index,
            Occurrence::Events,
            block..=block,
            &[&[]],
            &budget,
            &|| true,
        )
        .unwrap();
    let mut charge = Charge::default();
    let rows: Vec<_> = prepared
        .rows(&[], usize::MAX, &mut charge, &|| true)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let expected = (Vec::<u8>::new(), entry("Events"), [0_u8, 0, 0].as_slice()).encode();
    assert_eq!(rows.len(), 1, "only the occurrence inside the event arm is posted: {rows:?}");
    assert_eq!(rows[0].key(), expected.as_slice());
}

mod readiness;

mod boundary;
