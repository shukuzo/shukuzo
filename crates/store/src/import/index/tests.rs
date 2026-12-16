use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read as _};
use std::sync::Arc;

use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v15};
use parity_scale_codec::{Compact, Encode};
use scale_info::form::PortableForm;
use scale_info::{Path, TypeInfo};
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_test_support::raw_signer;
use sp_core::crypto::AccountId32;
use sp_runtime::MultiAddress;
use sp_runtime::generic::Preamble;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;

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
    let domains = index::membership::Domains::try_new(&schemas, allocate)?;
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
                snapshot: None,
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
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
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
                crate::import::Direction::Forward,
                &budget,
            )
        });
        let mut admission = Charge::default();
        let outcome = match prepared {
            Ok((prepared, None)) => {
                match index::prepare::tests::collect(&prepared, &[], usize::MAX, &mut admission) {
                    Ok(rows) => format!("{} rows", rows.len()),
                    Err(error) => refusal(error),
                }
            }
            Ok((_, Some(error))) | Err(error) => refusal(error),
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
    let budget = Arc::new(Budget::try_new(1 << 24).unwrap());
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

fn body_row(
    index: &Entry,
    signer: Option<&Arc<shukuzo_core::extrinsic::table::Signer>>,
    encoded: &[u8],
    block: u32,
    position: u32,
) -> Result<Option<Row>, StoreError> {
    if *index != index::derive::signer_entry() {
        return Ok(None);
    }
    let domain = index::domain::TypeDomain::account(&mut admission())?;
    index::derive::signer_row(
        signer.map(Arc::as_ref),
        &domain,
        encoded,
        block,
        position,
        &mut admission(),
    )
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
}

#[test]
fn undecodable_signer_refuses_only_its_account_index() {
    let table = signer_of(&metadata(false)).unwrap();
    let index = Entry::Index(path(AccountId32::type_info()));
    let other = Entry::Index(path(Alias::type_info()));
    let signed = vec![0x84_u8, 0, 31].encode();
    assert!(matches!(
        body_row(&index, Some(&table), &signed, 19, 3),
        Err(StoreError::InvalidIndexInput { block: 19, input: IndexInput::Signer(3), cause: _ })
    ));
    assert!(body_row(&other, Some(&table), &signed, 19, 3).unwrap().is_none());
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
    Arc::new(Budget::try_new(32 << 20).unwrap()).charge(0).unwrap()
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
    let budget = Arc::new(Budget::try_new(32 << 20).unwrap());
    let snapshot = from_state(&store, &state, &index, &schemas, &budget, None).unwrap();
    let actual = snapshot
        .indexed_rows(crate::file::READ_BYTES)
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
    let run = schemas[0].1.as_ref().unwrap();
    let sources = index::items::sources(run);
    let expected = index::items::pack(Occurrence::Keys, expected, &sources, &sources).unwrap();
    let mut actual = BTreeMap::new();
    index::items::snapshot(&snapshot, run, 10, &mut |row| {
        assert_eq!(row.block, 10);
        let items = crate::file::storage(row.payload())?.unwrap();
        assert!(!items.hashed);
        assert!(actual.insert(row.key().to_vec(), items.bytes.to_vec()).is_none());
        Ok(())
    })
    .unwrap();
    assert_eq!(actual, expected);
    drop(snapshot);
    assert!(!directory.exists());
    assert_eq!(budget.remaining(), budget.limit());
    assert_eq!(
        from_state(&store, &state, &index, &[], &budget, None).err().unwrap().kind(),
        ErrorKind::Unavailable
    );
    assert_eq!(budget.remaining(), budget.limit());
    let small = Arc::new(Budget::try_new(1024).unwrap());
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
    let builder = index::RunBuilder::new_in(
        index::Scratch { directory: store.pending()?, fan_in: store.core().scratch_fan_in },
        10,
        Some(budget),
        Arc::new(lease),
    )?;
    index::snapshot_from_state(builder, state, index, schemas, Some(budget), active)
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
    let writing = crate::close::Writing::try_new(&store).unwrap();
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

#[test]
fn a_trailing_unit_outside_the_event_arm_is_not_posted() {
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
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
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
    let (prepared, refusal) = store
        .prepare_lookup(
            Arc::new(history),
            index,
            Occurrence::Events,
            block..=block,
            crate::import::Direction::Forward,
            &budget,
        )
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    let mut charge = Charge::default();
    let rows = index::prepare::tests::collect(&prepared, &[], usize::MAX, &mut charge).unwrap();
    let expected = (Vec::<u8>::new(), entry("Events"), [0_u8, 0, 0].as_slice()).encode();
    assert_eq!(rows.len(), 1, "only the occurrence inside the event arm is posted: {rows:?}");
    assert_eq!(rows[0].key(), expected.as_slice());
}

mod readiness;

mod boundary;

#[expect(trivial_numeric_casts, reason = "the Encode derive casts variant indices to usize")]
mod trailing;

use trailing::{TrailingRecord, TrailingUnit, UnitEvent, UnitOuter, UnitPhase};
