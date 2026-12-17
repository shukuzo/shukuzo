use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use core::{assert_matches, iter};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Cursor, Read as _, Write as _};
use std::sync::Arc;

use frame_metadata::{v14, v15};
use parity_scale_codec::{Compact, Decode as _, Encode};
use redb::{Database, ReadableTable as _};
use scale_info::{Path, TypeInfo};
use serde_json::json;
use shukuzo_core::extrinsic::table::Payload;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::availability::Provenance;
use shukuzo_store::file::{File, Kind, Range, Storage};
use shukuzo_store::import::Occurrence;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::runtime::Code;
use shukuzo_store::{ErrorKind, Store, StoreError, proof, verify};
use shukuzo_test_support::raw_signer;
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::{StateVersion, well_known_keys};

use crate::code::{EventRecord, Phase, file, history, written};

type Row = (Vec<u8>, Entry, Vec<u8>, u32, bool);

#[derive(Encode, TypeInfo)]
struct Alias([u8; 32]);

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod calls;

use calls::{Call, KeysCall};

fn entry(name: &str) -> Entry {
    Entry::Main(
        Entry::of(&frame_decode::storage::encode_storage_key_prefix("Keys", name)).into_owned(),
    )
}

fn key(name: &str, account: &[u8]) -> Vec<u8> {
    [frame_decode::storage::encode_storage_key_prefix("Keys", name).as_slice(), account].concat()
}

fn index() -> Entry {
    Entry::Index(Path {
        segments: AccountId32::type_info().path.segments.into_iter().map(str::to_owned).collect(),
    })
}

fn indexed(occurrence: Occurrence) -> Entry {
    let Entry::Index(mut path) = index() else { unreachable!() };
    let role = match occurrence {
        Occurrence::Keys => "keys",
        Occurrence::Events => "events",
        Occurrence::Signers => "signers",
        Occurrence::Hashes | Occurrence::Calls | Occurrence::EventNames => {
            unreachable!("only typed occurrences have an account path")
        }
    };
    path.segments.insert(0, String::from(role));
    Entry::Index(path)
}

fn keys_pallet(upgraded: bool) -> v14::PalletMetadata {
    v14::PalletMetadata {
        name: "Pallet",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Keys",
            entries: [
                (
                    "First",
                    if upgraded {
                        scale_info::meta_type::<Alias>()
                    } else {
                        scale_info::meta_type::<AccountId32>()
                    },
                ),
                ("Second", scale_info::meta_type::<AccountId32>()),
                ("Empty", scale_info::meta_type::<AccountId32>()),
            ]
            .into_iter()
            .map(|(name, key)| v14::StorageEntryMetadata {
                name,
                modifier: v14::StorageEntryModifier::Default,
                ty: v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Identity],
                    key,
                    value: scale_info::meta_type::<u32>(),
                },
                default: 0_u32.encode(),
                docs: Vec::new(),
            })
            .collect(),
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 0,
    }
}

fn runtime(spec: u32, upgraded: bool, raw: bool) -> Vec<u8> {
    let pallets = vec![keys_pallet(upgraded)];
    let metadata = if raw {
        shukuzo_test_support::runtime::pallets_metadata(pallets)
    } else {
        v15::RuntimeMetadataV15::new(
            pallets
                .into_iter()
                .map(|pallet| v15::PalletMetadata {
                    name: pallet.name,
                    storage: pallet.storage,
                    calls: pallet.calls,
                    event: pallet.event,
                    constants: pallet.constants,
                    error: pallet.error,
                    index: pallet.index,
                    docs: Vec::new(),
                })
                .collect(),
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
                event_enum_ty: scale_info::meta_type::<()>(),
                error_enum_ty: scale_info::meta_type::<()>(),
            },
            v15::CustomMetadata { map: BTreeMap::new() },
        )
        .into()
    };
    crate::code::metadata_code(spec, 1, metadata)
}

fn body(address: Option<MultiAddress<AccountId32, u32>>) -> OpaqueExtrinsic {
    let mut bytes = match address {
        Some(address) => Preamble::<_, _, _>::Signed(address, [13_u8; 64], ()),
        None => Preamble::Bare(4),
    }
    .encode();
    bytes.extend(Call::Keys(KeysCall::Read(17)).encode());
    OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
}

fn rows(store: &Arc<Store>, bytes: &[u8], from: u64, to: u64) -> Vec<Row> {
    decoded_rows(store, bytes, from, to, None)
}

fn decoded_rows(
    store: &Arc<Store>,
    bytes: &[u8],
    from: u64,
    to: u64,
    only: Option<&Kind>,
) -> Vec<Row> {
    let identity = File::import(&mut Cursor::new(bytes)).unwrap();
    let mut input = tempfile::tempfile().unwrap();
    input.write_all(bytes).unwrap();
    let budget = crate::budget();
    let keys = indexed(Occurrence::Keys);
    let signers = indexed(Occurrence::Signers);
    let events = indexed(Occurrence::Events);
    let mut rows = Vec::new();
    let capture = store.capture().unwrap();
    let mut selected = false;
    for record in capture.records().filter(|record| {
        record.record.file == identity && only.is_none_or(|kind| record.kind == kind)
    }) {
        match (record.kind, &record.record.range) {
            (Kind::Storage(Storage::Snapshot(entry)), Range::Snapshot(at))
                if entry == &keys && from == to && u64::from(*at) + 1 == from => {}
            (
                Kind::Storage(Storage::Changes(entry)),
                Range::Changes(blocks) | Range::Segment(blocks),
            ) if from < to
                && [&keys, &events, &signers].contains(&entry)
                && from <= u64::from(*blocks.end())
                && u64::from(*blocks.start()) < to => {}
            _ => continue,
        }
        selected = true;
        let shukuzo_store::file::ReadFile { kind, range, rows: native, charge: _charge } =
            shukuzo_store::file::read_selected_test(
                &mut input,
                store.chain(),
                &budget,
                (record.kind, record.from),
            )
            .unwrap();
        assert_eq!(&kind, record.kind);
        let declared = match &record.record.range {
            Range::Segment(blocks) => Range::Changes(blocks.clone()),
            range => range.clone(),
        };
        assert_eq!(range, declared);
        let occurrence = match &kind {
            Kind::Storage(Storage::Changes(entry)) if entry == &signers => Occurrence::Signers,
            Kind::Storage(Storage::Changes(entry)) if entry == &events => Occurrence::Events,
            _ => Occurrence::Keys,
        };
        let blocks = match range {
            Range::Snapshot(point) => point..=point,
            Range::Changes(range) | Range::Segment(range) => range,
        };
        let head = store.finalized(None).unwrap().unwrap();
        let history = store
            .history(
                &head,
                &[shukuzo_store::import::Requested {
                    entries: BTreeSet::from([index()]),
                    blocks: blocks.clone(),
                }],
                None,
            )
            .unwrap();
        for row in native.into_iter().flat_map(|row| {
            shukuzo_store::testing::occurrences(&history, &index(), occurrence, blocks.clone(), row)
                .unwrap()
        }) {
            let block = u64::from(row.block);
            if from != to && (block < from || block >= to) {
                continue;
            }
            let mut input = row.key();
            let (value, entry, suffix) = <(Vec<u8>, Entry, Vec<u8>)>::decode(&mut input).unwrap();
            assert_eq!(input, b"");
            assert_eq!((value.as_slice(), &entry, suffix.as_slice()).encode(), row.key());
            let payload = shukuzo_store::file::storage(row.payload()).unwrap();
            if let Some(StorageBytes { hashed, bytes }) = &payload {
                assert!(!hashed);
                assert_eq!(bytes, b"");
            }
            rows.push((value, entry, suffix, row.block, payload.is_some()));
        }
    }
    assert!(selected, "the packed file has the requested index region");
    rows
}

fn change_rows(store: &Arc<Store>, occurrence: Occurrence, from: u32, to: u32) -> Vec<Row> {
    let kind = Kind::Storage(Storage::Changes(indexed(occurrence)));
    let capture = store.capture().unwrap();
    let mut identities = BTreeSet::new();
    let mut result = Vec::new();
    for record in capture.records().filter(|record| record.kind == &kind) {
        let blocks = match &record.record.range {
            Range::Changes(blocks) | Range::Segment(blocks) => blocks,
            Range::Snapshot(_) => unreachable!(),
        };
        if from <= *blocks.end()
            && *blocks.start() < to
            && identities.insert(record.record.file.hash().0)
        {
            result.extend(decoded_rows(
                store,
                &pinned(store, &kind, record.from),
                u64::from(from),
                u64::from(to),
                Some(&kind),
            ));
        }
    }
    result
}

/// Whether `store` holds the file of `kind` from `from`: it pins it, or refuses it as the history
/// at `from` it lacks.
fn holds(store: &Arc<Store>, kind: &Kind, from: u32) -> bool {
    match store.pin(kind, from) {
        Ok(_) => true,
        Err(StoreError::MissingHistory { block }) if block == from => false,
        Err(error) => panic!("{kind:?} from {from}: {error}"),
    }
}

/// The bytes of the file `store` pins for `kind` at `from`.
fn pinned(store: &Arc<Store>, kind: &Kind, from: u32) -> Vec<u8> {
    let mut bytes = Vec::new();
    let _ = store.pin(kind, from).unwrap().reader().unwrap().read_to_end(&mut bytes).unwrap();
    bytes
}

/// Closes the snapshots of the bootstrap block, as the store's first closing does.
/// Whether a closed range of `kind` covers `block`; a kept segment is no closed range.
fn closed(store: &Store, kind: &Kind, block: u32) -> bool {
    store.capture().unwrap().records().any(
        |shukuzo_store::testing::RecordEntry { kind: held, from: _, record }| {
            held == kind
                && matches!(&record.range, Range::Changes(blocks) if blocks.contains(&block))
        },
    )
}

fn close_snapshots(store: &Store) {
    crate::code::settle(store).unwrap();
}

#[test]
fn a_removed_key_uses_its_source_before_an_empty_prefix_was_added() {
    let alice = [3_u8; 32];
    let stored = key("Empty", &alice);
    assert!(entry("First") < entry("Empty"));
    let initial = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), runtime(1, true, false)),
        (stored.clone(), 7_u32.encode()),
    ]);
    let mut upgrade = initial.clone();
    let _ = upgrade.insert(well_known_keys::CODE.to_vec(), runtime(2, false, false));
    let mut removed = upgrade.clone();
    let _ = removed.remove(&stored);
    let states = [initial, upgrade, removed];
    for restart in [false, true] {
        let (directory, mut store, headers, mut authority, document) =
            history(&states, 11, json!({}));
        crate::code::advance(&store, &mut authority, &headers[1], &states[0], &states[1]);
        if restart {
            drop(store);
            store = crate::code::open(directory.path(), &document, None);
        }
        crate::code::advance(&store, &mut authority, &headers[2], &states[1], &states[2]);
        let rows =
            lookup_rows(&store, authority.head().unwrap(), 13..=13, &alice.as_slice().encode());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key(), (alice.as_slice(), entry("Empty"), alice.as_slice()).encode());
        assert!(shukuzo_store::file::storage(rows[0].payload()).unwrap().is_none());
    }
}

#[test]
fn index_membership_is_derived_from_state() {
    let alice = [3_u8; 32];
    let bob = [5_u8; 32];
    let code = runtime(1, false, false);
    let initial = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), code),
        (key("First", &alice), 1_u32.encode()),
        (key("Second", &bob), 2_u32.encode()),
    ]);
    let mut next = initial.clone();
    let _ = next.remove(&key("First", &alice));
    let _ = next.insert(key("First", &bob), 7_u32.encode());
    let mut changed = next.clone();
    let _ = changed.insert(key("First", &bob), 11_u32.encode());
    let _ = changed.remove(&key("Second", &bob));
    let mut upgraded = changed.clone();
    let _ = upgraded.insert(key("Second", &bob), 12_u32.encode());
    let _ = upgraded.insert(well_known_keys::CODE.to_vec(), runtime(2, true, false));
    // reason: the upgrade at block 3 changes the index sources from block 4.
    let states = [initial, next, changed, upgraded.clone(), upgraded];
    let bodies = [
        (StateVersion::V1, Vec::new()),
        (StateVersion::V0, vec![body(Some(MultiAddress::Id(AccountId32::new(alice)))), body(None)]),
        (StateVersion::V1, Vec::new()),
        (StateVersion::V0, vec![body(Some(MultiAddress::Id(AccountId32::new(bob))))]),
        (StateVersion::V1, Vec::new()),
    ];
    let states = crate::code::after_bootstrap(&states);
    let bodies = [&bodies[..1], &bodies[..]].concat();
    let first = crate::code::first_before_file_end(states.len());
    let states = crate::code::through_file_range(&states, first);
    let bodies = crate::code::bodies_through_file_range(&bodies, first);
    let (_directory, store, headers, mut authority, _document) =
        crate::code::history_with_bodies(&states, first, json!({}), &bodies);
    crate::code::advance_body(
        &store,
        &mut authority,
        &headers[1],
        &states[0],
        &states[1],
        &bodies[1].1,
    );
    let proven = verify::merkle_values(
        vec![(headers[1].clone(), store.state().unwrap().merkle().unwrap().clone())],
        authority.head().unwrap(),
        crate::budget().charge(0).unwrap(),
    )
    .unwrap();
    crate::code::settle(&store).unwrap();
    let keys = Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys)));
    let bytes = pinned(&store, &keys, first + 1);
    let mut actual = rows(&store, &bytes, u64::from(first) + 2, u64::from(first) + 2);
    actual.sort();
    let mut expected = vec![
        (alice.to_vec(), entry("First"), alice.to_vec(), first + 1, true),
        (bob.to_vec(), entry("Second"), bob.to_vec(), first + 1, true),
    ];
    expected.sort();
    assert_eq!(actual, expected);
    for entry in [Entry::Main(Entry::of(well_known_keys::CODE).into_owned()), entry("First")] {
        let bytes = file(&store, &Kind::Storage(Storage::Snapshot(entry)), first + 1).unwrap();
        let _ = written::storage(&store, &store, &bytes, &proven).unwrap();
    }
    let second =
        file(&store, &Kind::Storage(Storage::Snapshot(entry("Second"))), first + 1).unwrap();
    for index in 2..states.len() {
        crate::code::advance_body(
            &store,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
            &bodies[index].1,
        );
    }
    let _ = written::storage(&store, &store, &second, &proven).unwrap();
    assert!(file(&store, &Kind::Storage(Storage::Changes(entry("Second"))), first + 1).is_some());
    let mut actual = change_rows(&store, Occurrence::Keys, first + 1, 32);
    actual.extend(change_rows(&store, Occurrence::Signers, first + 1, 32));
    actual.sort();
    let mut expected = vec![
        (alice.to_vec(), entry("First"), alice.to_vec(), first + 2, false),
        (bob.to_vec(), entry("First"), bob.to_vec(), first + 2, true),
        (alice.to_vec(), Entry::Extrinsics, Compact(0_u32).encode(), first + 2, true),
        (bob.to_vec(), entry("First"), bob.to_vec(), first + 5, false),
        (bob.to_vec(), entry("Second"), bob.to_vec(), first + 3, false),
        (bob.to_vec(), entry("Second"), bob.to_vec(), first + 4, true),
        (bob.to_vec(), Entry::Extrinsics, Compact(0_u32).encode(), first + 4, true),
    ];
    expected.sort();
    assert_eq!(actual, expected);
    // reason: both runtimes declare the index, so no range of it starts after the first history
    // point and it has no snapshot at 31; the changes above carry it there.
    assert!(matches!(store.pin(&keys, 31), Err(StoreError::MissingHistory { block: 31 })));
}

#[test]
fn index_closing_uses_its_sources() {
    let alice = [3_u8; 32];
    let bob = [5_u8; 32];
    let initial = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), runtime(1, false, false)),
        (key("First", &alice), 1_u32.encode()),
        (key("Second", &bob), 2_u32.encode()),
    ]);
    let mut next = initial.clone();
    let _ = next.remove(&key("First", &alice));
    let _ = next.insert(key("First", &bob), 7_u32.encode());
    let mut changed = next.clone();
    let _ = changed.insert(key("First", &bob), 11_u32.encode());
    // reason: the upgrade writes `:code` at the third block; the last block executes it.
    let _ = changed.insert(well_known_keys::CODE.to_vec(), runtime(2, true, false));
    let upgraded = changed.clone();
    let states = [initial, next, changed, upgraded];
    let bodies = [
        (StateVersion::V1, Vec::new()),
        (StateVersion::V0, vec![body(Some(MultiAddress::Id(AccountId32::new(alice))))]),
        (StateVersion::V1, Vec::new()),
        (StateVersion::V0, vec![body(Some(MultiAddress::Id(AccountId32::new(bob))))]),
    ];
    let (directory, store, headers, mut authority, document) =
        crate::code::history_keeping(&states, 28, json!({}), &bodies, |_| Pruning::default());
    drop(store);
    let reopen = || crate::code::open(directory.path(), &document, None);
    let store = reopen();
    close_snapshots(&store);
    crate::code::advance_bodies_through(&store, &mut authority, &headers, &states, &bodies);
    let kind = Kind::Storage(Storage::Changes(indexed(Occurrence::Keys)));
    // reason: closing is deterministic, so an identical store's closed file names the file
    // this one writes.
    let (_twin_directory, twin, twin_headers, mut twin_authority, _) =
        crate::code::history_keeping(&states, 28, json!({}), &bodies, |_| Pruning::default());
    close_snapshots(&twin);
    crate::code::advance_bodies_through(
        &twin,
        &mut twin_authority,
        &twin_headers,
        &states,
        &bodies,
    );
    crate::code::settle(&twin).unwrap();
    let expected = pinned(&twin, &kind, 30);
    let identity = File::import(&mut Cursor::new(&expected)).unwrap();
    let obstruction = directory.path().join(identity.name());
    fs::create_dir(&obstruction).unwrap();
    let before = store.state().unwrap().merkle().unwrap().clone();
    assert!(
        matches!({ let _closing = store.import_lock().upgradable_read(); store.close().map(|closed| assert_eq!(closed, Some(30..=31))) }, Err(ref error) if error.kind() == ErrorKind::Backend && iter::successors(core::error::Error::source(error), |source| source.source()).any(<dyn core::error::Error + 'static>::is::<std::io::Error>))
    );
    assert_matches!(
        store.pin(&kind, 30),
        Err(ref error) if error.kind() == ErrorKind::Unavailable
    );
    assert!(!closed(&store, &Kind::Chain(shukuzo_store::file::Chain::Merkle), 30));
    let _ = store.pin(&Kind::Storage(Storage::Snapshot(entry("Second"))), 28).unwrap();
    assert_eq!(store.state().unwrap().merkle().unwrap().clone(), before);
    fs::remove_dir(&obstruction).unwrap();
    drop(store);
    // The drain failed before the closing applied the range. Its committed rows survive.
    let store = reopen();
    assert!(!closed(&store, &Kind::Chain(shukuzo_store::file::Chain::Merkle), 30));
    crate::code::settle(&store).unwrap();
    let pending = directory.path().join("pending");
    assert!(!pending.exists() || fs::read_dir(&pending).unwrap().next().is_none());
    assert!(closed(&store, &Kind::Chain(shukuzo_store::file::Chain::Merkle), 30));
    let bytes = pinned(&store, &kind, 30);
    assert_eq!(bytes, expected);
    let mut actual = change_rows(&store, Occurrence::Keys, 29, 32);
    actual.extend(change_rows(&store, Occurrence::Signers, 29, 32));
    actual.sort();
    // reason: the first history point 29 is typed by the bootstrap state's `:code`, so its
    // index snapshot holds every member its sources hold; the changes file keeps the body
    // occurrences from 29, as `Extrinsics` does, and storage presence changes from 30.
    let mut expected = vec![
        (alice.to_vec(), Entry::Extrinsics, Compact(0_u32).encode(), 29, true),
        (bob.to_vec(), entry("First"), bob.to_vec(), 31, false),
        (bob.to_vec(), Entry::Extrinsics, Compact(0_u32).encode(), 31, true),
    ];
    expected.sort();
    assert_eq!(actual, expected);
    let mut point = rows(
        &store,
        &pinned(&store, &Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys))), 29),
        30,
        30,
    );
    point.sort();
    let mut expected = vec![
        (bob.to_vec(), entry("First"), bob.to_vec(), 29, true),
        (bob.to_vec(), entry("Second"), bob.to_vec(), 29, true),
    ];
    expected.sort();
    assert_eq!(point, expected);
    // At 31 the upgraded runtime stops projecting First onto the account index.
    let boundary = pinned(&store, &Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys))), 31);
    assert_eq!(
        rows(&store, &boundary, 32, 32),
        [(bob.to_vec(), entry("Second"), bob.to_vec(), 31, true)]
    );
    assert_matches!(
        store.pin(&Kind::Storage(Storage::Changes(entry("Second"))),
            30
        ),
        Err(ref error) if error.kind() == ErrorKind::Unavailable
    );
    assert_matches!(
        store.pin(&Kind::Storage(Storage::Changes(entry("Empty"))),
            30
        ),
        Err(ref error) if error.kind() == ErrorKind::Unavailable
    );
    let _ = store.pin(&Kind::Storage(Storage::Changes(Entry::Extrinsics)), 29).unwrap();
    assert_eq!(store.state().unwrap().merkle().unwrap().clone(), before);
    drop(store);
    let store = reopen();
    let snapshot = Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys)));
    let derived = [(kind, 30, bytes), (snapshot.clone(), 29, pinned(&store, &snapshot, 29))];
    drop(store);
    let store = reopen();
    for (kind, from, bytes) in &derived {
        assert_eq!(&pinned(&store, kind, *from), bytes);
    }
}

#[test]
fn derived_changes_survive_reopen() {
    for leading in [false, true] {
        let alice = [3_u8; 32];
        let bob = [5_u8; 32];
        let mut initial = BTreeMap::from([
            (well_known_keys::CODE.to_vec(), runtime(1, false, false)),
            (key("First", &alice), 1_u32.encode()),
            (key("Second", &bob), 2_u32.encode()),
        ]);
        if leading {
            let _ = initial.remove(&key("First", &alice));
        }
        let mut next = initial.clone();
        let _ = next.remove(&key("First", &alice));
        let _ = next.insert(key("First", &bob), 7_u32.encode());
        let mut changed = next.clone();
        if leading {
            let _ = changed.remove(&key("First", &bob));
        } else {
            let _ = changed.insert(key("First", &bob), 11_u32.encode());
        }
        // reason: the upgrade writes `:code` at the third block; the last block executes it.
        let _ = changed.insert(well_known_keys::CODE.to_vec(), runtime(2, true, false));
        let upgraded = changed.clone();
        let states = [initial, next, changed, upgraded];
        let bodies = [
            (StateVersion::V1, Vec::new()),
            (
                StateVersion::V0,
                vec![body(Some(MultiAddress::Id(AccountId32::new(alice)))), body(None)],
            ),
            (StateVersion::V1, Vec::new()),
            (StateVersion::V0, vec![body(Some(MultiAddress::Id(AccountId32::new(bob))))]),
        ];
        // reason: history begins after the bootstrap block, so 27 bootstraps the state 28
        // keeps.
        let all: Vec<_> = iter::once(states[0].clone()).chain(states.iter().cloned()).collect();
        let all_bodies: Vec<_> =
            iter::once((StateVersion::V1, Vec::new())).chain(bodies.iter().cloned()).collect();
        let (directory, store, all_headers, mut authority, document) =
            crate::code::history_keeping(&all, 27, json!({}), &all_bodies, |_| Pruning::default());
        let headers = &all_headers[1..];
        crate::code::advance_body(
            &store,
            &mut authority,
            &headers[0],
            &all[0],
            &states[0],
            &bodies[0].1,
        );
        drop(store);
        let reopen = || crate::code::open(directory.path(), &document, None);
        let store = reopen();
        close_snapshots(&store);
        crate::code::advance_bodies_through(&store, &mut authority, headers, &states, &bodies);
        crate::code::settle(&store).unwrap();
        let kind = Kind::Storage(Storage::Changes(indexed(Occurrence::Signers)));
        // reason: block 29 moves `First` from alice to bob and carries alice's signed body; the
        // code written at 30 types `First` by an alias from 31, so bob leaves it there unless
        // 30 removed him already; 31 carries bob's signed body.
        let signed = |account: [u8; 32], block| {
            (account.to_vec(), Entry::Extrinsics, Compact(0_u32).encode(), block, true)
        };
        let member = |account: [u8; 32], block, present| {
            (account.to_vec(), entry("First"), account.to_vec(), block, present)
        };
        let mut expected = if leading {
            vec![member(bob, 29, true), signed(alice, 29), member(bob, 30, false), signed(bob, 31)]
        } else {
            vec![
                member(alice, 29, false),
                member(bob, 29, true),
                signed(alice, 29),
                member(bob, 31, false),
                signed(bob, 31),
            ]
        };
        expected.sort();
        let selected = |store: &Arc<Store>| {
            let mut held = change_rows(store, Occurrence::Keys, 29, 32);
            held.extend(change_rows(store, Occurrence::Signers, 29, 32));
            held.sort();
            held
        };
        assert_eq!(selected(&store), expected);
        let held = pinned(&store, &kind, 28);
        drop(store);
        let store = reopen();
        assert_eq!(pinned(&store, &kind, 28), held);
        assert_eq!(selected(&store), expected);
        drop(store);
        let store = reopen();
        assert_eq!(
            store.changes(&kind, 28).unwrap().file(),
            File::import(&mut Cursor::new(&held)).unwrap()
        );
        assert_eq!(selected(&store), expected);
        drop(store);
        // reason: an entry's state at 28 is its snapshot there, or the bootstrap snapshot at
        // 27 with its changes from 28, so its two snapshots are one input.
        let snapshots =
            |name: &str| [27, 28].map(|from| (Kind::Storage(Storage::Snapshot(entry(name))), from));
        let sources = [
            snapshots("First").to_vec(),
            snapshots("Second").to_vec(),
            vec![(Kind::Storage(Storage::Changes(entry("First"))), 28)],
            vec![(Kind::Storage(Storage::Changes(Entry::Extrinsics)), 28)],
        ];
        // reason: a lookup over a closed range whose index file is absent checks the sources its
        // declaration names and refuses missing sources, or reports missing index rows when all sources exist.
        let prepared = |omitted: &[(Kind, u32)]| {
            let copies = shukuzo_test_utils::directory::scratch();
            let copied = copies.path().join("store");
            shukuzo_test_utils::directory::copy(directory.path(), &copied);
            let db = Database::open(copied.join("store.redb")).unwrap();
            let write = db.begin_write().unwrap();
            {
                let mut files = write.open_table(crate::code::FILES).unwrap();
                let keys = Kind::Storage(Storage::Changes(indexed(Occurrence::Keys)));
                let keys_snapshot = Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys)));
                let signers = Kind::Storage(Storage::Changes(indexed(Occurrence::Signers)));
                let derived: Vec<_> = files
                    .iter()
                    .unwrap()
                    .map(|row| row.unwrap().0.value())
                    .filter(|(entry, _)| {
                        entry == &kind
                            || entry == &keys
                            || entry == &keys_snapshot
                            || entry == &signers
                    })
                    .collect();
                for (source, from) in derived.iter().chain(omitted) {
                    assert!(files.remove((source.clone(), *from)).unwrap().is_some(), "{source:?}");
                }
            }
            write.commit().unwrap();
            drop(db);
            let store = crate::code::open(&copied, &document, None);
            store.close_all()?;
            let head = store.finalized(None).unwrap().unwrap();
            if !leading && omitted == snapshots("First") {
                let first = entry("First");
                let requested = shukuzo_store::import::Requested {
                    entries: BTreeSet::from([first.clone()]),
                    blocks: 27..=31,
                };
                let history = store.history(&head, &[requested], None).unwrap();
                let point = store.require_point(&head, &first, 27);
                let (exact, _) = history.point_row(
                    &first,
                    27,
                    &key("First", &alice),
                    Provenance::Applied,
                    &mut shukuzo_core::memory::Charge::default(),
                );
                let cursor = history.point_rows(
                    first.clone(),
                    27,
                    frame_decode::storage::encode_storage_key_prefix("Keys", "First").to_vec(),
                    16,
                    1 << 20,
                    Provenance::Applied,
                    shukuzo_core::memory::Charge::default(),
                );
                assert!(matches!(point, Err(StoreError::MissingHistory { block: 27 })));
                assert_matches!(exact, Err(StoreError::MissingHistory { block: 27 }));
                assert!(matches!(cursor, Err(StoreError::MissingHistory { block: 27 })));
                for start in [27, 28] {
                    assert_matches!(
                        history.scan_sources(&first, start..=31, |_, _| panic!("unseeded scan")),
                        Err(StoreError::MissingHistory { block }) if block == start
                    );
                }
            }
            if omitted == [(Kind::Storage(Storage::Changes(Entry::Extrinsics)), 28)] {
                prepare_kind(&store, &head, Occurrence::Signers, 29..=31)?;
            } else {
                prepare(&store, &head, 29..=31)?;
                prepare_kind(&store, &head, Occurrence::Signers, 29..=31)?;
            }
            Ok(selected(&store))
        };
        assert_matches!(
            prepared(&[]),
            Err(StoreError::MissingIndexRows { index: Occurrence::Keys, block: 29 })
        );
        for omitted in sources.iter().skip(usize::from(leading)) {
            assert_matches!(
                prepared(omitted),
                Err(StoreError::MissingHistory { block: _ } | StoreError::MissingBody { block: _ }),
                "omitted {omitted:?}"
            );
        }
    }
}

#[test]
/// A body whose address names no account, an `Index` address here, has no index row and
/// refuses nothing: a store that imported it and stopped before closing its range reopens and
/// closes it.
fn derived_changes_skip_bodies_without_a_signed_account() {
    for raw in [false, true] {
        for by_index in [false, true] {
            let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime(1, false, raw))]);
            let states = [state.clone(), state];
            let bodies = [
                (StateVersion::V1, Vec::new()),
                (StateVersion::V0, vec![body(by_index.then_some(MultiAddress::Index(7_u32)))]),
            ];
            // reason: history begins after the bootstrap block, so 29 bootstraps the state 30
            // keeps.
            let all: Vec<_> = iter::once(states[0].clone()).chain(states.iter().cloned()).collect();
            let all_bodies: Vec<_> =
                iter::once((StateVersion::V1, Vec::new())).chain(bodies.iter().cloned()).collect();
            let (directory, store, all_headers, mut authority, document) =
                crate::code::history_keeping(&all, 29, json!({}), &all_bodies, |_| {
                    Pruning::default()
                });
            let headers = &all_headers[1..];
            crate::code::advance_body(
                &store,
                &mut authority,
                &headers[0],
                &all[0],
                &states[0],
                &bodies[0].1,
            );
            drop(store);
            let store = crate::code::open(directory.path(), &document, None);
            close_snapshots(&store);
            crate::code::advance_body(
                &store,
                &mut authority,
                &headers[1],
                &states[0],
                &states[1],
                &bodies[1].1,
            );
            drop(store);
            let store = crate::code::open(directory.path(), &document, None);
            let closed = {
                let _closing = store.import_lock().upgradable_read();
                store.close()
            };
            let signers = Kind::Storage(Storage::Changes(indexed(Occurrence::Signers)));
            let keys = Kind::Storage(Storage::Changes(indexed(Occurrence::Keys)));
            assert_eq!(closed.unwrap(), Some(31..=31), "by index {by_index}");
            if raw && by_index {
                assert_eq!(store.changes(&signers, 30).unwrap().range(), 30..=30);
                assert_matches!(
                    store.pin(&signers, 31),
                    Err(StoreError::MissingHistory { block: 31 })
                );
            } else {
                assert_eq!(store.changes(&signers, 30).unwrap().range(), 30..=31);
                assert_eq!(rows(&store, &pinned(&store, &signers, 30), 30, 32), []);
            }
            assert_eq!(store.changes(&keys, 31).unwrap().range(), 31..=31);
            assert_eq!(rows(&store, &pinned(&store, &keys, 31), 31, 32), []);
        }
    }
}

#[test]
fn index_sources_survive_pruning() {
    let alice = [3_u8; 32];
    let bob = [5_u8; 32];
    let old = runtime(1, false, false);
    let metadata = Code::try_new(&old, &shukuzo_test_support::runtime::executor())
        .unwrap()
        .metadata()
        .unwrap();
    let mut metadata =
        <frame_metadata::RuntimeMetadataPrefixed as parity_scale_codec::DecodeAll>::decode_all(
            &mut metadata.original().encode().as_slice(),
        )
        .unwrap();
    let frame_metadata::RuntimeMetadata::V15(ref mut portable) = metadata.1 else { unreachable!() };
    let storage = portable.pallets[0].storage.as_mut().unwrap();
    let mut added = storage.entries[0].clone();
    added.name = "Later".into();
    storage.entries.push(added);
    let added = crate::code::metadata_code(2, 1, metadata);
    let initial = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), old),
        (key("First", &alice), 1_u32.encode()),
        (key("Second", &bob), 2_u32.encode()),
        (key("Later", &alice), 3_u32.encode()),
    ]);
    let mut next = initial.clone();
    let _ = next.insert(well_known_keys::CODE.to_vec(), added);
    let mut removed = next.clone();
    let _ = removed.insert(well_known_keys::CODE.to_vec(), runtime(3, false, false));
    let mut states = vec![initial, next, removed.clone(), removed.clone()];
    let blocks_per_file =
        crate::support::chain::chain(&[shukuzo_test_support::spec::small_genesis()])
            .requested_blocks_per_file()
            .unwrap()
            .get();
    states.resize((2 * blocks_per_file + 4) as usize, removed);
    // reason: code changing often enough in the second range has a snapshot at its end, above
    // the index's first range and below the last window.
    let toggled = runtime(4, false, false);
    for at in [8, 10, 12] {
        let _ = states[at].insert(well_known_keys::CODE.to_vec(), toggled.clone());
    }
    let _ = states.last_mut().unwrap().remove(&key("First", &alice));
    let bodies = vec![(StateVersion::V1, Vec::new()); states.len()];
    let mut lost = Vec::new();
    let recent = NonZeroU32::new(2);
    for (window, blocks) in [(None, None), (recent, recent), (recent, None)] {
        let (directory, store, headers, finalized, document) =
            crate::code::signed_history(&states, 28, json!({}), &bodies, |_| Pruning {
                states: window,
                blocks,
            });
        drop(store);
        let reopen = || crate::code::open(directory.path(), &document, None);
        let store = reopen();
        close_snapshots(&store);
        for at in 1..4 {
            crate::code::commit_body(
                &store,
                &finalized[at],
                &headers[at],
                &states[at - 1],
                &states[at],
                &bodies[at].1,
            );
        }
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(30..=31)))
        }
        .unwrap();
        assert_matches!(
            store.pin(&Kind::Storage(Storage::Changes(entry("Later"))),
                30
            ),
            Err(ref error) if error.kind() == ErrorKind::Unavailable
        );
        let bytes = pinned(&store, &Kind::Storage(Storage::Changes(indexed(Occurrence::Keys))), 30);
        assert_eq!(
            rows(&store, &bytes, 29, 32),
            // reason: blocks 30 and 31 are the first executed by the added and removed code.
            [
                (alice.to_vec(), entry("Later"), alice.to_vec(), 30, true),
                (alice.to_vec(), entry("Later"), alice.to_vec(), 31, false),
            ]
        );
        let bytes =
            pinned(&store, &Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys))), 29);
        assert_eq!(
            rows(&store, &bytes, 30, 30),
            // reason: the first history point 29 holds every member its sources hold.
            [
                (alice.to_vec(), entry("First"), alice.to_vec(), 29, true),
                (bob.to_vec(), entry("Second"), bob.to_vec(), 29, true),
            ]
        );
        let _ = store.prune().unwrap();
        drop(store);
        let store = reopen();
        let signers = Kind::Storage(Storage::Changes(indexed(Occurrence::Signers)));
        let archive = window.is_none();
        let [first, second, third] = if archive { [29, 32, 64] } else { [30, 62, 94] };
        assert_eq!(holds(&store, &signers, 29), archive);
        assert!(holds(&store, &signers, first));
        for source in [
            Entry::Main(Entry::of(well_known_keys::CODE).into_owned()),
            entry("First"),
            entry("Second"),
            entry("Empty"),
            entry("Later"),
        ] {
            if store.pin(&Kind::Storage(Storage::Snapshot(source.clone())), 29).is_err() {
                lost.push((window, source));
            }
        }
        assert!(
            store
                .availability(headers[1].number..=headers[3].number, store.head().unwrap().0)
                .unwrap()
                .as_slice()
                .iter()
                .all(|interval| {
                    [entry("First"), entry("Second"), entry("Empty"), entry("Later")].iter().all(
                        |source| {
                            interval.available.contains(source)
                                == match window {
                                    Some(count) => {
                                        interval.at
                                            >= headers[3].number.saturating_sub(count.get() - 1)
                                    }
                                    None => true,
                                }
                        },
                    )
                })
        );
        for at in 4..(blocks_per_file + 4) as usize {
            crate::code::commit_body(
                &store,
                &finalized[at],
                &headers[at],
                &states[at - 1],
                &states[at],
                &bodies[at].1,
            );
        }
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(32..=63)))
        }
        .unwrap();
        let _ = store
            .pin(
                &Kind::Storage(Storage::Snapshot(Entry::Main(
                    Entry::of(well_known_keys::CODE).into_owned(),
                ))),
                2 * blocks_per_file - 1,
            )
            .unwrap();
        let pinned = store.pin(&signers, first).unwrap();
        let _ = store.prune().unwrap();
        let _ = store.pin(&Kind::Storage(Storage::Snapshot(entry("Later"))), 29).unwrap();
        drop(pinned);
        let _ = store.prune().unwrap();
        drop(store);
        let store = reopen();
        assert_eq!(holds(&store, &signers, first), archive);
        let _ = store.pin(&Kind::Storage(Storage::Snapshot(entry("Later"))), 29).unwrap();
        assert_eq!(holds(&store, &signers, 32), archive);
        assert!(holds(&store, &signers, second));
        let keys = Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys)));
        assert_eq!(holds(&store, &keys, 29), window.is_none());
        assert!(
            store.availability(62..=63, store.head().unwrap().0).unwrap().as_slice().iter().all(
                |interval| {
                    [index(), entry("First"), entry("Second"), entry("Empty")]
                        .iter()
                        .all(|source| interval.available.contains(source))
                }
            )
        );
        for at in (blocks_per_file + 4) as usize..states.len() {
            crate::code::commit_body(
                &store,
                &finalized[at],
                &headers[at],
                &states[at - 1],
                &states[at],
                &bodies[at].1,
            );
        }
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(64..=95)))
        }
        .unwrap();
        let _ = store.prune().unwrap();
        drop(store);
        let store = reopen();
        for (from, start) in [(32, second), (64, third)] {
            let retained = archive || from == 64;
            assert_eq!(holds(&store, &signers, from), archive);
            assert_eq!(holds(&store, &signers, start), retained);
            if retained {
                let _ =
                    store.pin(&Kind::Storage(Storage::Changes(Entry::Extrinsics)), from).unwrap();
            }
        }
        assert_eq!(holds(&store, &keys, 29), window.is_none());
        assert_eq!(holds(&store, &signers, 29), archive);
        let _ = store.pin(&Kind::Storage(Storage::Snapshot(entry("Later"))), 29).unwrap();
        assert!(
            store
                .availability(
                    3 * blocks_per_file - 2..=3 * blocks_per_file - 1,
                    store.head().unwrap().0
                )
                .unwrap()
                .as_slice()
                .iter()
                .all(|interval| {
                    [
                        index(),
                        entry("First"),
                        entry("Second"),
                        entry("Empty"),
                        Entry::Main(Entry::of(well_known_keys::CODE).into_owned()),
                    ]
                    .iter()
                    .all(|source| interval.available.contains(source))
                })
        );
        // reason: an index keeps no file below the window, so only the archive keeps the code
        // snapshot that typed the index's first blocks.
        let _ = store.prune().unwrap();
        drop(store);
        let store = reopen();
        let code = Kind::Storage(Storage::Snapshot(Entry::Main(
            Entry::of(well_known_keys::CODE).into_owned(),
        )));
        assert_eq!(holds(&store, &code, headers[1].number), window.is_none(), "{window:?}");
        assert!(
            store.pin(&Kind::Storage(Storage::Snapshot(entry("Later"))), headers[1].number).is_ok(),
            "{window:?}: Later keeps its own state at the window floor"
        );
        let history = store
            .code_history(
                finalized.last().unwrap(),
                headers[1].number..=headers[3].number,
                sp_core::traits::CallContext::Onchain,
                Some(&crate::budget()),
            )
            .unwrap();
        let mut selected = Vec::new();
        for shukuzo_store::code::Run { states, selection } in shukuzo_store::code::prepare(
            history.sources(),
            sp_core::traits::CallContext::Onchain,
            &mut history.charge().unwrap(),
        )
        .unwrap()
        {
            if let Some(selection) = &selection {
                let _ = selection.code().metadata().unwrap();
            }
            selected.push((states, selection.is_some()));
        }
        // reason: state 29 runs the added code and 30 and 31 the code that removes it; under the
        // window no `:code` snapshot at or below them is kept, so neither run reads its code and
        // the two absent runs coalesce.
        let (first, last) = (headers[1].number, headers[3].number);
        let expected = match window {
            None => vec![(first..=first, true), (first + 1..=last, true)],
            Some(_) => vec![(first..=last, false)],
        };
        assert_eq!(selected, expected, "{window:?}");
        if window.is_some() && blocks.is_none() {
            drop((history, store));
            let pruning = Pruning { states: NonZeroU32::new(1), blocks };
            let store = crate::code::open(directory.path(), &document, Some(pruning));
            let head = finalized.last().unwrap();
            let at = head.header().number;
            assert_eq!(store.prune().unwrap(), Some(at));
            let changes = Kind::Storage(Storage::Changes(indexed(Occurrence::Keys)));
            assert!(store.capture().unwrap().records().any(|row| {
                row.kind == &changes && row.record.range == Range::Changes(at - 1..=at)
            }));
            let rows = lookup_rows(&store, head, at..=at, &alice.as_slice().encode());
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].block, at);
            assert_matches!(prepare(&store, head, at - 1..=at), Err(StoreError::MissingHistory { block }) if block == at - 1);
        }
    }
    assert!(lost.is_empty(), "pruning deleted required source snapshots: {lost:?}");
}

#[test]
fn runtime_sources_close_pruning() {
    let alice = [3_u8; 32];
    let bob = [5_u8; 32];
    let metadata =
        Code::try_new(&runtime(2, true, false), &shukuzo_test_support::runtime::executor())
            .unwrap()
            .metadata()
            .unwrap();
    let mut metadata =
        <frame_metadata::RuntimeMetadataPrefixed as parity_scale_codec::DecodeAll>::decode_all(
            &mut metadata.original().encode().as_slice(),
        )
        .unwrap();
    let frame_metadata::RuntimeMetadata::V15(ref mut portable) = metadata.1 else { unreachable!() };
    let storage = portable.pallets[0].storage.as_mut().unwrap();
    let mut later = storage.entries[1].clone();
    later.name = "Later".into();
    storage.entries.push(later);
    let next_code = crate::code::metadata_code(2, 1, metadata);
    let initial = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), runtime(1, false, false)),
        (key("First", &alice), 1_u32.encode()),
        (key("Second", &bob), 2_u32.encode()),
        (key("Later", &alice), 3_u32.encode()),
    ]);
    let mut before = initial.clone();
    let _ = before.remove(&key("Later", &alice));
    let _ = before.insert(key("Later", &bob), 7_u32.encode());
    let mut upgraded = before.clone();
    let _ = upgraded.insert(well_known_keys::CODE.to_vec(), next_code);
    let _ = upgraded.insert(key("First", &alice), 4_u32.encode());
    let mut after = upgraded.clone();
    let _ = after.insert(key("First", &alice), 9_u32.encode());
    let mut states = vec![initial, before, upgraded.clone(), upgraded];
    states.resize(36, after);
    let bodies = vec![(StateVersion::V1, Vec::new()); states.len()];
    let mut issues = Vec::new();
    for received in [true, false] {
        let case = received;
        let (directory, store, headers, finalized, document) =
            crate::code::signed_history(&states, 28, json!({}), &bodies, |_| Pruning {
                states: Some(NonZeroU32::new(2).unwrap()),
                blocks: Some(NonZeroU32::new(2).unwrap()),
            });
        drop(store);
        let reopen = || crate::code::open(directory.path(), &document, None);
        let omit_indices = || {
            let db = Database::open(directory.path().join("store.redb")).unwrap();
            let write = db.begin_write().unwrap();
            {
                let mut files = write.open_table(crate::code::FILES).unwrap();
                for kind in [
                    Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys))),
                    Kind::Storage(Storage::Changes(indexed(Occurrence::Signers))),
                ] {
                    let ranges: Vec<_> = files
                        .range((kind.clone(), 0)..=(kind.clone(), u32::MAX))
                        .unwrap()
                        .map(|row| row.unwrap().0.value().1)
                        .collect();
                    for from in ranges {
                        let _ = files.remove((kind.clone(), from)).unwrap();
                    }
                }
            }
            write.commit().unwrap();
        };
        let store = reopen();
        close_snapshots(&store);
        for at in 1..4 {
            crate::code::commit_body(
                &store,
                &finalized[at],
                &headers[at],
                &states[at - 1],
                &states[at],
                &bodies[at].1,
            );
        }
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(30..=31)))
        }
        .unwrap();
        let bytes =
            pinned(&store, &Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys))), 29);
        let mut actual = rows(&store, &bytes, 30, 30);
        actual.sort();
        // reason: the first history point 29 holds every member its sources hold.
        let mut expected = vec![
            (alice.to_vec(), entry("First"), alice.to_vec(), 29, true),
            (bob.to_vec(), entry("Second"), bob.to_vec(), 29, true),
        ];
        expected.sort();
        assert_eq!(actual, expected);
        let bytes = pinned(&store, &Kind::Storage(Storage::Changes(indexed(Occurrence::Keys))), 30);
        let mut actual = rows(&store, &bytes, 29, 32);
        actual.sort();
        // reason: block 31 is the first executed by the upgraded code that changes the sources,
        // which adds `Later`, whose member enters the index there.
        let mut expected = vec![
            (alice.to_vec(), entry("First"), alice.to_vec(), 31, false),
            (bob.to_vec(), entry("Later"), bob.to_vec(), 31, true),
        ];
        expected.sort();
        assert_eq!(actual, expected);
        let store = if received {
            store
        } else {
            drop(store);
            omit_indices();
            reopen()
        };
        let _ = store.prune().unwrap();
        for at in 4..states.len() {
            crate::code::commit_body(
                &store,
                &finalized[at],
                &headers[at],
                &states[at - 1],
                &states[at],
                &bodies[at].1,
            );
        }
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(32..=63)))
        }
        .unwrap();
        let _ = store.pin(&Kind::Storage(Storage::Changes(entry("First"))), 32).unwrap();
        let store = if received {
            store
        } else {
            drop(store);
            omit_indices();
            reopen()
        };
        let _ = store.prune().unwrap();
        drop(store);
        let store = reopen();
        if store.pin(&Kind::Storage(Storage::Changes(entry("First"))), 32).is_err() {
            issues.push((case, "First", 32));
        }
    }
    assert!(issues.is_empty(), "runtime closure omitted or kept the wrong files: {issues:?}");
}

#[test]
fn index_sources_survive_pruning_with_open_code() {
    // reason: genesis is typed by its own code, which this store keeps open, not in files.
    let states = [BTreeMap::from([
        (well_known_keys::CODE.to_vec(), runtime(1, false, false)),
        (key("First", &[3; 32]), 1_u32.encode()),
        (key("Second", &[5; 32]), 2_u32.encode()),
    ])];
    let (directory, store, _, _, document) =
        crate::code::history_with_bodies(&states, 0, json!({}), &[(StateVersion::V1, Vec::new())]);
    let before = store.state().unwrap().merkle().unwrap().clone();
    let kind = Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys)));
    let bytes = file(&store, &kind, 0).unwrap();
    let identity = File::import(&mut Cursor::new(&bytes)).unwrap();
    drop(store);
    let store = written::open(directory.path(), &document);
    let _ = store.prune().unwrap();
    assert_eq!(store.pin(&kind, 0).unwrap().file(), identity);
    assert_eq!(fs::read(directory.path().join(identity.name())).unwrap(), bytes);
    assert_eq!(store.state().unwrap().merkle().unwrap().clone(), before);
}

#[test]
fn index_closing_uses_its_sources_across_candidate_gaps() {
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
    let alice = [3_u8; 32];
    let bob = [5_u8; 32];
    let present = runtime(1, false, false);
    let metadata = Code::try_new(&present, &shukuzo_test_support::runtime::executor())
        .unwrap()
        .metadata()
        .unwrap();
    let mut metadata =
        <frame_metadata::RuntimeMetadataPrefixed as parity_scale_codec::DecodeAll>::decode_all(
            &mut metadata.original().encode().as_slice(),
        )
        .unwrap();
    let frame_metadata::RuntimeMetadata::V15(value) = &mut metadata.1 else { unreachable!() };
    value.pallets[0].storage.as_mut().unwrap().entries.retain(|entry| entry.name == "First");
    let absent = crate::code::metadata_code(2, 1, metadata);
    // Blocks 28 and 30 reopen the declaration. Block 31 keeps it through closing.
    let states: Vec<_> = [&absent, &present, &absent, &present, &present, &absent]
        .into_iter()
        .map(|code| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (key("First", &alice), 1_u32.encode()),
                (key("Second", &bob), 2_u32.encode()),
            ])
        })
        .collect();
    let bodies = vec![(StateVersion::V1, Vec::new()); states.len()];
    let (_directory, store, headers, mut authority, _document) =
        crate::code::history_with_bodies(&states, 26, json!({}), &bodies);
    close_snapshots(&store);
    crate::code::advance_bodies_through(&store, &mut authority, &headers, &states, &bodies);
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(28..=31)))
    }
    .unwrap();
    // The first declaration enters the whole membership without a previous snapshot.
    for number in 26..=27 {
        assert_matches!(
            store.pin(&Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys))), number),
            Err(StoreError::MissingHistory { block }) if block == number
        );
    }
    let mut entered = change_rows(&store, Occurrence::Keys, 28, 29);
    entered.sort();
    let mut membership = vec![
        (alice.to_vec(), entry("First"), alice.to_vec(), 28, true),
        (bob.to_vec(), entry("Second"), bob.to_vec(), 28, true),
    ];
    membership.sort();
    assert_eq!(entered, membership);
    let capture = store.capture().unwrap();
    for number in [28, 30] {
        let proof =
            proof::produce::interval(&store, number..=number, &BTreeSet::from([index()]), None)
                .unwrap();
        let _ = proof.verify(store.chain(), &budget).unwrap();
        let proof::kind::Kind::Interval { files, blocks: _, entries: _, merkle: _ } = proof.kind
        else {
            unreachable!()
        };
        let keys = Kind::Storage(Storage::Changes(indexed(Occurrence::Keys)));
        assert!(files.contains(&store.pin(&keys, number).unwrap().file()));
        let named = capture
            .records()
            .filter_map(|shukuzo_store::testing::RecordEntry { kind, from: _, record }| {
                let Kind::Storage(Storage::Snapshot(entry) | Storage::Changes(entry)) = kind else {
                    return None;
                };
                if files.contains(&record.file) { Some(entry.clone()) } else { None }
            })
            .collect::<BTreeSet<_>>();
        for source in [
            Entry::Main(Entry::of(well_known_keys::CODE).into_owned()),
            entry("First"),
            entry("Second"),
        ] {
            assert!(named.contains(&source));
        }
    }
    for number in [28, 30] {
        let bytes =
            pinned(&store, &Kind::Storage(Storage::Changes(indexed(Occurrence::Keys))), number);
        let mut actual = rows(&store, &bytes, u64::from(number), u64::from(number) + 1);
        actual.sort();
        let mut expected = vec![
            (alice.to_vec(), entry("First"), alice.to_vec(), number, true),
            (bob.to_vec(), entry("Second"), bob.to_vec(), number, true),
        ];
        expected.sort();
        assert_eq!(actual, expected);
    }
    assert_matches!(
        store.pin(&Kind::Storage(Storage::Changes(indexed(Occurrence::Signers))), 29),
        Err(ref error) if error.kind() == ErrorKind::Unavailable
    );
    let snapshot = Kind::Storage(Storage::Snapshot(indexed(Occurrence::Keys)));
    let _ = store.pin(&snapshot, 30).unwrap();
    assert_matches!(store.pin(&snapshot, 31), Err(StoreError::MissingHistory { block: 31 }));
}

#[test]
fn index_closing_uses_its_sources_with_empty_bodies_or_no_signed_account() {
    for raw in [false, true] {
        for by_index in [false, true] {
            let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime(1, false, raw))]);
            let states = [state.clone(), state];
            let bodies = [
                (StateVersion::V1, Vec::new()),
                (StateVersion::V0, vec![body(by_index.then_some(MultiAddress::Index(7_u32)))]),
            ];
            // reason: history begins after the bootstrap block, so 29 bootstraps the state 30
            // keeps.
            let all: Vec<_> = iter::once(states[0].clone()).chain(states.iter().cloned()).collect();
            let all_bodies: Vec<_> =
                iter::once((StateVersion::V1, Vec::new())).chain(bodies.iter().cloned()).collect();
            let (_directory, store, all_headers, mut authority, _document) =
                crate::code::history_with_bodies(&all, 29, json!({}), &all_bodies);
            let headers = &all_headers[1..];
            crate::code::advance_body(
                &store,
                &mut authority,
                &headers[0],
                &all[0],
                &states[0],
                &bodies[0].1,
            );
            close_snapshots(&store);
            crate::code::advance_body(
                &store,
                &mut authority,
                &headers[1],
                &states[0],
                &states[1],
                &bodies[1].1,
            );
            {
                let _closing = store.import_lock().upgradable_read();
                assert_eq!(store.close().unwrap(), Some(31..=31), "by index {by_index}");
            }
            let bytes =
                pinned(&store, &Kind::Storage(Storage::Changes(indexed(Occurrence::Keys))), 31);
            assert_eq!(rows(&store, &bytes, 31, 32), []);
            // reason: the first history point, 30, holds the index's and its sources'
            // snapshots, so the closing at 31 needs none.
            for entry in [indexed(Occurrence::Keys), entry("Empty")] {
                let kind = Kind::Storage(Storage::Snapshot(entry));
                let _ = store.pin(&kind, 30).unwrap();
                assert_matches!(
                    store.pin(&kind, 31),
                    Err(ref error) if error.kind() == ErrorKind::Unavailable
                );
            }
        }
    }
}

/// Finney block 9,495,815 under the metadata of its parent's runtime closes with its account
/// index: each signed extrinsic has its signed account's row at its position, extrinsic 9's under
/// the account its `MultiAddress::Raw` address names.
#[test]
fn finalized_raw_address_closes_without_a_signer_posting() {
    let (_, extrinsics, metadata) = raw_signer::block();
    let runtime = shukuzo_core::schema::declaration::Runtime::read(&metadata.1).unwrap();
    let envelope = shukuzo_core::extrinsic::table::envelope(&runtime).unwrap();
    let mut compiler = shukuzo_core::schema::declaration::Compiler::new(&runtime);
    let (address_tree, address) = compiler.address(envelope.components[0]).unwrap();
    let address_wire = compiler.finish(address_tree).unwrap();
    let address_binding = shukuzo_core::decode::program::declared::Binding::from(&address_wire);
    let table = shukuzo_core::extrinsic::table::Signer::try_new(
        &shukuzo_core::extrinsic::Envelope {
            general: envelope.general,
            components: [
                address_wire.root.clone(),
                shukuzo_core::schema::declaration::Tree::Bytes(None),
                shukuzo_core::schema::declaration::Tree::OuterCall,
            ],
            versions: envelope.versions.iter().map(|(version, _)| (*version, Vec::new())).collect(),
        },
        address.signer().map(|_| &address_binding),
        &mut shukuzo_core::memory::Charge::default(),
    )
    .unwrap();
    let state = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        crate::code::metadata_code(490, 1, metadata),
    )]);
    let states = [state.clone(), state.clone(), state];
    let body =
        extrinsics.iter().map(|encoded| OpaqueExtrinsic::from_bytes(encoded).unwrap()).collect();
    let bodies =
        [(StateVersion::V1, Vec::new()), (StateVersion::V1, Vec::new()), (StateVersion::V0, body)];
    let (_directory, store, headers, mut authority, _document) =
        crate::code::history_with_bodies(&states, 29, json!({}), &bodies);
    for at in 1..states.len() {
        crate::code::advance_body(
            &store,
            &mut authority,
            &headers[at],
            &states[at - 1],
            &states[at],
            &bodies[at].1,
        );
        if at == 1 {
            close_snapshots(&store);
        }
    }
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(31..=31));
    }
    let bytes = pinned(&store, &Kind::Storage(Storage::Changes(indexed(Occurrence::Signers))), 30);
    let budget = crate::budget();
    let expected: Vec<Row> = extrinsics
        .iter()
        .enumerate()
        .filter_map(|(position, encoded)| {
            let account = table
                .account(&mut Payload::encoded(encoded).unwrap(), &mut budget.charge(0).unwrap())
                .unwrap()?;
            Some((account.to_vec(), Entry::Extrinsics, Compact(position as u32).encode(), 31, true))
        })
        .collect();
    assert_eq!(
        expected.iter().map(|row| row.2[0] >> 2).collect::<Vec<_>>(),
        [3, 4, 5, 6, 7, 8, 10, 11]
    );
    assert!(expected.iter().all(|row| row.0 != raw_signer::ACCOUNT));
    let mut actual = rows(&store, &bytes, 30, 32);
    actual.retain(|row| row.1 == Entry::Extrinsics);
    let mut expected = expected;
    expected.sort();
    assert_eq!(actual, expected);
}

#[test]
fn unclosed_index_preparation_preserves_native_terms() {
    let mut counts = Vec::new();
    for by_index in [false, true] {
        let alice = [3_u8; 32];
        let bob = [5_u8; 32];
        let initial = BTreeMap::from([
            (well_known_keys::CODE.to_vec(), runtime(1, false, false)),
            (key("First", &alice), 1_u32.encode()),
        ]);
        let mut next = initial.clone();
        let _ = next.remove(&key("First", &alice));
        let _ = next.insert(key("First", &bob), 2_u32.encode());
        let mut overwritten = next.clone();
        let _ = overwritten.insert(key("First", &bob), 3_u32.encode());
        let mut upgraded = overwritten.clone();
        let _ = upgraded.insert(well_known_keys::CODE.to_vec(), runtime(2, true, false));
        let states = [initial.clone(), initial, next, overwritten, upgraded.clone(), upgraded];
        let signed = if by_index {
            MultiAddress::Index(7_u32)
        } else {
            MultiAddress::Id(AccountId32::new(alice))
        };
        let bodies = [
            (StateVersion::V1, Vec::new()),
            (StateVersion::V1, Vec::new()),
            (StateVersion::V0, vec![body(Some(signed)), body(None)]),
            (StateVersion::V1, Vec::new()),
            (StateVersion::V1, Vec::new()),
            (StateVersion::V1, Vec::new()),
        ];
        let first = 10;
        let (_directory, store, headers, mut authority, _document) =
            crate::code::history_with_bodies(&states, first, json!({}), &bodies);
        crate::code::advance_bodies_through(&store, &mut authority, &headers, &states, &bodies);
        let blocks = first + 2..=first + 4;
        let kind = Kind::Storage(Storage::Changes(indexed(Occurrence::Keys)));
        assert_matches!(
            store.pin(&kind, *blocks.start()),
            Err(ref error) if error.kind() == ErrorKind::Unavailable
        );
        let head = store.finalized(None).unwrap().unwrap();
        assert_matches!(
            prepare(&store, &head, first + 2..=first + 5),
            Err(ref error @ StoreError::KeysPending { block: 15 }) if error.kind() == ErrorKind::Unavailable
        );
        let expected = membership_changes(alice, bob, first + 2);
        let prepared = lookup_rows(&store, &head, blocks.clone(), &[]);
        counts.push(expected.len());
        assert_eq!(prepared, expected, "unclosed blocks answer the native key Index rows");
        let members = expected
            .iter()
            .map(|row| {
                let mut input = row.key();
                let _ = Vec::<u8>::decode(&mut input).unwrap();
                row.key()[..row.key().len() - input.len()].to_vec()
            })
            .collect::<BTreeSet<_>>();
        assert!(members.len() > 1);
        for member in &members {
            let mut under = expected.clone();
            under.retain(|row| row.key().starts_with(member));
            assert_eq!(
                lookup_rows(&store, &head, blocks.clone(), member),
                under,
                "a lookup holds only the open rows under its prefixes"
            );
        }
        let first = *blocks.start();
        let mut partial = expected.clone();
        partial.retain(|row| row.block == first);
        assert_eq!(lookup_rows(&store, &head, first..=first, &[]), partial);
        assert_matches!(
            store.pin(&kind, first),
            Err(ref error) if error.kind() == ErrorKind::Unavailable,
            "a lookup publishes nothing"
        );
    }
    assert_eq!(
        counts,
        [counts[0], counts[0]],
        "key derivation is independent of address resolution"
    );
}

fn membership_changes(alice: [u8; 32], bob: [u8; 32], block: u32) -> Vec<shukuzo_store::file::Row> {
    [(alice, &[0][..]), (bob, &[1, 0, 0, 0, 0][..])]
        .into_iter()
        .map(|(member, payload)| {
            shukuzo_store::file::Row::try_new(
                &(member.as_slice(), entry("First"), member.as_slice()).encode(),
                block,
                payload,
                usize::MAX,
            )
            .unwrap()
        })
        .collect()
}

/// Every key row under `prefix` of the account index over `blocks` at `head` a query's lookup
/// prepared for `prefix` holds, in key and block order.
fn lookup_rows(
    store: &Arc<Store>,
    head: &shukuzo_store::finality::Finalized,
    blocks: RangeInclusive<u32>,
    prefix: &[u8],
) -> Vec<shukuzo_store::file::Row> {
    let history = store
        .history(
            head,
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([index()]),
                blocks: blocks.clone(),
            }],
            None,
        )
        .unwrap();
    let budget = crate::budget();
    let (prepared, refusal) = store
        .prepare_lookup(
            Arc::new(history),
            index(),
            Occurrence::Keys,
            blocks,
            shukuzo_store::import::Direction::Forward,
            &budget,
        )
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    let (mut rows, _) = lookup_candidates(
        &prepared,
        prepared.blocks(),
        prefix,
        usize::MAX,
        &mut budget.charge(0).unwrap(),
    );
    rows.sort_unstable_by(|left, right| (left.key(), left.block).cmp(&(right.key(), right.block)));
    rows
}

fn lookup_candidates(
    prepared: &shukuzo_store::import::Index,
    blocks: RangeInclusive<u32>,
    prefix: &[u8],
    limit: usize,
    charge: &mut shukuzo_core::memory::Charge,
) -> (Vec<shukuzo_store::file::Row>, u64) {
    let mut cursor = prepared
        .cursor_in(blocks, prefix, shukuzo_store::import::Direction::Forward, limit, charge)
        .unwrap();
    let mut rows = Vec::new();
    while let Some(item) = cursor.advance(prepared, charge) {
        let (row, held) = item.unwrap();
        charge.absorb(held);
        rows.push(row);
    }
    (rows, cursor.read_bytes())
}

/// Prepares the account index over `blocks` at `head` as a query does.
fn prepare(
    store: &Arc<Store>,
    head: &shukuzo_store::finality::Finalized,
    blocks: RangeInclusive<u32>,
) -> Result<(), StoreError> {
    prepare_kind(store, head, Occurrence::Keys, blocks)
}

fn prepare_kind(
    store: &Arc<Store>,
    head: &shukuzo_store::finality::Finalized,
    occurrence: Occurrence,
    blocks: RangeInclusive<u32>,
) -> Result<(), StoreError> {
    let history = store.history(
        head,
        &[shukuzo_store::import::Requested {
            entries: BTreeSet::from([index()]),
            blocks: blocks.clone(),
        }],
        None,
    )?;
    let (_, refusal) = store.prepare_lookup(
        Arc::new(history),
        index(),
        occurrence,
        blocks,
        shukuzo_store::import::Direction::Forward,
        &crate::budget(),
    )?;
    refusal.map(Err).unwrap_or(Ok(()))
}

const ALICE: [u8; 32] = [3; 32];

/// Index source entries the withheld-bodies source writes at 30, with their accounts.
const WRITTEN: [(&str, [u8; 32]); 3] =
    [("First", [5; 32]), ("Second", [6; 32]), ("Empty", [7; 32])];

/// A store with the scratch directory it owns.
type Opened = (shukuzo_test_utils::directory::Scratch, Arc<Store>);

/// A source over 28..=31 whose block 30 writes each `WRITTEN` entry and new code and signs
/// one body as `ALICE`, before it closes the range.
fn withheld() -> Opened {
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime(1, false, false))]);
    // reason: each Index source entry is written at 30, and its kept segment carries the write.
    let mut changed = state.clone();
    for (name, account) in WRITTEN {
        let _ = changed.insert(key(name, &account), 1_u32.encode());
    }
    // reason: block 31's metadata is read from the code at 30, whose source is likewise
    // a kept segment; the new code declares the same entries.
    let _ = changed.insert(well_known_keys::CODE.to_vec(), runtime(2, false, false));
    let states = vec![state.clone(), state, changed.clone(), changed];
    let bodies = [
        (StateVersion::V1, Vec::new()),
        (StateVersion::V1, Vec::new()),
        (StateVersion::V0, vec![body(Some(MultiAddress::Id(AccountId32::new(ALICE))))]),
        (StateVersion::V1, Vec::new()),
    ];
    let (source_directory, source, headers, mut authority, _document) =
        crate::code::history_with_bodies(&states, 28, json!({}), &bodies);
    for at in 1..states.len() {
        crate::code::advance_body(
            &source,
            &mut authority,
            &headers[at],
            &states[at - 1],
            &states[at],
            &bodies[at].1,
        );
    }
    (source_directory, source)
}

/// The Index rows block 30 of the withheld-bodies source derives.
fn withheld_rows() -> Vec<Row> {
    // reason: each write in `WRITTEN` at 30 is an Index member of its account, beside the
    // signer the body contributes.
    [(ALICE.to_vec(), Entry::Extrinsics, Compact(0_u32).encode(), 30, true)]
        .into_iter()
        .chain(
            WRITTEN
                .map(|(name, account)| (account.to_vec(), entry(name), account.to_vec(), 30, true)),
        )
        .collect()
}

#[test]
fn index_membership_is_derived_with_raw_bodies() {
    for raw in [false, true] {
        for address in
            [None, Some(MultiAddress::Index(7_u32)), Some(MultiAddress::Raw(vec![7; 31]))]
        {
            let signed = address.is_some();
            let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime(1, false, raw))]);
            let bodies = [(StateVersion::V1, Vec::new()), (StateVersion::V0, vec![body(address)])];
            let first = crate::code::first_before_file_end(bodies.len());
            let states = crate::code::through_file_range(&[state.clone(), state], first);
            let bodies = crate::code::bodies_through_file_range(&bodies, first);
            let (_directory, store, headers, mut authority, _document) =
                crate::code::history_with_bodies(&states, first, json!({}), &bodies);
            crate::code::advance_bodies_through(&store, &mut authority, &headers, &states, &bodies);
            crate::code::settle(&store).unwrap();
            let keys = Kind::Storage(Storage::Changes(indexed(Occurrence::Keys)));
            let bytes = pinned(&store, &keys, first + 2);
            assert_eq!(rows(&store, &bytes, u64::from(first) + 2, 32), []);
            let signers = Kind::Storage(Storage::Changes(indexed(Occurrence::Signers)));
            if raw && signed {
                assert_matches!(store.pin(&signers, first + 1), Err(StoreError::MissingHistory { block }) if block == first + 1);
            } else {
                let bytes = pinned(&store, &signers, first + 1);
                assert_eq!(rows(&store, &bytes, u64::from(first) + 1, 32), []);
            }
        }
    }
}

#[test]
fn interval_proof_names_index_sources() {
    index_sources_in_interval_proof();
}

fn index_sources_in_interval_proof() {
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
    let alice = [3_u8; 32];
    let initial = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), runtime(1, false, false)),
        (key("First", &alice), 1_u32.encode()),
        (key("Second", &alice), 2_u32.encode()),
    ]);
    let mut next = initial.clone();
    let _ = next.remove(&key("First", &alice));
    let states = [initial, next.clone(), next];
    let bodies = [
        (StateVersion::V1, Vec::new()),
        (StateVersion::V0, vec![body(Some(MultiAddress::Id(AccountId32::new(alice))))]),
        (StateVersion::V1, Vec::new()),
    ];
    let (_directory, store, headers, mut authority, _document) =
        crate::code::history_with_bodies(&states, 29, json!({}), &bodies);
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(29..=29)))
    }
    .unwrap();
    crate::code::advance_bodies_through(&store, &mut authority, &headers, &states, &bodies);
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(31..=31)))
    }
    .unwrap();
    // reason: the index is first available at the first history point 30, typed by the
    // bootstrap state's `:code` at 29.
    let proof =
        proof::produce::interval(&store, 31..=31, &BTreeSet::from([index()]), None).unwrap();
    let either::Either::Right(proven) = proof.verify(store.chain(), &budget).unwrap() else {
        unreachable!()
    };
    // reason: the files it names reach back to the code at 29; the proof commits to 31 alone.
    assert!(proven.blocks().iter().map(|at| at.header().number).eq([31]));
    let proof::kind::Kind::Interval { files, entries, blocks: _, merkle: _ } = proof.kind else {
        unreachable!()
    };
    assert_eq!(entries, BTreeSet::from([index()]));
    let code = Kind::Storage(Storage::Snapshot(Entry::Main(
        Entry::of(well_known_keys::CODE).into_owned(),
    )));
    assert!(files.contains(&store.pin(&code, 29).unwrap().file()));
    // reason: the index has no snapshot at 31, so the proof reads its own changes at 31 and its
    // sources from their snapshots at 30.
    let keys = Kind::Storage(Storage::Changes(indexed(Occurrence::Keys)));
    assert!(files.contains(&store.pin(&keys, 31).unwrap().file()));
    for source in [entry("First"), entry("Second")] {
        let file = store.pin(&Kind::Storage(Storage::Snapshot(source)), 30).unwrap().file();
        assert!(files.contains(&file));
    }
    // reason: the index's snapshot at 30 is above the warp target 29, which validation has not
    // reached; a history capture serves the kept file rather than refusing it.
    let head = store.finalized(None).unwrap().unwrap();
    let history = store
        .history(
            &head,
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([index()]),
                blocks: 30..=30,
            }],
            None,
        )
        .unwrap();
    let mut sources = Vec::new();
    let _ = history
        .files(&index(), 30..=30, |kind, blocks| {
            sources.push((kind.clone(), blocks));
            Ok(())
        })
        .unwrap();
    assert!(
        sources.contains(&(Storage::Snapshot(indexed(Occurrence::Keys)), 30..=30)),
        "the index's own snapshot answers at 30: {sources:?}"
    );
}

#[test]
fn query_index_preparation_is_complete_bounded_and_reuses_exact_sources() {
    for by_index in [false, true] {
        let alice = [3_u8; 32];
        let bob = [5_u8; 32];
        let initial = BTreeMap::from([
            (well_known_keys::CODE.to_vec(), runtime(1, false, false)),
            (key("First", &alice), 1_u32.encode()),
        ]);
        let mut next = initial.clone();
        let _ = next.remove(&key("First", &alice));
        let _ = next.insert(key("First", &bob), 2_u32.encode());
        let mut overwritten = next.clone();
        let _ = overwritten.insert(key("First", &bob), 3_u32.encode());
        let mut upgraded = overwritten.clone();
        let _ = upgraded.insert(well_known_keys::CODE.to_vec(), runtime(2, true, false));
        let states = [initial.clone(), initial, next, overwritten, upgraded.clone(), upgraded];
        let signed = if by_index {
            MultiAddress::Index(7_u32)
        } else {
            MultiAddress::Id(AccountId32::new(alice))
        };
        let bodies = [
            (StateVersion::V1, Vec::new()),
            (StateVersion::V1, Vec::new()),
            (StateVersion::V0, vec![body(Some(signed)), body(None)]),
            (StateVersion::V1, Vec::new()),
            (StateVersion::V1, Vec::new()),
            (StateVersion::V1, Vec::new()),
        ];
        let first = 10;
        let (directory, store, headers, mut authority, document) =
            crate::code::history_keeping(&states, first, json!({}), &bodies, |_| {
                Pruning::default()
            });
        crate::code::advance_bodies_through(&store, &mut authority, &headers, &states, &bodies);
        let blocks = first + 2..=first + 4;
        let kind = Kind::Storage(Storage::Changes(indexed(Occurrence::Keys)));
        assert_matches!(
            store.pin(&kind, *blocks.start()),
            Err(ref error) if error.kind() == ErrorKind::Unavailable
        );
        let head = store.finalized(None).unwrap().unwrap();
        let history = Arc::new(
            store
                .history(
                    &head,
                    &[shukuzo_store::import::Requested {
                        entries: BTreeSet::from([index()]),
                        blocks: blocks.clone(),
                    }],
                    None,
                )
                .unwrap(),
        );
        assert_matches!(
            prepare(&store, &head, first + 2..=first + 5),
            Err(StoreError::KeysPending { block: 15 })
        );
        let expected = membership_changes(alice, bob, first + 2);
        let small = Arc::new(shukuzo_core::memory::Budget::try_new(1).unwrap());
        let error = match store.prepare_lookup(
            Arc::clone(&history),
            index(),
            Occurrence::Keys,
            blocks.clone(),
            shukuzo_store::import::Direction::Forward,
            &small,
        ) {
            Ok(_) => panic!("Index construction must receive its own bounded resource"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ErrorKind::Exhausted);
        assert_matches!(
            store.pin(&kind, *blocks.start()),
            Err(ref error) if error.kind() == ErrorKind::Unavailable
        );
        let lookup = Arc::new(
            shukuzo_core::memory::Budget::try_new(shukuzo_store::import::BATCH_BYTES / 2).unwrap(),
        );
        let (complete, refusal) = store
            .prepare_lookup(
                Arc::clone(&history),
                index(),
                Occurrence::Keys,
                blocks.clone(),
                shukuzo_store::import::Direction::Forward,
                &lookup,
            )
            .expect("open blocks prepare within a lookup's own budget");
        assert!(refusal.is_none(), "{refusal:?}");
        assert_eq!(complete.blocks(), blocks);
        let mut charge = lookup.charge(0).unwrap();
        let (mut rows, bytes) =
            lookup_candidates(&complete, blocks.clone(), &[], usize::MAX, &mut charge);
        assert_eq!(bytes, 0, "open blocks read no files");
        rows.sort_unstable_by(|left, right| {
            (left.key(), left.block).cmp(&(right.key(), right.block))
        });
        assert_eq!(rows, expected, "query-specific preparation must derive the native key rows");
        drop((rows, charge, complete));
        assert_matches!(
            store.pin(&kind, *blocks.start()),
            Err(ref error) if error.kind() == ErrorKind::Unavailable
        );
        assert_eq!(store.finalized(None).unwrap().unwrap(), head);
        drop((history, store));
        let reopened = crate::code::open(directory.path(), &document, None);
        assert_eq!(lookup_rows(&reopened, &head, blocks.clone(), &[]), expected);
        assert_matches!(
            reopened.pin(&kind, *blocks.start()),
            Err(ref error) if error.kind() == ErrorKind::Unavailable
        );
    }
}

/// Each synchronization count of `registry`, by file.
fn syncs(registry: &substrate_prometheus_endpoint::Registry) -> BTreeMap<String, u64> {
    registry
        .gather()
        .into_iter()
        .filter(|family| family.get_name() == "shukuzo_syncs_total")
        .flat_map(|family| family.get_metric().to_vec())
        .map(|metric| {
            (metric.get_label()[0].get_value().to_owned(), metric.get_counter().get_value() as u64)
        })
        .collect()
}

/// Closing a range synchronizes each history file it writes and the store's directory once per
/// step: once when draining the frozen generation and once when publishing the closed range and
/// its derived index file, and the store counts each.
#[test]
fn index_publication_counts_its_directory_synchronization() {
    let (directory, source) = withheld();
    let chain = Arc::clone(source.chain());
    drop(source);
    let registry = substrate_prometheus_endpoint::Registry::new();
    let receiver = Store::open(
        directory.path(),
        shukuzo_store::chain::Request::from(chain),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
        },
        Some(&registry),
        &crate::RANDOMNESS,
    )
    .unwrap();
    let before = syncs(&registry);
    receiver.close_all().unwrap();
    let after = syncs(&registry);
    let delta = |file: &str| after[file] - before[file];
    assert!(delta("history") > 0, "{before:?} {after:?}");
    assert_eq!(delta("directory"), 2, "{before:?} {after:?}");
    let head = receiver.finalized(None).unwrap().unwrap();
    let _ = lookup_rows(&receiver, &head, 30..=31, &[]);
    let mut expected = withheld_rows();
    expected.retain(|(_, source, _, _, _)| source != &Entry::Extrinsics);
    assert_eq!(change_rows(&receiver, Occurrence::Keys, 30, 32), expected);
}

/// Overlapping statements can capture the same head and prepare the same open event blocks.
#[test]
fn overlapping_event_index_preparations_survive_reopen() {
    let account = [7_u8; 32];
    let key = frame_decode::storage::encode_storage_key_prefix("Keys", "Events");
    let mut pallet = keys_pallet(false);
    pallet.name = "Emitted";
    pallet.event = Some(v14::PalletEventMetadata {
        ty: scale_info::meta_type::<crate::code::Emitted<AccountId32>>(),
    });
    pallet.storage.as_mut().unwrap().entries.push(v14::StorageEntryMetadata {
        name: "Events",
        modifier: v14::StorageEntryModifier::Default,
        ty: v14::StorageEntryType::Plain(scale_info::meta_type::<Vec<EventRecord<AccountId32>>>()),
        default: vec![0],
        docs: Vec::new(),
    });
    let code = crate::code::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::pallets_metadata(vec![pallet]),
    );
    let states: Vec<_> = (10..=15)
        .map(|block| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (
                    key.to_vec(),
                    crate::code::event(Phase::ApplyExtrinsic(block), AccountId32::new(account)),
                ),
            ])
        })
        .collect();
    let import = || {
        let (directory, store, headers, mut authority, document) = history(&states, 10, json!({}));
        crate::code::advance_through(&store, &mut authority, &headers, &states);
        (directory, store, document)
    };
    let capture = |store: &Arc<Store>| {
        let head = store.finalized(None).unwrap().unwrap();
        Arc::new(
            store
                .history(
                    &head,
                    &[shukuzo_store::import::Requested {
                        entries: BTreeSet::from([index()]),
                        blocks: 12..=15,
                    }],
                    None,
                )
                .unwrap(),
        )
    };
    let budget = crate::budget();
    let prepare = |store: &Arc<Store>, captured, blocks| {
        let (index, refusal) = store
            .prepare_lookup(
                captured,
                index(),
                Occurrence::Events,
                blocks,
                shukuzo_store::import::Direction::Forward,
                &budget,
            )
            .unwrap();
        assert!(refusal.is_none(), "{refusal:?}");
        index
    };
    let read = |store: &Arc<Store>| {
        let complete = prepare(store, capture(store), 12..=15);
        let prefix = account.as_slice().encode();
        let mut charge = budget.charge(0).unwrap();
        lookup_candidates(&complete, 12..=15, &prefix, 32, &mut charge).0
    };
    let (_clean_dir, clean, _) = import();
    let expected = read(&clean);
    assert_eq!(expected.iter().map(|row| row.block).collect::<Vec<_>>(), [12, 13, 14, 15]);
    let kind = Kind::Storage(Storage::Changes(indexed(Occurrence::Events)));
    let ranges = |store: &Store| {
        store
            .capture()
            .unwrap()
            .records()
            .filter(|record| record.kind == &kind)
            .filter_map(|record| match &record.record.range {
                Range::Changes(blocks) | Range::Segment(blocks) => Some(blocks.clone()),
                Range::Snapshot(_) => None,
            })
            .collect::<Vec<_>>()
    };
    let (directory, store, document) = import();
    let captured = capture(&store);
    drop(prepare(&store, Arc::clone(&captured), 12..=14));
    drop(prepare(&store, captured, 13..=15));
    let before = read(&store);
    drop(store);
    let store = crate::code::open(directory.path(), &document, None);
    assert_eq!(read(&store), expected, "durable event occurrences");
    assert_eq!(before, expected, "uninterrupted event occurrences");

    assert_eq!(ranges(&store), Vec::<RangeInclusive<u32>>::new(), "lookups publish nothing");
}
