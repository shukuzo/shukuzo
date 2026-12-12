//! The declaration history against the codes a store records.

use std::collections::BTreeMap;
use std::sync::Arc;

use frame_metadata::{v14, v15};
use parity_scale_codec::Encode as _;
use redb::{ReadableDatabase as _, ReadableTable as _};
use scale_info::{MetaType, TypeInfo, meta_type};
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use super::{Input, coded};
use crate::code::declared::{DECLARATIONS, Held};
use crate::runtime::{METADATA_IDENTITIES, PREPARED};
use crate::{Store, StoreError};

/// A row of the declaration history as the database holds it.
pub(crate) type Row = ((u8, String, String, u32), Vec<u8>);

/// A runtime of spec `spec` whose pallet `Generated` stores under `prefix` each of `entries` as
/// a plain value of its type.
pub(crate) fn runtime(
    spec: u32,
    prefix: &'static str,
    entries: &[(&'static str, MetaType)],
) -> Vec<u8> {
    shukuzo_test_support::runtime::metadata_code(
        spec,
        1,
        shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
            name: "Generated",
            storage: Some(v14::PalletStorageMetadata {
                prefix,
                entries: entries
                    .iter()
                    .map(|(name, ty)| v14::StorageEntryMetadata {
                        name: *name,
                        modifier: v14::StorageEntryModifier::Optional,
                        ty: v14::StorageEntryType::Plain(*ty),
                        default: Vec::new(),
                        docs: Vec::new(),
                    })
                    .collect(),
            }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 0,
        }]),
    )
}

/// Every row of the declaration history in `store`'s database.
pub(crate) fn rows(store: &Store) -> Vec<Row> {
    let read = store.core().db.begin_read().unwrap();
    table_rows(&read.open_table(DECLARATIONS).unwrap())
}

/// Every row of the declaration history `table` holds, without the one that says how they were
/// derived.
fn table_rows(
    table: &impl redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>,
) -> Vec<Row> {
    let mut rows = Vec::new();
    for row in table.iter().unwrap() {
        let (key, value) = row.unwrap();
        let ((kind, pallet), (member, block)) = key.value();
        if kind == u8::MAX {
            continue;
        }
        rows.push((
            (kind, String::from(pallet), String::from(member), block),
            value.value().to_vec(),
        ));
    }
    rows
}

fn prefix(pallet: &str, member: &str) -> [u8; 32] {
    frame_decode::storage::encode_storage_key_prefix(pallet, member)
}

/// The row of `Generated`.`member` from state `block`: declared under the storage prefix of
/// the pallet prefix `declared` names, first by the code beside it, with the name's prefixes
/// under each pallet prefix of `retained`.
pub(crate) fn row(
    member: &str,
    block: u32,
    declared: Option<(&str, &[u8])>,
    retained: &[&str],
) -> Row {
    let held = Held::Typed {
        declared: declared
            .map(|(pallet, code)| (prefix(pallet, member), BlakeTwo256::hash(code).0)),
        retained: retained.iter().map(|pallet| prefix(pallet, member)).collect(),
    };
    ((0, String::from("Generated"), String::from(member), block), held.encode())
}

/// The row of the `kind` name `Generated`.`member` from state `block`, first declared by
/// `code`: a call under 1 and an event under 2.
fn variant(kind: u8, member: &str, block: u32, code: &[u8]) -> Row {
    let declared = Some(([0; 32], BlakeTwo256::hash(code).0));
    let held = Held::Typed { declared, retained: Vec::new() };
    ((kind, String::from("Generated"), String::from(member), block), held.encode())
}

/// The row of the extrinsic envelope from state `block`, first declared by `code`.
pub(crate) fn envelope(block: u32, code: &[u8]) -> Row {
    let declared = Some(([0; 32], BlakeTwo256::hash(code).0));
    let held = Held::Typed { declared, retained: Vec::new() };
    ((3, String::new(), String::new(), block), held.encode())
}

/// The row of the code selected from state `block`: `code`, or none whose metadata is read.
pub(crate) fn selected(block: u32, code: Option<&[u8]>) -> Row {
    let held = match code {
        Some(code) => Held::Typed {
            declared: Some(([0; 32], BlakeTwo256::hash(code).0)),
            retained: Vec::new(),
        },
        None => Held::Untyped,
    };
    ((0, String::new(), String::new(), block), held.encode())
}

/// A store with the codes it records and the codes that replace them.
struct Coded {
    directory: shukuzo_test_utils::directory::Scratch,
    store: Arc<Store>,
    codes: [Vec<u8>; 3],
    replacing: Vec<Vec<u8>>,
}

/// A store whose state import and finalized blocks record three codes in turn and no code over
/// states 24 to 31, with no code replacing them.
fn upgraded() -> Coded {
    let (narrow, wide) = (meta_type::<u32>(), meta_type::<u64>());
    let input = Input {
        first: 0,
        codes: [
            runtime(1, "Old", &[("Changed", narrow), ("Kept", narrow), ("Removed", narrow)]),
            runtime(2, "Old", &[("Changed", wide), ("Kept", narrow)]),
            runtime(3, "New", &[("Changed", wide), ("Kept", narrow)]),
        ],
        substitutes: serde_json::json!({}),
        overrides: Vec::new(),
    };
    let (directory, store, codes) = coded(
        input,
        |number| match number {
            0..8 => Some(0),
            8..16 => Some(1),
            24..32 => None,
            _ => Some(2),
        },
        &[],
        |_| None,
        40,
        None,
        1024,
    );
    Coded { directory, store, codes, replacing: Vec::new() }
}

/// A store whose second code the operator overrides and whose third the chain substitutes from
/// state 30, with the override and the substitute after its codes.
fn replaced() -> Coded {
    let narrow = meta_type::<u32>();
    let substitute = runtime(3, "Old", &[("Substitute", narrow)]);
    let overriding = runtime(2, "Old", &[("Override", narrow)]);
    let input = Input {
        first: 0,
        codes: [
            runtime(1, "Old", &[("Stored", narrow)]),
            runtime(2, "Old", &[("Overridden", narrow)]),
            runtime(3, "Old", &[("Substituted", narrow)]),
        ],
        substitutes: serde_json::json!({"30": format!("0x{}", hex::encode(&substitute))}),
        overrides: vec![overriding.clone()],
    };
    let (directory, store, codes) = coded(
        input,
        |number| match number {
            0..10 => Some(0),
            10..20 => Some(1),
            _ => Some(2),
        },
        &[],
        |_| None,
        40,
        None,
        1024,
    );
    Coded { directory, store, codes, replacing: vec![overriding, substitute] }
}

/// The state import and each finalized block write, with the code they record, a row for
/// each name the selected runtime declares otherwise than the one before: none for a name
/// declared alike, one where its type or its prefix changes, the prefix no runtime declares any
/// more retained, and the states without code as unknown.
#[test]
fn recorded_codes_write_their_declarations() {
    let Coded { directory: _directory, store, codes, replacing: _ } = upgraded();
    let [first, second, third] = codes.each_ref().map(Vec::as_slice);
    assert_eq!(
        rows(&store),
        [
            selected(0, Some(first)),
            selected(8, Some(second)),
            selected(16, Some(third)),
            selected(24, None),
            selected(32, Some(third)),
            row("Changed", 0, Some(("Old", first)), &[]),
            row("Changed", 8, Some(("Old", second)), &[]),
            row("Changed", 16, Some(("New", third)), &["Old"]),
            row("Kept", 0, Some(("Old", first)), &[]),
            row("Kept", 16, Some(("New", third)), &["Old"]),
            row("Removed", 0, Some(("Old", first)), &[]),
            row("Removed", 8, None, &["Old"]),
            envelope(0, first),
        ]
    );
}

#[derive(TypeInfo)]
#[scale_info(bounds(T: TypeInfo + 'static))]
#[expect(dead_code, reason = "the test declares the runtime's call metadata")]
enum Acts<T> {
    Kept(u32),
    Changed(T),
    Nested(Box<Calls<T>>),
}

#[derive(TypeInfo)]
#[scale_info(bounds(T: TypeInfo + 'static))]
#[expect(dead_code, reason = "the test declares the runtime's call metadata")]
enum Calls<T> {
    Generated(Acts<T>),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the test declares the runtime's event metadata")]
enum Seen<T> {
    Kept(u32),
    Changed(T),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the test declares the runtime's event metadata")]
enum Events<T> {
    Generated(Seen<T>),
}

/// A runtime of spec `spec` whose pallet `Generated` declares the calls [`Acts`] and the events
/// [`Seen`] over `T`.
fn acting<T: TypeInfo + 'static>(spec: u32) -> Vec<u8> {
    let metadata = v15::RuntimeMetadataV15::new(
        vec![v15::PalletMetadata {
            name: "Generated",
            storage: None,
            calls: Some(v15::PalletCallMetadata { ty: meta_type::<Acts<T>>() }),
            event: Some(v15::PalletEventMetadata { ty: meta_type::<Seen<T>>() }),
            constants: Vec::new(),
            error: None,
            index: 0,
            docs: Vec::new(),
        }],
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: meta_type::<()>(),
            call_ty: meta_type::<Calls<T>>(),
            signature_ty: meta_type::<()>(),
            extra_ty: meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: meta_type::<Calls<T>>(),
            event_enum_ty: meta_type::<Events<T>>(),
            error_enum_ty: meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    shukuzo_test_support::runtime::metadata_code(spec, 1, metadata.into())
}

/// A call, an event and the extrinsic envelope are names of their own kind: each has a row
/// where its members change and none where only a call nested in them does, so the call that
/// takes any call and the envelope that carries one keep their first row.
#[test]
fn calls_events_and_the_envelope_are_names_of_their_own_kind() {
    let input = Input {
        first: 0,
        codes: [acting::<u32>(1), acting::<u64>(2)],
        substitutes: serde_json::json!({}),
        overrides: Vec::new(),
    };
    let (_directory, store, codes) =
        coded(input, |number| Some(usize::from(number >= 8)), &[], |_| None, 16, None, 1024);
    let [first, second] = codes.each_ref().map(Vec::as_slice);
    assert_eq!(
        rows(&store),
        [
            selected(0, Some(first)),
            selected(8, Some(second)),
            variant(1, "Changed", 0, first),
            variant(1, "Changed", 8, second),
            variant(1, "Kept", 0, first),
            variant(1, "Nested", 0, first),
            variant(2, "Changed", 0, first),
            variant(2, "Changed", 8, second),
            variant(2, "Kept", 0, first),
            envelope(0, first),
        ]
    );
}

/// A name's row starts at the state its selected runtime changes from: the recorded code's
/// state where the operator overrides it, and the state the chain substitutes it from.
#[test]
fn replaced_codes_declare_from_the_state_they_are_selected_at() {
    let Coded { directory: _directory, store, codes, replacing } = replaced();
    let [overriding, substitute] = [replacing[0].as_slice(), replacing[1].as_slice()];
    assert_eq!(
        rows(&store),
        [
            selected(0, Some(codes[0].as_slice())),
            selected(10, Some(overriding)),
            selected(20, Some(codes[2].as_slice())),
            selected(30, Some(substitute)),
            row("Override", 10, Some(("Old", overriding)), &[]),
            row("Override", 20, None, &["Old"]),
            row("Stored", 0, Some(("Old", codes[0].as_slice())), &[]),
            row("Stored", 10, None, &["Old"]),
            row("Substitute", 30, Some(("Old", substitute)), &[]),
            row("Substituted", 20, Some(("Old", codes[2].as_slice())), &[]),
            row("Substituted", 30, None, &["Old"]),
            envelope(0, codes[0].as_slice()),
        ]
    );
}

/// A store of `input` that keeps 20 blocks, whose codes change so that a prune forgets the
/// first.
fn forgetting(
    input: Input<3>,
) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, [Vec<u8>; 3]) {
    // reason: six writes through 63 exceed four times the one live `:code` key, so closing
    // snapshots `:code` there and pruning drops the writes of the first file.
    let writes = [(0, 0), (8, 1), (16, 0), (24, 1), (40, 2), (48, 1), (136, 2)];
    coded(
        input,
        |number| Some(writes[writes.partition_point(|(block, _)| *block <= number) - 1].1),
        &[],
        |_| None,
        200,
        Some(20),
        32,
    )
}

/// Pruning leaves the rows that the codes still recorded derive: the history starts at the
/// first state whose code is recorded, under the code selected there, and no row names the code
/// the store forgot. The change is a revision of the history.
#[test]
fn pruning_leaves_the_declarations_of_the_kept_codes() {
    let (narrow, wide) = (meta_type::<u32>(), meta_type::<u64>());
    let input = Input {
        first: 0,
        codes: [
            runtime(1, "Old", &[("Changed", narrow), ("Kept", narrow), ("Removed", narrow)]),
            runtime(2, "Old", &[("Changed", wide), ("Kept", narrow)]),
            runtime(3, "New", &[("Changed", wide), ("Kept", narrow)]),
        ],
        substitutes: serde_json::json!({}),
        overrides: Vec::new(),
    };
    let (_directory, store, codes) = forgetting(input);
    let (recorded, admitted) = (rows(&store), revision(&store));
    assert!(store.prune().unwrap().is_some());
    let pruned = rows(&store);
    assert!(pruned.len() < recorded.len(), "{} of {} rows", pruned.len(), recorded.len());
    assert!(revision(&store) > admitted);
    let forgotten = BlakeTwo256::hash(&codes[0]).0;
    for (key, value) in &pruned {
        let held: Held = shukuzo_core::scale::decode_all(value).unwrap();
        let names = matches!(
            held,
            Held::Typed { declared: Some((_, code)), retained: _ } if code == forgotten
        );
        assert!(!names, "{key:?}");
    }
    let write = store.core().db.begin_write().unwrap();
    assert!(write.delete_table(DECLARATIONS).unwrap());
    crate::code::declared::fold(&write, &store).unwrap();
    assert_eq!(table_rows(&write.open_table(DECLARATIONS).unwrap()), pruned);
    write.abort().unwrap();
}

/// Pruning derives the codes it keeps as an open does: a code the operator overrides never runs
/// and leaves no facts, and its states, the head among them, stay the override's, which a later
/// open still types.
#[test]
fn pruning_keeps_the_override_of_a_kept_code() {
    let narrow = meta_type::<u32>();
    let overriding = runtime(3, "Old", &[("Override", narrow)]);
    let input = Input {
        first: 0,
        codes: [
            runtime(1, "Old", &[("Stored", narrow)]),
            runtime(2, "Old", &[("Kept", narrow)]),
            runtime(3, "Old", &[("Overridden", narrow)]),
        ],
        substitutes: serde_json::json!({}),
        overrides: vec![overriding.clone()],
    };
    let (directory, store, _codes) = forgetting(input);
    let recorded = rows(&store);
    assert!(store.prune().unwrap().is_some());
    let pruned = rows(&store);
    assert!(pruned.len() < recorded.len(), "{} of {} rows", pruned.len(), recorded.len());
    let selecting = BlakeTwo256::hash(&overriding).0;
    let selections: Vec<_> = pruned
        .iter()
        .filter(|((kind, pallet, _, _), _)| *kind == 0 && pallet.is_empty())
        .map(|(_, value)| match shukuzo_core::scale::decode_all(value).unwrap() {
            Held::Typed { declared, retained: _ } => declared.map(|(_, code)| code),
            Held::Untyped => None,
        })
        .collect();
    assert!(!selections.contains(&None), "{selections:?}");
    assert_eq!(selections.last(), Some(&Some(selecting)));
    let store = reopened(&directory, store, vec![overriding]);
    assert_eq!(rows(&store), pruned);
    assert_eq!(store.declaring(&selecting).unwrap().1, 3);
}

/// The store in `directory` opened again under `overrides`, after `store` closed it.
fn reopened(
    directory: &shukuzo_test_utils::directory::Scratch,
    store: Arc<Store>,
    overrides: Vec<Vec<u8>>,
) -> Arc<Store> {
    let chain = Arc::clone(store.chain());
    let pruning = store.pruning().clone();
    drop(store);
    Store::open(
        directory.path(),
        chain,
        overrides,
        Some(pruning),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap()
}

fn revision(store: &Arc<Store>) -> u64 {
    store.read_view().declarations_revision().unwrap()
}

/// Sets `store` back to the chain database an earlier binary left: version 5, without the
/// declaration history and without the facts of the code `unrun`, which that binary recorded
/// only for a runtime it had run.
fn earlier(store: &Store, unrun: &[u8]) -> Result<(), StoreError> {
    let unrun = BlakeTwo256::hash(unrun).0;
    let write = store.core().db.begin_write()?;
    let _ = write.open_table(crate::store::METADATA)?.insert(0, 5)?;
    assert!(write.delete_table(DECLARATIONS)?);
    assert!(write.open_table(PREPARED)?.remove(unrun)?.is_some());
    let mut identities = write.open_table(METADATA_IDENTITIES)?;
    let mut named = Vec::new();
    for row in identities.iter()? {
        let (identity, code) = row?.0.value();
        if code == unrun {
            named.push(identity);
        }
    }
    for identity in named {
        let _ = identities.remove((identity, unrun))?;
    }
    drop(identities);
    Ok(write.commit()?)
}

/// Opening a version-5 store derives the declaration history its codes were admitted with, byte
/// for byte, reading from the store the one code whose facts it lacks.
#[test]
fn an_earlier_store_derives_the_declarations_admission_wrote() {
    for Coded { directory, store, codes, replacing } in [upgraded(), replaced()] {
        let admitted = rows(&store);
        earlier(&store, &codes[0]).unwrap();
        let store = reopened(&directory, store, replacing.into_iter().take(1).collect());
        assert_eq!(rows(&store), admitted);
        let read = store.core().db.begin_read().unwrap();
        let version = read.open_table(crate::store::METADATA).unwrap().get(0).unwrap();
        assert_eq!(version.map(|version| version.value()), Some(crate::format::STORE));
        let facts = read.open_table(PREPARED).unwrap();
        assert!(facts.get(BlakeTwo256::hash(&codes[0]).0).unwrap().is_some());
    }
}
