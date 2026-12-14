//! The declaration history against the codes a store records.

use std::collections::BTreeMap;
use std::sync::Arc;

use frame_metadata::{v14, v15, v16};
use parity_scale_codec::Encode as _;
use redb::ReadableDatabase as _;
use scale_info::{MetaType, TypeInfo};
use shukuzo_core::schema::declaration::{Address, Tree};
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use crate::Store;
use crate::code::declared::{self, Declaration, Runtime};
use crate::code::tests::{self, Input};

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
    table_rows(&read.open_table(declared::DECLARATIONS).unwrap())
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
    let held = declared.map(|(pallet, code)| {
        let metadata = metadata(code);
        let info = metadata.pallets()[0]
            .entries()
            .find(|(name, _, _)| *name == member)
            .unwrap()
            .2
            .unwrap();
        let tree = types(&metadata).tree(info.value_id).unwrap();
        let bytes = (
            Vec::<u8>::new(),
            v14::StorageEntryModifier::Optional,
            Vec::<u8>::new(),
            Vec::<u8>::new(),
            tree,
            Vec::<u8>::new(),
        )
            .encode();
        Declaration { prefix: Some(prefix(pallet, member)), data: Ok(bytes) }
    });
    let retained: Vec<_> = retained.iter().map(|pallet| prefix(pallet, member)).collect();
    ((0, String::from("Generated"), String::from(member), block), (held, retained).encode())
}

fn metadata(code: &[u8]) -> crate::runtime::Metadata {
    crate::runtime::Code::new(code, &shukuzo_test_support::runtime::executor())
        .unwrap()
        .metadata()
        .unwrap()
}

fn types(metadata: &crate::runtime::Metadata) -> shukuzo_core::schema::Schema {
    shukuzo_core::schema::Schema::try_from_outer(
        Arc::clone(metadata.original()),
        &metadata.identity(),
        &metadata.resolution().as_ref().unwrap().outer,
    )
    .unwrap()
}

fn payload(bytes: Vec<u8>) -> Vec<u8> {
    (Some(Declaration { prefix: None, data: Ok(bytes) }), Vec::<[u8; 32]>::new()).encode()
}

fn variant(kind: u8, member: &str, block: u32, code: &[u8]) -> Row {
    let metadata = metadata(code);
    let index = match member {
        "Kept" => 0_u8,
        "Changed" => 1,
        "Nested" => 2,
        _ => unreachable!(),
    };
    let tree = match member {
        "Nested" => Tree::OuterCall,
        "Changed"
            if types(&metadata).registry().types.iter().any(|ty| {
                ty.ty.type_def == scale_info::TypeDef::Primitive(scale_info::TypeDefPrimitive::U64)
            }) =>
        {
            Tree::Primitive(scale_info::TypeDefPrimitive::U64)
        }
        _ => Tree::Primitive(scale_info::TypeDefPrimitive::U32),
    };
    let bytes = (0_u8, index, [(None::<String>, tree)].as_slice(), Vec::<u8>::new()).encode();
    ((kind, String::from("Generated"), String::from(member), block), payload(bytes))
}

pub(crate) fn envelope(block: u32, code: &[u8]) -> Row {
    let types = types(&metadata(code));
    let (general, roots, versions) = shukuzo_core::extrinsic::table::envelope(&types).unwrap();
    let components = roots.map(|id| types.tree(id).unwrap());
    assert_eq!(versions, [(0, Vec::new())]);
    let directory = [(0_u8, Vec::<u8>::new())];
    (
        (3, String::new(), String::new(), block),
        payload((general, components, directory.as_slice()).encode()),
    )
}

pub(crate) fn selected(block: u32, code: &[u8]) -> Row {
    ((0, String::new(), String::new(), block), Runtime::Read(BlakeTwo256::hash(code).0).encode())
}

/// The state import and each finalized block write, with the code they record, a row for
/// each name the selected runtime declares otherwise than the one before: none for a name
/// declared alike, one where its type or its prefix changes, the prefix no runtime declares any
/// more retained.
#[test]
fn recorded_codes_write_their_declarations() {
    let (narrow, wide) = (scale_info::meta_type::<u32>(), scale_info::meta_type::<u64>());
    let input = Input {
        first: 0,
        codes: [
            runtime(1, "Old", &[("Changed", narrow), ("Kept", narrow), ("Removed", narrow)]),
            runtime(2, "Old", &[("Changed", wide), ("Kept", narrow)]),
            runtime(3, "New", &[("Changed", wide), ("Kept", narrow)]),
        ],
        substitutes: serde_json::json!({}),
    };
    let (_directory, store, codes) = tests::coded(
        input,
        |number| match number {
            0..8 => 0,
            8..16 => 1,
            _ => 2,
        },
        &[],
        |_| None,
        40,
        None,
        1024,
    );
    let [first, second, third] = codes.each_ref().map(Vec::as_slice);
    assert_eq!(
        rows(&store),
        [
            selected(0, first),
            selected(8, second),
            selected(16, third),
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
            calls: Some(v15::PalletCallMetadata { ty: scale_info::meta_type::<Acts<T>>() }),
            event: Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<Seen<T>>() }),
            constants: Vec::new(),
            error: None,
            index: 0,
            docs: Vec::new(),
        }],
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: scale_info::meta_type::<()>(),
            call_ty: scale_info::meta_type::<Calls<T>>(),
            signature_ty: scale_info::meta_type::<()>(),
            extra_ty: scale_info::meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Calls<T>>(),
            event_enum_ty: scale_info::meta_type::<Events<T>>(),
            error_enum_ty: scale_info::meta_type::<()>(),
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
    };
    let (_directory, store, codes) =
        tests::coded(input, |number| usize::from(number >= 8), &[], |_| None, 16, None, 1024);
    let [first, second] = codes.each_ref().map(Vec::as_slice);
    assert_eq!(
        rows(&store),
        [
            selected(0, first),
            selected(8, second),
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

    let read = store.core().db.begin_read().unwrap();
    let names = read.open_table(declared::DECLARATIONS).unwrap();
    let selected = |code: &[u8]| declared::Held::Typed {
        declared: Some((None, BlakeTwo256::hash(code).0)),
        retained: Vec::new(),
    };
    for (kind, pallet, member) in
        [(declared::Kind::Call, "Generated", "Nested"), (declared::Kind::Extension, "", "")]
    {
        let bound = declared::read(&names, kind, pallet, member).unwrap();
        assert_eq!(bound, [(0, selected(first)), (8, selected(second))]);
        let declared::Held::Typed { declared: Some((None, code)), .. } = &bound[1].1 else {
            unreachable!()
        };
        let (identity, spec) = store.declaring(code).unwrap();
        assert_eq!(spec, 2);
        let table = store.recorded_table(&identity).unwrap().unwrap();
        // Generated.Nested(Generated.Changed(u64::MAX)) needs the second registry.
        let encoded = [vec![0, 2, 0, 1], u64::MAX.encode()].concat();
        let call = shukuzo_core::decode::program::Program::try_new(table.types(), 2).unwrap();
        let mut input = encoded.as_slice();
        call.pass_checked(&mut input, &mut shukuzo_core::memory::Charge::default()).unwrap();
        assert_eq!(input, b"");
    }
}

fn names(metadata: frame_metadata::RuntimeMetadataPrefixed) -> declared::compile::Names {
    let identity = sp_core::blake2_256(&metadata.encode());
    let pallets = crate::schema::pallets(&metadata.1).unwrap();
    let mut names = declared::compile::Names::new();
    let resolved = declared::compile::resolve(
        &Arc::new(metadata),
        &identity,
        &pallets,
        None,
        Some(&mut names),
    )
    .unwrap();
    assert!(resolved.is_ok(), "{resolved:?}");
    names
}

#[test]
fn the_envelope_distinguishes_an_empty_extension_version() {
    let unit = scale_info::meta_type::<()>();
    let call = scale_info::meta_type::<Calls<u32>>();
    let mut native = v16::RuntimeMetadataV16::new(
        Vec::new(),
        v16::ExtrinsicMetadata {
            versions: vec![4, 5],
            address_ty: unit,
            signature_ty: unit,
            call_ty: call,
            transaction_extensions_by_version: BTreeMap::from([(0, Vec::new())]),
            transaction_extensions: Vec::new(),
        },
        Vec::new(),
        v15::OuterEnums { call_enum_ty: call, event_enum_ty: unit, error_enum_ty: unit },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    let row = |native| {
        names(frame_metadata::RuntimeMetadataPrefixed::from(native))
            .into_values()
            .next()
            .unwrap()
            .data
            .unwrap()
    };
    let first = row(native.clone());
    let _ = native.extrinsic.transaction_extensions_by_version.insert(7, Vec::new());
    assert_ne!(first, row(native));
}

/// A name's row starts at the state its selected runtime changes from: the recorded code's
/// state, and the state the chain substitutes it from.
#[test]
fn replaced_codes_declare_from_the_state_they_are_selected_at() {
    let narrow = scale_info::meta_type::<u32>();
    let substitute = runtime(3, "Old", &[("Substitute", narrow)]);
    let input = Input {
        first: 0,
        codes: [
            runtime(1, "Old", &[("Stored", narrow)]),
            runtime(2, "Old", &[("Second", narrow)]),
            runtime(3, "Old", &[("Substituted", narrow)]),
        ],
        substitutes: serde_json::json!({"30": format!("0x{}", hex::encode(&substitute))}),
    };
    let (_directory, store, codes) = tests::coded(
        input,
        |number| match number {
            0..10 => 0,
            10..20 => 1,
            _ => 2,
        },
        &[],
        |_| None,
        40,
        None,
        1024,
    );
    let substitute = substitute.as_slice();
    assert_eq!(
        rows(&store),
        [
            selected(0, codes[0].as_slice()),
            selected(10, codes[1].as_slice()),
            selected(20, codes[2].as_slice()),
            selected(30, substitute),
            row("Second", 10, Some(("Old", codes[1].as_slice())), &[]),
            row("Second", 20, None, &["Old"]),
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
    tests::coded(
        input,
        |number| writes[writes.partition_point(|(block, _)| *block <= number) - 1].1,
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
    let (narrow, wide) = (scale_info::meta_type::<u32>(), scale_info::meta_type::<u64>());
    let input = Input {
        first: 0,
        codes: [
            runtime(1, "Old", &[("Changed", narrow), ("Kept", narrow), ("Removed", narrow)]),
            runtime(2, "Old", &[("Changed", wide), ("Kept", narrow)]),
            runtime(3, "New", &[("Changed", wide), ("Kept", narrow)]),
        ],
        substitutes: serde_json::json!({}),
    };
    let (_directory, store, codes) = forgetting(input);
    let (recorded, admitted) = (rows(&store), revision(&store));
    assert!(store.prune().unwrap().is_some());
    let pruned = rows(&store);
    assert!(pruned.len() < recorded.len(), "{} of {} rows", pruned.len(), recorded.len());
    assert!(revision(&store) > admitted);
    let forgotten = BlakeTwo256::hash(&codes[0]).0;
    for (key, value) in &pruned {
        let names = if key.1.is_empty() && key.0 == 0 {
            let runtime: Runtime = shukuzo_core::scale::decode_all(value).unwrap();
            runtime.code() == Some(forgotten)
        } else {
            let _: (Option<Declaration>, Vec<[u8; 32]>) =
                shukuzo_core::scale::decode_all(value).unwrap();
            value.windows(forgotten.len()).any(|bytes| bytes == forgotten)
        };
        assert!(!names, "{key:?}");
    }
    let write = store.core().db.begin_write().unwrap();
    assert!(write.delete_table(declared::DECLARATIONS).unwrap());
    declared::fold(&write, &store, None).unwrap();
    assert_eq!(table_rows(&write.open_table(declared::DECLARATIONS).unwrap()), pruned);
    write.abort().unwrap();
}

fn record_code(store: &Store, number: u32, blob: &[u8]) {
    let hash = BlakeTwo256::hash(blob).0;
    let code = store.runtimes().code_with(&hash, || Ok(blob), || Ok(None)).unwrap();
    let transaction = store.core().db.begin_write().unwrap();

    crate::code::history::record::<crate::code::history::CodeHash>(
        &mut transaction.open_table(crate::code::history::IDENTITIES).unwrap(),
        number,
        Some(sp_core::H256::from(hash)),
    )
    .unwrap();
    declared::admit(&transaction, store, number, || Ok(Some(code.blob()))).unwrap();
    transaction.commit().unwrap();
}

#[test]
fn an_earlier_code_changes_the_next_declarations() {
    let (narrow, wide) = (scale_info::meta_type::<u32>(), scale_info::meta_type::<u64>());
    let first = runtime(
        1,
        "Old",
        &[("Changed", narrow), ("Kept", narrow), ("Later", narrow), ("Removed", narrow)],
    );
    let below = runtime(
        2,
        "Old",
        &[("Changed", wide), ("Kept", narrow), ("Later", wide), ("Removed", narrow)],
    );
    let above = runtime(3, "Old", &[("Changed", narrow), ("Kept", narrow), ("Later", wide)]);
    let (first, below, above) = (first.as_slice(), below.as_slice(), above.as_slice());
    let chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(first.to_vec()))],
    )]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let imported = chain.headers[0].number;
    record_code(&store, imported + 8, above);
    assert_eq!(
        rows(&store),
        [
            selected(imported, first),
            selected(imported + 8, above),
            row("Changed", imported, Some(("Old", first)), &[]),
            row("Kept", imported, Some(("Old", first)), &[]),
            row("Later", imported, Some(("Old", first)), &[]),
            row("Later", imported + 8, Some(("Old", above)), &[]),
            row("Removed", imported, Some(("Old", first)), &[]),
            row("Removed", imported + 8, None, &["Old"]),
            envelope(imported, first),
        ]
    );
    record_code(&store, imported + 4, below);
    assert_eq!(
        rows(&store),
        [
            selected(imported, first),
            selected(imported + 4, below),
            selected(imported + 8, above),
            row("Changed", imported, Some(("Old", first)), &[]),
            row("Changed", imported + 4, Some(("Old", below)), &[]),
            row("Changed", imported + 8, Some(("Old", above)), &[]),
            row("Kept", imported, Some(("Old", first)), &[]),
            row("Later", imported, Some(("Old", first)), &[]),
            row("Later", imported + 4, Some(("Old", below)), &[]),
            row("Removed", imported, Some(("Old", first)), &[]),
            row("Removed", imported + 8, None, &["Old"]),
            envelope(imported, first),
        ]
    );
}

fn revision(store: &Arc<Store>) -> u64 {
    store.read_view().declarations_revision().unwrap()
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the test declares an address by its type information")]
enum Double {
    Id(sp_core::crypto::AccountId32),
    Raw(sp_core::crypto::AccountId32),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the test declares a twenty-byte address by its type information")]
struct AccountId20([u8; 20]);

type Extrinsic<A> = sp_runtime::generic::UncheckedExtrinsic<A, Calls<u32>, (), ()>;

type Multi = sp_runtime::MultiAddress<sp_core::crypto::AccountId32, u32>;

fn registry<A: TypeInfo + 'static>() -> v14::RuntimeMetadataV14 {
    v14::RuntimeMetadataV14::new(
        vec![v14::PalletMetadata {
            name: "Generated",
            storage: Some(v14::PalletStorageMetadata {
                prefix: "Physical",
                entries: vec![v14::StorageEntryMetadata {
                    name: "Records",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(scale_info::meta_type::<
                        Vec<(Events<u32>, bool)>,
                    >()),
                    default: Vec::new(),
                    docs: Vec::new(),
                }],
            }),
            calls: Some(v14::PalletCallMetadata { ty: scale_info::meta_type::<Acts<u32>>() }),
            event: Some(v14::PalletEventMetadata { ty: scale_info::meta_type::<Seen<u32>>() }),
            constants: Vec::new(),
            error: None,
            index: 0,
        }],
        v14::ExtrinsicMetadata {
            ty: scale_info::meta_type::<Extrinsic<A>>(),
            version: 4,
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
    )
}

fn admitted(registry: v14::RuntimeMetadataV14) -> declared::Resolution {
    let metadata = frame_metadata::RuntimeMetadataPrefixed::from(registry);
    crate::runtime::Metadata::try_new(&metadata.encode()).unwrap().resolution().clone()
}

#[test]
fn storage_resolves_the_same_event_reference_in_each_runtime() {
    let records = |registry| {
        names(frame_metadata::RuntimeMetadataPrefixed::from(registry))
            .into_values()
            .find(|name| name.prefix.is_some())
            .unwrap()
    };
    let mut next = registry::<Multi>();
    let first = records(next.clone());
    let id = admitted(next.clone()).unwrap().outer.events[0];
    let mut pallet = next.pallets[0].clone();
    pallet.name = "Added".into();
    pallet.index = 15;
    pallet.calls = None;
    pallet.storage = None;
    let scale_info::TypeDef::Variant(events) = &mut next.types.types[id as usize].ty.type_def
    else {
        unreachable!()
    };
    let mut added = events.variants[0].clone();
    added.name.clone_from(&pallet.name);
    added.index = pallet.index;
    events.variants.push(added);
    next.pallets.push(pallet);
    assert_eq!(first, records(next));

    let db = redb::Database::builder()
        .create_with_backend(redb::backends::InMemoryBackend::new())
        .unwrap();
    let write = db.begin_write().unwrap();
    let mut table = write.open_table(declared::DECLARATIONS).unwrap();
    for (at, code) in [(0, [1; 32]), (10, [2; 32])] {
        let _ = table.insert(((0, ""), ("", at)), Runtime::Read(code).encode().as_slice()).unwrap();
    }
    let bytes = (Some(first), Vec::<[u8; 32]>::new()).encode();
    let _ = table.insert(((0, "Generated"), ("Records", 0)), bytes.as_slice()).unwrap();
    let rows = declared::read(&table, declared::Kind::Storage, "Generated", "Records").unwrap();
    let held = |code| declared::Held::Typed {
        declared: Some((Some(prefix("Physical", "Records")), code)),
        retained: Vec::new(),
    };
    assert_eq!(rows, [(0, held([1; 32])), (10, held([2; 32]))]);
}

#[test]
fn a_failed_classification_cannot_certify_a_unique_event_source() {
    let mut native = registry::<Multi>();
    let entries = &mut native.pallets[0].storage.as_mut().unwrap().entries;
    let mut unknown = entries[0].clone();
    unknown.name = "Unknown".into();
    unknown.ty = v14::StorageEntryType::Plain(u32::MAX.into());
    entries.push(unknown);
    let outcomes = admitted(native).unwrap();
    assert_eq!(outcomes.event(), None);
    assert_eq!(
        outcomes.events.as_ref().unwrap_err().to_string(),
        "Generated.Unknown: metadata type 4294967295 does not exist"
    );
    assert_eq!(outcomes.signer(), Some(outcomes.accounts[0]));
}

#[test]
fn an_invalid_call_family_is_not_an_absent_arm() {
    for id in [u32::MAX, registry::<Multi>().ty.id] {
        let mut native = registry::<Multi>();
        native.pallets[0].calls.as_mut().unwrap().ty = id.into();
        let code = shukuzo_test_support::runtime::metadata_code(1, 1, native.into());
        let input =
            Input { first: 0, codes: [code, acting::<u32>(2)], substitutes: serde_json::json!({}) };
        let (_directory, store, _) =
            tests::coded(input, |number| usize::from(number >= 8), &[], |_| None, 16, None, 1024);
        let read = store.core().db.begin_read().unwrap();
        let names = read.open_table(declared::DECLARATIONS).unwrap();
        let rows = declared::read(&names, declared::Kind::Call, "Generated", "Kept").unwrap();
        assert_eq!(rows[0].0, 0);
        let declared::Held::Unread(reason) = &rows[0].1 else { panic!("{rows:?}") };
        assert!(matches!(rows[1], (8, declared::Held::Typed { declared: Some(_), .. })));
        let error = reason.to_string();
        assert!(error.contains("Generated") && error.contains(&id.to_string()), "{error}");
    }
}

#[test]
fn each_structural_rule_keeps_all_its_matches() {
    let mut registry = registry::<Multi>();
    let one = admitted(registry.clone()).unwrap();
    assert_eq!(one.outer.calls.len(), 1);
    assert_eq!(one.outer.events.len(), 1);
    let events = one.events.as_ref().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "Records");
    assert_eq!(events[0].prefix, prefix("Physical", "Records"));
    assert_eq!(one.accounts.len(), 1);
    assert_eq!(one.signer(), Some(one.accounts[0]));
    let expected = Address::One { path: "address.Id".into(), id: one.accounts[0] };
    assert_eq!(one.address.unwrap(), expected);

    let entries = &mut registry.pallets[0].storage.as_mut().unwrap().entries;
    let mut duplicate = entries[0].clone();
    duplicate.name = "AlsoRecords".into();
    entries.push(duplicate);
    let two = admitted(registry.clone()).unwrap();
    assert_eq!(
        two.events.as_ref().unwrap().iter().map(|entry| entry.name.as_str()).collect::<Vec<_>>(),
        ["Records", "AlsoRecords"]
    );
    assert_eq!(two.event(), None);

    let types = &mut registry.types.types;
    for id in [one.outer.events[0], one.accounts[0]] {
        let mut item = types[id as usize].clone();
        item.id = types.len() as u32;
        types.push(item);
    }
    let duplicate = admitted(registry.clone()).unwrap();
    assert_eq!(duplicate.accounts, [one.accounts[0], registry.types.types.len() as u32 - 1]);
    assert_eq!(duplicate.signer(), Some(one.accounts[0]));
    assert_eq!(duplicate.address.unwrap(), expected);

    let params = &mut registry.types.types[registry.extrinsic.ty.id as usize].ty.type_params;
    let call = params.iter().find(|param| param.name == "Call").unwrap().clone();
    params.push(call);
    let two = admitted(registry.clone()).unwrap();
    assert_eq!(two.outer.calls, [one.outer.calls[0]; 2]);
    assert_eq!(two.outer.events, [one.outer.events[0], registry.types.types.len() as u32 - 2]);
    assert_eq!(two.accounts, [one.accounts[0], registry.types.types.len() as u32 - 1]);
    assert_eq!(two.events.unwrap(), []);
    registry.types.types[registry.extrinsic.ty.id as usize]
        .ty
        .type_params
        .retain(|param| param.name != "Call");
    registry.pallets[0].event = None;
    let none = admitted(registry).unwrap();
    assert_eq!(none.outer.calls, Vec::<u32>::new());
    assert_eq!(none.outer.events, Vec::<u32>::new());
    assert_eq!(none.events.unwrap(), []);
    let _ = none.address.unwrap_err();
}

#[test]
fn an_address_holds_only_its_declared_accounts() {
    let none = admitted(registry::<AccountId20>()).unwrap();
    assert_eq!(none.accounts, Vec::<u32>::new());
    assert_eq!(none.signer(), None);
    assert_eq!(none.address.unwrap(), Address::None);
    let several = admitted(registry::<Double>()).unwrap();
    assert_eq!(several.signer(), None);
    assert_eq!(
        several.address,
        Ok(Address::Several(vec!["address.Id".into(), "address.Raw".into()]))
    );
    let mut broken = registry::<Double>();
    let mut copy = broken.types.types[several.accounts[0] as usize].clone();
    copy.id = u32::try_from(broken.types.types.len()).unwrap();
    broken.types.types.push(copy);
    let twin = admitted(broken.clone()).unwrap();
    assert_eq!(twin.accounts.len(), 2);
    assert_eq!(twin.signer(), None);
    assert_eq!(twin.address, several.address);
    broken.types.types[0].id = 99;
    let reason = admitted(broken).unwrap_err().to_string();
    assert!(reason.ends_with("portable type 99 is at position 0 in the registry"), "{reason}");
}
