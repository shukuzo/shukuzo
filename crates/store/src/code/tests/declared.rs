//! The declaration history against the codes a store records.

use core::assert_matches;
use std::collections::BTreeMap;
use std::sync::Arc;

use frame_metadata::{v14, v15, v16};
use parity_scale_codec::Encode as _;
use redb::ReadableDatabase as _;
use scale_info::{
    Field, MetaType, Path, PortableType, Type, TypeDef, TypeDefComposite, TypeDefPrimitive,
    TypeDefVariant, TypeInfo, Variant,
};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::declaration::{Address, Compiler, Tree};
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use crate::code::declared::{self, Declaration, References, Runtime};
use crate::code::tests::{self, Input};
use crate::{Store, StoreError};

/// The references of a tree that names the outer call.
fn call() -> References {
    References::required(&[&Tree::OuterCall], &[])
}

/// A row of the declaration history as the database holds it.
pub(crate) type Row = ((u8, String, String, u32), Vec<u8>);

fn plain(name: &'static str, ty: MetaType) -> v14::StorageEntryMetadata {
    v14::StorageEntryMetadata {
        name,
        modifier: v14::StorageEntryModifier::Optional,
        ty: v14::StorageEntryType::Plain(ty),
        default: Vec::new(),
        docs: Vec::new(),
    }
}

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
                entries: entries.iter().map(|&(name, ty)| plain(name, ty)).collect(),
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
fn table_rows<
    Table: redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>,
>(
    table: &Table,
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
        let pallets = crate::schema::pallets(&metadata.original().1).unwrap();
        let info = pallets[0].entries().find(|(name, _, _)| *name == member).unwrap().2.unwrap();
        let tree = types(&metadata).tree(info.value_id).unwrap();
        let bytes = (
            Vec::<u8>::new(),
            v14::StorageEntryModifier::Optional,
            Vec::<u8>::new(),
            Vec::<u8>::new(),
            tree.root,
            Vec::<u8>::new(),
            tree.definitions,
        )
            .encode();
        Declaration { prefix: Some(prefix(pallet, member)), data: Ok(bytes) }
    });
    let retained: Vec<_> = retained.iter().map(|pallet| prefix(pallet, member)).collect();
    ((0, String::from("Generated"), String::from(member), block), (held, retained).encode())
}

fn metadata(code: &[u8]) -> crate::runtime::Metadata {
    crate::runtime::Code::try_new(code, &shukuzo_test_support::runtime::executor())
        .unwrap()
        .metadata()
        .unwrap()
}

fn types(metadata: &crate::runtime::Metadata) -> shukuzo_core::schema::declaration::Runtime<'_> {
    shukuzo_core::schema::declaration::Runtime::try_new(
        &metadata.original().1,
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
            if types(&metadata)
                .registry()
                .types
                .iter()
                .any(|ty| ty.ty.type_def == TypeDef::Primitive(TypeDefPrimitive::U64)) =>
        {
            Tree::Primitive(TypeDefPrimitive::U64)
        }
        _ => Tree::Primitive(TypeDefPrimitive::U32),
    };
    let bytes =
        (0_u8, index, [(None::<String>, tree)].as_slice(), Vec::<u8>::new(), Vec::<Tree>::new())
            .encode();
    ((kind, String::from("Generated"), String::from(member), block), payload(bytes))
}

fn empty_sources(state: u32) -> Row {
    let pair = (None::<declared::StorageName>, None::<String>);
    ((11, String::new(), String::new(), state), payload(pair.encode()))
}

pub(crate) fn envelope(block: u32, code: &[u8]) -> Row {
    let meta = metadata(code);
    let types = types(&meta);
    let shukuzo_core::extrinsic::Envelope { general, components: roots, versions } =
        shukuzo_core::extrinsic::table::envelope(&types).unwrap();
    let mut compiler = Compiler::new(&types);
    let components = roots.map(|id| compiler.tree(id).unwrap());
    let definitions = compiler.finish(()).unwrap().definitions;
    assert_eq!(versions, [(0, Vec::new())]);
    let directory = [(0_u8, Vec::<u8>::new())];
    (
        (3, String::new(), String::new(), block),
        payload((general, components, directory.as_slice(), definitions).encode()),
    )
}

pub(crate) fn outer(kind: u8, block: u32, code: &[u8]) -> Row {
    let meta = metadata(code);
    let schema = types(&meta);
    let [call, event] = schema.outer();
    let (outer_kind, id) = match kind {
        8 => (OuterEnum::Call, call.unwrap()),
        9 => (OuterEnum::Event, event.unwrap()),
        _ => unreachable!("outer kind"),
    };
    let bytes = shukuzo_core::decode::program::walk::encode(
        outer_kind,
        &schema.outer_tree(id).unwrap(),
        |_| Ok(Vec::new()),
    )
    .unwrap();
    ((kind, String::new(), String::new(), block), payload(bytes))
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
            outer(8, 0, first),
            empty_sources(0),
        ]
    );
    let view = store.read_view();
    for (name, previous) in [("Changed", 8), ("Kept", 0), ("Removed", 0)] {
        let rows = view
            .declarations(declared::Kind::Storage, "Generated", name, 16, &mut Charge::default())
            .unwrap();
        let (_, declared::Held::Typed { retained, declared: _ }) = rows.last().unwrap() else {
            panic!("retained prefix")
        };
        assert_eq!(
            retained,
            &[declared::Retained { prefix: prefix("Old", name), state: previous }]
        );
    }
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

#[test]
fn refold_preserves_other_rows() {
    let code = acting::<u32>(1);
    let chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code.clone()))],
    )]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let write = store.core().db.begin_write().unwrap();
    let state = chain.headers[0].number;
    let before = rows(&store);
    let old = types_of_outers(&code);
    {
        let mut table = write.open_table(declared::DECLARATIONS).unwrap();
        for (kind, value) in [(8, &old[0]), (9, &old[1])] {
            let _ = table.insert(((kind, ""), ("", state)), value.as_slice()).unwrap();
        }
    }
    let initial = revision(&store);
    for _ in 0..2 {
        declared::fold(&write, &store).unwrap();
        let table = write.open_table(declared::DECLARATIONS).unwrap();
        assert_eq!(table_rows(&table), before);
        assert_eq!(declared::revision(&table).unwrap(), initial + 1);
    }
}

fn types_of_outers(code: &[u8]) -> [Vec<u8>; 2] {
    let metadata = metadata(code);
    let schema = types(&metadata);
    schema.outer().map(|id| payload(schema.outer_tree(id.unwrap()).unwrap().encode()))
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
            outer(8, 0, first),
            outer(8, 8, second),
            outer(9, 0, first),
            outer(9, 8, second),
            empty_sources(0),
        ]
    );

    let view = store.read_view();
    let mut charge = Charge::default();
    for kind in [declared::Kind::Call, declared::Kind::Event] {
        assert!(matches!(
            view.declarations(kind, "Generated", "Kept", 8, &mut charge).unwrap().as_slice(),
            [(0, declared::Held::Typed { declared: Some(_), retained: _ })]
        ));
    }
    for (kind, pallet, member) in
        [(declared::Kind::Call, "Generated", "Nested"), (declared::Kind::Extension, "", "")]
    {
        let bound = view.declarations(kind, pallet, member, 8, &mut charge).unwrap();
        let declared::Held::Typed { declared: Some((definition, hash)), retained } = &bound[0].1
        else {
            panic!("declared name")
        };
        assert_eq!(bound.len(), 1);
        assert_eq!(bound[0].0, 0);
        assert_eq!(*hash, BlakeTwo256::hash(first).0);
        assert_eq!(retained.as_slice(), []);
        match definition.as_ref() {
            declared::Definition::Call(wire) => {
                assert_eq!(kind, declared::Kind::Call);
                assert_eq!(wire.root.indices, [0, 2]);
                assert_eq!(wire.root.fields, [(None, Tree::OuterCall)]);
            }
            declared::Definition::Extension(wire) => {
                assert_eq!(kind, declared::Kind::Extension);
                let extensions = |blocks, charge: &mut Charge| {
                    view.declaration_runs(declared::Kind::Extension, "", "", &blocks, charge)
                };
                assert_eq!(
                    extensions(core::ops::RangeInclusive::new(1, 0), &mut charge).unwrap(),
                    []
                );
                assert_eq!(extensions(8..=8, &mut charge).unwrap(), bound);
                assert_eq!(extensions(8..=9, &mut charge).unwrap(), bound);
                assert_eq!(extensions(9..=9, &mut charge).unwrap()[0].0, 8);
                assert_eq!(wire.root.components[2], Tree::OuterCall);
                assert_eq!(wire.root.versions, [(0, Vec::new())]);
            }
            _ => panic!("unexpected declaration"),
        }
        for (state, bytes) in [(0, first), (8, second)] {
            let meta = metadata(bytes);
            let schema = types(&meta);
            let expected_bytes = shukuzo_core::decode::program::walk::encode(
                OuterEnum::Call,
                &schema.outer_tree(schema.outer()[0].unwrap()).unwrap(),
                |_| Ok(Vec::new()),
            )
            .unwrap();
            let expected_stored = shukuzo_core::decode::program::walk::Stored::read(
                &expected_bytes,
                &mut Charge::default(),
            )
            .unwrap();
            let (_, outers) = view.outers(state, call(), &mut charge).unwrap();
            assert_eq!(outers[0].as_ref().unwrap(), &expected_stored);
            assert!(outers[1].is_none());
        }
        let (_, outers) = view.outers(8, call(), &mut charge).unwrap();
        let binding = shukuzo_core::decode::program::declared::Binding {
            tree: &Tree::OuterCall,
            definitions: &[],
            outer: outers.each_ref().map(Option::as_ref),
        };
        // Generated.Nested(Generated.Changed(u64::MAX)) needs the second registry.
        let encoded = [vec![0, 2, 0, 1], u64::MAX.encode()].concat();
        let call = shukuzo_core::decode::program::Program::skip_declared(&binding).unwrap();
        let mut input = encoded.as_slice();
        call.pass(&mut input).unwrap();
        assert_eq!(input, b"");
    }
}

fn names(metadata: frame_metadata::RuntimeMetadataPrefixed) -> declared::compile::Names {
    let identity = sp_core::blake2_256(&metadata.encode());
    let pallets = crate::schema::pallets(&metadata.1).unwrap();
    let mut names = declared::compile::Names::new();
    let _ = declared::compile::resolve(&metadata, &identity, &pallets, Some(&mut names)).unwrap();
    names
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
            outer(8, 0, codes[0].as_slice()),
            empty_sources(0),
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
        first: 1,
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
    let clock = store.read_view().clock().unwrap();
    assert_eq!(clock.blocks(), 64..=200);
    assert_matches!(clock.at(63), Err(StoreError::MissingTimeCode { first: 63, last: 63 }));
    assert_matches!(clock.at(62), Err(StoreError::MissingHistory { block: 62 }));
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
    declared::fold(&write, &store).unwrap();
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
            outer(8, imported, first),
            empty_sources(imported),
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
            outer(8, imported, first),
            empty_sources(imported),
        ]
    );
}

fn revision(store: &Arc<Store>) -> u64 {
    store.read_view().declaration_key(0).unwrap().0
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
    with_records::<A>(Vec::new())
}

fn with_records<A: TypeInfo + 'static>(
    mut entries: Vec<v14::StorageEntryMetadata>,
) -> v14::RuntimeMetadataV14 {
    entries.insert(0, plain("Records", scale_info::meta_type::<Vec<(Events<u32>, bool)>>()));
    v14::RuntimeMetadataV14::new(
        vec![v14::PalletMetadata {
            name: "Generated",
            storage: Some(v14::PalletStorageMetadata { prefix: "Physical", entries }),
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
fn event_and_signer_sources_change_only_with_their_declarations() {
    let mut unread = registry::<Multi>();
    unread.types.types[0].id = 99;
    let mut absent = registry::<Multi>();
    absent.pallets[0].storage = None;
    let ambiguous = with_records::<Multi>(vec![plain(
        "Another",
        scale_info::meta_type::<Vec<(Events<u32>, bool)>>(),
    )]);
    let code = |spec, metadata: v14::RuntimeMetadataV14| {
        shukuzo_test_support::runtime::metadata_code(spec, 1, metadata.into())
    };
    let input = Input {
        first: 0,
        codes: [
            code(1, registry::<Multi>()),
            code(2, registry::<Multi>()),
            code(3, unread),
            code(4, absent),
            code(5, ambiguous),
        ],
        substitutes: serde_json::json!({}),
    };
    let (_directory, store, codes) = tests::coded(
        input,
        |state| match state {
            1 => 1,
            2 => 2,
            4 => 3,
            6 => 4,
            _ => 0,
        },
        &[],
        |_| None,
        8,
        None,
        1024,
    );
    let source = declared::StorageName {
        pallet: String::from("Generated"),
        name: String::from("Records"),
        prefix: prefix("Physical", "Records"),
    };
    let expected = [
        (0, Some(&source), Some("address.Id")),
        (2, None, None),
        (3, Some(&source), Some("address.Id")),
        (4, None, Some("address.Id")),
        (5, Some(&source), Some("address.Id")),
        (6, None, Some("address.Id")),
        (7, Some(&source), Some("address.Id")),
    ];
    let stored: Vec<_> =
        rows(&store).into_iter().filter(|((kind, _, _, _), _)| *kind == 11).collect();
    assert_eq!(
        stored,
        expected.map(|(state, event, signer)| {
            let bytes = if event.is_none() && signer.is_none() {
                (None::<Declaration>, Vec::<[u8; 32]>::new()).encode()
            } else {
                payload((event, signer).encode())
            };
            ((11, String::new(), String::new(), state), bytes)
        })
    );
    let write = store.core().db.begin_write().unwrap();
    {
        let mut prepared = write.open_table(crate::runtime::PREPARED).unwrap();
        for code in codes {
            assert!(prepared.remove(BlakeTwo256::hash(&code).0).unwrap().is_some());
        }
    }
    store.commit_flushed(write, store.core().facts()).unwrap();
    let changes = store
        .read_view()
        .timeline(declared::Kind::Sources, "", "", &(1..=8), &mut Charge::default())
        .unwrap();
    assert!(
        changes
            .iter()
            .map(|row| {
                let (event, signer) = row.sources();
                (row.state(), event, signer)
            })
            .eq(expected)
    );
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
    let original = next.clone();
    let outcomes = admitted(next.clone()).unwrap();
    let id = outcomes.outer.events[0];
    let mut pallet = next.pallets[0].clone();
    pallet.name = "Added".into();
    pallet.index = 15;
    pallet.calls = None;
    pallet.storage = None;
    let TypeDef::Variant(events) = &mut next.types.types[id as usize].ty.type_def else {
        unreachable!()
    };
    let mut added = events.variants[0].clone();
    added.name.clone_from(&pallet.name);
    added.index = pallet.index;
    events.variants.push(added);
    next.pallets.push(pallet);
    assert_eq!(first, records(next.clone()));

    let input = Input {
        first: 0,
        codes: [
            shukuzo_test_support::runtime::metadata_code(1, 1, original.into()),
            shukuzo_test_support::runtime::metadata_code(2, 1, next.into()),
        ],
        substitutes: serde_json::json!({}),
    };
    let (_directory, store, codes) =
        tests::coded(input, |number| usize::from(number >= 10), &[], |_| None, 16, None, 1024);
    let read = |through, charge: &mut Charge| {
        store.read_view().declarations(
            declared::Kind::Storage,
            "Generated",
            "Records",
            through,
            charge,
        )
    };
    let tiny = Arc::new(Budget::try_new(1).unwrap());
    let mut refused = tiny.charge(0).unwrap();
    assert_eq!(read(10, &mut refused).unwrap_err().kind(), crate::ErrorKind::Exhausted);
    assert_eq!(tiny.remaining(), 1);
    let budget = Arc::new(Budget::try_new(1 << 20).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let rows = read(10, &mut charge).unwrap();
    assert!(charge.bytes() > 0);
    assert_eq!(budget.remaining() + charge.bytes(), 1 << 20);
    let declared::Held::Typed { declared: Some((definition, hash)), retained } = &rows[0].1 else {
        panic!("declared storage")
    };
    let declared::Definition::Storage { prefix: key, entry } = definition.as_ref() else {
        panic!("storage")
    };
    assert_eq!(*key, prefix("Physical", "Records"));
    assert_eq!(
        entry.root.value,
        Tree::List {
            length: None,
            element: Box::new(Tree::Record(vec![
                (None, Tree::OuterEvent),
                (None, Tree::Primitive(TypeDefPrimitive::Bool)),
            ])),
        }
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 0);
    assert_eq!(*hash, BlakeTwo256::hash(&codes[0]).0);
    assert_eq!(retained.as_slice(), []);
    let view = store.read_view();
    let source = outcomes.event_source().unwrap();
    for (at, count) in [(0, 1), (10, 2)] {
        let bound = view.storage_at(source, at + 1, &mut Charge::default()).unwrap();
        assert_eq!(bound.definition(), definition);
        assert!(bound.outers()[0].is_none());
        let outer = bound.outer(OuterEnum::Event).unwrap();
        if count == 1 {
            let _ = outer.header(&[15, 0]).unwrap_err();
        } else {
            let [pallet, _] = outer.header(&[15, 0]).unwrap();
            let names =
                shukuzo_core::decode::program::bytes::outer(outer, [pallet.unwrap()].into_iter())
                    .unwrap();
            assert_eq!(arrow::array::AsArray::as_string::<i32>(&names).value(0), "Added");
        }
    }
    let mut earlier = budget.charge(0).unwrap();
    assert_eq!(read(0, &mut earlier).unwrap(), rows);
    drop(earlier);

    let held = charge.bytes();
    let mut wrong = source.clone();
    wrong.prefix[0] ^= 1;
    assert!(matches!(view.storage_at(&wrong, 11, &mut charge), Err(StoreError::RecordMismatch)));
    wrong.prefix = source.prefix;
    wrong.name.clear();
    assert!(matches!(view.storage_at(&wrong, 11, &mut charge), Err(StoreError::RecordMismatch)));

    let mut trailing = first.data.unwrap();
    trailing.push(0);
    let invalid = Declaration { prefix: first.prefix, data: Ok(trailing) };
    let bytes = (Some(invalid), Vec::<[u8; 32]>::new()).encode();
    let write = store.core().db.begin_write().unwrap();
    {
        let mut table = write.open_table(declared::DECLARATIONS).unwrap();
        let _ = table.insert(((0, "Generated"), ("Records", 10)), bytes.as_slice()).unwrap();
        let _ = table.insert(((9, ""), ("", 10)), &[][..]).unwrap();
        let _ = table.insert(((0, ""), ("", 10)), &[][..]).unwrap();
    }
    store.commit_flushed(write, store.core().facts()).unwrap();
    assert_eq!(view.storage_at(source, 11, &mut Charge::default()).unwrap().storage(), entry);
    assert!(matches!(
        read(10, &mut charge),
        Err(StoreError::InvalidScale(shukuzo_core::scale::ScaleError::UnexpectedBytes {
            count: 1
        }))
    ));
    assert_eq!(charge.bytes(), held);
    assert_eq!(read(0, &mut charge).unwrap(), rows[..1]);
    drop(rows);
    drop(charge);
    assert_eq!(budget.remaining(), 1 << 20);
}

#[test]
fn admission_and_the_reader_have_the_same_nesting_boundary() {
    let mut native = registry::<Multi>();
    let entries = &mut native.pallets[0].storage.as_mut().unwrap().entries;
    let template = entries.pop().unwrap();
    let registry = &mut native.types.types;
    let byte = registry
        .iter()
        .find(|ty| matches!(ty.ty.type_def, TypeDef::Primitive(TypeDefPrimitive::U8)))
        .unwrap()
        .id;
    let mut roots = Vec::new();
    for family in ["Record", "Enum"] {
        let mut inner = byte;
        for level in 1..=shukuzo_core::scale::MAX_DEPTH {
            let name = format!("{family}{level}");
            let field = Field::new(Some("x".into()), inner.into(), None, Vec::new());
            let body = if family == "Record" {
                TypeDef::Composite(TypeDefComposite::new([field]))
            } else {
                TypeDef::Variant(TypeDefVariant::new([Variant::new(
                    "A".into(),
                    vec![field],
                    0,
                    Vec::new(),
                )]))
            };
            let ty = Type::new(Path::from_segments_unchecked([name.clone()]), [], body, Vec::new());
            let id = u32::try_from(registry.len()).unwrap();
            registry.push(PortableType { id, ty });
            inner = id;
            if [32, 33, shukuzo_core::scale::MAX_DEPTH - 1, shukuzo_core::scale::MAX_DEPTH]
                .contains(&level)
            {
                entries.push(v14::StorageEntryMetadata {
                    name: name.clone(),
                    ty: v14::StorageEntryType::Plain(id.into()),
                    ..template.clone()
                });
                roots.push((name, level, id));
            }
        }
    }
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, native.into());
    let meta = metadata(&code);
    let schema = types(&meta);
    let input = Input { first: 0, codes: [code], substitutes: serde_json::json!({}) };
    let (_directory, store, _) = tests::coded(input, |_| 0, &[], |_| None, 8, None, 1024);
    let view = store.read_view();
    for (name, level, id) in roots {
        let rows = view
            .declarations(declared::Kind::Storage, "Generated", &name, 0, &mut Charge::default())
            .unwrap();
        if level == shukuzo_core::scale::MAX_DEPTH {
            let [(0, declared::Held::Unread(reason))] = rows.as_slice() else { panic!("{name}") };
            let source = declared::StorageName {
                pallet: String::from("Generated"),
                name: name.clone(),
                prefix: prefix("Physical", &name),
            };
            assert!(matches!(view.storage_at(&source, 0, &mut Charge::default()),
                Err(StoreError::UnreadDeclaration(cause)) if *cause == **reason));
            let error = shukuzo_core::schema::SchemaError::NestingTooDeep { ty: byte };
            assert_eq!(schema.tree(id).unwrap_err(), error);
            assert!(reason.to_string().contains(&error.to_string()), "{name}: {reason}");
        } else {
            let [(0, declared::Held::Typed { declared: Some((bound, _)), retained: _ })] =
                rows.as_slice()
            else {
                panic!("{name}")
            };
            let declared::Definition::Storage { entry, prefix: _ } = bound.as_ref() else {
                panic!("{name}")
            };
            assert_eq!(entry.root.value, schema.tree(id).unwrap().root);
        }
    }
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
    assert_eq!(
        outcomes.address,
        Ok(Address::One { path: "address.Id".into(), id: outcomes.accounts[0] })
    );
}

#[test]
fn a_broken_sequence_refuses_event_discovery_on_admission_and_refold() {
    let mut native =
        with_records::<Multi>(vec![plain("Noise", scale_info::meta_type::<Vec<(u32, bool)>>())]);
    assert!(admitted(native.clone()).unwrap().event().is_some());
    let noise = &native.pallets[0].storage.as_ref().unwrap().entries[1];
    let v14::StorageEntryType::Plain(id) = &noise.ty else { panic!("sequence") };
    let TypeDef::Sequence(list) = &native.types.types[id.id as usize].ty.type_def else {
        panic!("sequence")
    };
    let item = list.type_param.id as usize;
    let TypeDef::Tuple(pair) = &mut native.types.types[item].ty.type_def else { panic!("tuple") };
    pair.fields[1] = u32::MAX.into();

    let fresh = admitted(native.clone());
    let outcome = fresh.as_ref().unwrap();
    assert_eq!(outcome.event(), None);
    assert_eq!(
        outcome.events,
        Err(declared::Unread::Invalid(String::from("Generated.Noise: portable schema is invalid")))
    );
    let retained = shukuzo_core::scale::decode_all(&fresh.encode()).unwrap();
    let metadata = frame_metadata::RuntimeMetadataPrefixed::from(native);
    let pallets = crate::schema::pallets(&metadata.1).unwrap();
    let mut written = declared::compile::Names::new();
    let resolved =
        declared::compile::resolve(&metadata, &outcome.identity, &pallets, Some(&mut written))
            .unwrap();
    assert_eq!(&resolved, outcome);
    let mut rebuilt = declared::compile::Names::new();
    declared::compile::rebuild(&metadata, &pallets, &retained, &mut rebuilt).unwrap();
    assert!(written == rebuilt);
    let row =
        |entry| written.values().find(|row| row.prefix == Some(prefix("Physical", entry))).unwrap();
    let _ = row("Records").data.as_ref().unwrap();
    assert_eq!(
        row("Noise").data.as_ref().unwrap_err().to_string(),
        "portable schema is invalid: portable type 4294967295 is absent"
    );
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
        let rows = store
            .read_view()
            .declarations(declared::Kind::Call, "Generated", "Kept", 8, &mut Charge::default())
            .unwrap();
        assert_eq!(rows[0].0, 0);
        let declared::Held::Unread(reason) = &rows[0].1 else { panic!("{rows:?}") };
        assert!(matches!(rows[1], (8, declared::Held::Typed { declared: Some(_), retained: _ })));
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
    assert_eq!(none.address.unwrap(), Address::None);
    let several = admitted(registry::<Double>()).unwrap();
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
    assert_eq!(twin.address, several.address);
    broken.types.types[0].id = 99;
    let reason = admitted(broken).unwrap_err().to_string();
    assert!(reason.ends_with("portable type 99 is at position 0 in the registry"), "{reason}");
}

#[test]
fn an_index_keeps_every_declaration_at_its_path_and_only_reversible_sources() {
    let mut native = registry::<Multi>();
    let pallet = &mut native.pallets[0];
    let key = pallet.event.as_ref().unwrap().ty;
    let entries = &mut pallet.storage.as_mut().unwrap().entries;
    for (name, hasher) in [
        ("First", v14::StorageHasher::Identity),
        ("Hidden", v14::StorageHasher::Blake2_256),
        ("Second", v14::StorageHasher::Twox64Concat),
    ] {
        let mut entry = entries[0].clone();
        entry.name = name.into();
        entry.ty = v14::StorageEntryType::Map { hashers: vec![hasher], key, value: native.ty };
        entries.push(entry);
    }
    let member = native.types.types[key.id as usize].clone();
    let path = member.ty.path.clone();
    let mut duplicate = member.clone();
    duplicate.id = u32::try_from(native.types.types.len()).unwrap();
    native.types.types.push(duplicate);
    let mut other = member;
    other.id = u32::try_from(native.types.types.len()).unwrap();
    let TypeDef::Variant(variants) = &mut other.ty.type_def else { panic!("variant") };
    variants.variants[1].fields[0].ty = native.ty;
    native.types.types.push(other);
    let second = shukuzo_test_support::runtime::metadata_code(2, 1, native.clone().into());
    let _ = native.pallets[0].storage.as_mut().unwrap().entries.pop();
    let first = shukuzo_test_support::runtime::metadata_code(1, 1, native.into());
    let input = Input { first: 0, codes: [first, second], substitutes: serde_json::json!({}) };
    let (_directory, store, _) =
        tests::coded(input, |number| usize::from(number >= 8), &[], |_| None, 16, None, 1024);
    let rows = store
        .read_view()
        .declarations(declared::Kind::Index, "", &path.to_string(), 8, &mut Charge::default())
        .unwrap();
    assert!(matches!(
        rows.as_slice(),
        [
            (0, declared::Held::Typed { declared: None, retained: _ }),
            (8, declared::Held::Typed { declared: Some(_), retained: _ })
        ]
    ));
    let declared::Held::Typed { declared: Some((bound, _)), retained: _ } = &rows[1].1 else {
        panic!("index")
    };
    let declared::Definition::Index(domain) = bound.as_ref() else { panic!("index domain") };
    let mut expected = ["First", "Second"].map(|name| declared::StorageName {
        pallet: String::from("Generated"),
        name: String::from(name),
        prefix: prefix("Physical", name),
    });
    expected.sort_unstable_by_key(|source| source.prefix);
    assert_eq!(domain.sources, expected.map(|source| (source, vec![0])));
    assert_eq!(domain.candidates.len(), 2);
    let mut payloads = Vec::new();
    for wire in &domain.candidates {
        let Tree::Named { path: actual, inner } = &wire.root else { panic!("named member") };
        assert_eq!(actual, &path);
        let Tree::Enum(arms) = inner.as_ref() else { panic!("enum") };
        payloads.push(&arms[1].fields[0].1);
    }
    assert!(payloads.contains(&&Tree::Primitive(TypeDefPrimitive::U32)));
    assert!(payloads.contains(&&Tree::Record(Vec::new())));
}

fn methods() -> v16::RuntimeMetadataV16 {
    let call = scale_info::meta_type::<Calls<u32>>();
    let number = scale_info::meta_type::<u32>();
    let unit = scale_info::meta_type::<()>();
    let inputs = vec![v16::FunctionParamMetadata { name: "request", ty: call }];
    v16::RuntimeMetadataV16::new(
        vec![v16::PalletMetadata {
            name: "Demo",
            storage: None,
            calls: None,
            event: None,
            constants: vec![v16::PalletConstantMetadata {
                name: "Limit",
                ty: number,
                value: 31_u32.encode(),
                docs: vec!["Ceiling"],
                deprecation_info: v16::ItemDeprecationInfo::NotDeprecated,
            }],
            error: Some(v16::PalletErrorMetadata {
                ty: scale_info::meta_type::<Seen<u32>>(),
                deprecation_info: v16::EnumDeprecationInfo(BTreeMap::new()),
            }),
            associated_types: Vec::new(),
            view_functions: vec![v16::PalletViewFunctionMetadata {
                id: [37; 32],
                name: "read",
                inputs: inputs.clone(),
                output: number,
                docs: vec!["Result"],
                deprecation_info: v16::ItemDeprecationInfo::NotDeprecated,
            }],
            index: 13,
            docs: Vec::new(),
            deprecation_info: v16::ItemDeprecationInfo::NotDeprecated,
        }],
        v16::ExtrinsicMetadata {
            versions: vec![4, 5],
            address_ty: unit,
            signature_ty: unit,
            call_ty: call,
            transaction_extensions_by_version: BTreeMap::from([(0, Vec::new())]),
            transaction_extensions: Vec::new(),
        },
        vec![v16::RuntimeApiMetadata {
            name: "Demo",
            methods: vec![v16::RuntimeApiMethodMetadata {
                name: "read",
                inputs,
                output: number,
                docs: vec!["Result"],
                deprecation_info: v16::ItemDeprecationInfo::NotDeprecated,
            }],
            docs: Vec::new(),
            version: 1.into(),
            deprecation_info: v16::ItemDeprecationInfo::NotDeprecated,
        }],
        v15::OuterEnums { call_enum_ty: call, event_enum_ty: unit, error_enum_ty: unit },
        v15::CustomMetadata { map: BTreeMap::new() },
    )
}

#[test]
fn selected_methods_constants_and_errors_keep_their_complete_declarations() {
    let mut native = methods();
    let _ = native.extrinsic.transaction_extensions_by_version.insert(7, Vec::new());
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, native.into());
    let input = Input { first: 0, codes: [code], substitutes: serde_json::json!({}) };
    let (_directory, store, _) = tests::coded(input, |_| 0, &[], |_| None, 8, None, 1024);
    let view = store.read_view();
    let read = |kind, pallet, name| {
        let mut rows = view.declarations(kind, pallet, name, 0, &mut Charge::default()).unwrap();
        let Some((0, declared::Held::Typed { declared: Some((resolved, _)), retained: _ })) =
            rows.pop()
        else {
            panic!("expected a declaration")
        };
        resolved
    };
    let number = Tree::Primitive(TypeDefPrimitive::U32);
    let api = read(declared::Kind::Api, "Demo", "read");
    let view_fn = read(declared::Kind::View, "Demo", "read");
    let declared::Definition::Api(method) = api.as_ref() else { panic!("API") };
    let declared::Definition::View(function) = view_fn.as_ref() else { panic!("view") };
    assert_eq!(method.root.inputs, [("request".into(), Tree::OuterCall)]);
    assert_eq!(method.root.output, number);
    assert_eq!(method.root.docs, ["Result"]);
    assert_eq!(function.root.0, method.root);
    assert_eq!(function.root.1, [37; 32]);
    let (_, outers) = view.outers(0, call(), &mut Charge::default()).unwrap();
    assert!(outers[0].is_some());
    let constant = read(declared::Kind::Constant, "Demo", "Limit");
    let declared::Definition::Constant(value) = constant.as_ref() else { panic!("constant") };
    assert_eq!(value.root.ty, number);
    assert_eq!(value.root.value, 31_u32.encode());
    assert_eq!(value.root.docs, ["Ceiling"]);
    let error = read(declared::Kind::Error, "Demo", "Changed");
    let declared::Definition::Error(arm) = error.as_ref() else { panic!("error") };
    assert_eq!(arm.root.indices, [13, 1]);
    assert_eq!(arm.root.fields, [(None, number)]);
    let envelope = read(declared::Kind::Extension, "", "");
    let declared::Definition::Extension(wire) = envelope.as_ref() else { panic!("envelope") };
    assert!(wire.root.general);
    assert_eq!(wire.root.versions, [(0, Vec::new()), (7, Vec::new())]);
}

#[test]
fn admission_keeps_ambiguous_names_as_unread() {
    let mut native = registry::<Multi>();
    let pallet = &native.pallets[0];
    let calls = pallet.calls.as_ref().unwrap().ty.id;
    let events = pallet.event.as_ref().unwrap().ty.id;
    let TypeDef::Variant(arms) = &mut native.types.types[calls as usize].ty.type_def else {
        panic!("calls")
    };
    arms.variants[1].name = "Kept".into();
    let TypeDef::Variant(arms) = &mut native.types.types[events as usize].ty.type_def else {
        panic!("events")
    };
    let fields = &mut arms.variants[0].fields;
    let mut repeated = fields[0].clone();
    repeated.name = Some("_0".into());
    fields.push(repeated);
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, native.into());
    let input = Input { first: 0, codes: [code], substitutes: serde_json::json!({}) };
    let (_directory, store, _) = tests::coded(input, |_| 0, &[], |_| None, 8, None, 1024);
    for (kind, message) in [
        (declared::Kind::Call, "duplicate variant name or index"),
        (declared::Kind::Event, "repeats a field name"),
    ] {
        let rows = store
            .read_view()
            .declarations(kind, "Generated", "Kept", 0, &mut Charge::default())
            .unwrap();
        let [(0, declared::Held::Unread(reason))] = rows.as_slice() else { panic!("{rows:?}") };
        assert!(reason.to_string().contains(message), "{reason}");
    }

    let read = |kind, name| {
        let mut rows = store
            .read_view()
            .declarations(kind, "Generated", name, 0, &mut Charge::default())
            .unwrap();
        assert_eq!(rows.len(), 1);
        let (0, declared::Held::Typed { declared: Some((bound, _)), retained: _ }) =
            rows.pop().unwrap()
        else {
            panic!("the name has its own declaration")
        };
        bound
    };
    let good = read(declared::Kind::Event, "Changed");
    let declared::Definition::Event(wire) = good.as_ref() else { panic!("event") };
    assert_eq!(wire.root.indices, [0, 1]);
    assert_eq!(wire.root.fields, [(None, Tree::Primitive(TypeDefPrimitive::U32))]);
    let storage = read(declared::Kind::Storage, "Records");
    let declared::Definition::Storage { prefix: key, entry } = storage.as_ref() else {
        panic!("storage")
    };
    assert_eq!(*key, prefix("Physical", "Records"));
    let failed = store
        .read_view()
        .declarations(declared::Kind::OuterEvent, "", "", 0, &mut Charge::default())
        .unwrap();
    let [(0, declared::Held::Unread(reason))] = failed.as_slice() else { panic!("{failed:?}") };
    assert!(reason.to_string().contains("repeats a field name"), "{reason}");
    assert_eq!(
        store
            .read_view()
            .outers(
                0,
                References::required(&[&wire.root.fields[0].1], &wire.definitions),
                &mut Charge::default(),
            )
            .unwrap()
            .1,
        [None, None]
    );
    assert!(matches!(
        store.read_view().outers(
            0,
            References::required(&[&entry.root.value], &entry.definitions),
            &mut Charge::default(),
        ),
        Err(StoreError::UnreadDeclaration(cause)) if cause.as_ref() == reason.as_ref()
    ));
}

fn selected_metadata(store: &Store, block: u32) -> Result<(), StoreError> {
    let current = store.core().published.load_full();
    declared::reader::require(store.chain(), &current, &(block..=block), &mut Charge::default())
}

#[test]
fn missing_metadata_keeps_the_missing_source_state() {
    let (_directory, store, _) = tests::coded(Input::kept(8), |_| 0, &[], |_| None, 12, None, 1024);
    assert!(matches!(selected_metadata(&store, 8), Err(StoreError::MissingHistory { block: 8 })));
    selected_metadata(&store, 9).unwrap();
}

#[test]
fn a_block_before_the_first_recorded_runtime_is_refused() {
    let input = Input {
        first: 0,
        codes: [acting::<u32>(1), acting::<u32>(2)],
        substitutes: serde_json::json!({}),
    };
    let (_directory, store, _) =
        tests::coded(input, |state| usize::from(state >= 4), &[], |_| None, 8, None, 1024);
    selected_metadata(&store, 4).unwrap();
    for (from, refused) in [(4, 1..=4), (u32::MAX, 1..=8)] {
        let write = store.core().db.begin_write().unwrap();
        write
            .open_table(declared::DECLARATIONS)
            .unwrap()
            .retain(|(_, (_, state)), _| state >= from)
            .unwrap();
        store.commit_flushed(write, store.core().facts()).unwrap();
        for block in 1..=8 {
            let read = selected_metadata(&store, block);
            if refused.contains(&block) {
                assert!(matches!(read, Err(StoreError::MissingRecord)), "{block}: {read:?}");
            } else {
                read.unwrap();
            }
        }
    }
}

#[test]
fn an_unchanged_storage_declaration_resumes_after_missing_and_unread_metadata() {
    let good = runtime(1, "Physical", &[("Kept", scale_info::meta_type::<u32>())]);
    let mut native = registry::<Multi>();
    native.types.types[0].id = 99;
    let unread = shukuzo_test_support::runtime::metadata_code(2, 1, native.into());
    let hash = BlakeTwo256::hash(&unread).0;
    let input = Input { first: 0, codes: [good, unread], substitutes: serde_json::json!({}) };
    let code = |state| usize::from((6..8).contains(&state));
    let (_directory, store, [good, _]) = tests::coded(input, code, &[], |_| None, 9, None, 1024);
    let write = store.core().db.begin_write().unwrap();
    crate::code::history::record::<crate::code::history::CodeHash>(
        &mut write.open_table(crate::code::history::IDENTITIES).unwrap(),
        4,
        None,
    )
    .unwrap();
    declared::admit(&write, &store, 4, || Ok(None::<&[u8]>)).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();

    let view = store.read_view();
    let read = |first| {
        view.declaration_runs(
            declared::Kind::Storage,
            "Generated",
            "Kept",
            &(first..=9),
            &mut Charge::default(),
        )
        .unwrap()
    };
    let full = read(1);
    assert!(matches!(&full[0], (0, declared::Held::Typed { declared: Some(_), retained: _ })));
    assert_eq!(
        full[1..],
        [
            (4, declared::Held::Untyped(None)),
            (6, declared::Held::Untyped(Some(hash))),
            (8, full[0].1.clone())
        ]
    );
    assert_eq!(read(6), full[1..]);
    let kept = rows(&store).into_iter().filter(|((_, _, member, _), _)| member == "Kept");
    assert!(kept.eq([row("Kept", 0, Some(("Physical", &good)), &[])]));
}

#[test]
fn unread_metadata_keeps_the_recorded_cause() {
    let mut native = registry::<Multi>();
    native.types.types[0].id = 99;
    let unread = admitted(native.clone()).unwrap_err();
    let code = shukuzo_test_support::runtime::metadata_code(2, 1, native.into());
    let hash = BlakeTwo256::hash(&code).0;
    let input =
        Input { first: 0, codes: [acting::<u32>(1), code], substitutes: serde_json::json!({}) };
    let (_directory, store, _) =
        tests::coded(input, |number| usize::from(number >= 4), &[], |_| None, 8, None, 1024);
    let budget = Arc::new(Budget::try_new(4 * size_of::<(u32, declared::Held)>()).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let rows = store
        .read_view()
        .declaration_runs(declared::Kind::Extension, "", "", &(6..=6), &mut charge)
        .unwrap();
    assert_eq!(rows, [(4, declared::Held::Untyped(Some(hash)))]);
    selected_metadata(&store, 4).unwrap();
    assert!(
        matches!(selected_metadata(&store, 5), Err(StoreError::UnreadDeclaration(reason)) if *reason == unread)
    );
}

#[test]
fn absent_metadata_api_names_the_executing_block() {
    let code = shukuzo_test_support::runtime::module(&[
        (
            "Core_version",
            shukuzo_test_support::runtime::version(
                "generated",
                2,
                1,
                &[("Core", 4), ("AuraApi", 1)],
            )
            .encode(),
        ),
        ("AuraApi_slot_duration", 1000_u64.encode()),
    ]);
    let input =
        Input { first: 0, codes: [acting::<u32>(1), code], substitutes: serde_json::json!({}) };
    let (_directory, store, _) =
        tests::coded(input, |number| usize::from(number >= 4), &[], |_| None, 8, None, 1024);
    selected_metadata(&store, 4).unwrap();
    assert_eq!(
        selected_metadata(&store, 5).unwrap_err().to_string(),
        "the runtime at block 5 has no Metadata API"
    );
}

#[test]
fn errors_at_above_head_is_untyped_and_caps_interval_at_head() {
    let (_directory, store, _) = tests::coded(Input::kept(0), |_| 0, &[], |_| None, 8, None, 1024);
    let view = store.read_view();
    let head = view.head().unwrap().0;
    assert_eq!(head, 8);
    let at_head = view.errors_at(head, &mut Charge::default()).unwrap();
    assert_eq!(*at_head.states.end(), head);
    assert!(matches!(at_head.state, declared::ErrorDeclarations::Typed { entries: _, unread: _ }));
    let above = view.errors_at(head + 1, &mut Charge::default()).unwrap();
    assert!(matches!(above.state, declared::ErrorDeclarations::Untyped));
}

#[test]
fn listing_separates_execution_from_post_state_at_an_upgrade() {
    let ty = scale_info::meta_type::<u32>();
    let input = Input {
        first: 0,
        codes: [
            runtime(1, "Old", &[("Kept", ty), ("Removed", ty)]),
            runtime(2, "Old", &[("Kept", ty)]),
        ],
        substitutes: serde_json::json!({}),
    };
    let (_directory, store, _) =
        tests::coded(input, |number| usize::from(number >= 4), &[], |_| None, 8, None, 1024);
    let before = rows(&store);
    assert_eq!(before.len(), 8);
    let view = store.read_view();
    let initial = revision(&store);
    for (block, starts) in [(3, [0, 0]), (4, [0, 4]), (5, [4, 4])] {
        assert_eq!(view.declaration_key(block).unwrap(), (initial, starts.map(Some)));
        let names =
            view.names(declared::Kind::Storage, block..=block, &mut Charge::default()).unwrap();
        assert!(names["Generated"].contains("Kept"));
        assert_eq!(names["Generated"].contains("Removed"), block < 4);
    }
    let history = view.names(declared::Kind::Storage, 0..=5, &mut Charge::default()).unwrap();
    assert!(history["Generated"].contains("Removed"));
    assert_eq!(rows(&store), before);
    assert_eq!(revision(&store), initial);
}

#[test]
fn recorded_initial_missing_is_kept_and_coded_starts_write_none() {
    for first in [0, 8] {
        let (_directory, store, [code, _]) =
            tests::coded(Input::kept(first), |_| 0, &[], |_| None, 12, None, 1024);
        let selections: Vec<_> = rows(&store)
            .into_iter()
            .filter(|((kind, pallet, member, _), _)| {
                *kind == 0 && pallet.is_empty() && member.is_empty()
            })
            .collect();
        assert_eq!(selections, [selected(first, &code)]);
        let mut visited = Vec::new();
        let read = store.core().db.begin_read().unwrap();
        declared::reader::visit(&read, &(0..=12), 12, |range, runtime| {
            visited.push((range, runtime));
            Ok(true)
        })
        .unwrap();
        let start = if first == 0 { 0 } else { first + 1 };
        assert_eq!(visited, [(start..=12, Runtime::Read(BlakeTwo256::hash(&code).0))]);
    }
    let (_directory, store, _) = tests::coded(Input::kept(0), |_| 0, &[], |_| None, 4, None, 1024);
    let write = store.core().db.begin_write().unwrap();
    {
        let mut identities = write.open_table(crate::code::history::IDENTITIES).unwrap();
        identities.retain(|_, _| false).unwrap();
        crate::code::history::record::<crate::code::history::CodeHash>(&mut identities, 0, None)
            .unwrap();
    }
    declared::fold(&write, &store).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    let selections: Vec<_> = rows(&store)
        .into_iter()
        .filter(|((kind, pallet, member, _), _)| {
            *kind == 0 && pallet.is_empty() && member.is_empty()
        })
        .collect();
    assert_eq!(selections, [((0, String::new(), String::new(), 0), Runtime::Missing.encode())]);
    let mut visited = Vec::new();
    let read = store.core().db.begin_read().unwrap();
    declared::reader::visit(&read, &(0..=4), 4, |range, runtime| {
        visited.push((range, runtime));
        Ok(true)
    })
    .unwrap();
    assert_eq!(visited, [(0..=4, Runtime::Missing)]);
}
