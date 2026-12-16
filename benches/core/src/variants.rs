//! Call and event name lookup in Finney metadata beside direct pallet and registry searches.

use core::hint;
use std::sync::Arc;

use frame_metadata::v16::RuntimeMetadataV16;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::DecodeAll as _;
use scale_info::TypeDef;
use shukuzo_core::schema::declaration::{Runtime, Tree, Wire};

const CALLS: u32 = 4096;

pub(crate) fn run() {
    let encoded = shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale");
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut encoded.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney's metadata is V16") };
    let runtime = Runtime::read(&metadata.1).unwrap();
    let call_wire = runtime.outer_tree(runtime.outer()[0].unwrap()).unwrap();
    let event_wire = runtime.outer_tree(runtime.outer()[1].unwrap()).unwrap();
    for event in [false, true] {
        let kind = if event { "event" } else { "call" };
        let wire = if event { &event_wire } else { &call_wire };
        let pallets: Vec<_> = native
            .pallets
            .iter()
            .filter_map(|pallet| {
                let id =
                    if event { pallet.event.as_ref()?.ty.id } else { pallet.calls.as_ref()?.ty.id };
                let TypeDef::Variant(inner) = &native.types.resolve(id).unwrap().type_def else {
                    panic!("a pallet declares an enum")
                };
                Some((pallet, &inner.variants))
            })
            .filter(|(_, variants)| !variants.is_empty())
            .collect();
        for (position, index) in
            [("first", 0), ("middle", pallets.len() / 2), ("last", pallets.len() - 1)]
        {
            let (pallet, variants) = pallets[index];
            for (member, at) in
                [("first", 0), ("middle", variants.len() / 2), ("last", variants.len() - 1)]
            {
                let variant = &variants[at];
                let expected = Some([pallet.index, variant.index]);
                let name = format!(
                    "find the {member} {kind} variant of the {position} pallet among {} pallets and {} variants",
                    pallets.len(),
                    variants.len()
                );
                measure(wire, native, event, &pallet.name, &variant.name, expected, &name);
            }
            assert!(variants.iter().all(|variant| variant.name != "missing_variant"));
            measure(
                wire,
                native,
                event,
                &pallet.name,
                "missing_variant",
                None,
                &format!(
                    "find a missing {kind} variant of the {position} pallet among {} pallets and {} variants",
                    pallets.len(),
                    variants.len()
                ),
            );
        }
        assert!(native.pallets.iter().all(|pallet| pallet.name != "MissingPallet"));
        measure(
            wire,
            native,
            event,
            "MissingPallet",
            "missing_variant",
            None,
            &format!("find a {kind} variant of a missing pallet among {} pallets", pallets.len()),
        );
    }
}

fn measure(
    wire: &Wire<Tree>,
    metadata: &RuntimeMetadataV16,
    event: bool,
    pallet: &str,
    name: &str,
    expected: Option<[u8; 2]>,
    operation: &str,
) {
    let lookup = || lookup_wire(wire, hint::black_box(pallet), hint::black_box(name));
    let direct = || find(metadata, event, hint::black_box(pallet), hint::black_box(name));
    assert_eq!(lookup(), expected);
    assert_eq!(direct(), expected);
    shukuzo_test_utils::bench::bench(operation, CALLS, lookup);
    shukuzo_test_utils::bench::bench(&format!("{operation} with scale-info"), CALLS, direct);
}

fn lookup_wire(wire: &Wire<Tree>, pallet: &str, name: &str) -> Option<[u8; 2]> {
    let pallet_arm = wire.pallets()?.choices().find(|arm| arm.name() == pallet)?;
    let inner_arm = wire.wrapped(&pallet_arm)?.choices().find(|arm| arm.name() == name)?;
    Some([pallet_arm.index(), inner_arm.index()])
}

fn find(metadata: &RuntimeMetadataV16, event: bool, pallet: &str, name: &str) -> Option<[u8; 2]> {
    let pallet = metadata.pallets.iter().find(|entry| entry.name == pallet)?;
    let id = if event { pallet.event.as_ref()?.ty.id } else { pallet.calls.as_ref()?.ty.id };
    let TypeDef::Variant(inner) = &metadata.types.resolve(id)?.type_def else {
        panic!("a pallet declares an enum")
    };
    let variant = inner.variants.iter().find(|variant| variant.name == name)?;
    Some([pallet.index, variant.index])
}
