//! Call and event name lookup in Finney metadata beside direct pallet and registry searches.

use core::hint;
use std::sync::Arc;

use frame_metadata::v16::RuntimeMetadataV16;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::DecodeAll as _;
use scale_info::TypeDef;
use shukuzo_core::schema::{OuterEnum, Schema};

const CALLS: u32 = 4096;

pub(crate) fn run() {
    let encoded = shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale");
    let identity = sp_crypto_hashing::blake2_256(&encoded);
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut encoded.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney's metadata is V16") };
    let schema = Schema::try_new(Arc::clone(&metadata), &identity, &[]).unwrap();
    for event in [false, true] {
        let kind = if event { "event" } else { "call" };
        let pallets: Vec<_> = native
            .pallets
            .iter()
            .filter_map(|pallet| {
                let id =
                    if event { pallet.event.as_ref()?.ty.id } else { pallet.calls.as_ref()?.ty.id };
                let TypeDef::Variant(inner) = &native.types.resolve(id).unwrap().type_def else {
                    panic!("a pallet declares an enum")
                };
                Some((pallet, id, &inner.variants))
            })
            .filter(|(_, _, variants)| !variants.is_empty())
            .collect();
        for (position, index) in
            [("first", 0), ("middle", pallets.len() / 2), ("last", pallets.len() - 1)]
        {
            let (pallet, id, variants) = pallets[index];
            for (member, at) in
                [("first", 0), ("middle", variants.len() / 2), ("last", variants.len() - 1)]
            {
                let variant = &variants[at];
                let expected = Some(([pallet.index, variant.index], id));
                let name = format!(
                    "find the {member} {kind} variant of the {position} pallet among {} pallets and {} variants",
                    pallets.len(),
                    variants.len()
                );
                measure(&schema, native, event, &pallet.name, &variant.name, expected, &name);
            }
            assert!(variants.iter().all(|variant| variant.name != "missing_variant"));
            measure(
                &schema,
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
            &schema,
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
    schema: &Schema,
    metadata: &RuntimeMetadataV16,
    event: bool,
    pallet: &str,
    name: &str,
    expected: Option<([u8; 2], u32)>,
    operation: &str,
) {
    let which = if event { OuterEnum::Event } else { OuterEnum::Call };
    let lookup = || schema.outer_variant(which, hint::black_box(pallet), hint::black_box(name));
    let direct = || find(metadata, event, hint::black_box(pallet), hint::black_box(name));
    assert_eq!(lookup(), expected);
    assert_eq!(direct(), expected);
    shukuzo_test_utils::bench::bench(operation, CALLS, lookup);
    shukuzo_test_utils::bench::bench(&format!("{operation} with scale-info"), CALLS, direct);
}

fn find(
    metadata: &RuntimeMetadataV16,
    event: bool,
    pallet: &str,
    name: &str,
) -> Option<([u8; 2], u32)> {
    let pallet = metadata.pallets.iter().find(|entry| entry.name == pallet)?;
    let id = if event { pallet.event.as_ref()?.ty.id } else { pallet.calls.as_ref()?.ty.id };
    let TypeDef::Variant(inner) = &metadata.types.resolve(id)?.type_def else {
        panic!("a pallet declares an enum")
    };
    let variant = inner.variants.iter().find(|variant| variant.name == name)?;
    Some(([pallet.index, variant.index], id))
}
