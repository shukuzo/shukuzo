//! Extrinsic reconstruction compatibility beside aligned Arrow and portable declarations.

use std::collections::BTreeMap;
use std::sync::Arc;

use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::Compact;
use scale_info::{TypeDef, TypeDefPrimitive};
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;

use crate::envelope;

const CALLS: u32 = 1024;

pub(crate) fn run() {
    for count in [0, 1, 16, 64] {
        for versions in [1, 4] {
            let left = Table::try_new(metadata(count, versions), &[0xA5; 32]).unwrap().unwrap();
            for difference in [
                "the same table",
                "separate metadata identities",
                "the first extension renamed",
                "the last extension renamed",
                "the first extension type changed",
                "the last extension type changed",
                "a shorter signature",
                "a different address",
                "another extension version",
                "reversed extensions",
            ] {
                if count == 0 && (difference.contains("first") || difference.contains("last")) {
                    continue;
                }
                if count < 2 && difference == "reversed extensions" {
                    continue;
                }
                let mut other = Arc::try_unwrap(metadata(count, versions)).unwrap();
                let RuntimeMetadata::V16(native) = &mut other.1 else {
                    panic!("V16 extrinsic metadata")
                };
                match difference {
                    "the first extension renamed" | "the last extension renamed" => {
                        let index =
                            if difference.contains("first") { 0 } else { count as usize - 1 };
                        native.extrinsic.transaction_extensions[index].identifier =
                            "OtherExtension".to_owned();
                    }
                    "the first extension type changed" | "the last extension type changed" => {
                        let index =
                            if difference.contains("first") { 0 } else { count as usize - 1 };
                        let id = native
                            .types
                            .types
                            .iter()
                            .find(|ty| ty.ty.type_def == TypeDef::Primitive(TypeDefPrimitive::U32))
                            .unwrap()
                            .id;
                        native.extrinsic.transaction_extensions[index].ty = id.into();
                    }
                    "a shorter signature" => {
                        let TypeDef::Array(signature) = &mut native.types.types
                            [native.extrinsic.signature_ty.id as usize]
                            .ty
                            .type_def
                        else {
                            panic!("fixed-width signature")
                        };
                        signature.len = 32;
                    }
                    "a different address" => {
                        native.extrinsic.address_ty = native.extrinsic.signature_ty
                    }
                    "another extension version" => {
                        let _ = native
                            .extrinsic
                            .transaction_extensions_by_version
                            .insert(versions, (0..count).map(Compact).collect());
                    }
                    "reversed extensions" => {
                        for indices in
                            native.extrinsic.transaction_extensions_by_version.values_mut()
                        {
                            indices.reverse();
                        }
                    }
                    "the same table" | "separate metadata identities" => {}
                    _ => unreachable!("ten extrinsic comparisons"),
                }
                let separate = if difference == "the same table" {
                    None
                } else {
                    Some(Table::try_new(Arc::new(other), &[0x5A; 32]).unwrap().unwrap())
                };
                let right = match &separate {
                    Some(table) => table,
                    None => &left,
                };
                let expected =
                    matches!(difference, "the same table" | "separate metadata identities");
                let direct = || {
                    left.field() == right.field()
                        && left.types().registry().types.len()
                            == right.types().registry().types.len()
                        && left
                            .types()
                            .registry()
                            .types
                            .iter()
                            .zip(&right.types().registry().types)
                            .all(|(ours, theirs)| {
                                ours.id == theirs.id && ours.ty.type_def == theirs.ty.type_def
                            })
                };
                assert_eq!(left.compatible(right), expected, "{difference}");
                assert_eq!(right.compatible(&left), expected, "reverse {difference}");
                assert_eq!(direct(), expected, "library declarations: {difference}");
                for table in [&left, right] {
                    let rows = table.rows(&[None], &mut Charge::default()).unwrap();
                    assert_eq!(
                        rows.as_ref(),
                        arrow::array::new_null_array(table.field().data_type(), 1).as_ref()
                    );
                    assert!(
                        table
                            .types()
                            .registry()
                            .types
                            .iter()
                            .enumerate()
                            .all(|(index, ty)| index == ty.id as usize)
                    );
                }
                let name = format!(
                    "extrinsic tables of {count} extensions in {versions} versions with {difference}"
                );
                shukuzo_test_utils::bench::bench(&format!("compare {name}"), CALLS, || {
                    left.compatible(right)
                });
                shukuzo_test_utils::bench::bench(
                    &format!("compare {name} with Arrow and scale-info"),
                    CALLS,
                    direct,
                );
            }
        }
    }
}

pub(crate) fn metadata(count: u32, versions: u8) -> Arc<RuntimeMetadataPrefixed> {
    let mut metadata = Arc::try_unwrap(envelope::metadata()).unwrap();
    let RuntimeMetadata::V16(native) = &mut metadata.1 else { panic!("V16 extrinsic metadata") };
    let declaration = native.extrinsic.transaction_extensions[0].clone();
    native.extrinsic.transaction_extensions = (0..count)
        .map(|index| {
            let mut declaration = declaration.clone();
            declaration.identifier = format!("Extension{index}");
            declaration
        })
        .collect();
    native.extrinsic.transaction_extensions_by_version = (0..versions)
        .map(|version| (version, (0..count).map(Compact).collect()))
        .collect::<BTreeMap<_, _>>();
    Arc::new(metadata)
}
