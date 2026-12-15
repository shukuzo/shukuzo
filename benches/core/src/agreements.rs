//! Extrinsic reconstruction compatibility beside aligned Arrow and portable declarations.

use std::collections::BTreeMap;
use std::sync::Arc;

use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::Compact;
use scale_info::{TypeDef, TypeDefPrimitive};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::declaration::Runtime;

use crate::envelope::{self, Extrinsics};

const CALLS: u32 = 1024;

pub(crate) fn run() {
    for count in [0, 1, 16, 64] {
        for versions in [1, 4] {
            let left_meta = metadata(count, versions);
            let left = Extrinsics::from_metadata(&left_meta.1);
            let left_runtime = Runtime::read(&left_meta.1).unwrap();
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
                let right_meta = Arc::new(other);
                let separate = if difference == "the same table" {
                    None
                } else {
                    Some((
                        Extrinsics::from_metadata(&right_meta.1),
                        Runtime::read(&right_meta.1).unwrap(),
                    ))
                };
                let (right, right_runtime) = match &separate {
                    Some((table, runtime)) => (table, runtime),
                    None => (&left, &left_runtime),
                };
                let expected =
                    matches!(difference, "the same table" | "separate metadata identities");
                let direct = || {
                    left.body.field() == right.body.field()
                        && left_runtime.registry().types.len()
                            == right_runtime.registry().types.len()
                        && left_runtime
                            .registry()
                            .types
                            .iter()
                            .zip(&right_runtime.registry().types)
                            .all(|(ours, theirs)| {
                                ours.id == theirs.id && ours.ty.type_def == theirs.ty.type_def
                            })
                };
                assert_eq!(left.wire == right.wire, expected, "{difference}");
                assert_eq!(right.wire == left.wire, expected, "reverse {difference}");
                assert_eq!(direct(), expected, "library declarations: {difference}");
                for table in [&left, right] {
                    let rows = table.body.decode(&[None], &mut Charge::default()).unwrap();
                    assert_eq!(
                        rows.as_ref(),
                        arrow::array::new_null_array(table.body.field().data_type(), 1).as_ref()
                    );
                }
                let name = format!(
                    "extrinsic tables of {count} extensions in {versions} versions with {difference}"
                );
                shukuzo_test_utils::bench::bench(&format!("compare {name}"), CALLS, || {
                    left.wire == right.wire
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
