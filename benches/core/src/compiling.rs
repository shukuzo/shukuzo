//! Complete, selected and reporting compilation beside its metadata and Arrow components.

use core::ops::ControlFlow;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{ArrayRef, StructArray, UInt32Array};
use arrow::datatypes::DataType;
use parity_scale_codec::Encode;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeDefPrimitive, TypeInfo};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::declaration::Tree;

use crate::{columns, view_cases};

const CALLS: u32 = 64;

#[derive(Encode, TypeInfo)]
struct Record {
    number: u32,
}

pub(crate) fn run() {
    let mut registry = Registry::new();
    let root = registry.register_type(&scale_info::meta_type::<Record>()).id;
    let integer = registry.register_type(&scale_info::meta_type::<u32>()).id;
    let original: PortableRegistry = registry.into();
    for width in [1, 16, 256] {
        let mut registry = original.clone();
        let TypeDef::Composite(record) = &mut registry.types[root as usize].ty.type_def else {
            panic!("record metadata")
        };
        let member = record.fields[0].clone();
        record.fields = (0..width)
            .map(|index| {
                let mut member = member.clone();
                member.name = Some(format!("field_{index}"));
                member
            })
            .collect();
        let declared = columns::portable(registry, root);
        let input: Vec<_> = (0..width as u32).flat_map(|value| value.encode()).collect();
        for mode in [
            "whole decode",
            "decode selecting none",
            "decode selecting first",
            "decode selecting last",
            "decode selecting alternating",
            "scan reporting none",
            "scan reporting integers",
            "scan reporting all types",
        ] {
            let indices: Vec<_> = match mode {
                "whole decode" => (0..width).collect(),
                "decode selecting first" => vec![0],
                "decode selecting last" => vec![width - 1],
                "decode selecting alternating" => (0..width).step_by(2).collect(),
                "decode selecting none"
                | "scan reporting none"
                | "scan reporting integers"
                | "scan reporting all types" => Vec::new(),
                _ => unreachable!("eight compilation operations"),
            };
            let paths: Vec<_> = indices.iter().map(|&index| vec![index]).collect();
            let path_slices: Vec<_> = paths.iter().map(Vec::as_slice).collect();
            let scan = mode.starts_with("scan");
            let expected_field =
                shukuzo_core::decode::select(&declared.field, &path_slices).unwrap();
            let compile = || {
                if scan {
                    Program::reporting(
                        &declared.binding(),
                        &columns::scan_selection(),
                        shukuzo_core::decode::program::declared::Report::Members(&mut |site| {
                            let shukuzo_core::decode::program::declared::Site::Local(site) = site
                            else {
                                return Ok(None);
                            };
                            let slot = match (mode, site.tree) {
                                (
                                    "scan reporting integers",
                                    Tree::Primitive(TypeDefPrimitive::U32),
                                ) => Some(integer),
                                (
                                    "scan reporting all types",
                                    Tree::Named { path: _, inner: _ } | Tree::Record(_),
                                ) => Some(root),
                                (
                                    "scan reporting all types",
                                    Tree::Primitive(TypeDefPrimitive::U32),
                                ) => Some(integer),
                                _ => None,
                            };
                            Ok(slot)
                        }),
                        &mut Charge::default(),
                    )
                    .unwrap()
                } else if mode == "whole decode" {
                    declared.program()
                } else {
                    declared.selected(&path_slices)
                }
            };
            let program = compile();
            if !scan {
                assert_eq!(program.field(), &expected_field);
            }
            assert!(program.retained_bytes() > 0);
            let mut rest = input.as_slice();
            program.pass(&mut rest, &mut Charge::default()).unwrap();
            assert_eq!(rest, [0_u8; 0]);
            if scan {
                let mut actual = Vec::new();
                let mut rest = input.as_slice();
                let _ = program
                    .scan::<(), _>(
                        &mut rest,
                        1,
                        &mut Charge::default(),
                        |position, bytes, values| {
                            assert_eq!(position, 0);
                            assert_eq!(bytes, input);
                            actual.extend_from_slice(values);
                            ControlFlow::Continue(())
                        },
                    )
                    .unwrap();
                assert_eq!(rest, [0_u8; 0]);
                let mut expected = Vec::new();
                if mode == "scan reporting all types" {
                    expected.push((root, 0..input.len()));
                }
                if mode == "scan reporting integers" || mode == "scan reporting all types" {
                    expected.extend((0..width).map(|index| (integer, index * 4..index * 4 + 4)));
                }
                assert_eq!(actual, expected);
            } else {
                let mut rest = [input.as_slice()];
                let decoded =
                    columns::finish(columns::fill(&program, &[input.as_slice()], &mut rest));
                let expected: ArrayRef = if indices.is_empty() {
                    arrow::array::new_null_array(&DataType::Null, 1)
                } else {
                    let DataType::Struct(fields) = expected_field.data_type() else {
                        panic!("selected record fields")
                    };
                    let values: Vec<ArrayRef> = indices
                        .iter()
                        .map(|&index| -> ArrayRef {
                            Arc::new(UInt32Array::from(vec![index as u32]))
                        })
                        .collect();
                    Arc::new(StructArray::new(fields.clone(), values, None))
                };
                assert_eq!(decoded.value().as_ref(), expected.as_ref());
            }
            drop(program);
            assert_eq!(traverse(declared.registry(), root), BTreeSet::from([root, integer]));
            let name = format!("a {mode} of {width} integer fields");
            shukuzo_test_utils::bench::bench(&format!("compile {name}"), CALLS, compile);
            shukuzo_test_utils::bench::bench(
                &format!("traverse the declarations for {name} with scale-info"),
                CALLS,
                || traverse(declared.registry(), root),
            );
            shukuzo_test_utils::bench::bench(
                &format!("assemble the declared field for {name} with arrow"),
                CALLS,
                || view_cases::construct(&expected_field),
            );
        }
    }
}

fn traverse(registry: &PortableRegistry, root: u32) -> BTreeSet<u32> {
    let mut seen = BTreeSet::new();
    let mut pending = vec![root];
    while let Some(id) = pending.pop() {
        if seen.insert(id)
            && let TypeDef::Composite(record) = &registry.resolve(id).unwrap().type_def
        {
            pending.extend(record.fields.iter().map(|field| field.ty.id));
        }
    }
    seen
}
