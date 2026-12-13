//! Complete, selected and reporting compilation beside its metadata and Arrow components.

use crate::{columns, view_cases};
use arrow::array::{ArrayRef, StructArray, UInt32Array, new_null_array};
use arrow::datatypes::DataType;
use core::ops::ControlFlow;
use parity_scale_codec::Encode;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeInfo, meta_type};
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::select;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;
use shukuzo_test_utils::bench::bench;
use std::collections::BTreeSet;
use std::sync::Arc;

const CALLS: u32 = 64;

#[derive(Encode, TypeInfo)]
struct Record {
    number: u32,
}

pub(crate) fn run() {
    let mut registry = Registry::new();
    let root = registry.register_type(&meta_type::<Record>()).id;
    let integer = registry.register_type(&meta_type::<u32>()).id;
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
        let schema = columns::portable(registry, root);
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
            let reported = match mode {
                "scan reporting integers" => BTreeSet::from([integer]),
                "scan reporting all types" => BTreeSet::from([root, integer]),
                _ => BTreeSet::new(),
            };
            let scan = mode.starts_with("scan");
            let path_slices: Vec<_> = paths.iter().map(Vec::as_slice).collect();
            let expected_field = select(&schema.columns()[0].1, &path_slices).unwrap();
            let mut states: Vec<_> =
                (0..CALLS + 2).map(|_| schema.select(&[("value", root)]).unwrap()).collect();
            let mut compile = || {
                let owner = states.pop().unwrap();
                let program = if scan {
                    Program::scanner(&owner, 0, &reported, &mut Charge::default()).unwrap()
                } else if mode == "whole decode" {
                    Program::try_new(&owner, 0).unwrap()
                } else {
                    Program::selected(&owner, 0, &paths).unwrap()
                };
                (owner, program)
            };
            let (owner, program) = compile();
            assert_eq!(program.field(), &expected_field);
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
                if reported.contains(&root) {
                    expected.push((root, 0..input.len()));
                }
                if reported.contains(&integer) {
                    expected.extend((0..width).map(|index| (integer, index * 4..index * 4 + 4)));
                }
                assert_eq!(actual, expected);
            } else {
                let mut rest = [input.as_slice()];
                let decoded = columns::finish(columns::fill(
                    &program,
                    &[input.as_slice()],
                    &mut rest,
                    input.len(),
                ));
                let expected: ArrayRef = if indices.is_empty() {
                    new_null_array(&DataType::Null, 1)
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
            drop(owner);
            assert_eq!(traverse(&schema, root), BTreeSet::from([root, integer]));
            let name = format!("a {mode} of {width} integer fields");
            bench(&format!("compile {name}"), CALLS, compile);
            assert!(states.is_empty());
            bench(&format!("traverse the declarations for {name} with scale-info"), CALLS, || {
                traverse(&schema, root)
            });
            bench(&format!("assemble the declared field for {name} with arrow"), CALLS, || {
                view_cases::construct(&expected_field)
            });
        }
    }
}

fn traverse(schema: &Schema, root: u32) -> BTreeSet<u32> {
    let mut seen = BTreeSet::new();
    let mut pending = vec![root];
    while let Some(id) = pending.pop() {
        if seen.insert(id)
            && let TypeDef::Composite(record) = &schema.registry().resolve(id).unwrap().type_def
        {
            pending.extend(record.fields.iter().map(|field| field.ty.id));
        }
    }
    seen
}
