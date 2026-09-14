//! Portable type graphs and root selections shared by schema tests and measurements.

use crate::view_cases;
use arrow::datatypes::FieldRef;
use parity_scale_codec::Encode;
use petgraph::algo::kosaraju_scc;
use petgraph::graph::{DiGraph, NodeIndex};
use scale_info::{PortableRegistry, Registry, TypeDef, TypeInfo, meta_type};
use shukuzo_core::schema::Schema;
use std::sync::Arc;

pub(crate) const IDENTITY: [u8; 32] = [0xA5; 32];

#[derive(Encode, TypeInfo)]
struct Record {
    value: u32,
}

pub(crate) fn cases(mut check: impl FnMut(usize, &str, PortableRegistry)) {
    let mut registry = Registry::new();
    let record = registry.register_type(&meta_type::<Record>()).id;
    let integer = registry.register_type(&meta_type::<u32>()).id;
    let original: PortableRegistry = registry.into();
    for count in [1, 16, 256] {
        for shape in ["integers", "integer records", "recursive records"] {
            let mut types = Vec::new();
            let mut scalar = original.types[integer as usize].clone();
            scalar.id = 0;
            types.push(scalar);
            for index in 1..count {
                let mut ty = if shape == "integers" {
                    original.types[integer as usize].clone()
                } else {
                    original.types[record as usize].clone()
                };
                ty.id = index as u32;
                if let TypeDef::Composite(record) = &mut ty.ty.type_def {
                    record.fields[0].ty =
                        if shape == "recursive records" { ty.id.into() } else { 0.into() };
                }
                types.push(ty);
            }
            check(count, shape, PortableRegistry { types });
        }
    }
}

pub(crate) fn roots(count: usize, mut check: impl FnMut(&[(&str, u32)])) {
    for roots in [0, 1, 16, 256] {
        let names: Vec<_> = (0..roots).map(|index| format!("root_{index}")).collect();
        let roots: Vec<_> = names
            .iter()
            .enumerate()
            .map(|(index, name)| (name.as_str(), (count - 1 - index % count) as u32))
            .collect();
        check(&roots);
    }
}

pub(crate) fn fields(schema: &Schema) -> Vec<(u32, FieldRef)> {
    schema
        .columns()
        .iter()
        .map(|(id, field)| (*id, Arc::new(view_cases::construct(field))))
        .collect()
}

pub(crate) fn graph(registry: &PortableRegistry) -> Vec<bool> {
    let mut graph = DiGraph::<u32, (), usize>::default();
    for ty in &registry.types {
        let _ = graph.add_node(ty.id);
    }
    for ty in &registry.types {
        if let TypeDef::Composite(record) = &ty.ty.type_def {
            for field in &record.fields {
                let _ = graph.add_edge(
                    NodeIndex::new(ty.id as usize),
                    NodeIndex::new(field.ty.id as usize),
                    (),
                );
            }
        }
    }
    let mut recursive = vec![false; registry.types.len()];
    for component in kosaraju_scc(&graph) {
        let cyclic = component.len() > 1 || graph.contains_edge(component[0], component[0]);
        for node in component {
            recursive[graph[node] as usize] = cyclic;
        }
    }
    recursive
}
