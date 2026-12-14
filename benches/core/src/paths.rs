//! Field-path projection beside direct Arrow construction from selected declarations.
//! Each nested path removes a sibling, so its depth changes the resulting field tree.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use shukuzo_core::decode;

const CALLS: u32 = 256;

pub(crate) fn run() {
    for width in [1, 16, 256] {
        for depth in [0, 1, 4] {
            let children: Vec<_> = (0..width).map(|index| branch(index, depth)).collect();
            let root = Arc::new(
                Field::new("value", DataType::Struct(children.clone().into()), false)
                    .with_metadata(HashMap::from([("kind".to_owned(), "record".to_owned())])),
            );
            for (selection, indices) in [
                ("none", Vec::new()),
                ("first", vec![0]),
                ("last", vec![width - 1]),
                ("alternating", (0..width).step_by(2).collect()),
                ("all", (0..width).collect()),
            ] {
                let paths: Vec<_> = indices
                    .iter()
                    .map(|&index| {
                        let mut path = vec![0; depth + 1];
                        path[0] = index;
                        path
                    })
                    .collect();
                let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
                let declarations: Vec<_> = indices.iter().map(|&index| &children[index]).collect();
                let direct = || {
                    let field = root.as_ref().clone();
                    if declarations.is_empty() {
                        Arc::new(field.with_data_type(DataType::Null).with_nullable(true))
                    } else {
                        Arc::new(field.with_data_type(DataType::Struct(
                            declarations.iter().map(|field| project(field, depth)).collect(),
                        )))
                    }
                };
                let projected = decode::select(&root, &paths).unwrap();
                assert_eq!(projected, direct());
                let name = format!("{selection} paths from {width} fields at depth {depth}");
                shukuzo_test_utils::bench::bench(&format!("select {name}"), CALLS, || {
                    decode::select(&root, &paths).unwrap()
                });
                shukuzo_test_utils::bench::bench(
                    &format!("select {name} with arrow"),
                    CALLS,
                    direct,
                );
            }
            let whole = [&[][..]];
            let selected = decode::select(&root, &whole).unwrap();
            assert!(Arc::ptr_eq(&selected, &root));
            let name = format!("the whole root of {width} fields at depth {depth}");
            shukuzo_test_utils::bench::bench(&format!("select {name}"), CALLS, || {
                decode::select(&root, &whole).unwrap()
            });
            shukuzo_test_utils::bench::bench(&format!("select {name} with arrow"), CALLS, || {
                Arc::clone(&root)
            });
        }
    }
}

fn branch(index: usize, depth: usize) -> FieldRef {
    let mut field = Field::new(format!("field_{index}"), DataType::UInt32, index.is_multiple_of(2))
        .with_metadata(HashMap::from([("type".to_owned(), index.to_string())]));
    for at in 0..depth {
        let children = vec![
            Arc::new(field),
            Arc::new(Field::new(format!("unused_{at}"), DataType::Utf8, true)),
        ];
        field = Field::new(format!("level_{at}"), DataType::Struct(children.into()), false)
            .with_metadata(HashMap::from([("level".to_owned(), at.to_string())]));
    }
    Arc::new(field)
}

fn project(field: &FieldRef, depth: usize) -> FieldRef {
    if depth == 0 {
        return Arc::clone(field);
    }
    let DataType::Struct(children) = field.data_type() else {
        panic!("the declared path crosses a struct")
    };
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(DataType::Struct(vec![project(&children[0], depth - 1)].into())),
    )
}
