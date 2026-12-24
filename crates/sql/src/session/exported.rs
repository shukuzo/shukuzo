use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};

fn offset(kind: &DataType) -> DataType {
    if kind == &DataType::Utf8View {
        DataType::Utf8
    } else if kind == &DataType::BinaryView {
        DataType::Binary
    } else {
        kind.clone()
    }
}

fn with_type(field: &Field, data_type: DataType) -> FieldRef {
    Arc::new(field.clone().with_data_type(data_type))
}

enum Step<'kind> {
    Visit(&'kind DataType),
    Build(&'kind DataType),
}

pub(crate) fn offset_type(kind: &DataType) -> DataType {
    let mut stack = vec![Step::Visit(kind)];
    let mut built = Vec::new();
    // Bound: each pop visits one Arrow type node or rebuilds one from its already-built members.
    while let Some(step) = stack.pop() {
        match step {
            Step::Visit(current) => {
                stack.push(Step::Build(current));
                stack.extend(members(current).into_iter().map(Step::Visit));
            }
            Step::Build(current) => {
                let finished = rebuild(current, &mut built);
                built.push(finished);
            }
        }
    }
    member(&mut built)
}

#[expect(clippy::wildcard_enum_match_arm, reason = "this match names the nested Arrow layouts")]
fn members(kind: &DataType) -> Vec<&DataType> {
    match kind {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _) => vec![item.data_type()],
        DataType::Struct(children) => children.iter().map(|child| child.data_type()).collect(),
        DataType::Union(children, _) => {
            children.iter().map(|(_, child)| child.data_type()).collect()
        }
        DataType::Dictionary(keys, items) => vec![keys, items],
        DataType::RunEndEncoded(ends, items) => vec![ends.data_type(), items.data_type()],
        _ => Vec::new(),
    }
}

/// The next member of the type being rebuilt.
fn member(built: &mut Vec<DataType>) -> DataType {
    built.pop().expect("the members of a type are built before it")
}

/// `kind` over its members' offset types, the first of which `built` ends with.
#[expect(clippy::wildcard_enum_match_arm, reason = "this match names the nested Arrow layouts")]
fn rebuild(kind: &DataType, built: &mut Vec<DataType>) -> DataType {
    match kind {
        DataType::List(item) => DataType::List(with_type(item, member(built))),
        DataType::LargeList(item) => DataType::LargeList(with_type(item, member(built))),
        DataType::ListView(item) => DataType::ListView(with_type(item, member(built))),
        DataType::LargeListView(item) => DataType::LargeListView(with_type(item, member(built))),
        DataType::FixedSizeList(item, length) => {
            DataType::FixedSizeList(with_type(item, member(built)), *length)
        }
        DataType::Map(item, sorted) => DataType::Map(with_type(item, member(built)), *sorted),
        DataType::Struct(children) => {
            DataType::Struct(children.iter().map(|child| with_type(child, member(built))).collect())
        }
        DataType::Union(children, mode) => {
            let children = children.iter().map(|(id, child)| (id, with_type(child, member(built))));
            DataType::Union(children.collect(), *mode)
        }
        DataType::Dictionary(_, _) => {
            DataType::Dictionary(Box::new(member(built)), Box::new(member(built)))
        }
        DataType::RunEndEncoded(ends, items) => {
            DataType::RunEndEncoded(with_type(ends, member(built)), with_type(items, member(built)))
        }
        plain => offset(plain),
    }
}

pub(crate) fn offset_field(field: &Field) -> FieldRef {
    with_type(field, offset_type(field.data_type()))
}

pub(crate) fn offsets(schema: &Schema) -> SchemaRef {
    let fields: Fields = schema.fields().iter().map(|field| offset_field(field)).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}
