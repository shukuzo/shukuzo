use std::sync::Arc;

use arrow::datatypes::{
    DataType, Field, FieldRef, Fields, Schema, SchemaRef, UnionFields, UnionMode,
};
use datafusion::common::Result;

fn fields(source: &Fields) -> Result<Fields> {
    let fields: Result<Vec<_>> = source.iter().map(|field| offset_field(field)).collect();
    Ok(Fields::from(fields?))
}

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

#[derive(Clone, Copy)]
enum OffsetStep<'kind> {
    Visit(&'kind DataType),
    List(&'kind Field),
    LargeList(&'kind Field),
    ListView(&'kind Field),
    LargeListView(&'kind Field),
    FixedSizeList { item: &'kind Field, length: i32 },
    Map { item: &'kind Field, sorted: bool },
    Struct(&'kind Fields),
    Union { children: &'kind UnionFields, mode: UnionMode },
    Dictionary,
    RunEndEncoded { ends: &'kind Field, items: &'kind Field },
}

pub(crate) fn offset_type(kind: &DataType) -> Result<DataType> {
    let mut stack = vec![OffsetStep::Visit(kind)];
    let mut built: Vec<DataType> = Vec::new();
    // Bound: each pop visits one Arrow type node or rebuilds one parent from already-built children.
    while let Some(step) = stack.pop() {
        if let OffsetStep::Visit(current) = step {
            push_offset_children(current, &mut stack, &mut built);
        } else {
            let finished = finish_offset_step(&step, &mut built)?;
            built.push(finished);
        }
    }
    Ok(built.pop().expect("root Arrow type produces one offset type"))
}

fn push_offset_children<'kind>(
    current: &'kind DataType,
    stack: &mut Vec<OffsetStep<'kind>>,
    built: &mut Vec<DataType>,
) {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match names the nested Arrow layouts")]
    match current {
        DataType::List(item) => {
            stack.push(OffsetStep::List(item));
            stack.push(OffsetStep::Visit(item.data_type()));
        }
        DataType::LargeList(item) => {
            stack.push(OffsetStep::LargeList(item));
            stack.push(OffsetStep::Visit(item.data_type()));
        }
        DataType::ListView(item) => {
            stack.push(OffsetStep::ListView(item));
            stack.push(OffsetStep::Visit(item.data_type()));
        }
        DataType::LargeListView(item) => {
            stack.push(OffsetStep::LargeListView(item));
            stack.push(OffsetStep::Visit(item.data_type()));
        }
        DataType::FixedSizeList(item, length) => {
            stack.push(OffsetStep::FixedSizeList { item, length: *length });
            stack.push(OffsetStep::Visit(item.data_type()));
        }
        DataType::Map(item, sorted) => {
            stack.push(OffsetStep::Map { item, sorted: *sorted });
            stack.push(OffsetStep::Visit(item.data_type()));
        }
        DataType::Struct(children) => {
            stack.push(OffsetStep::Struct(children));
            for child in children.iter().rev() {
                stack.push(OffsetStep::Visit(child.data_type()));
            }
        }
        DataType::Union(children, mode) => {
            stack.push(OffsetStep::Union { children, mode: *mode });
            let base = stack.len();
            for (_, child) in children.iter() {
                stack.push(OffsetStep::Visit(child.data_type()));
            }
            if let Some(pushed) = stack.get_mut(base..) {
                pushed.reverse();
            }
        }
        DataType::Dictionary(keys, items) => {
            stack.push(OffsetStep::Dictionary);
            stack.push(OffsetStep::Visit(items));
            stack.push(OffsetStep::Visit(keys));
        }
        DataType::RunEndEncoded(ends, items) => {
            stack.push(OffsetStep::RunEndEncoded { ends, items });
            stack.push(OffsetStep::Visit(items.data_type()));
            stack.push(OffsetStep::Visit(ends.data_type()));
        }
        plain => built.push(offset(plain)),
    }
}

fn pop_types(built: &mut Vec<DataType>, count: usize) -> Vec<DataType> {
    let mut popped = Vec::with_capacity(count);
    for _ in 0..count {
        if let Some(item) = built.pop() {
            popped.push(item);
        }
    }
    popped.reverse();
    popped
}

fn finish_offset_step(step: &OffsetStep<'_>, built: &mut Vec<DataType>) -> Result<DataType> {
    match *step {
        OffsetStep::Visit(_) => {
            unreachable!("Visit steps are handled before calling finish_offset_step")
        }
        OffsetStep::List(item) => {
            let inner = built.pop().expect("List child type was pushed before List");
            Ok(DataType::List(with_type(item, inner)))
        }
        OffsetStep::LargeList(item) => {
            let inner = built.pop().expect("LargeList child type was pushed before LargeList");
            Ok(DataType::LargeList(with_type(item, inner)))
        }
        OffsetStep::ListView(item) => {
            let inner = built.pop().expect("ListView child type was pushed before ListView");
            Ok(DataType::ListView(with_type(item, inner)))
        }
        OffsetStep::LargeListView(item) => {
            let inner =
                built.pop().expect("LargeListView child type was pushed before LargeListView");
            Ok(DataType::LargeListView(with_type(item, inner)))
        }
        OffsetStep::FixedSizeList { item, length } => {
            let inner =
                built.pop().expect("FixedSizeList child type was pushed before FixedSizeList");
            Ok(DataType::FixedSizeList(with_type(item, inner), length))
        }
        OffsetStep::Map { item, sorted } => {
            let inner = built.pop().expect("Map child type was pushed before Map");
            Ok(DataType::Map(with_type(item, inner), sorted))
        }
        OffsetStep::Struct(children) => {
            let child_types = pop_types(built, children.len());
            // reason: every struct child pushed exactly one offset type onto `built`.
            let rebuilt: Vec<_> =
                children.iter().zip(child_types).map(|(field, ty)| with_type(field, ty)).collect();
            Ok(DataType::Struct(Fields::from(rebuilt)))
        }
        OffsetStep::Union { children, mode } => {
            let child_types = pop_types(built, children.len());
            let mut indices = Vec::with_capacity(children.len());
            let mut union_fields = Vec::with_capacity(children.len());
            // reason: every union member pushed exactly one offset type onto `built`.
            for ((id, child), ty) in children.iter().zip(child_types) {
                indices.push(id);
                union_fields.push(with_type(child, ty));
            }
            Ok(DataType::Union(UnionFields::try_new(indices, union_fields)?, mode))
        }
        OffsetStep::Dictionary => {
            let items_ty = built.pop().expect("Dictionary value type was pushed before Dictionary");
            let keys_ty = built.pop().expect("Dictionary key type was pushed before Dictionary");
            Ok(DataType::Dictionary(Box::new(keys_ty), Box::new(items_ty)))
        }
        OffsetStep::RunEndEncoded { ends, items } => {
            let items_ty =
                built.pop().expect("RunEndEncoded value type was pushed before RunEndEncoded");
            let ends_ty =
                built.pop().expect("RunEndEncoded ends type was pushed before RunEndEncoded");
            Ok(DataType::RunEndEncoded(with_type(ends, ends_ty), with_type(items, items_ty)))
        }
    }
}

pub(crate) fn offset_field(field: &Field) -> Result<FieldRef> {
    Ok(Arc::new(field.clone().with_data_type(offset_type(field.data_type())?)))
}

pub(crate) fn offsets(schema: &Schema) -> Result<SchemaRef> {
    let result = fields(schema.fields())?;
    Ok(Arc::new(Schema::new_with_metadata(result, schema.metadata().clone())))
}
