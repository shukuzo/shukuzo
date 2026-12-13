use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, FixedSizeListArray, ListArray, StringArray, StructArray,
};
use arrow::datatypes::{DataType, Field, FieldRef};

use crate::decode::{Depth, admission};
use crate::memory::Charge;
use crate::schema::alignment::{AlignmentError, Input, Kind, Member, Node, Place, arm};

pub(crate) struct Projection<'budget> {
    charge: Option<&'budget mut Charge>,
}

impl<'budget> Projection<'budget> {
    pub(crate) const fn new(charge: Option<&'budget mut Charge>) -> Self {
        Self { charge }
    }
    fn node(&mut self, datatype: &DataType, rows: usize) -> Result<(), AlignmentError> {
        if let Some(charge) = self.charge.as_deref_mut() {
            admission::builder_node(charge, datatype)?;
            admission::rows(charge, datatype, rows)?;
        }
        Ok(())
    }

    fn nulls(
        &mut self,
        datatype: &DataType,
        rows: usize,
        depth: Depth,
    ) -> Result<ArrayRef, AlignmentError> {
        if let Some(charge) = self.charge.as_deref_mut() {
            admission::builder(charge, datatype, depth)?;
            admission::growth(charge, datatype, rows, depth)?;
        }
        Ok(arrow::array::new_null_array(datatype, rows))
    }

    fn tags(&mut self, input: &StructArray, depth: Depth) -> Result<(), AlignmentError> {
        if let Some(charge) = self.charge.as_deref_mut() {
            let variants = input.column_by_name("variants").and_then(|array| array.as_struct_opt());
            let longest = variants
                .into_iter()
                .flat_map(StructArray::fields)
                .map(|field| field.name().len())
                .max()
                .unwrap_or(0);
            // A projected tag is staged as UTF-8 before its final Arrow view.
            admission::builder(charge, &DataType::Utf8, depth)?;
            admission::rows(charge, &DataType::Utf8, input.len())?;
            admission::reserve(charge, admission::multiply(input.len(), 3 * longest)?)?;
        }
        Ok(())
    }
}

pub(crate) fn array(
    node: &Node,
    field: &Field,
    input: &ArrayRef,
    depth: Depth,
    projection: &mut Projection<'_>,
) -> Result<ArrayRef, AlignmentError> {
    let below = crate::schema::alignment::descend(depth)?;
    let datatype = field.data_type();
    if input.data_type() == datatype {
        return Ok(Arc::clone(input));
    }
    // reason: a declaration with none of the selected members decodes a null column.
    if input.data_type() == &DataType::Null {
        return projection.nulls(datatype, input.len(), depth);
    }
    match &node.kind {
        Kind::Leaf(_) | Kind::Unit => {
            projection.node(datatype, input.len())?;
            Ok(arrow::compute::cast(input, datatype)?)
        }
        Kind::Record { members, names: _ } => record(members, field, input, below, projection),
        Kind::List { item, length: _ } => list(item, field, input, below, projection),
        Kind::Enum(_) => named_arms(node, field, input, below, projection),
        Kind::Option(inner) => match node.place {
            Place::Root => array(inner, field, input, below, projection),
            Place::Member => named_arms(node, field, input, below, projection),
        },
        Kind::Wide { signed: _ } => Err(AlignmentError::Incompatible),
    }
}

fn record(
    members: &[Member],
    field: &Field,
    input: &ArrayRef,
    depth: Depth,
    projection: &mut Projection<'_>,
) -> Result<ArrayRef, AlignmentError> {
    let DataType::Struct(fields) = field.data_type() else {
        return Err(AlignmentError::Incompatible);
    };
    let Some(input) = input.as_struct_opt() else { return Err(AlignmentError::Incompatible) };
    projection.node(field.data_type(), input.len())?;
    let mut columns = Vec::with_capacity(fields.len());
    for child in fields {
        let node = members
            .iter()
            .find(|member| member.node.field.name() == child.name())
            .ok_or(AlignmentError::Incompatible)?;
        columns.push(optional(&node.node, child, input, depth, projection)?);
    }
    Ok(Arc::new(StructArray::try_new_with_length(
        fields.clone(),
        columns,
        input.nulls().cloned(),
        input.len(),
    )?))
}

fn optional(
    node: &Node,
    field: &Field,
    input: &StructArray,
    depth: Depth,
    projection: &mut Projection<'_>,
) -> Result<ArrayRef, AlignmentError> {
    match input.column_by_name(field.name()) {
        Some(column) => array(node, field, column, depth, projection),
        None => projection.nulls(field.data_type(), input.len(), depth),
    }
}

fn list(
    item: &Node,
    field: &Field,
    input: &ArrayRef,
    depth: Depth,
    projection: &mut Projection<'_>,
) -> Result<ArrayRef, AlignmentError> {
    projection.node(field.data_type(), input.len())?;
    #[expect(clippy::wildcard_enum_match_arm, reason = "a list recipe produces only list types")]
    match field.data_type() {
        DataType::List(member) => {
            let Some(input) = input.as_list_opt::<i32>() else {
                return Err(AlignmentError::Incompatible);
            };
            let values = array(item, member, input.values(), depth, projection)?;
            Ok(Arc::new(ListArray::try_new(
                Arc::clone(member),
                input.offsets().clone(),
                values,
                input.nulls().cloned(),
            )?))
        }
        DataType::FixedSizeList(member, length) => {
            let Some(input) = input.as_fixed_size_list_opt() else {
                return Err(AlignmentError::Incompatible);
            };
            let values = array(item, member, input.values(), depth, projection)?;
            Ok(Arc::new(FixedSizeListArray::try_new(
                Arc::clone(member),
                *length,
                values,
                input.nulls().cloned(),
            )?))
        }
        _ => Err(AlignmentError::Incompatible),
    }
}

fn named_arms(
    node: &Node,
    field: &Field,
    input: &ArrayRef,
    depth: Depth,
    projection: &mut Projection<'_>,
) -> Result<ArrayRef, AlignmentError> {
    let Some(input) = input.as_struct_opt() else { return Err(AlignmentError::Incompatible) };
    let DataType::Struct(fields) = field.data_type() else {
        return Err(AlignmentError::Incompatible);
    };
    projection.node(field.data_type(), input.len())?;
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len());
    for child in fields {
        let array = match child.name().as_str() {
            "tag" => {
                projection.node(child.data_type(), input.len())?;
                projection.tags(input, depth)?;
                let names: StringArray = (0..input.len())
                    .map(|row| arm(input, row, Input::Occurrence).map(|(name, _)| name))
                    .collect();
                arrow::compute::cast(&names, child.data_type())?
            }
            "variants" => arm_values(node, child, input, depth, projection)?,
            _ => return Err(AlignmentError::Incompatible),
        };
        columns.push(array);
    }
    let projected = StructArray::try_new_with_length(
        fields.clone(),
        columns,
        input.nulls().cloned(),
        input.len(),
    )?;
    Ok(Arc::new(projected))
}

fn arm_values(
    node: &Node,
    field: &Field,
    input: &StructArray,
    depth: Depth,
    projection: &mut Projection<'_>,
) -> Result<ArrayRef, AlignmentError> {
    let DataType::Struct(arms) = field.data_type() else {
        return Err(AlignmentError::Incompatible);
    };
    let Some(payload) =
        input.column_by_name(field.name()).and_then(|column| column.as_struct_opt())
    else {
        return Err(AlignmentError::Incompatible);
    };
    projection.node(field.data_type(), payload.len())?;
    let columns: Result<Vec<_>, _> =
        arms.iter().map(|arm| arm_output(node, arm, payload, depth, projection)).collect();
    let array = StructArray::try_new_with_length(
        arms.clone(),
        columns?,
        payload.nulls().cloned(),
        payload.len(),
    )?;
    Ok(Arc::new(array))
}

fn arm_output(
    node: &Node,
    field: &FieldRef,
    payload: &StructArray,
    depth: Depth,
    projection: &mut Projection<'_>,
) -> Result<ArrayRef, AlignmentError> {
    if let Kind::Enum(arms) = &node.kind {
        let Some(arm) = arms.iter().find(|arm| arm.payload.field.name() == field.name()) else {
            return Err(AlignmentError::Incompatible);
        };
        return optional(&arm.payload, field, payload, depth, projection);
    }
    let Some(native) = payload.column_by_name(field.name()) else {
        return projection.nulls(field.data_type(), payload.len(), depth);
    };
    if field.name() == "None" {
        return Ok(Arc::clone(native));
    }
    let Kind::Option(inner) = &node.kind else { return Err(AlignmentError::Incompatible) };
    let DataType::Struct(fields) = field.data_type() else {
        return Err(AlignmentError::Incompatible);
    };
    let [item] = fields.as_ref() else { return Err(AlignmentError::Incompatible) };
    let Some(native) = native.as_struct_opt() else { return Err(AlignmentError::Incompatible) };
    projection.node(field.data_type(), native.len())?;
    let item = optional(inner, item, native, depth, projection)?;
    Ok(Arc::new(StructArray::try_new(fields.clone(), vec![item], native.nulls().cloned())?))
}
