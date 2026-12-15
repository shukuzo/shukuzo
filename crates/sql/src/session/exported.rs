use std::sync::Arc;

use arrow::array::{ArrayData, RecordBatch, RecordBatchOptions};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef, UnionFields};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use shukuzo_kernel::limits::Depth;

use crate::session;
use crate::tables::FieldOwner;

/// Holds the query-owned fields while the Flight encoder serializes their schema.
pub(crate) struct SchemaResult {
    fields: SchemaRef,
    #[expect(dead_code, reason = "keeps the fields alive through schema encoding")]
    owners: Vec<FieldOwner>,
    #[expect(dead_code, reason = "returns the session after the field owners drop")]
    session: session::state::Return,
}

impl SchemaResult {
    pub(crate) fn new(
        fields: SchemaRef,
        owners: Vec<FieldOwner>,
        session: session::state::Return,
    ) -> Self {
        Self { fields, owners, session }
    }

    pub(crate) const fn fields(&self) -> &SchemaRef {
        &self.fields
    }
}

/// Builds the Rust reader's caller-owned schema once, before any result leaves the query.
pub(crate) fn detach(schema: &Schema, admit: &MemoryReservation) -> Result<SchemaRef> {
    let metadata = schema
        .metadata()
        .iter()
        .map(|(name, value)| name.len() + value.len() + size_of::<(String, String)>())
        .sum::<usize>();
    let bytes = size_of::<Schema>() + schema.fields().size();
    let Some(bytes) = bytes.checked_add(metadata).and_then(|bytes| bytes.checked_mul(3)) else {
        return Err(size_error());
    };
    admit.try_grow(bytes)?;
    let fields = fields(schema.fields(), session::STATEMENT)?;
    Ok(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())))
}

fn fields(source: &Fields, depth: Depth) -> Result<Fields> {
    let fields: Result<Vec<_>> = source.iter().map(|field| detached(field, depth)).collect();
    Ok(Fields::from(fields?))
}

fn detached(field: &Field, depth: Depth) -> Result<FieldRef> {
    Ok(Arc::new(field.clone().with_data_type(datatype(field.data_type(), depth)?)))
}

fn datatype(source: &DataType, depth: Depth) -> Result<DataType> {
    let below = descend(depth)?;
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match names the nested Arrow layouts")]
    Ok(match source {
        DataType::List(item) => DataType::List(detached(item, below)?),
        DataType::LargeList(item) => DataType::LargeList(detached(item, below)?),
        DataType::ListView(item) => DataType::ListView(detached(item, below)?),
        DataType::LargeListView(item) => DataType::LargeListView(detached(item, below)?),
        DataType::FixedSizeList(item, length) => {
            DataType::FixedSizeList(detached(item, below)?, *length)
        }
        DataType::Map(item, sorted) => DataType::Map(detached(item, below)?, *sorted),
        DataType::Struct(children) => DataType::Struct(fields(children, below)?),
        DataType::Union(children, mode) => {
            let mut indices = Vec::with_capacity(children.len());
            let mut fields = Vec::with_capacity(children.len());
            for (id, child) in children.iter() {
                indices.push(id);
                fields.push(detached(child, below)?);
            }
            DataType::Union(UnionFields::try_new(indices, fields)?, *mode)
        }
        DataType::Dictionary(keys, values) => DataType::Dictionary(
            Box::new(datatype(keys, below)?),
            Box::new(datatype(values, below)?),
        ),
        DataType::RunEndEncoded(ends, values) => {
            DataType::RunEndEncoded(detached(ends, below)?, detached(values, below)?)
        }
        DataType::Timestamp(unit, zone) => {
            DataType::Timestamp(*unit, zone.as_deref().map(Arc::from))
        }
        plain => plain.clone(),
    })
}

/// Rebuilds only array headers and child references. Every data and validity buffer stays shared
/// with its query reservation, even after the reader and the query's schema are gone.
pub(crate) fn batch(original: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let (_, mut arrays, rows) = original.into_parts();
    // reason: the detached schema has the original batch's one field per array.
    for (array, field) in arrays.iter_mut().zip(schema.fields()) {
        if array.data_type().is_nested()
            || matches!(
                array.data_type(),
                DataType::Timestamp(_, _)
                    | DataType::RunEndEncoded(_, _)
                    | DataType::Dictionary(_, _)
            )
        {
            *array = arrow::array::make_array(relink(
                array.to_data(),
                field.data_type(),
                session::STATEMENT,
            )?);
        }
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(Arc::clone(schema), arrays, &options)?)
}

fn relink(data: ArrayData, shape: &DataType, depth: Depth) -> Result<ArrayData> {
    let below = descend(depth)?;
    let (_, len, nulls, offset, buffers, children) = data.into_parts();
    let mut linked = Vec::with_capacity(children.len());
    for (index, child) in children.into_iter().enumerate() {
        let Some(field) = child_shape(shape, index) else {
            return Err(DataFusionError::Internal(String::from(
                "nested result schema lacks an array child",
            )));
        };
        linked.push(relink(child, field, below)?);
    }
    let builder = ArrayData::builder(shape.clone()).len(len).offset(offset).nulls(nulls);
    Ok(builder.buffers(buffers).child_data(linked).build()?)
}

fn child_shape(datatype: &DataType, position: usize) -> Option<&DataType> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "only nested Arrow layouts have children")]
    match datatype {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _)
            if position == 0 =>
        {
            Some(item.data_type())
        }
        DataType::Dictionary(_, values) if position == 0 => Some(values),
        DataType::RunEndEncoded(ends, _) if position == 0 => Some(ends.data_type()),
        DataType::RunEndEncoded(_, values) if position == 1 => Some(values.data_type()),
        DataType::Struct(fields) => fields.get(position).map(|field| field.data_type()),
        DataType::Union(fields, _) => {
            fields.iter().nth(position).map(|(_, field)| field.data_type())
        }
        _ => None,
    }
}

fn descend(depth: Depth) -> Result<Depth> {
    let Some(below) = depth.descend() else {
        return Err(DataFusionError::Internal(String::from("result schema nesting")));
    };
    Ok(below)
}

fn size_error() -> DataFusionError {
    DataFusionError::ResourcesExhausted(String::from("result schema size"))
}
