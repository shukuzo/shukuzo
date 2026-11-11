use crate::error::external;
use crate::relation::comparison;
use crate::tables::Statement;
use crate::{arguments, history, status};
use arrow::array::Array as _;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::{DataFusionError, NullEquality, Result, ScalarValue};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::logical_expr::expr_fn::when;
use datafusion::logical_expr::{
    Expr, JoinType, LogicalPlan, LogicalPlanBuilder, Operator, lit_with_metadata,
};
use datafusion::prelude::{col, lit};
use frame_metadata::v14::StorageEntryModifier;

use core::ops::RangeInclusive;
use shukuzo_core::merkle::Entry;
use shukuzo_store::schema::Storage;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) fn key(storage: &Storage, key: &ScalarValue) -> Result<Vec<u8>> {
    let keys = storage.hashers().len();
    if matches!(key, ScalarValue::Null) {
        return if keys == 0 {
            Ok(Vec::new())
        } else {
            Err(DataFusionError::Plan(String::from(
                "map point requires a complete key with defaults",
            )))
        };
    }

    let ScalarValue::Struct(key) = key else {
        return Err(DataFusionError::Plan(String::from(
            "key must be a struct of every ordered key part",
        )));
    };
    let misnamed = key
        .fields()
        .iter()
        .take(keys)
        .enumerate()
        .any(|(root, field)| field.name() != &format!("key_{root}"));
    let malformed = key.len() != 1 || key.is_null(0) || key.num_columns() != keys;
    if malformed || misnamed {
        return Err(DataFusionError::Plan(String::from("key must contain every ordered key part")));
    }
    let fields = storage.fields();
    let mut suffix = Vec::new();
    for (root, &hasher) in storage.hashers().iter().enumerate() {
        let value = ScalarValue::try_from_array(key.column(root).as_ref(), 0)?;
        let array = arguments::array(&value, fields.field(root))?;
        let bytes = shukuzo_core::storage::key(hasher, storage.types(), root, array.as_ref())
            .and_then(|encode| encode.row(0))
            .map_err(external("storage"))?;

        suffix.extend_from_slice(&bytes);
    }
    Ok(suffix)
}

/// The key part `filter` fixes: an equality between a declared key column and a constant.
pub(crate) fn key_part(storage: &Storage, filter: &Expr) -> Option<(usize, ScalarValue)> {
    let Expr::BinaryExpr(binary) = filter else { return None };
    let (column, op, value) = comparison(binary)?;
    if !matches!(op, Operator::Eq | Operator::IsNotDistinctFrom) {
        return None;
    }
    let Expr::Literal(value, _) = value else { return None };
    let root = column.name.strip_prefix("key_")?.parse::<usize>().ok()?;
    if root < storage.hashers().len() && column.name == format!("key_{root}") {
        Some((root, value.clone()))
    } else {
        None
    }
}

/// The key suffix prefix that `filters` fix through equalities on the leading key parts. SCALE
/// keys are canonical encodings, so every row equal on those parts begins with these bytes.
pub(crate) fn prefix(storage: &Storage, filters: &[Expr]) -> Result<Vec<u8>> {
    let parts: BTreeMap<usize, ScalarValue> =
        filters.iter().filter_map(|filter| key_part(storage, filter)).collect();
    let fields = storage.fields();
    let mut prefix = Vec::new();
    for (root, &hasher) in storage.hashers().iter().enumerate() {
        let Some(value) = parts.get(&root) else { break };
        let array = arguments::array(value, fields.field(root))?;
        let bytes = shukuzo_core::storage::key(hasher, storage.types(), root, array.as_ref())
            .and_then(|encode| encode.row(0))
            .map_err(external("storage"))?;
        prefix.extend_from_slice(&bytes);
    }
    Ok(prefix)
}

#[expect(
    clippy::type_complexity,
    reason = "one complete key selection optionally carries its queried metadata default"
)]
pub(crate) fn table(
    statement: &Statement,
    entry: Entry,
    block: u32,
    storage: &Arc<Storage>,
    selection: Option<(Vec<u8>, Option<(StorageEntryModifier, Vec<u8>)>)>,
    sources: Option<shukuzo_store::availability::Sources>,
) -> Result<(RangeInclusive<u32>, ViewTable)> {
    let (mut plan, default) = keyed(statement, &entry, block, storage, selection, sources)?;
    if let Some((modifier, bytes)) = default {
        let mut columns: Vec<_> = plan.schema().columns().into_iter().map(Expr::Column).collect();
        columns.push(
            lit(match modifier {
                StorageEntryModifier::Optional => "Optional",
                StorageEntryModifier::Default => "Default",
            })
            .alias("modifier"),
        );
        columns.push(
            when(col("hashed").is_null(), lit(ScalarValue::Binary(Some(bytes))))
                .otherwise(lit(ScalarValue::Binary(None)))?
                .alias("default"),
        );
        plan = LogicalPlanBuilder::from(plan).project(columns)?.build()?;
    }
    let table = status::table(statement, plan, Some(BTreeSet::from([entry])), block..=block)?;
    Ok((block..=block, table))
}

/// The plan of a point read through the key's own source, and the default a missing row takes.
#[expect(
    clippy::type_complexity,
    reason = "one complete key selection optionally carries its queried metadata default"
)]
fn keyed(
    statement: &Statement,
    entry: &Entry,
    block: u32,
    storage: &Arc<Storage>,
    selection: Option<(Vec<u8>, Option<(StorageEntryModifier, Vec<u8>)>)>,
    sources: Option<shukuzo_store::availability::Sources>,
) -> Result<(LogicalPlan, Option<(StorageEntryModifier, Vec<u8>)>)> {
    let prefix = selection.as_ref().map(|(key, _)| key.clone());
    let mut allocation = None;
    let mut requested = Vec::new();
    // reason: the source reads the one complete key, yielding its row or none, so no filter
    // repeats the key above it; only a default needs the key's columns, for its row.
    let default = match selection {
        Some((key, Some(default))) if !storage.hashers().is_empty() => {
            let suffix = key
                .get(32..)
                .expect("table preparation constructs a complete key of this storage prefix");
            let memory = MemoryConsumer::new("point key").register(&statement.pool);
            let mut charge = crate::table::charge(Arc::new(memory))?;
            let keys = shukuzo_core::storage::KeyBatch::new(
                storage.keys(),
                storage.hashers(),
                &[suffix],
                &mut charge,
            )
            .map_err(external("storage"))?;
            for (root, (_, column)) in keys.columns().enumerate() {
                let field = shukuzo_core::schema::view(storage.fields().field(root));
                let column = arrow::compute::cast(column.as_ref(), field.data_type())?;
                requested.push(lit_with_metadata(
                    ScalarValue::try_from_array(column.as_ref(), 0)?,
                    Some(FieldMetadata::from(&field)),
                ));
            }
            allocation = Some(Arc::new(charge));
            Some(default)
        }
        Some((_, default)) => default,
        None => None,
    };
    let mut plan = history::point(
        statement,
        entry.clone(),
        block,
        Some(Arc::clone(storage)),
        prefix,
        allocation,
        sources,
    )?;
    if default.is_some() {
        let count = storage.hashers().len();
        let wanted: Vec<_> = (0..count).map(|root| format!("requested_key_{root}")).collect();
        let keys: Vec<_> = (0..count).map(|root| format!("key_{root}")).collect();
        let columns = renamed(&plan, &wanted, block);
        let filter = if wanted.is_empty() { Some(lit(true)) } else { None };
        let requested = if wanted.is_empty() {
            // reason: the point has at most one row and no key columns to join on;
            // this one left row supplies its block and default when that point is missing.
            LogicalPlanBuilder::values(vec![vec![lit(true)]])?
        } else {
            LogicalPlanBuilder::values(vec![requested])?.project(
                wanted
                    .iter()
                    .enumerate()
                    .map(|(root, name)| col(format!("column{}", root + 1)).alias(name)),
            )?
        };
        plan = requested
            .join_detailed(
                plan,
                JoinType::Left,
                (wanted, keys),
                filter,
                NullEquality::NullEqualsNull,
            )?
            .project(columns)?
            .build()?;
    }
    Ok((plan, default))
}

/// The projection of `plan` that names each key column from its requested key and fills a missing
/// block with `block`.
fn renamed(plan: &LogicalPlan, wanted: &[String], block: u32) -> Vec<Expr> {
    let mut columns = Vec::new();
    for (root, field) in plan.schema().fields().iter().enumerate() {
        if let Some(name) = wanted.get(root) {
            columns.push(col(name).alias(field.name()));
        } else if field.name() == "block" {
            columns.push(coalesce(vec![col("block"), lit(block)]).alias("block"));
        } else {
            columns.push(col(field.name()));
        }
    }
    columns
}

pub(crate) fn fields() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("genesis_hash", DataType::FixedSizeBinary(32), false),
        Field::new("child_trie_key", DataType::Binary, false),
        Field::new("key", DataType::Binary, false),
        Field::new("from_block", DataType::UInt64, true),
        Field::new("to_block", DataType::UInt64, true),
        Field::new("value", DataType::Binary, true),
    ]))
}
