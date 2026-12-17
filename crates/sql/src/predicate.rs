//! The part of a scan's filters that its range and seek leave to the rows.
use core::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{AsArray as _, RecordBatch};
use arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::{Expr, utils};
use datafusion::physical_expr::PhysicalExpr;
use shukuzo_core::memory::Charge;

use crate::history::ValuePaths;
use crate::relation::{self, Exact};
use crate::{block, error, session};

#[derive(Debug)]
pub(crate) struct Predicate {
    pub schema: SchemaRef,
    pub paths: Option<Vec<Vec<usize>>>,
    pub expression: Arc<dyn PhysicalExpr>,
    pub written: Expr,
}

impl Predicate {
    pub(crate) fn compile<'filter, I: Iterator<Item = &'filter Expr>>(
        state: &dyn Session,
        input: &SchemaRef,
        residual: I,
    ) -> Result<Option<Arc<Self>>> {
        let Some(written) = utils::conjunction(residual.cloned()) else { return Ok(None) };
        let names = written.column_refs();
        let mut fields = Vec::with_capacity(names.len());
        let mut paths = None;
        for field in input.fields() {
            if !names.iter().any(|column| &column.name == field.name()) {
                continue;
            }
            if matches!(field.name().as_str(), "value" | "address" | "extensions")
                && let Some(selected) =
                    ValuePaths::member_paths([&written], field.data_type(), |column| {
                        &column.name == field.name()
                    })?
            {
                let borrowed: Vec<_> = selected.iter().map(Vec::as_slice).collect();
                fields.push(
                    shukuzo_core::decode::select(field, &borrowed)
                        .map_err(error::external("history projection"))?,
                );
                if field.name() == "value" {
                    paths = Some(selected);
                }
                continue;
            }
            fields.push(Arc::clone(field));
        }
        let schema = Arc::new(Schema::new(fields));
        let expression = state
            .create_physical_expr(written.clone(), &DFSchema::try_from(Arc::clone(&schema))?)?;
        Ok(Some(Arc::new(Self { schema, paths, expression, written })))
    }

    pub(crate) fn retain<T>(
        &self,
        batch: &RecordBatch,
        rows: &mut Vec<T>,
        scratch: &mut Charge,
    ) -> Result<()> {
        let mask = self.expression.evaluate(batch)?.into_array(batch.num_rows())?;
        scratch.grow(mask.get_buffer_memory_size()).map_err(error::external("filter"))?;
        let mut keep = mask.as_boolean().iter();
        rows.retain(|_| keep.next() == Some(Some(true)));
        Ok(())
    }
}

pub(crate) fn describe(
    detail: &mut String,
    direction: shukuzo_store::import::Direction,
    fetch: Option<usize>,
    predicate: Option<&Predicate>,
) -> Result<()> {
    if direction == shukuzo_store::import::Direction::Reverse {
        detail.push_str(", newest first");
    }
    if let Some(rows) = fetch {
        write!(detail, ", until {rows} rows").expect("writing to a string succeeds");
    }
    if let Some(predicate) = predicate {
        let written = ValuePaths::describe(predicate.written.clone())?;
        write!(detail, ", where {written}").expect("writing to a string succeeds");
    }
    Ok(())
}

pub(crate) fn ranged(filter: &Expr) -> bool {
    block::exact_number_filter(filter, "block")
        || matches!(
            relation::span(filter, "timestamp", block::time::literal, session::STATEMENT),
            Some((_, Exact::Yes))
        )
}

pub(crate) fn hashed(filter: &Expr) -> bool {
    matches!(relation::hash_equality(filter, "hash", session::STATEMENT), Some((_, Exact::Yes)))
}
