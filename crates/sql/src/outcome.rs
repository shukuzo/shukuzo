//! Outcomes of an extrinsic are read from one pinned block event record and matched by index.

use crate::arguments::Columns;
use crate::error::external;
use crate::events::Reader;
use crate::storage;
use crate::tables::Statement;
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_store::Store;
use shukuzo_store::runtime::Metadata;
use std::sync::Arc;

mod amount;
mod block;
mod declaration;
mod fault;

use declaration::Fees;

pub(crate) use block::{Batches, Body, Projection};

#[derive(Default)]
struct ErrorFields {
    labels: bool,
    value: Option<Vec<Vec<String>>>,
}

pub(crate) struct Requested {
    success: bool,
    error: Option<ErrorFields>,
    fees: [bool; 2],
}

const FEE_COLUMNS: [&str; 2] = ["fee", "tip"];
const COLUMNS: [&str; 4] = ["success", "error", "fee", "tip"];
const AMOUNT: DataType = DataType::Decimal256(39, 0);

pub(crate) fn used(columns: &Columns) -> bool {
    COLUMNS.iter().any(|column| columns.uses_root(column))
}

pub(crate) fn is_column(column: &str) -> bool {
    COLUMNS.contains(&column)
}

/// Declares the outcome fields from the session block's metadata without opening event rows.
pub(crate) fn declared(
    store: &Store,
    metadata: Option<&Metadata>,
    body: &SchemaRef,
) -> Result<SchemaRef> {
    let value = if let Some(metadata) = metadata
        && let Ok(outcomes) = metadata.resolution()
        && let Some(entry) = outcomes.event()
    {
        declared_error(store, metadata, &entry)?
    } else {
        None
    };
    let request = Requested::read(&Columns::default()).expect("a wildcard includes all outcomes");
    Ok(append_fields(body, &request.fields(value)))
}

fn declared_error(
    store: &Store,
    metadata: &Metadata,
    entry: &shukuzo_core::merkle::Entry,
) -> Result<Option<FieldRef>> {
    let Some(storage) = store.storage(metadata, entry).map_err(external("events"))? else {
        return Err(external("events")(shukuzo_store::StoreError::RecordMismatch));
    };
    let [_, Some(outer)] = storage.types().outer() else {
        return Err(external("events")(shukuzo_store::StoreError::RecordMismatch));
    };
    let types = storage.types();
    let registry = types.registry();
    let Some((_, fields)) = declaration::event(registry, outer, "System", "ExtrinsicFailed") else {
        return Ok(None);
    };
    let (_, id) = declaration::dispatch_error(registry, fields)?;
    // reason: this declaration belongs to the shared metadata catalogue. Query-local shapes
    // separately retain the field owner that carries their statement reservation.
    let shape = types.select(&[("value", id)]).map_err(external("dispatch error"))?;
    let source = Declaration::new_charged(&shape, 0, &mut Charge::default())
        .map_err(external("dispatch error"))?;
    let domain = Domain::try_new(&[source]).map_err(external("dispatch error"))?;
    Ok(Some(Arc::clone(domain.field())))
}

impl Requested {
    pub(crate) fn read(columns: &Columns) -> Option<Self> {
        if !used(columns) {
            return None;
        }
        let error = if columns.uses_root("error") {
            Some(ErrorFields::read(columns.root_paths("error")))
        } else {
            None
        };
        Some(Self {
            success: columns.uses_root("success"),
            error,
            fees: FEE_COLUMNS.map(|name| columns.uses_root(name)),
        })
    }

    fn outcome(&self) -> bool {
        self.success || self.error.is_some()
    }

    fn fields(&self, value: Option<FieldRef>) -> Vec<FieldRef> {
        let mut fields = Vec::with_capacity(COLUMNS.len());
        if self.success {
            fields.push(Arc::new(Field::new("success", DataType::Boolean, false)));
        }
        if self.error.is_some() {
            let value = match value {
                Some(value) => Arc::new(
                    shukuzo_core::schema::view(&value).with_name("value").with_nullable(true),
                ),
                None => Arc::new(Field::new("value", DataType::Null, true)),
            };
            let members = [
                Arc::new(Field::new("pallet", DataType::Utf8View, true)),
                Arc::new(Field::new("name", DataType::Utf8View, true)),
                value,
            ];
            fields.push(Arc::new(Field::new(
                "error",
                DataType::Struct(Fields::from(Vec::from(members))),
                true,
            )));
        }
        // reason: the two field names correspond to the two requests.
        for (name, used) in FEE_COLUMNS.into_iter().zip(self.fees) {
            if used {
                fields.push(Arc::new(Field::new(name, AMOUNT, true)));
            }
        }
        fields
    }

    pub(crate) fn empty(&self, body: &SchemaRef) -> SchemaRef {
        append_fields(body, &self.fields(None))
    }
}

impl ErrorFields {
    fn read(paths: Vec<Vec<String>>) -> Self {
        if paths.is_empty() || paths.iter().any(Vec::is_empty) {
            return Self { labels: true, value: Some(Vec::new()) };
        }
        let mut request = Self::default();
        for path in paths {
            let Some((member, rest)) = path.split_first() else { continue };
            match member.as_str() {
                "pallet" | "name" => request.labels = true,
                "value" => request.value.get_or_insert(Vec::new()).push(Vec::from(rest)),
                _ => {}
            }
        }
        request
    }
}

pub(crate) struct Plan {
    reader: Reader,
    runs: Vec<Run>,
    fields: Vec<FieldRef>,
    domain: Option<Domain>,
    _charge: Charge,
}

struct Run {
    first: u32,
    status: Option<Status>,
    fees: Option<Fees>,
}

struct Status {
    success: [u8; 2],
    failed: [u8; 2],
    error: Option<fault::Native>,
}

const _: () = assert!(size_of::<Run>() <= 256);

impl Plan {
    pub(crate) fn new(
        statement: &Statement,
        blocks: RangeInclusive<u32>,
        request: &Requested,
    ) -> Result<Self> {
        let reader = Reader::new(statement, blocks.clone(), "events")?;
        let mut charge = crate::history::charge(&statement.captured(), size_of::<Self>())
            .map_err(external("extrinsic outcomes"))?;
        let mut runs = Vec::new();
        let mut declarations = Vec::new();
        let paths = request.error.as_ref().and_then(|error| error.value.as_deref());
        for (first, identity, outer) in reader.declarations() {
            let facts = statement.tables.store.recorded_facts(identity);
            let facts = facts.map_err(external("extrinsic outcomes"))?;
            let types = facts.types();
            let registry = facts.registry();
            let status = if request.outcome() {
                let status = status(request, types, first, facts.metadata(), outer, &mut charge)?;
                Some(status)
            } else {
                None
            };
            let fees = if request.fees.contains(&true) {
                declaration::event(registry, outer, "TransactionPayment", "TransactionFeePaid")
                    .map(|(tag, fields)| Fees::new(types, tag, fields, request.fees, &mut charge))
                    .transpose()
                    .map_err(|error| at_block(first, error))?
            } else {
                None
            };
            charge.reserve(&mut runs, 1).map_err(external("extrinsic outcomes"))?;
            runs.push(Run { first, status, fees });
            let run = runs.last_mut().expect("the run was appended");
            if paths.is_some() {
                let error = run.status.as_mut().and_then(|result| result.error.as_mut());
                let error = error.expect("a typed value prepares its dispatch error");
                let shape = types
                    .select_charged("value", error.id(), &mut charge)
                    .map_err(external("dispatch error"))?;
                charge.reserve(&mut declarations, 1).map_err(external("dispatch error"))?;
                declarations.push(
                    Declaration::new_charged(&shape, 0, &mut charge)
                        .map_err(external("dispatch error"))?,
                );
                error.compile(&shape)?;
            }
        }
        let domain = paths
            .filter(|_| !declarations.is_empty())
            .map(|paths| aligned(statement, &blocks, &runs, &declarations, paths, &mut charge))
            .transpose()?;
        let value = if let Some(domain) = &domain {
            let (field, owner) = domain.field_with_owner();
            statement.retain_field(owner);
            Some(field)
        } else {
            None
        };
        let mut field_charge = charge.split(0);
        field_charge
            .grow(2 * COLUMNS.len() * (size_of::<Field>() + size_of::<FieldRef>() + 16))
            .map_err(external("extrinsic outcomes"))?;
        let fields = request.fields(value);
        statement.retain_field(Arc::new(field_charge));
        Ok(Self { reader, runs, fields, domain, _charge: charge })
    }

    pub(crate) fn schema(&self, body: &SchemaRef) -> SchemaRef {
        append_fields(body, &self.fields)
    }

    pub(crate) fn body_width(&self, full: &SchemaRef) -> usize {
        full.fields().len() - self.fields.len()
    }

    fn run(&self, block: u32) -> Result<&Run> {
        let Some(run) =
            self.position(block).checked_sub(1).and_then(|position| self.runs.get(position))
        else {
            return Err(DataFusionError::Internal(format!("no outcome run for block {block}")));
        };
        Ok(run)
    }

    /// `blocks` cut where the declaration that executes them changes.
    fn declared<'blocks>(&self, blocks: &'blocks [u32]) -> impl Iterator<Item = &'blocks [u32]> {
        blocks
            .chunk_by(|left, right| left == right || self.position(*left) == self.position(*right))
    }

    /// The number of runs that start at or before `block`.
    fn position(&self, block: u32) -> usize {
        self.runs.partition_point(|run| run.first <= block)
    }
}

fn append_fields(body: &SchemaRef, fields: &[FieldRef]) -> SchemaRef {
    Arc::new(Schema::new_with_metadata(
        body.fields().iter().chain(fields).cloned().collect::<Vec<_>>(),
        body.metadata().clone(),
    ))
}

fn status(
    request: &Requested,
    types: &shukuzo_core::schema::Schema,
    first: u32,
    metadata: &Metadata,
    outer: u32,
    charge: &mut Charge,
) -> Result<Status> {
    let registry = types.registry();
    let (Some((success, _)), Some((failed, fields))) = (
        declaration::event(registry, outer, "System", "ExtrinsicSuccess"),
        declaration::event(registry, outer, "System", "ExtrinsicFailed"),
    ) else {
        return Err(DataFusionError::Plan(format!(
            "extrinsic outcomes at block {first} require System.ExtrinsicSuccess and System.ExtrinsicFailed"
        )));
    };
    let error = request
        .error
        .as_ref()
        .map(|error| fault::Native::new(types, metadata, fields, error, charge))
        .transpose()
        .map_err(|error| at_block(first, error))?;
    Ok(Status { success, failed, error })
}

fn aligned(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    runs: &[Run],
    declarations: &[Declaration],
    paths: &[Vec<String>],
    charge: &mut Charge,
) -> Result<Domain> {
    match Domain::new_projected_charged(declarations, paths, charge) {
        Ok(domain) => Ok(domain),
        Err(error) if error.is_incompatible() => {
            let Some(change) = storage::disagreement(declarations, paths, charge)? else {
                return Err(external("dispatch error alignment")(error));
            };
            let before =
                runs.get(change.before).expect("alignment compares its declarations").first;
            let at = runs.get(change.after).expect("alignment compares its declarations").first;
            let earlier = storage::describe(declarations, change.before, &change.member, charge)?;
            let later = storage::describe(declarations, change.after, &change.member, charge)?;
            Err(storage::changed(
                "extrinsics.error.value",
                &change.member,
                Some(blocks),
                at,
                (spec(statement, before)?, earlier),
                (spec(statement, at)?, later),
            ))
        }
        Err(error) => Err(external("dispatch error alignment")(error)),
    }
}

fn spec(statement: &Statement, block: u32) -> Result<u32> {
    let (state, _) = shukuzo_store::code::state(block);
    let found = statement.preparation()?.declared(state).map_err(external("extrinsic outcomes"))?;
    let Some((_, spec)) = found else {
        return Err(DataFusionError::Internal(format!("no outcome metadata at block {block}")));
    };
    Ok(spec)
}

fn at_block(block: u32, error: DataFusionError) -> DataFusionError {
    error.context(format!("extrinsic outcomes at block {block}"))
}
