//! The declarations of a pinned chain, one row per uninterrupted run.

use core::fmt;
use core::num::NonZeroU32;
use core::ops::{RangeBounds, RangeInclusive};
use std::sync::Arc;

use arrow::array::{
    ArrayBuilder, RecordBatch, StringBuilder, StructBuilder, UInt8Builder, UInt32Builder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result, TableReference};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use scale_info::TypeDefPrimitive;
use shukuzo_core::decode;
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{FieldMode, Shape};
use shukuzo_core::schema::declaration::{Fields, Tree};
use shukuzo_kernel::limits::Depth;
use shukuzo_store::code;
use shukuzo_store::code::declared::{Definition, Kind, Method, References, ValueUse};

use crate::boundary::{Client, Handle, LayoutRequest};
use crate::errors::Errors;
use crate::relation::{self, Exact, Fixed, UpperBound};
use crate::session::execution::reader::Reader;
use crate::{error, export, preparation, session, storage, table};

const KINDS: [(Kind, &str); 7] = [
    (Kind::Storage, "entry"),
    (Kind::Event, "event"),
    (Kind::Call, "call"),
    (Kind::Error, "error"),
    (Kind::Constant, "constant"),
    (Kind::Api, "api"),
    (Kind::View, "view"),
];

pub(crate) fn fields() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("kind", DataType::Utf8, false),
        Field::new("pallet", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("first_block", DataType::UInt32, false),
        Field::new("last_block", DataType::UInt32, false),
        Field::new("pallet_index", DataType::UInt8, true),
        Field::new("index", DataType::UInt8, true),
        Field::new("arguments", DataType::Utf8, true),
        Field::new("type", DataType::Utf8, true),
        Field::new("value", DataType::Utf8, true),
        Field::new("description", DataType::Utf8, false),
    ]))
}

#[derive(Debug)]
pub(crate) struct Metadata {
    pub name: TableReference,
    pub client: Arc<Client>,
}

fn kind_span(filter: &Expr) -> Option<(relation::Span<&str>, Exact)> {
    relation::span(
        filter,
        "kind",
        |expr| {
            let Expr::Literal(value, _) = expr else { return None };
            value.try_as_str()?
        },
        session::STATEMENT,
    )
}

#[tonic::async_trait]
impl TableProvider for Metadata {
    fn schema(&self) -> SchemaRef {
        fields()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let mut pushdown = Vec::with_capacity(filters.len());
        for filter in filters {
            let exact = match kind_span(filter) {
                Some((_, exact)) => Some(exact),
                None => match relation::block_span(filter, "first_block", session::STATEMENT) {
                    Some((_, exact)) => Some(exact),
                    None => relation::block_span(filter, "last_block", session::STATEMENT)
                        .map(|(_, exact)| exact),
                },
            };
            pushdown.push(match exact {
                Some(Exact::Yes) => TableProviderFilterPushDown::Exact,
                Some(Exact::Hull) => TableProviderFilterPushDown::Inexact,
                None => TableProviderFilterPushDown::Unsupported,
            });
        }
        Ok(pushdown)
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = match projection {
            Some(indices) => Arc::new(fields().project(indices)?),
            None => fields(),
        };
        let mut kinds = Vec::from(KINDS);
        for filter in filters {
            if let Some((span, _)) = kind_span(filter) {
                let bounds = (span.low, span.high);
                kinds.retain(|(_, label)| RangeBounds::<&str>::contains(&bounds, label));
            }
        }
        let head = self.client.open().head.number;
        let blocks = 0..=head;
        let scan = Scan {
            name: self.name.clone(),
            client: Arc::clone(&self.client),
            schema,
            kinds,
            first: relation::block_bounds(
                filters,
                "first_block",
                blocks.clone(),
                UpperBound::Clamp,
            ),
            last: relation::block_bounds(filters, "last_block", blocks, UpperBound::Clamp),
        };
        Ok(Arc::new(Reader::new(Fixed::Metadata, 0..=head, Arc::new(scan), limit)))
    }
}

#[derive(Debug, Clone)]
struct Scan {
    name: TableReference,
    client: Arc<Client>,
    schema: SchemaRef,
    kinds: Vec<(Kind, &'static str)>,
    first: RangeInclusive<u32>,
    last: RangeInclusive<u32>,
}

impl PartitionStream for Scan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut scan = self.clone();
        table::stream("metadata", Arc::clone(&self.schema), ctx, move |pending| {
            let mut workspace = table::charge(Arc::new(pending.new_empty()))?;
            let mut available = Vec::new();
            let head = scan.client.open().head.number;
            let runs = scan.client.runtime_runs(0..=head).map_err(error::remote("metadata"))?;
            for run in runs {
                if run.resolution.is_err() {
                    return Err(error::declared::failed_run(&run, &scan.name, "metadata", None));
                }
                include(&mut available, code::parents(&run.blocks));
            }
            if let Some(run) =
                scan.client.post_state_runtime(head).map_err(error::remote("metadata"))?
            {
                if run.resolution.is_err() {
                    return Err(error::declared::failed_run(&run, &scan.name, "metadata", None));
                }
                include(&mut available, head..=head);
            }
            let kinds = core::mem::take(&mut scan.kinds);
            Ok(kinds
                .into_iter()
                .map(move |(kind, label)| scan.batch(kind, label, &available, &mut workspace)))
        })
    }
}

// A missing runtime interrupts even a declaration that returns unchanged.
fn include(available: &mut Vec<RangeInclusive<u32>>, states: RangeInclusive<u32>) {
    if let Some(last) = available.last_mut()
        && last.end().saturating_add(1) >= *states.start()
    {
        *last = *last.start()..=(*last.end()).max(*states.end());
    } else {
        available.push(states);
    }
}

impl Scan {
    fn batch(
        &self,
        kind: Kind,
        label: &'static str,
        available: &[RangeInclusive<u32>],
        workspace: &mut Charge,
    ) -> Result<RecordBatch> {
        let through = storage::Rows::through(kind, self.client.open().head.number);
        let id = self.client.definitions(kind, through).map_err(error::remote("metadata"))?;
        let batch = self.read(id, kind, label, available, workspace);
        let release = self.client.release(id).map_err(error::remote("metadata"));
        let rows = batch?;
        release?;
        Ok(rows)
    }

    fn read(
        &self,
        id: Handle,
        kind: Kind,
        label: &'static str,
        available: &[RangeInclusive<u32>],
        workspace: &mut Charge,
    ) -> Result<RecordBatch> {
        let mut batch = StructBuilder::from_fields(self.schema.fields().clone(), 0);
        let values = matches!(kind, Kind::Constant | Kind::Storage);
        let detail = values
            || self.schema.fields().iter().any(|field| {
                matches!(
                    field.name().as_str(),
                    "pallet_index" | "index" | "arguments" | "type" | "description"
                )
            });
        let limit = NonZeroU32::new(64).expect("a page holds declarations");
        let capacity = usize::try_from(limit.get()).expect("the page size fits usize");
        // Bound: every nonempty page advances the node's cursor through the pinned state.
        loop {
            let page =
                self.client.next_definitions(id, limit).map_err(error::remote("metadata"))?;
            if page.0.is_empty() {
                break;
            }
            let mut charge = workspace.split(0);
            table::retain(&page, &mut charge)?;
            let mut pending = Vec::new();
            let windows =
                page.0.iter().flat_map(|run| available.iter().map(move |window| (run, window)));
            for (run, window) in windows {
                let Some(states) = preparation::overlap(run.states.clone(), window) else {
                    continue;
                };
                let blocks = if storage::Rows::post_state(kind) {
                    states.clone()
                } else {
                    storage::Rows::first_block(*states.start())
                        ..=states.end().saturating_add(1).min(self.client.open().head.number)
                };
                let row = Row { label, pallet: &run.pallet, name: &run.member, blocks };
                let definition = match &run.value {
                    Ok(definition) => definition,
                    Err(reason) => return Err(row.unread(self, kind, reason, &mut charge)?),
                };
                let split = values && states.start() != states.end();
                if !detail {
                    row.append(self, &mut batch, &Description::default(), None);
                    continue;
                }
                if !(row.matches(self) || split && row.can_match(self)) {
                    continue;
                }
                let description = Description::new(definition);
                if !values {
                    row.append(self, &mut batch, &description, None);
                    continue;
                }
                pending.push(Pending::new(self, row, description, states));
                if pending.len() == capacity {
                    self.emit(id, core::mem::take(&mut pending), &mut batch, &mut charge)?;
                }
            }
            self.emit(id, pending, &mut batch, &mut charge)?;
        }
        Ok(RecordBatch::from(batch.finish()))
    }

    fn emit(
        &self,
        id: Handle,
        mut rows: Vec<Pending<'_>>,
        batch: &mut StructBuilder,
        charge: &mut Charge,
    ) -> Result<()> {
        let mut values = charge.split(0);
        // Bound: each round advances every pending value past its next outer change.
        while rows.iter().any(|row| row.step.is_some()) {
            let requests: Vec<_> = rows.iter().filter_map(Pending::request).collect();
            let replies = if requests.is_empty() {
                Vec::new()
            } else {
                self.client.layouts(id, requests).map_err(error::remote("metadata"))?
            };
            let mut held = charge.split(0);
            table::retain(&replies, &mut held)?;
            let mut layouts = replies.into_iter();
            for row in &mut rows {
                let Some(step) = row.step.take() else { continue };
                let layout = if step.needed.calls || step.needed.events {
                    layouts.next().expect("one layout per request")
                } else {
                    Some((*step.states.end(), [None, None]))
                };
                if let Some((last, outer)) = layout {
                    row.advance(self, &step, last, &outer, &mut values)?;
                }
            }
        }
        for row in rows {
            row.append(self, batch);
        }
        Ok(())
    }
}

struct Row<'declaration> {
    label: &'static str,
    pallet: &'declaration str,
    name: &'declaration str,
    blocks: RangeInclusive<u32>,
}

fn column<T: ArrayBuilder>(batch: &mut StructBuilder, index: usize) -> &mut T {
    batch.field_builder(index).expect("the builder has the projected field's type")
}

#[derive(Default)]
struct Description<'declaration> {
    docs: &'declaration [String],
    indices: Option<[u8; 2]>,
    arguments: Option<Arguments<'declaration>>,
    result: Option<Word<'declaration>>,
    value: Option<Encoded<'declaration>>,
}

struct Encoded<'declaration> {
    tree: &'declaration Tree,
    definitions: &'declaration [Tree],
    bytes: &'declaration [u8],
}

impl Encoded<'_> {
    fn layout(&self, usage: ValueUse, states: RangeInclusive<u32>) -> Option<LayoutRequest> {
        // An empty list or absent option encodes no element whose outer can change its text.
        let empty = self.bytes == [0]
            && matches!(self.tree, Tree::List { length: None, element: _ } | Tree::Option(_));
        if usage == ValueUse::OnChange && (empty || states.start() == states.end()) {
            return None;
        }
        let needed = References::required(&[self.tree], self.definitions);
        if usage == ValueUse::OnChange && !needed.calls && !needed.events {
            return None;
        }
        let states = if empty { *states.start()..=*states.start() } else { states };
        Some(LayoutRequest { needed, states, usage })
    }
}

impl<'declaration> Description<'declaration> {
    fn new(definition: &'declaration Definition) -> Self {
        match definition {
            Definition::Storage { entry, prefix: _ } => Self {
                docs: &entry.root.docs,
                indices: None,
                arguments: Some(Arguments::Keys(&entry.root.keys)),
                result: Some(Word { tree: &entry.root.value, depth: decode::ARROW }),
                value: entry.root.default_value().map(|bytes| Encoded {
                    tree: &entry.root.value,
                    definitions: &entry.definitions,
                    bytes,
                }),
            },
            Definition::Call(arm) | Definition::Event(arm) | Definition::Error(arm) => Self {
                docs: &arm.root.docs,
                indices: Some(arm.root.indices),
                arguments: Some(Arguments::Members {
                    fields: &arm.root.fields,
                    depth: decode::ARROW,
                }),
                result: None,
                value: None,
            },
            Definition::Constant(item) => Self {
                docs: &item.root.docs,
                indices: None,
                arguments: None,
                result: Some(Word { tree: &item.root.ty, depth: decode::ARROW }),
                value: Some(Encoded {
                    tree: &item.root.ty,
                    definitions: &item.definitions,
                    bytes: &item.root.value,
                }),
            },
            Definition::Api(method) => Self::method(&method.root),
            Definition::View(method) => Self::method(&method.root.0),
            Definition::Extension(_)
            | Definition::Outer(_)
            | Definition::Index(_)
            | Definition::Sources { event: _, signer: _ } => {
                unreachable!("only public declaration kinds have metadata rows")
            }
        }
    }

    fn method(method: &'declaration Method) -> Self {
        Self {
            docs: &method.docs,
            indices: None,
            arguments: Some(Arguments::Parameters(&method.inputs)),
            result: Some(Word { tree: &method.output, depth: decode::ARROW }),
            value: None,
        }
    }
}

struct Pending<'declaration> {
    row: Row<'declaration>,
    description: Description<'declaration>,
    step: Option<LayoutRequest>,
    values: Vec<(u32, String)>,
}

impl<'declaration> Pending<'declaration> {
    fn new(
        scan: &Scan,
        row: Row<'declaration>,
        description: Description<'declaration>,
        states: RangeInclusive<u32>,
    ) -> Self {
        let usage = if scan.schema.column_with_name("value").is_some() && row.matches(scan) {
            ValueUse::Always
        } else {
            ValueUse::OnChange
        };
        let step = description.value.as_ref().and_then(|item| item.layout(usage, states));
        Self { row, description, step, values: Vec::new() }
    }

    fn request(&self) -> Option<LayoutRequest> {
        let step = self.step.as_ref()?;
        let needed = step.needed;
        if !needed.calls && !needed.events {
            return None;
        }
        Some(LayoutRequest { needed, states: step.states.clone(), usage: step.usage })
    }

    fn advance(
        &mut self,
        scan: &Scan,
        step: &LayoutRequest,
        last: u32,
        outer: &[Option<Stored>; 2],
        charge: &mut Charge,
    ) -> Result<()> {
        let item = self.description.value.as_ref().expect("only encoded values need layouts");
        let binding = Binding {
            tree: item.tree,
            definitions: item.definitions,
            outer: outer.each_ref().map(Option::as_ref),
        };
        let block = storage::Rows::first_block(*step.states.start());
        let text = Row::value(&binding, item.bytes, block, &scan.client, &mut charge.split(0))
            .map_err(|failure| {
                failure.context(format!(
                    "{}.{} at blocks {} to {}",
                    self.row.pallet,
                    self.row.name,
                    block,
                    self.row.blocks.end()
                ))
            })?;
        if self.values.last().is_none_or(|(_, previous)| *previous != text) {
            charge.grow(text.capacity()).map_err(error::external("metadata"))?;
            charge.reserve(&mut self.values, 1).map_err(error::external("metadata"))?;
            self.values.push((block, text));
        }
        if last < *step.states.end() {
            self.step = Some(LayoutRequest {
                needed: step.needed,
                states: last + 1..=*step.states.end(),
                usage: ValueUse::Always,
            });
        }
        Ok(())
    }

    fn append(mut self, scan: &Scan, batch: &mut StructBuilder) {
        let mut values = self.values.into_iter();
        let mut value = values.next().map(|(_, text)| text);
        let end = *self.row.blocks.end();
        for (block, text) in values {
            self.row.blocks = *self.row.blocks.start()..=block - 1;
            self.row.append(scan, batch, &self.description, value.as_deref());
            self.row.blocks = block..=end;
            value = Some(text);
        }
        self.row.append(scan, batch, &self.description, value.as_deref());
    }
}

impl Row<'_> {
    fn unread(
        &self,
        scan: &Scan,
        kind: Kind,
        reason: &code::declared::Unread,
        charge: &mut Charge,
    ) -> Result<DataFusionError> {
        let failed = if storage::Rows::post_state(kind) {
            error::declared::failed_post_state
        } else {
            error::declared::failure
        };
        let dot = if self.name.is_empty() { "" } else { "." };
        failed(
            &scan.client,
            *self.blocks.start(),
            &format_args!("{} {}{dot}{}", scan.name, self.pallet, self.name),
            self.label,
            Some(reason),
            charge,
        )
    }

    fn can_match(&self, scan: &Scan) -> bool {
        scan.first.start() <= scan.last.end()
            && preparation::overlap(self.blocks.clone(), &scan.first).is_some()
            && preparation::overlap(self.blocks.clone(), &scan.last).is_some()
    }

    fn matches(&self, scan: &Scan) -> bool {
        scan.first.contains(self.blocks.start()) && scan.last.contains(self.blocks.end())
    }

    fn append(
        &self,
        scan: &Scan,
        batch: &mut StructBuilder,
        description: &Description<'_>,
        value: Option<&str>,
    ) {
        if !self.matches(scan) {
            return;
        }
        let Description { docs, indices, arguments, result, value: _ } = description;
        for (position, field) in scan.schema.fields().iter().enumerate() {
            match field.name().as_str() {
                "first_block" => {
                    column::<UInt32Builder>(batch, position).append_value(*self.blocks.start())
                }
                "last_block" => {
                    column::<UInt32Builder>(batch, position).append_value(*self.blocks.end())
                }
                "pallet_index" => column::<UInt8Builder>(batch, position)
                    .append_option(indices.map(|[pallet, _]| pallet)),
                "index" => column::<UInt8Builder>(batch, position)
                    .append_option(indices.map(|[_, index]| index)),
                "kind" => column::<StringBuilder>(batch, position).append_value(self.label),
                "pallet" => column::<StringBuilder>(batch, position).append_value(self.pallet),
                "name" => column::<StringBuilder>(batch, position).append_value(self.name),
                "arguments" => column::<StringBuilder>(batch, position)
                    .append_option(arguments.as_ref().map(|item| format!("{item}"))),
                "type" => column::<StringBuilder>(batch, position)
                    .append_option(result.as_ref().map(|item| format!("{item}"))),
                "value" => column::<StringBuilder>(batch, position).append_option(value),
                "description" => {
                    column::<StringBuilder>(batch, position).append_value(docs.join("\n"))
                }
                _ => unreachable!("the projection is a subset of metadata fields"),
            }
        }
        batch.append(true);
    }

    fn value(
        binding: &Binding<'_>,
        bytes: &[u8],
        block: u32,
        client: &Arc<Client>,
        charge: &mut Charge,
    ) -> Result<String> {
        let (selection, _owner) = Shape::bound_reserved("value", binding.tree, charge)
            .and_then(|shape| shape.finish(FieldMode::Public))
            .map_err(error::external("metadata"))?;
        let format = crate::tables::format(client);
        let program = Program::declared(binding, &selection.with_ss58(format), charge)
            .map_err(error::external("metadata"))?;
        let mut errors =
            Errors::new(client, crate::errors::ResolutionPoint::Execution, charge.split(0));
        let resolver = Some((block, errors.as_resolver()));
        let (builder, rest) = program
            .decoder(1, charge)
            .and_then(|decoder| decoder.append_with(bytes, resolver, charge))
            .map_err(error::external("metadata"))?;
        if !rest.is_empty() {
            return Err(DataFusionError::Execution(format!(
                "metadata value leaves {} undecoded bytes",
                rest.len()
            )));
        }
        let column = builder.finish(charge).map_err(error::external("metadata"))?;
        Ok(export::value_text(column.value().as_ref(), 0)?)
    }
}

enum Arguments<'declaration> {
    Keys(&'declaration [Tree]),
    Parameters(&'declaration [(String, Tree)]),
    Members { fields: &'declaration Fields, depth: Depth },
}

fn argument(
    index: usize,
    name: fmt::Arguments<'_>,
    word: &Word<'_>,
    output: &mut fmt::Formatter<'_>,
) -> fmt::Result {
    if index != 0 {
        output.write_str(", ")?;
    }
    write!(output, "{name} {word}")
}

impl fmt::Display for Arguments<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Keys(keys) => {
                for (index, key) in keys.iter().enumerate() {
                    argument(
                        index,
                        format_args!("key_{index}"),
                        &Word { tree: key, depth: decode::ARROW },
                        f,
                    )?;
                }
            }
            Self::Parameters(inputs) => {
                for (index, (name, ty)) in inputs.iter().enumerate() {
                    argument(
                        index,
                        format_args!("{name}"),
                        &Word { tree: ty, depth: decode::ARROW },
                        f,
                    )?;
                }
            }
            Self::Members { fields, depth } => {
                for (index, (name, ty)) in fields.iter().enumerate() {
                    match name {
                        Some(name) => argument(
                            index,
                            format_args!("{name}"),
                            &Word { tree: ty, depth: *depth },
                            f,
                        )?,
                        None => argument(
                            index,
                            format_args!("_{index}"),
                            &Word { tree: ty, depth: *depth },
                            f,
                        )?,
                    }
                }
            }
        }
        Ok(())
    }
}

/// The SQL spelling of a declared argument or result, including account leaves.
struct Word<'declaration> {
    tree: &'declaration Tree,
    depth: Depth,
}

impl fmt::Display for Word<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The compiler names a record or enum at the same depth as its body.
        let tree =
            if let Tree::Named { inner, path: _ } = self.tree { inner.as_ref() } else { self.tree };
        let child = self.depth.descend().expect("the declaration fits its column depth");
        match tree {
            Tree::Primitive(primitive) => f.write_str(match primitive {
                TypeDefPrimitive::Bool => "boolean",
                TypeDefPrimitive::Char | TypeDefPrimitive::Str => "text",
                TypeDefPrimitive::U8
                | TypeDefPrimitive::U16
                | TypeDefPrimitive::U32
                | TypeDefPrimitive::U64
                | TypeDefPrimitive::I8
                | TypeDefPrimitive::I16
                | TypeDefPrimitive::I32
                | TypeDefPrimitive::I64 => "integer",
                TypeDefPrimitive::U128 | TypeDefPrimitive::I128 => "decimal(39, 0)",
                TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => "bytes(32)",
            }),
            Tree::Account => f.write_str("account"),
            Tree::ModuleError => f.write_str("struct(pallet text, name text, value text)"),
            Tree::Bytes(None | Some(0)) | Tree::Recursive(_) => f.write_str("bytes"),
            Tree::Bytes(Some(length)) => write!(f, "bytes({length})"),
            Tree::Bits(_) => f.write_str("list of boolean"),
            Tree::List { element, length: None } => {
                write!(f, "list of {}", Self { tree: element, depth: child })
            }
            Tree::List { element, length: Some(length) } => {
                write!(f, "list({length}) of {}", Self { tree: element, depth: child })
            }
            Tree::Named { path: _, inner: _ } => unreachable!("a name wraps a record or enum"),
            Tree::Wrapper { inner, path: _ } | Tree::Compact(inner) => {
                Self { tree: inner, depth: child }.fmt(f)
            }
            Tree::Record(fields) if fields.is_empty() => f.write_str("boolean"),
            Tree::Record(fields) => {
                write!(f, "struct({})", Arguments::Members { fields, depth: child })
            }
            Tree::Option(inner) => write!(f, "option({})", Self { tree: inner, depth: child }),
            Tree::Enum(arms) => {
                f.write_str("enum(")?;
                for (index, arm) in arms.iter().enumerate() {
                    if index != 0 {
                        f.write_str(", ")?;
                    }
                    f.write_str(&arm.name)?;
                    match arm.fields.as_slice() {
                        [] => {}
                        [(None, single)] => write!(f, "({})", Self { tree: single, depth: child })?,
                        [_, ..] => write!(
                            f,
                            "({})",
                            Arguments::Members { fields: &arm.fields, depth: child }
                        )?,
                    }
                }
                f.write_str(")")
            }
            Tree::OuterCall => f.write_str("call"),
            Tree::OuterEvent => f.write_str("event"),
        }
    }
}
