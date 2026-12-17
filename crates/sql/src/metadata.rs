//! The declarations of a pinned chain, one row per uninterrupted run.

use core::fmt;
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
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{FieldMode, Shape};
use shukuzo_core::schema::declaration::{Fields, Tree};
use shukuzo_kernel::limits::Depth;
use shukuzo_store::code::declared::{
    Definition, DefinitionRun, Definitions, Kind, Method, ValueUse,
};
use shukuzo_store::{ReadView, code};

use crate::errors::Errors;
use crate::relation::{self, Exact, Fixed, UpperBound};
use crate::session::execution::reader::Reader;
use crate::{error, export, preparation, session, ss58, storage, table};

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
    pub view: ReadView,
    pub head: u32,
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
        let blocks = 0..=self.head;
        let scan = Scan {
            name: self.name.clone(),
            view: self.view.clone(),
            head: self.head,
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
        Ok(Arc::new(Reader::new(Fixed::Metadata, 0..=self.head, Arc::new(scan), limit)))
    }
}

#[derive(Debug, Clone)]
struct Scan {
    name: TableReference,
    view: ReadView,
    head: u32,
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
            let mut unread = None;
            scan.view
                .visit_runtimes(&(0..=scan.head), &mut workspace, |run, _owner| {
                    if run.resolution.is_err() {
                        unread = Some(*run.blocks.start());
                        return Ok(false);
                    }
                    include(&mut available, code::parents(&run.blocks));
                    Ok(true)
                })
                .map_err(error::external("metadata"))?;
            if let Some(block) = unread {
                return Err(error::declared::failed(
                    &scan.view,
                    block,
                    &scan.name,
                    "metadata",
                    None,
                    &mut workspace,
                )?);
            }
            if let Some(run) = scan
                .view
                .post_state_runtime(scan.head, &mut workspace)
                .map_err(error::external("metadata"))?
            {
                if run.resolution.is_err() {
                    return Err(error::declared::failed_post_state(
                        &scan.view,
                        scan.head,
                        &scan.name,
                        "metadata",
                        None,
                        &mut workspace,
                    )?);
                }
                include(&mut available, scan.head..=scan.head);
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
        let mut batch = StructBuilder::from_fields(self.schema.fields().clone(), 0);
        let values = matches!(kind, Kind::Constant | Kind::Storage);
        let detail = values
            || self.schema.fields().iter().any(|field| {
                matches!(
                    field.name().as_str(),
                    "pallet_index" | "index" | "arguments" | "type" | "description"
                )
            });
        let failed = if storage::Rows::post_state(kind) {
            error::declared::failed_post_state
        } else {
            error::declared::failed
        };
        let through = storage::Rows::through(kind, self.head);
        let mut rows =
            Definitions::try_new(&self.view, kind, through).map_err(error::external("metadata"))?;
        // Bound: each pass reads one name change through the pinned state.
        loop {
            let mut charge = workspace.split(0);
            let Some(run) = rows.next_run(&mut charge).map_err(error::external("metadata"))? else {
                break;
            };
            for window in available {
                let Some(states) = preparation::overlap(run.states().clone(), window) else {
                    continue;
                };
                let (pallet, name) = run.name();
                let dot = if name.is_empty() { "" } else { "." };
                let blocks = if storage::Rows::post_state(kind) {
                    states.clone()
                } else {
                    storage::Rows::first_block(*states.start())
                        ..=states.end().saturating_add(1).min(self.head)
                };
                let row = Row { label, pallet, name, blocks };
                if let Some(reason) = run.reason() {
                    return Err(failed(
                        &self.view,
                        *row.blocks.start(),
                        &format_args!("{} {pallet}{dot}{name}", self.name),
                        label,
                        Some(reason),
                        &mut charge,
                    )?);
                }
                let split = values && states.start() != states.end();
                if !detail {
                    row.append(self, &mut batch, &Description::default(), None);
                } else if row.matches(self) || (split && row.can_match(self)) {
                    row.emit(self, &rows, &run, states, &mut batch, &mut charge.split(0))?;
                }
            }
        }
        Ok(RecordBatch::from(batch.finish()))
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

impl Row<'_> {
    fn emit(
        mut self,
        scan: &Scan,
        rows: &Definitions,
        run: &DefinitionRun,
        states: RangeInclusive<u32>,
        batch: &mut StructBuilder,
        charge: &mut Charge,
    ) -> Result<()> {
        let definition = run.definition(charge).map_err(error::external("metadata"))?;
        let description = Description::new(&definition);
        let Some(item) = &description.value else {
            self.append(scan, batch, &description, None);
            return Ok(());
        };
        let render = scan.schema.column_with_name("value").is_some() && self.matches(scan);
        // An empty list or absent option encodes no element whose outer can change its text.
        let empty = item.bytes == [0]
            && matches!(item.tree, Tree::List { length: None, element: _ } | Tree::Option(_));
        if !render && (empty || states.start() == states.end()) {
            self.append(scan, batch, &description, None);
            return Ok(());
        }
        let mut first = *states.start();
        let mut value: Option<String> = None;
        // Bound: each step advances past a change to an outer used by this value.
        loop {
            let mut scratch = charge.split(0);
            let Some((last, outer)) = rows
                .value_layout(
                    item.tree,
                    item.definitions,
                    &(first..=*states.end()),
                    if render || value.is_some() { ValueUse::Always } else { ValueUse::OnChange },
                    &mut scratch,
                )
                .map_err(error::external("metadata"))?
            else {
                break;
            };
            let binding = Binding {
                tree: item.tree,
                definitions: item.definitions,
                outer: outer.each_ref().map(Option::as_ref),
            };
            let block = storage::Rows::first_block(first);
            let text = Self::value(&binding, item.bytes, block, &scan.view, &mut scratch).map_err(
                |failure| {
                    failure.context(format!(
                        "{}.{} at blocks {} to {}",
                        self.pallet,
                        self.name,
                        block,
                        self.blocks.end()
                    ))
                },
            )?;
            if let Some(previous) = &value
                && previous != &text
            {
                let end = *self.blocks.end();
                self.blocks = *self.blocks.start()..=block - 1;
                self.append(scan, batch, &description, value.as_deref());
                self.blocks = block..=end;
            }
            value = Some(text);
            if last == *states.end() || empty {
                break;
            }
            first = last + 1;
        }
        self.append(scan, batch, &description, value.as_deref());
        Ok(())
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
        view: &ReadView,
        charge: &mut Charge,
    ) -> Result<String> {
        let (selection, _owner) = Shape::bound_reserved("value", binding.tree, charge)
            .and_then(|shape| shape.finish(FieldMode::Public))
            .map_err(error::external("metadata"))?;
        let format = ss58::format(view.store().chain().ss58_format());
        let program = Program::declared(binding, &selection.with_ss58(format), charge)
            .map_err(error::external("metadata"))?;
        let mut errors = Errors::new(
            view.clone(),
            format,
            crate::errors::ResolutionPoint::Execution,
            charge.split(0),
        );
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
