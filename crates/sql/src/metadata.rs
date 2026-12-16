//! The declarations of a pinned chain, one row per uninterrupted run.

use core::fmt;
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{
    ArrayBuilder, RecordBatch, StringBuilder, StructBuilder, UInt8Builder, UInt32Builder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result, TableReference};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use either::Either;
use scale_info::TypeDefPrimitive;
use shukuzo_core::decode;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::{Fields, Tree};
use shukuzo_kernel::limits::Depth;
use shukuzo_store::ReadView;
use shukuzo_store::code::declared::{Definition, Held, Kind, Method, Resolved};

use crate::errors::Errors;
use crate::relation::Fixed;
use crate::session::execution::reader::{Reader, Source};
use crate::{error, export, ss58, storage, table};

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

#[tonic::async_trait]
impl TableProvider for Metadata {
    fn schema(&self) -> SchemaRef {
        fields()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = match projection {
            Some(indices) => Arc::new(fields().project(indices)?),
            None => fields(),
        };
        let scan =
            Scan { name: self.name.clone(), view: self.view.clone(), head: self.head, schema };
        Ok(Arc::new(Reader::new(
            Source::Fixed(Fixed::Metadata),
            0..=self.head,
            Arc::new(scan),
            limit,
        )))
    }
}

#[derive(Debug, Clone)]
struct Scan {
    name: TableReference,
    view: ReadView,
    head: u32,
    schema: SchemaRef,
}

impl PartitionStream for Scan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let scan = self.clone();
        table::stream("metadata", Arc::clone(&self.schema), ctx, move |pending| {
            let mut workspace = table::charge(Arc::new(pending.new_empty()))?;
            let mut unread = None;
            scan.view
                .visit_runtimes(&(0..=scan.head), &mut workspace, |run, _owner| {
                    if run.resolution.is_err() {
                        unread = Some(*run.blocks.start());
                        return Ok(false);
                    }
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
            if scan
                .view
                .post_state_runtime(scan.head, &mut workspace)
                .map_err(error::external("metadata"))?
                .is_some_and(|run| run.resolution.is_err())
            {
                return Err(error::declared::failed_post_state(
                    &scan.view,
                    scan.head,
                    &scan.name,
                    "metadata",
                    None,
                    &mut workspace,
                )?);
            }
            let head = scan.head;
            let view = scan.view.clone();
            let names = KINDS.into_iter().flat_map(move |kind| pallets(&view, head, &kind));
            Ok(names.map(move |names| scan.batch(names, &mut workspace)))
        })
    }
}

struct Pallet {
    kind: Kind,
    label: &'static str,
    name: String,
    members: BTreeSet<String>,
}

fn pallets(
    view: &ReadView,
    head: u32,
    item: &(Kind, &'static str),
) -> impl Iterator<Item = Result<Pallet>> + use<> {
    let (kind, label) = *item;
    let through = storage::Rows::through(kind, head);
    match view.declared_names(kind, 0..=through) {
        Ok(names) => Either::Left(
            names.into_iter().map(move |(name, members)| Ok(Pallet { kind, label, name, members })),
        ),
        Err(failure) => Either::Right(core::iter::once(Err(error::external("metadata")(failure)))),
    }
}

impl Scan {
    fn batch(&self, names: Result<Pallet>, workspace: &mut Charge) -> Result<RecordBatch> {
        let pallet = names?;
        let mut batch =
            StructBuilder::from_fields(self.schema.fields().clone(), pallet.members.len());
        if pallet.members.is_empty() {
            // Only the family row can explain a pallet with no readable arm names.
            self.member(&pallet, "", &mut batch, &mut workspace.split(0))?;
        }
        for name in &pallet.members {
            self.member(&pallet, name, &mut batch, &mut workspace.split(0))?;
        }
        Ok(RecordBatch::from(batch.finish()))
    }

    fn member(
        &self,
        family: &Pallet,
        name: &str,
        batch: &mut StructBuilder,
        charge: &mut Charge,
    ) -> Result<()> {
        let label = family.label;
        let pallet = family.name.as_str();
        let kind = family.kind;
        let rows = storage::Rows::read(&self.view, kind, pallet, name, self.head, charge)?;
        let through = 0..=self.head;
        let mut runs = rows.typed(&through).peekable();
        // Bound: each pass consumes a run through the session block.
        while let Some((_, blocks, held)) = runs.next() {
            let resolved = match held {
                Held::Typed { declared: Some((resolved, _)), retained: _ } => resolved,
                Held::Typed { declared: None, retained: _ } | Held::Untyped(None) => continue,
                Held::Unread(_) | Held::Untyped(Some(_)) => {
                    let dot = if name.is_empty() { "" } else { "." };
                    let failed = if storage::Rows::post_state(kind) {
                        error::declared::failed_post_state
                    } else {
                        error::declared::failed
                    };
                    return Err(failed(
                        &self.view,
                        *blocks.start(),
                        &format_args!("{} {pallet}{dot}{name}", self.name),
                        label,
                        held.reason(),
                        charge,
                    )?);
                }
            };
            let mut row = Row { label, pallet, name, blocks, resolved };
            // Bound: consume the adjacent runs of the same declaration.
            while let Some((_, more, Held::Typed { declared: Some((other, _)), retained: _ })) =
                runs.peek()
            {
                if other.definition() != resolved.definition() {
                    break;
                }
                // A change to another pallet's arms affects this declaration only if it
                // changes the value decoded from its default or constant.
                if other != resolved
                    && let Some(item) = Description::new(resolved.definition()).value
                    && row.value(&item, &self.view, &mut charge.split(0))?
                        != (Row { label, pallet, name, blocks: more.clone(), resolved: other })
                            .value(&item, &self.view, &mut charge.split(0))?
                {
                    break;
                }
                row.blocks = *row.blocks.start()..=*more.end();
                let _ = runs.next();
            }
            row.append(self, batch, &mut charge.split(0))?;
        }
        Ok(())
    }
}

struct Row<'declaration> {
    label: &'static str,
    pallet: &'declaration str,
    name: &'declaration str,
    blocks: RangeInclusive<u32>,
    resolved: &'declaration Resolved,
}

fn column<T: ArrayBuilder>(batch: &mut StructBuilder, index: usize) -> &mut T {
    batch.field_builder(index).expect("the builder has the projected field's type")
}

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
            Definition::Extension(_) | Definition::Outer(_) | Definition::Index(_) => {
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
    fn append(&self, scan: &Scan, batch: &mut StructBuilder, charge: &mut Charge) -> Result<()> {
        let Description { docs, indices, arguments, result, value } =
            Description::new(self.resolved.definition());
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
                "value" => column::<StringBuilder>(batch, position).append_option(
                    value
                        .as_ref()
                        .map(|item| self.value(item, &scan.view, charge))
                        .transpose()
                        .map_err(|failure| {
                            failure.context(format!(
                                "{}.{} at blocks {} to {}",
                                self.pallet,
                                self.name,
                                self.blocks.start(),
                                self.blocks.end()
                            ))
                        })?,
                ),
                "description" => {
                    column::<StringBuilder>(batch, position).append_value(docs.join("\n"))
                }
                _ => unreachable!("the projection is a subset of metadata fields"),
            }
        }
        batch.append(true);
        Ok(())
    }

    fn value(&self, item: &Encoded<'_>, view: &ReadView, charge: &mut Charge) -> Result<String> {
        let Encoded { tree, definitions, bytes } = *item;
        let binding = self.resolved.bind(tree, definitions).map_err(error::external("metadata"))?;
        let declaration = Declaration::bound_reserved("value", &binding, charge)
            .map_err(error::external("metadata"))?;
        let domain =
            Domain::new_charged(&[declaration], charge).map_err(error::external("metadata"))?;
        let format = ss58::format(view.store().chain().ss58_format());
        let selection = domain.selection().with_ss58(format);
        let program =
            Program::declared(&binding, &selection, charge).map_err(error::external("metadata"))?;
        let mut errors = Errors::new(
            view.clone(),
            format,
            crate::errors::ResolutionPoint::Execution,
            charge.split(0),
        );
        let resolver = Some((*self.blocks.start(), errors.as_resolver()));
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
