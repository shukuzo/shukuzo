//! `variant(value, 'Pallet', 'name')`: one variant of an opaque call or event value, typed on
//! demand. Each row decodes under the declaration its runtime carries, aligned across the
//! declarations the statement reads.

use crate::error::external;
use crate::storage::{self, Disagreement};
use crate::tables::FieldOwners;
use arrow::array::{Array as _, AsArray as _, new_null_array};
use arrow::compute::cast;
use arrow::datatypes::{DataType, FieldRef, Schema, UInt32Type};
use core::ops::RangeInclusive;
use datafusion::common::tree_node::{
    Transformed, TransformedResult as _, TreeNode as _, TreeNodeRecursion,
};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::logical_expr::{
    ColumnarValue, Expr, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, Column};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use shukuzo_core::decode::program::{Binding, Program};
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::{Fields, Tree, Wire};
use shukuzo_store::{ReadView, SeedableRandomState};
use std::collections::HashMap;
use std::sync::Arc;

mod binding;

pub(crate) use binding::{OuterShape, bind};

/// One declared call or event arm together with the reachable outer declarations of its runtime.
pub(crate) struct Arm {
    pub spec: u32,
    pub indices: [u8; 2],
    pub fields: Fields,
    pub definitions: Vec<Tree>,
    pub outer: [Option<Arc<Wire<Tree>>>; 2],
}

/// One execution declaration participating in a statement's opaque argument.
pub(crate) struct Run {
    pub blocks: RangeInclusive<u32>,
    pub arm: Option<Arm>,
}

pub(crate) type Runs = Result<Vec<Run>, Arc<DataFusionError>>;

/// Declarations and projected payload members of one bound argument.
pub(crate) struct Input {
    pub runs: Runs,
    pub path: Option<Vec<String>>,
}

struct Scope {
    inputs: Vec<Input>,
    owners: FieldOwners,
    view: Option<ReadView>,
    outputs: parking_lot::Mutex<HashMap<usize, Arc<Compiled>, SeedableRandomState>>,
}

/// The `variant` function and the declarations participating in its statement.
pub(crate) struct Variant {
    signature: Signature,
    scope: Scope,
    pool: Arc<dyn MemoryPool>,
    ss58: Option<shukuzo_core::ss58::Format>,
    /// The count of decodes that `invoke_with_args` runs.
    #[expect(
        clippy::disallowed_types,
        reason = "the decoding thread adds to the count while the test reads it"
    )]
    decodes: core::sync::atomic::AtomicUsize,
}

struct CompiledRun {
    blocks: RangeInclusive<u32>,
    declared: Option<(u32, [u8; 2], Program)>,
}

struct Compiled {
    field: FieldRef,
    pallet: String,
    name: String,
    runs: Vec<CompiledRun>,
}

impl Compiled {
    fn new(
        pool: &Arc<dyn MemoryPool>,
        ss58: Option<shukuzo_core::ss58::Format>,
        declarations: &[Run],
        pallet: &str,
        name: &str,
        owners: &FieldOwners,
        path: Option<&[String]>,
    ) -> Result<Self> {
        let mut present = Vec::new();
        for run in declarations {
            if let Some(arm) = &run.arm {
                present.push((run, arm));
            }
        }
        if present.is_empty() {
            return Err(refuse(&format!(
                "no runtime of the requested blocks declares {pallet}.{name}"
            )));
        }
        let admitted = MemoryConsumer::new("variant declarations").register(pool);
        let mut charge = crate::table::charge(Arc::new(admitted))?;
        let mut types = Vec::with_capacity(present.len());
        let mut trees = Vec::with_capacity(present.len());
        let mut present_runs = Vec::with_capacity(present.len());
        for &(run, arm) in &present {
            let tree = Tree::Record(arm.fields.clone());
            let binding = Binding {
                tree: &tree,
                definitions: &arm.definitions,
                outer: arm.outer.each_ref().map(Option::as_ref),
            };
            let declaration =
                Declaration::bound("value", binding, &mut charge).map_err(external("variant"))?;
            types.push(declaration);
            trees.push((arm, tree));
            present_runs.push(run);
        }
        let paths: Vec<Vec<String>> = path.map(|path| vec![Vec::from(path)]).unwrap_or_default();
        let domain = match Domain::new_projected_charged(&types, &paths, &mut charge) {
            Ok(domain) => domain,
            Err(error) if error.is_incompatible() => {
                return Err(disagreement(
                    pallet,
                    name,
                    &present_runs,
                    &types,
                    &paths,
                    &mut charge,
                )?);
            }
            Err(error) => return Err(external("variant alignment")(error)),
        };
        let selection = domain.selection().with_ss58(ss58);
        let mut compiled_present = Vec::with_capacity(trees.len());
        for (arm, tree) in &trees {
            let binding = Binding {
                tree,
                definitions: &arm.definitions,
                outer: arm.outer.each_ref().map(Option::as_ref),
            };
            let program = Program::declared(&binding, &selection, &mut charge)
                .map_err(external("variant"))?;
            compiled_present.push((arm.spec, arm.indices, program));
        }
        let mut runs = Vec::with_capacity(declarations.len());
        let mut compiled_iter = compiled_present.into_iter();
        for run in declarations {
            let declared = if run.arm.is_some() { compiled_iter.next() } else { None };
            runs.push(CompiledRun { blocks: run.blocks.clone(), declared });
        }
        let (field, owner) = domain.field_with_owner();
        owners.lock().push(owner);
        Ok(Self {
            field: Arc::new(field.as_ref().clone().with_nullable(true)),
            pallet: String::from(pallet),
            name: String::from(name),
            runs,
        })
    }
}

fn disagreement(
    pallet: &str,
    name: &str,
    runs: &[&Run],
    types: &[Declaration],
    paths: &[Vec<String>],
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<DataFusionError> {
    let Some(Disagreement { before, after, member }) = storage::disagreement(types, paths, charge)?
    else {
        return Ok(refuse("incompatible variant members"));
    };
    let earlier = runs.get(before).expect("the index names a declared variant");
    let later = runs.get(after).expect("the index names a declared variant");
    let earlier_spec = earlier.arm.as_ref().expect("a declared variant holds its arm").spec;
    let later_spec = later.arm.as_ref().expect("a declared variant holds its arm").spec;
    let (before_name, after_name) = Declaration::describe_pair(
        types.get(before).expect("the index names a declaration"),
        types.get(after).expect("the index names a declaration"),
        &member,
        charge,
    )
    .map_err(external("variant alignment"))?;
    Ok(storage::changed(
        &format!("{pallet}.{name}"),
        &member,
        None,
        *later.blocks.start(),
        (earlier_spec, before_name),
        (later_spec, after_name),
    ))
}

impl core::fmt::Debug for Variant {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Variant").finish_non_exhaustive()
    }
}

impl PartialEq for Variant {
    fn eq(&self, other: &Self) -> bool {
        core::ptr::eq(self, other)
    }
}

impl Eq for Variant {}

impl core::hash::Hash for Variant {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl Variant {
    /// Creates the `variant` scalar function, charging decoding to `pool`.
    pub(crate) fn new(
        pool: Arc<dyn MemoryPool>,
        hasher: SeedableRandomState,
        ss58: Option<shukuzo_core::ss58::Format>,
    ) -> Self {
        #[expect(
            clippy::disallowed_types,
            reason = "the counter that the `decodes` field declares"
        )]
        let decodes = core::sync::atomic::AtomicUsize::default();
        Self {
            // reason: coercion would wrap the literal names in casts and hide them from planning.
            signature: Signature::any(3, Volatility::Immutable),
            scope: Scope {
                inputs: Vec::new(),
                owners: FieldOwners::default(),
                view: None,
                outputs: parking_lot::Mutex::new(HashMap::with_hasher(hasher)),
            },
            pool,
            ss58,
            decodes,
        }
    }

    pub(crate) fn scope(
        &mut self,
        inputs: Vec<Input>,
        owners: FieldOwners,
        view: Option<ReadView>,
    ) {
        self.signature = Signature::any(5, Volatility::Immutable);
        let hasher = *self.scope.outputs.get_mut().hasher();
        self.scope = Scope {
            inputs,
            owners,
            view,
            outputs: parking_lot::Mutex::new(HashMap::with_hasher(hasher)),
        };
    }

    fn compiled(&self, input: usize, pallet: &str, name: &str) -> Result<Arc<Compiled>> {
        let scope = &self.scope;
        if let Some(compiled) = scope.outputs.lock().get(&input).cloned() {
            return Ok(compiled);
        }
        let Some(source) = scope.inputs.get(input) else {
            return Err(refuse("the first argument is not a call or event value"));
        };
        let declared =
            source.runs.as_ref().map_err(|error| DataFusionError::Shared(Arc::clone(error)))?;
        let output = Arc::new(Compiled::new(
            &self.pool,
            self.ss58,
            declared,
            pallet,
            name,
            &scope.owners,
            source.path.as_deref(),
        )?);
        let _ = scope.outputs.lock().insert(input, Arc::clone(&output));
        Ok(output)
    }

    /// Counts one decode.
    fn count_decode(&self) {
        // reason: the count is a statistic; no other memory is published through it.
        let _ = self.decodes.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    }

    fn planned(&self, names: &[Option<&ScalarValue>]) -> Result<Arc<Compiled>> {
        let [_, pallet_argument, name_argument, ..] = names else {
            unreachable!("the signature admits three arguments")
        };
        let input = match names.get(3) {
            Some(Some(ScalarValue::Int64(Some(input)))) => {
                usize::try_from(*input).map_err(external("variant input position"))?
            }
            None => 0,
            Some(_) => {
                return Err(DataFusionError::Internal(String::from("variant input position")));
            }
        };
        // Check a pre-bound non-outer refusal before literal checks if the source itself refused.
        if let Some(source) = self.scope.inputs.get(input)
            && let Err(error) = &source.runs
        {
            return Err(DataFusionError::Shared(Arc::clone(error)));
        }
        let (Some(pallet), Some(name)) = (literal(*pallet_argument), literal(*name_argument))
        else {
            return Err(refuse("the pallet and the variant name are string literals"));
        };
        self.compiled(input, &pallet, &name)
    }
}

/// The scalar each argument is, `None` where the argument is an array.
fn scalars(arguments: &[ColumnarValue]) -> Vec<Option<&ScalarValue>> {
    arguments
        .iter()
        .map(|argument| match argument {
            ColumnarValue::Scalar(value) => Some(value),
            ColumnarValue::Array(_) => None,
        })
        .collect()
}

/// A planning refusal of `variant`, stating `message`.
pub(crate) fn refuse(message: &str) -> DataFusionError {
    DataFusionError::Plan(format!("variant: {message}"))
}

/// The text of a string literal argument, `None` where the argument is anything else.
fn literal(value: Option<&ScalarValue>) -> Option<String> {
    match value {
        Some(
            ScalarValue::Utf8(Some(text))
            | ScalarValue::Utf8View(Some(text))
            | ScalarValue::LargeUtf8(Some(text)),
        ) => Some(text.clone()),
        _ => None,
    }
}

impl ScalarUDFImpl for Variant {
    fn name(&self) -> &str {
        "variant"
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        let [input, pallet, name, ..] = args else {
            return Err(refuse("requires three positional arguments"));
        };
        Ok(format!(
            "variant({},{},{})",
            input.schema_name(),
            pallet.schema_name(),
            name.schema_name()
        ))
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Err(DataFusionError::Internal(String::from("variant types its result from its arguments")))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let compiled = self.planned(args.scalar_arguments)?;
        Ok(Arc::clone(&compiled.field))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let names = scalars(&args.args);
        let compiled = self.planned(&names)?;
        let first = args.args.first().expect("the signature admits three arguments");
        let values = first.to_array(args.number_rows)?;
        let values = values.as_struct();
        let encoded_column = values
            .column_by_name("encoded")
            .ok_or_else(|| refuse("the first argument is not a call or event value"))?;
        let encoded = cast(encoded_column, &DataType::BinaryView)?;
        let encoded = encoded.as_binary_view();
        let Some(block_argument) = args.args.get(4) else {
            return Err(DataFusionError::Internal(String::from("variant block")));
        };
        let blocks = cast(&block_argument.to_array(args.number_rows)?, &DataType::UInt32)?;
        let blocks = blocks.as_primitive::<UInt32Type>();

        let mut any_match = false;
        for row in 0..values.len() {
            if values.is_null(row) || encoded.is_null(row) {
                continue;
            }
            let Some(run) = select_run(&compiled.runs, blocks, row)? else { continue };
            let Some((_, indices, _)) = &run.declared else { continue };
            let bytes = encoded.value(row);
            if bytes.starts_with(indices) {
                any_match = true;
                break;
            }
        }
        if !any_match {
            return Ok(ColumnarValue::Array(new_null_array(
                compiled.field.data_type(),
                values.len(),
            )));
        }

        self.count_decode();
        let reservation = Arc::new(MemoryConsumer::new("variant").register(&self.pool));
        let mut charge = crate::table::charge(reservation)?;
        let (_, _, initial) = compiled
            .runs
            .iter()
            .find_map(|run| run.declared.as_ref())
            .expect("a compiled variant has at least one declaring run");
        let mut decoder = initial.decoder(values.len(), &mut charge).map_err(decode_error)?;
        let needs_errors = compiled
            .runs
            .iter()
            .any(|run| run.declared.as_ref().is_some_and(|(_, _, program)| program.uses_errors()));
        let mut errors = if needs_errors {
            self.scope.view.as_ref().map(|view| {
                crate::errors::Errors::new(
                    view.clone(),
                    self.ss58,
                    crate::errors::ResolutionPoint::Execution,
                    charge.split(0),
                )
            })
        } else {
            None
        };
        for row in 0..values.len() {
            if values.is_null(row) || encoded.is_null(row) {
                decoder.append_null(&mut charge).map_err(decode_error)?;
                continue;
            }
            let Some(run) = select_run(&compiled.runs, blocks, row)? else {
                decoder.append_null(&mut charge).map_err(decode_error)?;
                continue;
            };
            let Some((spec, indices, program)) = &run.declared else {
                decoder.append_null(&mut charge).map_err(decode_error)?;
                continue;
            };
            let Some(payload) = encoded.value(row).strip_prefix(indices) else {
                decoder.append_null(&mut charge).map_err(decode_error)?;
                continue;
            };
            let bound = decoder.bind(program, &mut charge).map_err(external("variant"))?;
            let resolver = errors.as_mut().map(|errors| (blocks.value(row), errors.as_resolver()));
            let (next, rest) =
                bound.append_with(payload, resolver, &mut charge).map_err(decode_error)?;
            if !rest.is_empty() {
                return Err(DataFusionError::Execution(format!(
                    "variant: a {}.{} value under spec {spec} at block {} has {} bytes after its fields",
                    compiled.pallet,
                    compiled.name,
                    blocks.value(row),
                    rest.len()
                )));
            }
            decoder = next;
        }
        let column = decoder.finish(&mut charge).map_err(decode_error)?;
        shukuzo_store::schema::output::array(column.value(), charge)
            .map(ColumnarValue::Array)
            .map_err(external("variant"))
    }
}

fn select_run<'runs>(
    runs: &'runs [CompiledRun],
    blocks: &arrow::array::UInt32Array,
    row: usize,
) -> Result<Option<&'runs CompiledRun>> {
    if blocks.is_null(row) {
        return Ok(None);
    }
    let block = blocks.value(row);
    match runs.iter().find(|run| run.blocks.contains(&block)) {
        Some(run) => Ok(Some(run)),
        None => Err(DataFusionError::Execution(format!(
            "variant: block {block} is not declared for these blocks"
        ))),
    }
}

fn decode_error(error: shukuzo_core::decode::DecodeError) -> DataFusionError {
    if let shukuzo_core::decode::DecodeError::Memory(
        shukuzo_core::memory::MemoryError::Reservation(cause),
    ) = error
    {
        return external("variant")(shukuzo_store::StoreError::MemoryAdmission(cause));
    }
    external("variant")(error)
}

type SharedExpr = Arc<dyn PhysicalExpr>;

struct Replacement {
    target: SharedExpr,
    column: SharedExpr,
}

/// Evaluates each repeated unconditional `variant(...)` call in a projection once.
#[derive(Debug)]
pub(crate) struct Share;

impl PhysicalOptimizerRule for Share {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(share_projection).data()
    }

    fn name(&self) -> &str {
        "variant_share"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn share_projection(plan: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
        return Ok(Transformed::no(plan));
    };
    let mut counts: Vec<(SharedExpr, usize)> = Vec::new();
    for item in projection.expr() {
        collect_variants(&item.expr, &mut counts)?;
    }
    let shared: Vec<SharedExpr> = counts
        .into_iter()
        .filter_map(|(expr, count)| if count >= 2 { Some(expr) } else { None })
        .collect();
    if shared.is_empty() {
        return Ok(Transformed::no(plan));
    }
    let input = Arc::clone(projection.input());
    let input_schema = input.schema();
    let mut inner_exprs: Vec<(SharedExpr, String)> =
        Vec::with_capacity(input_schema.fields().len() + shared.len());
    for (index, field) in input_schema.fields().iter().enumerate() {
        inner_exprs.push((Arc::new(Column::new(field.name(), index)), field.name().clone()));
    }
    let mut replacements: Vec<Replacement> = Vec::with_capacity(shared.len());
    let mut suffix: usize = 0;
    for expr in shared {
        let alias = unique_alias(&input_schema, &mut suffix);
        let column: SharedExpr = Arc::new(Column::new(&alias, inner_exprs.len()));
        inner_exprs.push((Arc::clone(&expr), alias));
        replacements.push(Replacement { target: expr, column });
    }
    let mut outer_exprs: Vec<(SharedExpr, String)> = Vec::with_capacity(projection.expr().len());
    for item in projection.expr() {
        let rewritten = replace_variants(Arc::clone(&item.expr), &replacements)?;
        outer_exprs.push((rewritten, item.alias.clone()));
    }
    let inner: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(inner_exprs, input)?);
    let outer: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(outer_exprs, inner)?);
    Ok(Transformed::yes(outer))
}

fn unique_alias(schema: &Schema, suffix: &mut usize) -> String {
    let start = *suffix;
    let end = start + schema.fields().len();
    for candidate in start..=end {
        let name = format!("__variant_{candidate}");
        if schema.index_of(&name).is_err() {
            *suffix = candidate + 1;
            return name;
        }
    }
    unreachable!("a unique alias exists outside the input columns")
}

fn is_call(expr: &SharedExpr) -> bool {
    expr.downcast_ref::<ScalarFunctionExpr>().is_some_and(|call| call.fun().inner().is::<Variant>())
}

fn is_conditional(expr: &SharedExpr) -> bool {
    expr.downcast_ref::<CaseExpr>().is_some()
        || expr
            .downcast_ref::<BinaryExpr>()
            .is_some_and(|binary| matches!(binary.op(), Operator::And | Operator::Or))
}

fn collect_variants(expr: &SharedExpr, counts: &mut Vec<(SharedExpr, usize)>) -> Result<()> {
    let _ = expr.apply(|node| {
        if is_conditional(node) {
            return Ok(TreeNodeRecursion::Jump);
        }
        if is_call(node) {
            match counts.iter_mut().find(|(seen, _)| seen == node) {
                Some((_, count)) => *count += 1,
                None => counts.push((Arc::clone(node), 1)),
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

fn replace_variants(expr: SharedExpr, replacements: &[Replacement]) -> Result<SharedExpr> {
    expr.transform_down(|node| {
        if is_conditional(&node) {
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }
        if let Some(replacement) =
            replacements.iter().find(|entry| entry.target.as_ref() == node.as_ref())
        {
            return Ok(Transformed::new(
                Arc::clone(&replacement.column),
                true,
                TreeNodeRecursion::Jump,
            ));
        }
        Ok(Transformed::no(node))
    })
    .data()
}

#[cfg(test)]
mod tests;
