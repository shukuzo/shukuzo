use crate::error::external;
use crate::tables::{Statement, Tables};
use arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{LogicalPlan, TableSource};
use parity_scale_codec::Encode as _;
use serde_json::{Map, Value, json};

use core::fmt::Write as _;
use core::ops::RangeInclusive;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::code;
use shukuzo_store::code::{Run, Selection};
use shukuzo_store::finality::Finalized;
use sp_core::H256;
use sp_core::traits::CallContext;
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) struct Input {
    sources: Vec<Arc<dyn TableSource>>,
    entries: Option<BTreeSet<Entry>>,
    blocks: RangeInclusive<u32>,
    runtime_ids: RuntimeIds,
}

#[derive(Clone, Copy)]
enum RuntimeIds {
    Included,
    Omitted,
}

pub(crate) fn table(
    statement: &Statement,
    plan: LogicalPlan,
    entries: Option<BTreeSet<Entry>>,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    scoped_table(statement, plan, entries, blocks, RuntimeIds::Included)
}

pub(crate) fn raw_table(
    statement: &Statement,
    plan: LogicalPlan,
    entries: Option<BTreeSet<Entry>>,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    scoped_table(statement, plan, entries, blocks, RuntimeIds::Omitted)
}

fn scoped_table(
    statement: &Statement,
    plan: LogicalPlan,
    entries: Option<BTreeSet<Entry>>,
    blocks: RangeInclusive<u32>,
    runtime_ids: RuntimeIds,
) -> Result<ViewTable> {
    let mut sources = Vec::new();
    let _ = plan.apply_with_subqueries(|plan| {
        if let LogicalPlan::TableScan(scan) = plan
            && !sources.iter().any(|source| Arc::ptr_eq(source, &scan.source))
        {
            sources.push(Arc::clone(&scan.source));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let mut inputs = statement.inputs.lock();
    // A view states one scope for all of the sources it contains.
    inputs.retain(|input| {
        !input.sources.iter().all(|input| sources.iter().any(|source| Arc::ptr_eq(input, source)))
    });
    inputs.push(Input { sources, entries, blocks, runtime_ids });
    Ok(ViewTable::new(plan, None))
}

/// The positions of the inputs `plan` scans.
fn scanned(inputs: &[Input], plan: &LogicalPlan) -> Result<Vec<usize>> {
    let mut selected = Vec::new();
    let _ = plan.apply_with_subqueries(|plan| {
        let LogicalPlan::TableScan(scan) = plan else { return Ok(TreeNodeRecursion::Continue) };
        for (index, input) in inputs.iter().enumerate() {
            if !selected.contains(&index)
                && input.sources.iter().any(|source| Arc::ptr_eq(source, &scan.source))
            {
                selected.push(index);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(selected)
}

/// The status of each input `plan` scans, read from the statement's code capture: its block range,
/// requested entries, and the state and execution code identities of each covered run.
pub(crate) async fn read(statement: &Arc<Statement>, plan: &LogicalPlan) -> Result<Vec<Value>> {
    let selected = scanned(&statement.inputs.lock(), plan)?;
    if selected.is_empty() {
        return Ok(Vec::new());
    }
    let statement = Arc::clone(statement);
    if crate::session::control::on_worker() {
        capture(&statement, selected)
    } else {
        SpawnedTask::spawn_blocking(move || capture(&statement, selected))
            .join_unwind()
            .await
            .map_err(|error| DataFusionError::ExecutionJoin(Box::new(error)))?
    }
}

/// The status values of the inputs at the positions `selected`.
fn capture(statement: &Statement, selected: Vec<usize>) -> Result<Vec<Value>> {
    let mut values = Vec::new();
    let inputs = statement.inputs.lock();
    for index in selected {
        let input = inputs.get(index).expect("a scanned position names an input of the statement");
        let blocks = input.blocks.clone();
        let [(state, _state), (execution, _execution)] = match input.runtime_ids {
            RuntimeIds::Included => runtime(statement, &blocks)?,
            RuntimeIds::Omitted => Default::default(),
        };
        values.push(json!({
            "from_block": blocks.start(),
            "to_block": u64::from(*blocks.end()) + 1,
            "requested_entries": input.entries.as_ref().map(entries),
            "state_code": state,
            "execution_code": execution,
        }));
    }
    Ok(values)
}

fn runtime(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
) -> Result<[(Vec<Value>, Charge); 2]> {
    let preparation = statement.preparation()?;
    let external = external("capture query status");
    let state = preparation
        .selected(blocks.clone(), CallContext::Offchain, |run| interval(&run, 0, blocks))
        .map_err(external)?;
    let execution = preparation
        .selected(code::parents(blocks), CallContext::Onchain, |run| interval(&run, 1, blocks))
        .map_err(external)?;
    Ok([state, execution])
}

/// The result schema metadata key stating the result's status as JSON.
pub const STATUS: &str = "shukuzo.status";

/// The chain's SS58 prefix in a result schema.
pub const SS58_FORMAT: &str = "shukuzo.ss58_format";

/// The result schema with the statement status and the chain's account spelling.
pub(crate) fn attach(
    fields: &Schema,
    status: &Value,
    format: Option<sp_core::crypto::Ss58AddressFormat>,
) -> SchemaRef {
    let mut metadata = fields.metadata().clone();
    let _ = metadata.insert(String::from(STATUS), format!("{status}"));
    if let Some(format) = format
        && fields
            .fields()
            .iter()
            .any(|field| field.metadata().contains_key(shukuzo_core::schema::ACCOUNT))
    {
        let _ = metadata.insert(String::from(SS58_FORMAT), format!("{}", u16::from(format)));
    }
    Arc::new(fields.clone().with_metadata(metadata))
}

pub(crate) fn value(tables: &Tables, head: &Finalized, inputs: &[Value]) -> Value {
    json!({
        "head": {"number": head.header().number, "hash": format!("{:x}", head.hash()), "tables_code_hash": tables.code.as_ref().map(|code| format!("{:x}", H256::from(code.hash)))},
        "genesis_hash": format!("{:x}", tables.store.chain().genesis().hash()),
        "binding_hash": format!("{:x}", tables.store.chain().identity(head.header().number).1),
        "finality": {"route": "grandpa", "hard_forks_hash": format!("{:x}", tables.store.chain().hard_forks())},
        "inputs": inputs,
    })
}

/// A code identity, code hash and spec version with its substitution, null where unavailable.
fn code(selected: Option<&Selection>) -> Map<String, Value> {
    Map::from_iter([
        (
            String::from("hash"),
            json!(selected.map(|code| format!("{:x}", H256::from(code.code().hash())))),
        ),
        (
            String::from("spec_version"),
            json!(selected.map(|code| code.code().version().spec_version)),
        ),
        (String::from("substitute_from_block"), json!(selected.and_then(Selection::substitute))),
    ])
}

fn entries(values: &BTreeSet<Entry>) -> Vec<String> {
    let mut encoded = Vec::new();
    for entry in values {
        let mut text = String::new();
        for byte in entry.encode() {
            write!(text, "{byte:02x}").expect("writing to a string does not fail");
        }
        encoded.push(text);
    }
    encoded
}

/// The status of one selected run over the requested blocks.
fn interval(run: &Run, offset: u64, blocks: &RangeInclusive<u32>) -> Option<Value> {
    let from = (u64::from(*run.states.start()) + offset).max(u64::from(*blocks.start()));
    let to = (u64::from(*run.states.end()) + 1 + offset).min(u64::from(*blocks.end()) + 1);
    if from >= to {
        return None;
    }
    let mut value = Map::from_iter([
        (String::from("from_block"), json!(from)),
        (String::from("to_block"), json!(to)),
    ]);
    value.extend(code(run.selection.as_ref()));
    Some(Value::Object(value))
}
