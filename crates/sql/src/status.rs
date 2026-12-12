use crate::tables::{Statement, Tables};
use arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::view::ViewTable;
use datafusion::common::Result;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::logical_expr::{LogicalPlan, TableSource};
use parity_scale_codec::Encode as _;
use serde_json::{Value, json};

use core::fmt::Write as _;
use core::ops::RangeInclusive;
use shukuzo_core::merkle::Entry;
use shukuzo_store::finality::Finalized;
use sp_core::H256;
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) struct Input {
    sources: Vec<Arc<dyn TableSource>>,
    entries: Option<BTreeSet<Entry>>,
    blocks: RangeInclusive<u32>,
}

pub(crate) fn table(
    statement: &Statement,
    plan: LogicalPlan,
    entries: Option<BTreeSet<Entry>>,
    blocks: RangeInclusive<u32>,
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
    inputs.push(Input { sources, entries, blocks });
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

/// The status of each input `plan` scans: its block range and requested entries.
pub(crate) fn read(statement: &Statement, plan: &LogicalPlan) -> Result<Vec<Value>> {
    let inputs = statement.inputs.lock();
    let mut values = Vec::new();
    for index in scanned(&inputs, plan)? {
        let input = inputs.get(index).expect("a scanned position names an input of the statement");
        values.push(json!({
            "from_block": input.blocks.start(),
            "to_block": u64::from(*input.blocks.end()) + 1,
            "requested_entries": input.entries.as_ref().map(entries),
        }));
    }
    Ok(values)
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
