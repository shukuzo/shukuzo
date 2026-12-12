use crate::error::external;
use crate::tables::Statement;
use crate::{arguments, history, status};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use core::ops::RangeInclusive;
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue, TableReference};
use shukuzo_core::merkle::Entry;
use shukuzo_store::schema::Storage;
use std::collections::BTreeSet;
use std::sync::Arc;

mod alignment;
mod declared;
pub(crate) use alignment::Aligned;
pub(crate) use declared::{Declaration, Declared, Rows, Run};

#[derive(Clone)]
pub(crate) enum Lookup {
    Scan,
    Missing,
    Key(Vec<u8>),
}

impl Lookup {
    pub(crate) const fn is_key(&self) -> bool {
        !matches!(self, Self::Scan)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyScope {
    Exact,
    Prefix,
}

pub(crate) fn lookup(
    statement: &Statement,
    name: &TableReference,
    storage: &Storage,
    parts: &[(usize, ScalarValue)],
    scope: KeyScope,
) -> Result<Lookup> {
    let hashers = storage.hashers();
    for (root, value) in parts {
        if let Some(hasher) = hashers.get(*root)
            && !hasher.ends_with_key()
            && !value.is_null()
            && !arguments::is_binary(&value.data_type())
        {
            return Err(DataFusionError::Plan(format!(
                "{name}.key_{root} requires the {hasher:?} digest"
            )));
        }
    }
    let included =
        (0..hashers.len()).take_while(|root| parts.iter().any(|(part, _)| part == root)).count();
    if included == 0 || (scope == KeyScope::Exact && included != hashers.len()) {
        return Ok(Lookup::Scan);
    }
    let fields = storage.fields();
    let mut key = Vec::new();
    for (root, &hasher) in hashers.iter().take(included).enumerate() {
        let (_, value) = parts
            .iter()
            .find(|(part, _)| *part == root)
            .expect("the key lookup identifies every part of the prefix");
        if value.is_null() {
            return Ok(Lookup::Missing);
        }
        let field = fields.field(root);
        if value.data_type().is_nested() && hasher.ends_with_key() {
            let Some(encoded) = nested_key(statement, storage, root, value)? else {
                return Ok(Lookup::Missing);
            };
            shukuzo_core::storage::append_reversible_key(hasher, &encoded, &mut key)
                .map_err(external("storage"))?;
            continue;
        }
        let array = if let Some(Some(text)) = value.try_as_str()
            && field.metadata().contains_key(shukuzo_core::schema::ACCOUNT)
        {
            let account = crate::ss58::account(text, 0)?;
            ScalarValue::FixedSizeBinary(32, Some(Vec::from(AsRef::<[u8]>::as_ref(&account))))
                .to_array()?
        } else {
            arguments::key_array(value, field)?
        };
        if array.is_null(0) {
            return Ok(Lookup::Missing);
        }
        let bytes = shukuzo_core::storage::key(hasher, storage.types(), root, array.as_ref())
            .and_then(|encode| encode.row(0))
            .map_err(external("storage"))?;
        key.extend_from_slice(&bytes);
    }
    Ok(Lookup::Key(key))
}

fn nested_key(
    statement: &Statement,
    storage: &Storage,
    root: usize,
    value: &ScalarValue,
) -> Result<Option<Vec<u8>>> {
    let allocation = datafusion::execution::memory_pool::MemoryConsumer::new("storage key literal")
        .register(&statement.pool);
    let mut charge = crate::table::charge(Arc::new(allocation))?;
    let declaration = shukuzo_core::schema::alignment::Declaration::new_charged(
        storage.types(),
        root,
        &mut charge,
    )
    .map_err(external("storage key declaration"))?;
    let array = value.to_array()?;
    declaration
        .native_literal(array.as_ref(), 0, &mut charge)
        .map_err(external("storage key literal"))
}

/// The columns of `name` over `blocks`, each typed by every declaration of the chain, or by the
/// range's own where those disagree.
pub(crate) fn align(
    statement: &Statement,
    name: &TableReference,
    blocks: &RangeInclusive<u32>,
    chain: &[Arc<Declaration>],
    runs: &[Run],
    columns: &arguments::Columns,
) -> Result<Arc<Aligned>> {
    let mut ordered: Vec<_> = runs.iter().collect();
    ordered.sort_unstable_by_key(|run| run.declared.first);
    let keys: Vec<_> = ordered.iter().map(|run| declaration(&run.declared)).collect();
    let values: Vec<_> = ordered
        .iter()
        .filter(|run| run.removed.is_none())
        .map(|run| declaration(&run.declared))
        .collect();
    let values = if values.is_empty() { &keys } else { &values };
    let chain: Vec<_> = chain.iter().map(|declared| declaration(declared)).collect();
    Ok(Arc::new(alignment::columns(Some(statement), name, blocks, &chain, &keys, values, columns)?))
}

fn declaration(declared: &Declaration) -> (u32, u32, Arc<Storage>) {
    (declared.first, declared.spec, Arc::clone(&declared.storage))
}

pub(crate) use alignment::{
    BodyDeclaration, Disagreement, bodies, changed, describe, describe_field, disagreement,
};

/// The columns of a read of `name` at `block`, where `own` types its rows.
pub(crate) fn point_shape(
    statement: Option<&Statement>,
    name: &TableReference,
    chain: &[Arc<Declaration>],
    own: &Declaration,
    block: u32,
) -> Result<Arc<Aligned>> {
    let own = [(block, own.spec, Arc::clone(&own.storage))];
    let chain: Vec<_> = chain.iter().map(|declared| declaration(declared)).collect();
    let columns = alignment::columns(
        statement,
        name,
        &(block..=block),
        &chain,
        &own,
        &own,
        &arguments::Columns::default(),
    )?;
    Ok(Arc::new(columns.at_one_block()))
}

/// The columns of a read of `name` at any one block through `last`, each used column typed by
/// every declaration of `chain`.
pub(crate) fn chain_shape(
    statement: &Statement,
    name: &TableReference,
    last: u32,
    chain: &[Arc<Declaration>],
    columns: &arguments::Columns,
) -> Result<Arc<Aligned>> {
    let chain: Vec<_> = chain.iter().map(|declared| declaration(declared)).collect();
    let blocks = 0..=last;
    let aligned =
        alignment::columns(Some(statement), name, &blocks, &chain, &chain, &chain, columns)?;
    Ok(Arc::new(aligned.at_one_block()))
}

pub(crate) fn table(
    statement: &Statement,
    name: &TableReference,
    block: u32,
    chain: &[Arc<Declaration>],
    own: &Arc<Declaration>,
    lookup: Lookup,
) -> Result<ViewTable> {
    let entry = own.entry.clone();
    let aligned = point_shape(Some(statement), name, chain, own, block)?;
    let plan = if matches!(lookup, Lookup::Missing) {
        let _ = statement
            .view
            .require_point(&statement.tables.head, &entry, block)
            .map_err(external("storage"))?;
        crate::table::empty(crate::table::views(&aligned.fields()))?
    } else {
        let prefix = match lookup {
            Lookup::Key(suffix) => {
                let Entry::Main(key) = &entry else {
                    unreachable!("typed pallet storage is in the main trie");
                };
                Some([key.bytes(), suffix.as_slice()].concat())
            }
            Lookup::Scan | Lookup::Missing => None,
        };
        let declared = Some((own.metadata(&statement.tables.store)?, Arc::clone(&own.storage)));
        history::point(statement, entry.clone(), block, declared, Some(aligned), prefix)?
    };
    status::table(statement, plan, Some(BTreeSet::from([entry])), block..=block)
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
