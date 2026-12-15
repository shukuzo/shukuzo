use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::{DataType, Field};
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue, TableReference};
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::alignment::Domain;

use crate::error::external;
use crate::tables::Statement;
use crate::{arguments, history, status};

mod alignment;
mod declared;
pub(crate) use alignment::{
    Aligned, BodyDeclaration, Disagreement, bodies, body_fields, changed, disagreement,
};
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
    declared: &Declaration,
    parts: &[(usize, ScalarValue)],
    scope: KeyScope,
) -> Result<Lookup> {
    let hashers = declared.hashers();
    for (root, value) in parts {
        if let Some(hasher) = hashers.get(*root)
            && !hasher.ends_with_key()
            && !value.is_null()
            && !arguments::is_binary(&value.data_type())
            && !value.data_type().is_string()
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
    let allocation = datafusion::execution::memory_pool::MemoryConsumer::new("storage key literal")
        .register(&statement.pool);
    let mut charge = crate::table::charge(Arc::new(allocation))?;
    let ss58 = crate::ss58::format(statement.tables.store.chain().ss58_format());
    let mut key = Vec::new();
    for (root, &hasher) in hashers.iter().take(included).enumerate() {
        let (_, value) = parts
            .iter()
            .find(|(part, _)| *part == root)
            .expect("the key lookup identifies every part of the prefix");
        if value.is_null() {
            return Ok(Lookup::Missing);
        }
        let col_name = format!("key_{root}");
        if !hasher.ends_with_key() {
            let width = hasher.len_excluding_key();
            if let Some(Some(text)) = value.try_as_str() {
                key.extend_from_slice(&crate::ss58::fixed_hex(text, width)?);
                continue;
            }
            let width = i32::try_from(width).expect("a hasher's digest length fits in i32");
            let field = Field::new(&col_name, DataType::FixedSizeBinary(width), false);
            let array = arguments::array(value, &field)?;
            key.extend_from_slice(array.as_fixed_size_binary().value(0));
            continue;
        }
        let Some(tree) = declared.storage().keys.get(root) else {
            return Err(DataFusionError::Internal(format!(
                "missing storage key declaration {col_name} for {name}"
            )));
        };
        let binding = declared.binding(tree)?;
        let key_decl =
            shukuzo_core::schema::alignment::Declaration::bound(&col_name, binding, &mut charge)
                .map_err(external("storage key declaration"))?;
        let domain = Domain::new_charged(core::slice::from_ref(&key_decl), &mut charge)
            .map_err(external("storage key declaration"))?;
        let field = domain.field();
        let array = if value.data_type().is_nested()
            || (arguments::is_integer(&value.data_type())
                && arguments::is_integer(field.data_type()))
        {
            value.to_array()?
        } else if let Some(Some(text)) = value.try_as_str()
            && let DataType::FixedSizeBinary(width) = field.data_type()
        {
            let bytes = crate::ss58::fixed_hex(
                text,
                usize::try_from(*width).expect("fixed binary width is non-negative"),
            )?;
            ScalarValue::FixedSizeBinary(*width, Some(bytes)).to_array()?
        } else {
            arguments::array(value, field)?
        };
        let Some(encoded) = key_decl
            .native_literal(array.as_ref(), 0, ss58, &mut charge)
            .map_err(external("storage key literal"))?
        else {
            return Ok(Lookup::Missing);
        };
        shukuzo_core::storage::append_reversible_key(hasher, &encoded, &mut key)
            .map_err(external("storage"))?;
    }
    Ok(Lookup::Key(key))
}

/// The columns of `name` over `from_range` (filtered to `blocks`), typed by folding backwards from
/// `*from_range.end()` and refusing if `blocks` crosses an incompatible change.
pub(crate) fn align(
    statement: &Statement,
    name: &TableReference,
    from_range: &RangeInclusive<u32>,
    blocks: &RangeInclusive<u32>,
    chain: &[Arc<Declaration>],
    columns: &arguments::Columns,
) -> Result<Arc<Aligned>> {
    Ok(Arc::new(alignment::columns(
        Some(statement),
        name,
        *from_range.end(),
        Some(blocks),
        from_range,
        chain,
        columns,
    )?))
}

/// The columns of a read of `name` at `block`, folding backwards through `block`.
pub(crate) fn point_shape(
    statement: Option<&Statement>,
    name: &TableReference,
    chain: &[Arc<Declaration>],
    block: u32,
) -> Result<Arc<Aligned>> {
    let span = block..=block;
    let columns = alignment::columns(
        statement,
        name,
        block,
        Some(&span),
        &span,
        chain,
        &arguments::Columns::default(),
    )?;
    Ok(Arc::new(columns.at_one_block()))
}

/// The columns of `table_versions(name)` through `last`, folding backwards from `last`; blocks
/// before `compatible_from` are refused at the row.
pub(crate) fn chain_shape(
    statement: &Statement,
    name: &TableReference,
    last: u32,
    chain: &[Arc<Declaration>],
    columns: &arguments::Columns,
) -> Result<Arc<Aligned>> {
    let blocks = 0..=last;
    let aligned = alignment::columns(Some(statement), name, last, None, &blocks, chain, columns)?;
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
    let aligned = point_shape(Some(statement), name, chain, block)?;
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
        history::point(
            statement,
            entry.clone(),
            block,
            Some(Arc::clone(own)),
            Some(aligned),
            prefix,
        )?
    };
    status::table(statement, plan, Some(BTreeSet::from([entry])), block..=block)
}
