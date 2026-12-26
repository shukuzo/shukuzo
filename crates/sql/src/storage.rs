use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _};
use arrow::datatypes::{DataType, FieldRef};
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue, TableReference};
use datafusion::logical_expr::ColumnarValue;
use frame_decode::storage::StorageHasher;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema;

use crate::tables::Statement;
use crate::{error, history, relation, status};

mod alignment;
mod declared;
mod entry;
pub(crate) use alignment::{
    Aligned, BodyDeclaration, BodySource, Disagreement, Fold, Projection, bodies, changed,
    envelope_fields, member_path,
};
pub(crate) use declared::{Declaration, Declared, Rows, Run, load_outers, selection, unknown};
pub(crate) use entry::Reader;

#[derive(Clone)]
pub(crate) enum Lookup {
    Scan,
    Missing,
    Key(Vec<u8>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyScope {
    Exact,
    Prefix,
}

pub(crate) fn lookup(
    statement: &Statement,
    declared: &Declaration,
    parts: &[(usize, ScalarValue)],
    scope: KeyScope,
) -> Result<Lookup> {
    let hashers = declared.hashers();
    for (root, value) in parts {
        if let Some(hasher) = hashers.get(*root)
            && !hasher.ends_with_key()
            && !value.is_null()
            && !relation::is_binary(&value.data_type())
            && !value.data_type().is_string()
        {
            return Err(DataFusionError::Plan(format!(
                "{}.key_{root} requires the {hasher:?} digest",
                declared.name
            )));
        }
    }
    let included =
        (0..hashers.len()).take_while(|root| parts.iter().any(|(part, _)| part == root)).count();
    if included == 0 || (scope == KeyScope::Exact && included != hashers.len()) {
        return Ok(Lookup::Scan);
    }
    let ss58 = statement.client.format();
    let mut key = Vec::new();
    for (root, &hasher) in hashers.iter().take(included).enumerate() {
        let (_, value) = parts
            .iter()
            .find(|(part, _)| *part == root)
            .expect("the key lookup identifies every part of the prefix");
        let part = KeyPart::bind(
            declared,
            root,
            hasher,
            &ColumnarValue::Scalar(value.clone()),
            KeyUse::Predicate,
        )?;
        if !part.append(0, ss58, &mut key)? {
            return Ok(Lookup::Missing);
        }
    }
    Ok(Lookup::Key(key))
}

/// Predicates compare across integer widths. A call must supply a key of the declared type.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyUse {
    Predicate,
    /// One of the values a filter admits. Text that spells no account is no key.
    Candidate,
    Argument,
}

/// One key input, bound once for every row using this declaration.
pub(crate) struct KeyPart {
    values: ArrayRef,
    reversible: Option<Reversible>,
}

struct Reversible {
    hasher: StorageHasher,
    native: schema::alignment::Shape,
    usage: KeyUse,
    argument: Option<FieldRef>,
}

impl KeyPart {
    pub(crate) fn bind(
        declared: &Declaration,
        root: usize,
        hasher: StorageHasher,
        value: &ColumnarValue,
        usage: KeyUse,
    ) -> Result<Self> {
        if !hasher.ends_with_key() {
            let width =
                i32::try_from(hasher.len_excluding_key()).expect("a digest width fits in i32");
            let values = Self::input(value, &DataType::FixedSizeBinary(width), usage)?;
            return Ok(Self { values, reversible: None });
        }
        let name = format!("key_{root}");
        let tree = declared.storage().keys.get(root).expect("each reversible hasher has a key");
        let mut native = schema::alignment::Shape::bound(&name, tree, &mut Charge::default())
            .map_err(error::external("storage key declaration"))?;
        let field = native.argument().map_err(error::external("storage key declaration"))?;
        let source = value.data_type();
        let values = if source.is_nested() {
            value.to_array(1)?
        } else if usage == KeyUse::Argument
            && native.is_account(&[])
            && relation::is_binary(&source)
        {
            Self::input(value, &DataType::FixedSizeBinary(crate::ss58::account_len()), usage)?
        } else {
            Self::input(value, field.data_type(), usage)?
        };
        let argument = if usage == KeyUse::Argument { Some(field) } else { None };
        Ok(Self { values, reversible: Some(Reversible { hasher, native, usage, argument }) })
    }

    pub(crate) fn append(
        &self,
        row: usize,
        ss58: Option<shukuzo_core::ss58::Format>,
        key: &mut Vec<u8>,
    ) -> Result<bool> {
        let row = if self.values.len() == 1 { 0 } else { row };
        if (self.values.data_type().is_null() || self.values.is_null(row))
            && self
                .reversible
                .as_ref()
                .and_then(|part| part.argument.as_ref())
                .is_none_or(|field| !field.is_nullable())
        {
            return Ok(false);
        }
        if let Some(Reversible { hasher, native, usage, argument }) = &self.reversible {
            let encoded = match native.native_literal(self.values.as_ref(), row, ss58) {
                Err(schema::alignment::AlignmentError::InvalidAccount {
                    text: _,
                    error: _,
                    format: _,
                }) if *usage == KeyUse::Candidate => None,
                encoded => encoded.map_err(error::external("storage key literal"))?,
            };
            let Some(encoded) = encoded else {
                if let Some(field) = argument {
                    return Err(error::declared::argument(field));
                }
                return Ok(false);
            };
            key.reserve(hasher.len_excluding_key() + encoded.len());
            shukuzo_core::storage::append_reversible_key(*hasher, &encoded, key)
                .map_err(error::external("storage"))?;
        } else {
            let digest = self.values.as_fixed_size_binary().value(row);
            key.reserve(digest.len());
            key.extend_from_slice(digest);
        }
        Ok(true)
    }

    fn input(value: &ColumnarValue, target: &DataType, usage: KeyUse) -> Result<ArrayRef> {
        let source = value.data_type();
        let integer = relation::is_integer(&source) && relation::is_integer(target);
        let compare = integer && usage != KeyUse::Argument;
        if source == *target || source.is_null() || compare {
            return value.to_array(1);
        }
        if source.is_string()
            && let DataType::FixedSizeBinary(width) = target
        {
            let byte_len = usize::try_from(*width).expect("a binary width is nonnegative");
            return crate::ss58::fixed_hex_operand(core::slice::from_ref(value), *width, byte_len)?
                .to_array(1);
        }
        let binary = relation::is_binary(&source) && relation::is_binary(target);
        let text = source.is_string() && target.is_string();
        if !binary && !text && !integer {
            return Err(DataFusionError::Plan(format!(
                "argument cannot convert {source} to {target}"
            )));
        }
        value.cast_to(target, None)?.to_array(1)
    }
}

/// The columns of a changes scan and its first incompatible declaration.
pub(crate) fn align(
    statement: &Statement,
    name: &TableReference,
    from_range: &RangeInclusive<u32>,
    blocks: &RangeInclusive<u32>,
    chain: &[Arc<Declaration>],
    projection: &Projection,
) -> Result<Arc<Aligned>> {
    let mut aligned = alignment::columns(name, from_range, chain, projection)?;
    let gap = Rows::missing(&statement.client, blocks)?;
    if let Some(span) = gap {
        aligned.unread(name, span);
    }
    Ok(Arc::new(aligned))
}

pub(crate) fn shape(
    name: &TableReference,
    blocks: RangeInclusive<u32>,
    chain: &[Arc<Declaration>],
) -> Result<Arc<Aligned>> {
    Ok(Arc::new(alignment::columns(name, &blocks, chain, &Projection::default())?))
}

pub(crate) fn table(
    statement: &Statement,
    block: u32,
    aligned: Arc<Aligned>,
    own: &Arc<Declaration>,
) -> Result<ViewTable> {
    let entry = own.entry.clone();
    let plan = history::point(statement, entry.clone(), block, Arc::clone(own), aligned)?;
    status::table(statement, plan, BTreeSet::from([entry]), block..=block)
}
