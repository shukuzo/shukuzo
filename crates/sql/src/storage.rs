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
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema;

use crate::tables::Statement;
use crate::{error, history, lookup, relation, status};

mod alignment;
mod declared;
mod entry;
pub(crate) use alignment::{
    Aligned, BodyDeclaration, BodySource, Disagreement, Fold, Projection, bodies, body_fields,
    changed, member_path, runtime,
};
pub(crate) use declared::{Declaration, Declared, Rows, Run, outers, readable, unknown};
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
        let part = KeyPart::bind(
            declared,
            root,
            hasher,
            &ColumnarValue::Scalar(value.clone()),
            KeyUse::Predicate,
            &mut charge,
        )?;
        if !part.append(0, ss58, &mut key, &mut charge)? {
            return Ok(Lookup::Missing);
        }
    }
    Ok(Lookup::Key(key))
}

/// Predicates compare across integer widths. A call must supply a key of the declared type.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyUse {
    Predicate,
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
    argument: Option<(FieldRef, Arc<schema::alignment::FieldOwner>)>,
}

impl KeyPart {
    pub(crate) fn bind(
        declared: &Declaration,
        root: usize,
        hasher: StorageHasher,
        value: &ColumnarValue,
        usage: KeyUse,
        charge: &mut Charge,
    ) -> Result<Self> {
        if !hasher.ends_with_key() {
            let width =
                i32::try_from(hasher.len_excluding_key()).expect("a digest width fits in i32");
            let values = Self::input(value, &DataType::FixedSizeBinary(width), usage, charge)?;
            return Ok(Self { values, reversible: None });
        }
        let name = format!("key_{root}");
        let tree = declared.storage().keys.get(root).expect("each reversible hasher has a key");
        let mut native = schema::alignment::Shape::bound(&name, tree, charge)
            .map_err(error::external("storage key declaration"))?;
        let (field, owner) =
            native.argument().map_err(error::external("storage key declaration"))?;
        let values = if value.data_type().is_nested() {
            value.to_array(1)?
        } else {
            Self::input(value, field.data_type(), usage, charge)?
        };
        let argument = if usage == KeyUse::Argument { Some((field, owner)) } else { None };
        Ok(Self { values, reversible: Some(Reversible { hasher, native, argument }) })
    }

    pub(crate) fn append(
        &self,
        row: usize,
        ss58: Option<shukuzo_core::ss58::Format>,
        key: &mut Vec<u8>,
        charge: &mut Charge,
    ) -> Result<bool> {
        let row = if self.values.len() == 1 { 0 } else { row };
        if (self.values.data_type().is_null() || self.values.is_null(row))
            && self
                .reversible
                .as_ref()
                .and_then(|part| part.argument.as_ref())
                .is_none_or(|(field, _)| !field.is_nullable())
        {
            return Ok(false);
        }
        if let Some(Reversible { hasher, native, argument }) = &self.reversible {
            let mut scratch = charge.split(0);
            let Some(encoded) = native
                .native_literal(self.values.as_ref(), row, ss58, &mut scratch)
                .map_err(error::external("storage key literal"))?
            else {
                if let Some((field, _)) = argument {
                    return Err(error::declared::argument(field));
                }
                return Ok(false);
            };
            charge
                .reserve(key, hasher.len_excluding_key() + encoded.len())
                .map_err(lookup::memory)?;
            shukuzo_core::storage::append_reversible_key(*hasher, &encoded, key)
                .map_err(error::external("storage"))?;
        } else {
            let digest = self.values.as_fixed_size_binary().value(row);
            charge.reserve(key, digest.len()).map_err(lookup::memory)?;
            key.extend_from_slice(digest);
        }
        Ok(true)
    }

    fn input(
        value: &ColumnarValue,
        target: &DataType,
        usage: KeyUse,
        charge: &mut Charge,
    ) -> Result<ArrayRef> {
        let source = value.data_type();
        let integer = relation::is_integer(&source) && relation::is_integer(target);
        let compare = integer && usage != KeyUse::Argument;
        if source == *target || source.is_null() || compare {
            return value.to_array(1);
        }
        let rows = match value {
            ColumnarValue::Array(array) => array.len(),
            ColumnarValue::Scalar(_) => 1,
        };
        let binary = relation::is_binary(&source) && relation::is_binary(target);
        let text = source.is_string() && target.is_string();
        let hex = source.is_string() && matches!(target, DataType::FixedSizeBinary(_));
        let cast = binary || text || integer;
        if !cast && !hex {
            return Err(DataFusionError::Plan(format!(
                "argument cannot convert {source} to {target}"
            )));
        }
        let bytes = if let DataType::FixedSizeBinary(width) = target {
            rows * usize::try_from(*width).expect("a binary width is nonnegative")
        } else if integer {
            rows * target.primitive_width().expect("an integer has a fixed width")
        } else {
            (rows + 1) * size_of::<i32>()
        };
        let copied = if let DataType::FixedSizeBinary(width) = source
            && *target == DataType::Binary
        {
            let present = match value {
                ColumnarValue::Array(array) => rows - array.null_count(),
                ColumnarValue::Scalar(scalar) => usize::from(!scalar.is_null()),
            };
            present * usize::try_from(width).expect("a binary width is nonnegative")
        } else if matches!(target, DataType::Utf8 | DataType::Binary) {
            match value {
                ColumnarValue::Array(array) if source == DataType::Utf8View => {
                    array.as_string_view().total_bytes_len()
                }
                ColumnarValue::Array(array) if source == DataType::BinaryView => {
                    array.as_binary_view().total_bytes_len()
                }
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some(payload))) => payload.len(),
                ColumnarValue::Scalar(ScalarValue::BinaryView(Some(payload))) => payload.len(),
                ColumnarValue::Array(_) | ColumnarValue::Scalar(_) => 0,
            }
        } else {
            0
        };
        charge.grow(bytes + rows.div_ceil(8) + copied).map_err(lookup::memory)?;
        if hex && let DataType::FixedSizeBinary(width) = target {
            let mut scratch = charge.split(0);
            if source != DataType::Utf8View {
                scratch.grow(rows * size_of::<u128>()).map_err(lookup::memory)?;
            }
            return crate::ss58::fixed_hex_operand(core::slice::from_ref(value), *width)?
                .to_array(1);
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
    let mut aligned = alignment::columns(Some(statement), name, from_range, chain, projection)?;
    let mut charge = statement.declaration_charge()?;
    let gap = Rows::gap(&statement.view, blocks, &mut charge)?;
    if let Some(span) = gap {
        aligned.unread(name, span);
    }
    Ok(Arc::new(aligned))
}

/// The columns of a read of `name` at `block`, folding backwards through `block`.
pub(crate) fn point_shape(
    statement: Option<&Statement>,
    name: &TableReference,
    chain: &[Arc<Declaration>],
    block: u32,
) -> Result<Arc<Aligned>> {
    let span = block..=block;
    let columns = alignment::columns(statement, name, &span, chain, &Projection::default())?;
    Ok(Arc::new(columns))
}

/// The columns of `name` through `last`, folding backwards from `last`.
pub(crate) fn chain_shape(
    statement: Option<&Statement>,
    name: &TableReference,
    last: u32,
    chain: &[Arc<Declaration>],
) -> Result<Arc<Aligned>> {
    let blocks = 0..=last;
    let aligned = alignment::columns(statement, name, &blocks, chain, &Projection::default())?;
    Ok(Arc::new(aligned))
}

pub(crate) fn table(
    statement: &Statement,
    block: u32,
    aligned: Arc<Aligned>,
    own: &Arc<Declaration>,
    lookup: Lookup,
) -> Result<ViewTable> {
    let entry = own.entry.clone();
    let plan = if matches!(lookup, Lookup::Missing) {
        let _ = statement
            .view
            .require_point(&statement.tables.head, &entry, block)
            .map_err(error::external("storage"))?;
        crate::table::empty(aligned.fields())?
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
