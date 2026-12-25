//! The keys a filter asks a map for.
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, AsArray as _};
use arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Operator};
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, InListExpr, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use shukuzo_core::merkle::Entry;
use shukuzo_core::ss58::Format;

use crate::history::{self, Declared, Typed};
use crate::storage::{Declaration, KeyPart, KeyUse};
use crate::{pruning, relation, session};

/// One read of a map: a whole key, or every key under a prefix.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Target {
    pub key: Vec<u8>,
    pub exact: bool,
}

/// The parts of a key as its hashers store them; none for a part a filter leaves free.
type Parts = Vec<Option<Vec<u8>>>;

/// The reads that hold every row of `entry` that `filter` keeps, in key order and without a key
/// in two of them.
pub(crate) fn targets(
    entry: &Entry,
    typed: Option<&Typed>,
    filter: &Arc<dyn PhysicalExpr>,
    ss58: Option<Format>,
) -> Result<Vec<Target>> {
    let Some(Typed {
        declared: Declared::Storage(declared),
        aligned: Some(aligned),
        prefix,
        keys: sought,
        removed: _,
    }) = typed
    else {
        let prefix = typed.map(|typed| typed.prefix.as_slice()).unwrap_or(&[]);
        return Ok(vec![Target { key: history::slot(entry, prefix), exact: false }]);
    };
    let fields = aligned.fields();
    let keys = pruning::folded(
        filter,
        |expr| {
            listed(expr, declared, ss58, |column, value| {
                let key = fields.field_with_name(column.name()).ok()?.data_type();
                let integers = relation::is_integer(key) && relation::is_integer(value);
                let texts = key.is_string() && value.is_string();
                if key == value || integers || texts {
                    column.name().strip_prefix("key_")?.parse().ok()
                } else {
                    None
                }
            })
        },
        merged,
    )?;
    let keys = match keys {
        Some(keys) => keys,
        None => vec![vec![None; declared.hasher_count()]],
    };
    let mut targets = Vec::with_capacity(keys.len());
    for parts in keys {
        let mut leading = prefix.clone();
        let mut exact = true;
        // reason: the prefix holds the parts that equalities fix.
        for part in parts.into_iter().skip(sought.len()) {
            let Some(part) = part else {
                exact = false;
                break;
            };
            leading.extend(part);
        }
        targets.push(Target { key: history::slot(entry, &leading), exact });
    }
    targets.sort_unstable();
    targets.dedup_by(|next, kept| next.key.starts_with(&kept.key));
    Ok(targets)
}

/// The keys an equality or a list of literals names; none for any other expression.
fn listed<Paired: Fn(&Column, &DataType) -> Option<usize>>(
    expr: &Arc<dyn PhysicalExpr>,
    declared: &Declaration,
    ss58: Option<Format>,
    paired: Paired,
) -> Result<Option<Vec<Parts>>> {
    let (operand, literals) = if let Some(list) = expr.downcast_ref::<InListExpr>()
        && !list.negated()
    {
        (list.expr(), list.list())
    } else if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && *binary.op() == Operator::Eq
    {
        if binary.left().is::<Literal>() {
            (binary.right(), core::slice::from_ref(binary.left()))
        } else {
            (binary.left(), core::slice::from_ref(binary.right()))
        }
    } else {
        return Ok(None);
    };
    let values: Option<Vec<ScalarValue>> = literals
        .iter()
        .map(|literal| literal.downcast_ref().map(Literal::value).cloned())
        .collect();
    let Some(mut values) = values else { return Ok(None) };
    // reason: NULL equals no key.
    values.retain(|value| !value.is_null());
    if values.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let rows = values.len();
    let values = ScalarValue::iter_to_array(values)?;
    // reason: a join on several columns lists its build rows as one struct of them.
    let (operands, columns): (&[Arc<dyn PhysicalExpr>], &[ArrayRef]) =
        match operand.downcast_ref::<ScalarFunctionExpr>() {
            Some(function) if function.name() == "struct" => {
                (function.args(), values.as_struct().columns())
            }
            _ => (core::slice::from_ref(operand), core::slice::from_ref(&values)),
        };
    let hashers = declared.hashers();
    let mut bound = Vec::new();
    // reason: the struct has a column for each of its operands.
    for (member, column) in operands.iter().zip(columns) {
        // reason: a cast between two types `paired` accepts keeps distinct keys distinct.
        let member = member.downcast_ref::<CastExpr>().map(CastExpr::expr).unwrap_or(member);
        let Some(key) = member.downcast_ref() else { continue };
        let Some(root) = paired(key, column.data_type()) else { continue };
        let Some(&hasher) = hashers.get(root) else { continue };
        let value = ColumnarValue::Array(Arc::clone(column));
        let part = KeyPart::bind(declared, root, hasher, &value, KeyUse::Candidate)?;
        bound.push((root, column, part));
    }
    if bound.is_empty() {
        return Ok(None);
    }
    let mut keys = Vec::with_capacity(rows);
    'rows: for row in 0..rows {
        let mut parts = vec![None; hashers.len()];
        for (root, column, part) in &bound {
            // reason: whether NULL members of two structs are equal is the join's to say.
            if column.is_null(row) {
                continue;
            }
            let mut encoded = Vec::new();
            if !part.append(row, ss58, &mut encoded)? {
                continue 'rows;
            }
            *parts.get_mut(*root).expect("a bound part has a hasher") = Some(encoded);
        }
        keys.push(parts);
    }
    Ok(Some(keys))
}

/// The keys that both sides name, or that either does.
fn merged(op: Operator, mut left: Vec<Parts>, right: Vec<Parts>) -> Vec<Parts> {
    if op == Operator::Or {
        left.extend(right);
        return left;
    }
    if left.len().saturating_mul(right.len()) > session::JOIN_INLIST_MAX_VALUES {
        return if left.len() <= right.len() { left } else { right };
    }
    let mut both = Vec::new();
    for one in &left {
        for other in &right {
            both.extend(joined(one, other));
        }
    }
    both
}

/// The key that has the parts of both; none when they differ in one.
fn joined(one: &Parts, other: &Parts) -> Option<Parts> {
    let mut parts = Vec::with_capacity(one.len());
    // reason: each side has a part for every hasher of the map.
    for part in one.iter().zip(other) {
        parts.push(match part {
            (Some(left), Some(right)) if left != right => return None,
            (Some(known), _) | (None, Some(known)) => Some(known.clone()),
            (None, None) => None,
        });
    }
    Some(parts)
}
