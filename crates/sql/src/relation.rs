use core::cmp::{max_by, min_by};
use core::ops::Bound;

use arrow::datatypes::SchemaRef;
use datafusion::logical_expr::expr::BinaryExpr;
use datafusion::logical_expr::{Expr, Operator};
use shukuzo_kernel::limits::Depth;

use crate::runtime;

/// The lower and upper bound of a column span.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Span<T> {
    pub low: Bound<T>,
    pub high: Bound<T>,
}

/// Whether a span matches every value of its filter or only a covering hull.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Exact {
    Yes,
    Hull,
}

impl<T: Ord> Span<T> {
    pub(crate) fn intersect(self, other: Self) -> Self {
        Self {
            low: max_by(self.low, other.low, |left, right| low_key(left).cmp(&low_key(right))),
            high: min_by(self.high, other.high, |left, right| high_key(left).cmp(&high_key(right))),
        }
    }

    fn point(value: T) -> Self
    where
        T: Clone,
    {
        Self { low: Bound::Included(value.clone()), high: Bound::Included(value) }
    }

    fn hull(self, other: Self) -> Self {
        Self {
            low: min_by(self.low, other.low, |left, right| low_key(left).cmp(&low_key(right))),
            high: max_by(self.high, other.high, |left, right| high_key(left).cmp(&high_key(right))),
        }
    }
}

/// The comparison in column-first order, including the precision rewrite for time.
fn comparison<'filter>(expr: &'filter BinaryExpr, name: &str) -> Option<(Operator, &'filter Expr)> {
    if column(&expr.left, name) {
        Some((expr.op, &expr.right))
    } else if column(&expr.right, name) {
        Some((expr.op.swap()?, &expr.left))
    } else {
        None
    }
}

fn column(expr: &Expr, name: &str) -> bool {
    if name == "timestamp"
        && let Expr::ScalarFunction(function) = expr
        && function.name() == "to_timestamp_nanos"
    {
        return matches!(function.args.as_slice(), [Expr::Column(column)] if column.name == name);
    }
    matches!(expr, Expr::Column(column) if column.name == name)
}

/// The span of `name` admitted by `filter`, with whether it is exact or a covering hull.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "other expressions stay with DataFusion evaluation"
)]
pub(crate) fn span<'filter, T: Ord + Clone>(
    filter: &'filter Expr,
    name: &str,
    literal: impl Fn(&'filter Expr) -> Option<T> + Copy,
    depth: Depth,
) -> Option<(Span<T>, Exact)> {
    let below = depth.descend()?;
    match filter {
        Expr::BinaryExpr(expr) if expr.op == Operator::And => {
            let (left, left_exact) = span(&expr.left, name, literal, below)?;
            let (right, right_exact) = span(&expr.right, name, literal, below)?;
            Some((left.intersect(right), left_exact.max(right_exact)))
        }
        Expr::BinaryExpr(expr) if expr.op == Operator::Or => {
            let (left, _) = span(&expr.left, name, literal, below)?;
            let (right, _) = span(&expr.right, name, literal, below)?;
            Some((left.hull(right), Exact::Hull))
        }
        Expr::BinaryExpr(expr) => {
            let (op, value) = comparison(expr, name)?;
            let value = literal(value)?;
            let (low, high) = match op {
                Operator::Eq => (Bound::Included(value.clone()), Bound::Included(value)),
                Operator::Lt => (Bound::Unbounded, Bound::Excluded(value)),
                Operator::LtEq => (Bound::Unbounded, Bound::Included(value)),
                Operator::Gt => (Bound::Excluded(value), Bound::Unbounded),
                Operator::GtEq => (Bound::Included(value), Bound::Unbounded),
                _ => return None,
            };
            Some((Span { low, high }, Exact::Yes))
        }
        Expr::Between(expr) if !expr.negated && column(&expr.expr, name) => Some((
            Span {
                low: Bound::Included(literal(&expr.low)?),
                high: Bound::Included(literal(&expr.high)?),
            },
            Exact::Yes,
        )),
        Expr::InList(expr) if !expr.negated && column(&expr.expr, name) => {
            let (first, rest) = expr.list.split_first()?;
            let mut covered = Span::point(literal(first)?);
            for item in rest {
                covered = covered.hull(Span::point(literal(item)?));
            }
            Some((covered, Exact::Hull))
        }
        _ => None,
    }
}

fn low_key<T>(bound: &Bound<T>) -> Option<(&T, bool)> {
    match bound {
        Bound::Unbounded => None,
        Bound::Included(value) => Some((value, false)),
        Bound::Excluded(value) => Some((value, true)),
    }
}

fn high_key<T>(bound: &Bound<T>) -> (bool, Option<(&T, bool)>) {
    match bound {
        Bound::Excluded(value) => (false, Some((value, false))),
        Bound::Included(value) => (false, Some((value, true))),
        Bound::Unbounded => (true, None),
    }
}

/// The fixed relations of the default schema whose fields no metadata types, each read whole
/// per statement; `blocks`, `events`, `chains` and `extrinsics` are declared beside them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fixed {
    Runtimes,
    RuntimeHistory,
}

impl Fixed {
    pub(crate) const ALL: [Self; 2] = [Self::Runtimes, Self::RuntimeHistory];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Runtimes => "runtimes",
            Self::RuntimeHistory => "runtime_history",
        }
    }

    pub(crate) fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|fixed| fixed.name() == name)
    }

    pub(crate) fn fields(self) -> SchemaRef {
        match self {
            Self::Runtimes => runtime::fields(),
            Self::RuntimeHistory => runtime::history_fields(),
        }
    }
}
