use crate::{block, runtime, storage};
use arrow::datatypes::SchemaRef;
use datafusion::common::Column;
use datafusion::logical_expr::expr::BinaryExpr;
use datafusion::logical_expr::{Expr, Operator};

/// The column and comparison with the remaining operand, in column-first order.
pub(crate) fn comparison(expr: &BinaryExpr) -> Option<(&Column, Operator, &Expr)> {
    if let Expr::Column(column) = expr.left.as_ref() {
        Some((column, expr.op, expr.right.as_ref()))
    } else if let Expr::Column(column) = expr.right.as_ref() {
        Some((column, expr.op.swap()?, expr.left.as_ref()))
    } else {
        None
    }
}

/// The fixed relations of the default schema whose fields no metadata types, each read per
/// statement; `chains` and `extrinsics` are declared beside them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fixed {
    Blocks,
    State,
    Runtimes,
    RuntimeHistory,
}

impl Fixed {
    pub(crate) const ALL: [Self; 4] =
        [Self::Blocks, Self::State, Self::Runtimes, Self::RuntimeHistory];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Blocks => "blocks",
            Self::State => "state",
            Self::Runtimes => "runtimes",
            Self::RuntimeHistory => "runtime_history",
        }
    }

    pub(crate) fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|fixed| fixed.name() == name)
    }

    pub(crate) fn fields(self) -> SchemaRef {
        match self {
            Self::Blocks => block::fields(),
            Self::State => storage::fields(),
            Self::Runtimes => runtime::fields(),
            Self::RuntimeHistory => runtime::history_fields(),
        }
    }
}
