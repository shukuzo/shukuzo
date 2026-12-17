use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray as _, FixedSizeBinaryBuilder, StringBuilder};
use arrow::compute;
use arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{BinaryExpr, InList, ScalarFunction};
use datafusion::logical_expr::expr_fn::SimpleScalarUDF;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{
    ColumnarValue, Expr, Operator, ScalarUDF, Signature, TypeSignature, Volatility,
};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator};
use shukuzo_core::ss58::{self, DecodeError, Format};
use sp_core::crypto::Ss58AddressFormat;

use crate::session::arithmetic;

/// The length of an account, in bytes.
const ACCOUNT_LEN: i32 = 32;

/// What an argument was given as.
#[derive(Clone, Copy)]
enum Shape {
    /// One value.
    Scalar,
    /// A column of values.
    Array,
}

/// The single argument as an array of `kind`, and what it was given as.
fn argument(arguments: &[ColumnarValue], kind: &DataType) -> Result<(ArrayRef, Shape)> {
    let [argument] = arguments else {
        return Err(DataFusionError::Internal(String::from("ss58 takes one argument")));
    };
    let shape = match argument {
        ColumnarValue::Scalar(_) => Shape::Scalar,
        ColumnarValue::Array(_) => Shape::Array,
    };
    Ok((compute::cast(&argument.to_array(1)?, kind)?, shape))
}

/// `output` in the shape of the argument it was computed from.
fn shaped(output: ArrayRef, shape: Shape) -> Result<ColumnarValue> {
    Ok(match shape {
        Shape::Scalar => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
        Shape::Array => ColumnarValue::Array(output),
    })
}

pub(crate) fn format(format: Option<Ss58AddressFormat>) -> Option<Format> {
    format.map(|format| Format::bind(format.prefix()).expect("the chain validates its SS58 format"))
}

fn required(value: Option<Ss58AddressFormat>) -> Result<Format> {
    let Some(format) = format(value) else {
        return Err(DataFusionError::Plan(String::from(
            "ss58 requires properties.ss58Format in the chain specification",
        )));
    };
    Ok(format)
}

pub(crate) fn encode(format: Option<Ss58AddressFormat>) -> ScalarUDF {
    ScalarUDF::from(SimpleScalarUDF::new_with_signature(
        "ss58",
        Signature::one_of(
            [
                DataType::Binary,
                DataType::BinaryView,
                DataType::LargeBinary,
                DataType::FixedSizeBinary(ACCOUNT_LEN),
                DataType::Null,
            ]
            .into_iter()
            .map(|kind| TypeSignature::Exact(vec![kind]))
            .collect(),
            Volatility::Immutable,
        ),
        DataType::Utf8,
        Arc::new(move |arguments| {
            let format = required(format)?;
            let (input, shape) = argument(arguments, &DataType::BinaryView)?;
            let input = input.as_binary_view();
            let mut output =
                StringBuilder::with_capacity(input.len(), input.len() * ss58::MAX_TEXT);
            for (row, bytes) in input.iter().enumerate() {
                let Some(bytes) = bytes else {
                    output.append_null();
                    continue;
                };
                let Ok(account) = <&[u8; ss58::ACCOUNT_BYTES]>::try_from(bytes) else {
                    return Err(DataFusionError::Execution(format!(
                        "ss58 requires a 32-byte account value at batch row {row}"
                    )));
                };
                output.append_value(format.encode(account, &mut [0; ss58::MAX_TEXT]));
            }
            shaped(Arc::new(output.finish()), shape)
        }),
    ))
}

pub(crate) fn decode(format: Option<Ss58AddressFormat>) -> ScalarUDF {
    ScalarUDF::from(SimpleScalarUDF::new_with_signature(
        "from_ss58",
        Signature::one_of(
            [DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8, DataType::Null]
                .into_iter()
                .map(|kind| TypeSignature::Exact(vec![kind]))
                .collect(),
            Volatility::Immutable,
        ),
        DataType::FixedSizeBinary(ACCOUNT_LEN),
        Arc::new(move |arguments| {
            let (input, shape) = argument(arguments, &DataType::Utf8View)?;
            shaped(decode_text(input.as_ref(), format)?, shape)
        }),
    ))
}

fn decode_text(input: &dyn Array, format: Option<Ss58AddressFormat>) -> Result<ArrayRef> {
    let format = required(format)?;
    let input = input.as_string_view();
    let mut output = FixedSizeBinaryBuilder::with_capacity(input.len(), ACCOUNT_LEN);
    for (row, text) in input.iter().enumerate() {
        let Some(text) = text else {
            output.append_null();
            continue;
        };
        output.append_value(account(text, Some(row), format)?)?;
    }
    Ok(Arc::new(output.finish()))
}

fn account(text: &str, row: Option<usize>, format: Format) -> Result<[u8; ss58::ACCOUNT_BYTES]> {
    let error = match format.decode(text) {
        Ok(bytes) => return Ok(bytes),
        Err(error) => error,
    };
    if error == DecodeError::TextTooLong {
        return Err(match row {
            Some(row) => DataFusionError::Execution(format!(
                "from_ss58 AccountId32 exceeds {} characters at batch row {row}",
                ss58::MAX_TEXT
            )),
            None => DataFusionError::Plan(error.reason(format.number())),
        });
    }
    let reason = error.reason(format.number());
    Err(DataFusionError::Plan(match row {
        Some(row) => format!("from_ss58 at batch row {row}: '{text}': {reason}"),
        None => format!("from_ss58: '{text}': {reason}"),
    }))
}

/// Parses exact `0x`-prefixed hexadecimal of `width` bytes.
pub(crate) fn fixed_hex(text: &str, width: usize) -> Result<Vec<u8>> {
    let Some(digits) = text.strip_prefix("0x") else {
        return Err(DataFusionError::Plan(format!(
            "fixed binary of {width} bytes requires 0x followed by {} hex digits, got '{text}'",
            width * 2
        )));
    };
    if digits.len() != width * 2 {
        return Err(DataFusionError::Plan(format!(
            "fixed binary of {width} bytes requires 0x followed by {} hex digits, got '{text}'",
            width * 2
        )));
    }
    hex::decode(digits).map_err(|error| {
        DataFusionError::Plan(format!(
            "invalid hex literal '{text}' for {width}-byte fixed binary: {error}"
        ))
    })
}

/// Checks binary literals and converts hex text and parameters compared with `FixedSizeBinary(n)`.
#[derive(Debug)]
pub(crate) struct Comparisons;

const DISTINCT: &str = "IS DISTINCT FROM";
const NOT_DISTINCT: &str = "IS NOT DISTINCT FROM";

pub(crate) fn expressions(
    statement: &mut ast::Statement,
    bindings: &mut crate::call::Bindings<'_>,
) -> Result<Option<(String, String)>> {
    let visited = ast::visit_expressions_mut(statement, |expr| {
        plannable(expr);
        let call = if let ast::Expr::CompoundFieldAccess { root, access_chain } = expr
            && let (ast::Expr::Identifier(owner), Some(ast::AccessExpr::Dot(call))) =
                (root.as_ref(), access_chain.first_mut())
            && let ast::Expr::Function(function) = call
        {
            #[expect(
                clippy::disallowed_methods,
                reason = "zero is a valid insertion point even in an empty name"
            )]
            function.name.0.insert(0, ast::ObjectNamePart::Identifier(owner.clone()));
            core::mem::swap(root.as_mut(), call);
            #[expect(
                clippy::disallowed_methods,
                reason = "first_mut matched the call at position zero"
            )]
            let _ = access_chain.remove(0);
            root.as_mut()
        } else {
            expr
        };
        let ast::Expr::Function(function) = call else {
            return core::ops::ControlFlow::Continue(());
        };
        if let [part] = function.name.0.as_slice() {
            if let Some(ident) = part.as_ident()
                && ident.value.contains('.')
                && let Err(error) = bindings.get(&ident.value)
            {
                return core::ops::ControlFlow::Break(Err(error));
            }
            return core::ops::ControlFlow::Continue(());
        }
        if let [owner, member] = function.name.0.as_slice()
            && let (Some(owner), Some(member)) = (owner.as_ident(), member.as_ident())
        {
            let udf = match bindings.get(&format!("{}.{}", owner.value, member.value)) {
                Ok(udf) => udf,
                Err(error) => return core::ops::ControlFlow::Break(Err(error)),
            };
            let Some(udf) = udf else {
                return core::ops::ControlFlow::Break(Ok(Some((
                    owner.value.clone(),
                    member.value.clone(),
                ))));
            };
            if let ast::FunctionArguments::List(list) = &mut function.args
                && let Err(error) = coordinate(&udf, &mut list.args)
            {
                return core::ops::ControlFlow::Break(Err(error));
            }
        }
        core::ops::ControlFlow::Continue(())
    });
    match visited {
        core::ops::ControlFlow::Continue(()) => Ok(None),
        core::ops::ControlFlow::Break(result) => result,
    }
}

fn coordinate(udf: &ScalarUDF, args: &mut Vec<ast::FunctionArg>) -> Result<()> {
    let arity = crate::call::arity(udf)?;
    let (inputs, coordinate) = match args.as_slice() {
        [inputs @ .., ast::FunctionArg::Named { name, arg: _, operator: _ }]
            if matches!(name.value.as_str(), "block" | "timestamp") =>
        {
            (inputs, Some(name.value.as_str()))
        }
        inputs => (inputs, None),
    };
    if inputs.iter().any(|input| !matches!(input, ast::FunctionArg::Unnamed(_))) {
        return Err(DataFusionError::Plan(format!(
            "{} takes at most one final named argument, block or timestamp.",
            udf.name()
        )));
    }
    if inputs.len() != arity {
        return Err(crate::error::declared::arity(udf.name(), arity));
    }
    if coordinate != Some("timestamp") {
        return Ok(());
    }
    // The engine requires each earlier slot to be filled before a named argument.
    let time = args.pop().expect("the last argument names a timestamp");
    args.push(ast::FunctionArg::Named {
        name: ast::Ident::new("block"),
        operator: ast::FunctionArgOperator::RightArrow,
        arg: ast::FunctionArgExpr::Expr(ast::Expr::Cast {
            kind: ast::CastKind::Cast,
            expr: Box::new(ast::Expr::Value(ast::Value::Null.with_empty_span())),
            data_type: ast::DataType::IntUnsigned(None),
            array: false,
            format: None,
        }),
    });
    args.push(time);
    Ok(())
}

fn plannable(expr: &mut ast::Expr) {
    // DataFusion's expr/value.rs:176 drops the parameter context inside array literals.
    if let ast::Expr::Array(array) = expr {
        let args = core::mem::take(&mut array.elem)
            .into_iter()
            .map(|item| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(item)))
            .collect();
        *expr = ast::Expr::Function(ast::Function {
            name: ast::ObjectName::from(vec![ast::Ident::new("make_array")]),
            uses_odbc_syntax: false,
            parameters: ast::FunctionArguments::None,
            args: ast::FunctionArguments::List(ast::FunctionArgumentList {
                duplicate_treatment: None,
                args,
                clauses: Vec::new(),
            }),
            filter: None,
            null_treatment: None,
            over: None,
            within_group: Vec::new(),
        });
        return;
    }
    if matches!(expr, ast::Expr::IsDistinctFrom(..) | ast::Expr::IsNotDistinctFrom(..)) {
        let written =
            core::mem::replace(expr, ast::Expr::Value(ast::Value::Null.with_empty_span()));
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only the two guarded forms reach this match"
        )]
        let (left, op, right) = match written {
            ast::Expr::IsDistinctFrom(left, right) => (left, DISTINCT, right),
            ast::Expr::IsNotDistinctFrom(left, right) => (left, NOT_DISTINCT, right),
            _ => unreachable!("only a distinct comparison is converted"),
        };
        *expr = ast::Expr::BinaryOp { left, op: BinaryOperator::Custom(String::from(op)), right };
    }
}

impl ExprPlanner for Comparisons {
    fn plan_binary_op(
        &self,
        mut expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only equality and inequality rewrite fixed-binary hex spellings"
        )]
        let op = match &expr.op {
            BinaryOperator::Eq => Operator::Eq,
            BinaryOperator::NotEq => Operator::NotEq,
            BinaryOperator::Spaceship => Operator::IsNotDistinctFrom,
            BinaryOperator::Custom(name) if name == DISTINCT => Operator::IsDistinctFrom,
            BinaryOperator::Custom(name) if name == NOT_DISTINCT => Operator::IsNotDistinctFrom,
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let left = conversion(&expr.left, &expr.right, schema)?;
        let right = conversion(&expr.right, &expr.left, schema)?;
        if left.is_none() && right.is_none() && !matches!(expr.op, BinaryOperator::Custom(_)) {
            return Ok(PlannerResult::Original(expr));
        }
        if let Some(width) = left {
            expr.left = convert(expr.left, width)?;
        }
        if let Some(width) = right {
            expr.right = convert(expr.right, width)?;
        }
        Ok(PlannerResult::Planned(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(expr.left),
            op,
            Box::new(expr.right),
        ))))
    }
}

impl FunctionRewrite for Comparisons {
    fn name(&self) -> &str {
        "fixed_binary_comparisons"
    }

    fn rewrite(
        &self,
        expr: Expr,
        schema: &DFSchema,
        _: &ConfigOptions,
    ) -> Result<Transformed<Expr>> {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "the other upstream expressions are unchanged"
        )]
        match expr {
            Expr::InList(list) => list_rewrite(list, schema),
            other => Ok(Transformed::no(other)),
        }
    }
}

impl Comparisons {
    pub(crate) fn needed(expression: &Expr) -> bool {
        matches!(expression, Expr::InList(_))
    }
}

fn list_rewrite(mut input: InList, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let mut changed = false;
    if convertible(&input.expr, schema)? {
        for value in &input.list {
            if let Some(width) = conversion(&input.expr, value, schema)? {
                *input.expr = convert(*input.expr, width)?;
                changed = true;
            }
        }
    } else {
        for value in &mut input.list {
            if let Some(width) = conversion(value, &input.expr, schema)? {
                let text = core::mem::replace(value, Expr::Literal(ScalarValue::Null, None));
                *value = convert(text, width)?;
                changed = true;
            }
        }
    }
    Ok(Transformed::new(
        Expr::InList(input),
        changed,
        datafusion::common::tree_node::TreeNodeRecursion::Continue,
    ))
}

fn binary_literal(expr: &Expr) -> Option<&[u8]> {
    if let Expr::Literal(
        ScalarValue::Binary(Some(bytes))
        | ScalarValue::LargeBinary(Some(bytes))
        | ScalarValue::BinaryView(Some(bytes)),
        _,
    ) = expr
    {
        return Some(bytes);
    }
    None
}

fn convertible(expr: &Expr, schema: &DFSchema) -> Result<bool> {
    Ok(binary_literal(expr).is_some()
        || matches!(expr, Expr::Placeholder(_))
        || arithmetic::operand_type(expr, schema)?.is_string())
}

fn conversion(expr: &Expr, other: &Expr, schema: &DFSchema) -> Result<Option<i32>> {
    if !convertible(expr, schema)? || matches!(other, Expr::Placeholder(_)) {
        return Ok(None);
    }
    if let DataType::FixedSizeBinary(width) = arithmetic::operand_type(other, schema)?
        && width >= 0_i32
    {
        return Ok(Some(width));
    }
    Ok(None)
}

fn convert(expr: Expr, width: i32) -> Result<Expr> {
    let byte_len = usize::try_from(width).expect("fixed binary width is non-negative");
    if let Some(bytes) = binary_literal(&expr) {
        fixed_width(bytes, byte_len)?;
        return Ok(expr);
    }
    if let Expr::Literal(value, _) = &expr {
        if let Some(Some(text)) = value.try_as_str() {
            let bytes = fixed_hex(text, byte_len)?;
            return Ok(Expr::Literal(ScalarValue::FixedSizeBinary(width, Some(bytes)), None));
        }
        if value.is_null() {
            return Ok(Expr::Literal(ScalarValue::FixedSizeBinary(width, None), None));
        }
    }
    let function = Arc::new(ScalarUDF::from(SimpleScalarUDF::new_with_signature(
        "fixed_binary_hex_operand",
        Signature::any(1, Volatility::Immutable),
        DataType::FixedSizeBinary(width),
        Arc::new(move |arguments| fixed_hex_operand(arguments, width)),
    )));
    Ok(Expr::ScalarFunction(ScalarFunction::new_udf(function, vec![expr])))
}

fn fixed_width(bytes: &[u8], byte_len: usize) -> Result<()> {
    if bytes.len() != byte_len {
        return Err(DataFusionError::Plan(format!(
            "expected {byte_len} bytes for fixed binary comparison, got {}",
            bytes.len()
        )));
    }
    Ok(())
}

pub(crate) fn fixed_hex_operand(arguments: &[ColumnarValue], width: i32) -> Result<ColumnarValue> {
    let [value] = arguments else {
        return Err(DataFusionError::Internal(String::from(
            "fixed binary comparison has one operand",
        )));
    };
    let byte_len = usize::try_from(width).expect("fixed binary width is non-negative");
    if value.data_type().is_string() {
        let (input, shape) = argument(arguments, &DataType::Utf8View)?;
        let input = input.as_string_view();
        let mut output = FixedSizeBinaryBuilder::with_capacity(input.len(), width);
        for text in input.iter() {
            match text {
                Some(text) => output.append_value(fixed_hex(text, byte_len)?)?,
                None => output.append_null(),
            }
        }
        return shaped(Arc::new(output.finish()), shape);
    }
    if value.data_type() == DataType::Null {
        let (input, shape) = argument(arguments, &DataType::FixedSizeBinary(width))?;
        return shaped(input, shape);
    }
    if !crate::relation::is_binary(&value.data_type()) {
        return Err(DataFusionError::Plan(format!(
            "fixed binary comparison requires 0x hex text or bytes, got {}",
            value.data_type()
        )));
    }
    let (input, shape) = argument(arguments, &DataType::BinaryView)?;
    let input = input.as_binary_view();
    let mut output = FixedSizeBinaryBuilder::with_capacity(input.len(), width);
    for bytes in input.iter() {
        match bytes {
            Some(bytes) => {
                fixed_width(bytes, byte_len)?;
                output.append_value(bytes)?;
            }
            None => output.append_null(),
        }
    }
    shaped(Arc::new(output.finish()), shape)
}
