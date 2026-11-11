use crate::error::external;
use arrow::array::{Array as _, ArrayRef, AsArray as _, FixedSizeBinaryBuilder, StringBuilder};
use arrow::compute::cast;
use arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr_fn::SimpleScalarUDF;
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Signature, TypeSignature, Volatility};
use sp_core::crypto::{AccountId32, Ss58AddressFormat, Ss58Codec as _};
use std::sync::Arc;

/// The longest SS58 text of a 32-byte account; upstream base58 decoding grows faster than linearly
/// before any length check.
const MAX_TEXT: usize = 50;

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
    Ok((cast(&argument.to_array(1)?, kind)?, shape))
}

/// `output` in the shape of the argument it was computed from.
fn shaped(output: ArrayRef, shape: Shape) -> Result<ColumnarValue> {
    Ok(match shape {
        Shape::Scalar => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
        Shape::Array => ColumnarValue::Array(output),
    })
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
            let Some(format) = format else {
                return Err(DataFusionError::Plan(String::from(
                    "ss58 requires properties.ss58Format in the chain specification",
                )));
            };
            let (input, shape) = argument(arguments, &DataType::BinaryView)?;
            let input = input.as_binary_view();
            let mut output = StringBuilder::with_capacity(input.len(), input.len() * MAX_TEXT);
            for (row, bytes) in input.iter().enumerate() {
                let Some(bytes) = bytes else {
                    output.append_null();
                    continue;
                };
                let Ok(account) = AccountId32::try_from(bytes) else {
                    return Err(DataFusionError::Execution(format!(
                        "ss58 requires a 32-byte account value at batch row {row}"
                    )));
                };
                output.append_value(account.to_ss58check_with_version(format));
            }
            shaped(Arc::new(output.finish()), shape)
        }),
    ))
}

pub(crate) fn decode() -> ScalarUDF {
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
            let input = input.as_string_view();
            let mut output = FixedSizeBinaryBuilder::with_capacity(input.len(), ACCOUNT_LEN);
            for (row, text) in input.iter().enumerate() {
                let Some(text) = text else {
                    output.append_null();
                    continue;
                };
                if text.len() > MAX_TEXT {
                    return Err(DataFusionError::Execution(format!(
                        "from_ss58 AccountId32 exceeds {MAX_TEXT} characters at batch row {row}"
                    )));
                }
                let (account, _) =
                    AccountId32::from_ss58check_with_version(text).map_err(|error| {
                        external("ss58")(error).context(format!("from_ss58 at batch row {row}"))
                    })?;
                output.append_value(AsRef::<[u8]>::as_ref(&account))?;
            }
            shaped(Arc::new(output.finish()), shape)
        }),
    ))
}

#[cfg(test)]
mod tests;
