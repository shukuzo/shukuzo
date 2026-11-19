use crate::rpc::{RpcError, RuntimeCalls, memo};
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::{ErrorObjectOwned, Params};
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::{Decode, Encode as _, Error, Input};
use serde::{Deserialize, Serialize};
use sp_core::{Bytes, H256};
use sp_runtime::{OpaqueExtrinsic, Weight};
use std::sync::Arc;

/// Reasons a payment query fails.
#[derive(Debug)]
pub(crate) enum PaymentError {
    /// The query's extrinsic is longer than `u32::MAX` bytes.
    ExtrinsicTooLong {
        /// The SDK's message of the query.
        message: &'static str,
    },
    /// The query's extrinsic does not decode.
    MalformedExtrinsic {
        /// The SDK's message of the query.
        message: &'static str,
        source: Box<Error>,
    },
    /// The query's runtime result does not decode.
    MalformedFee {
        /// The SDK's message of the query.
        message: &'static str,
        source: Box<sp_api::ApiError>,
    },
    /// The query's runtime call failed.
    Query {
        /// The SDK's message of the query.
        message: &'static str,
        source: Arc<sp_blockchain::Error>,
    },
}

impl From<PaymentError> for ErrorObjectOwned {
    fn from(failure: PaymentError) -> Self {
        match failure {
            PaymentError::ExtrinsicTooLong { message } => Self::owned::<()>(2, message, None),
            PaymentError::MalformedExtrinsic { message, source } => {
                Self::owned(2, message, Some(format!("{source:?}")))
            }
            PaymentError::MalformedFee { message, source } => {
                Self::owned(1, message, Some(format!("{source}")))
            }
            PaymentError::Query { message, source } => {
                Self::owned(1, message, Some(format!("{source}")))
            }
        }
    }
}

pub(crate) fn register(calls: RuntimeCalls) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(calls);
    let _ = module.register_async_method("payment_queryInfo", query_info)?;
    let _ = module.register_async_method("payment_queryFeeDetails", query_fee_details)?;
    Ok(module.remove_context())
}

#[derive(Clone, Decode, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DispatchFee {
    weight: Weight,
    class: DispatchClass,
    #[serde(serialize_with = "serialize_balance")]
    partial_fee: u64,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
enum DispatchClass {
    Normal,
    Operational,
    Mandatory,
}

impl Decode for DispatchClass {
    fn decode<I: Input>(input: &mut I) -> Result<Self, Error> {
        match u8::decode(input)? {
            0 => Ok(Self::Normal),
            1 => Ok(Self::Operational),
            2 => Ok(Self::Mandatory),
            _ => Err(Error::from("Could not decode `DispatchClass`, variant doesn't exist")),
        }
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FeeDetails {
    inclusion_fee: Option<InclusionFee>,
}

impl Decode for FeeDetails {
    fn decode<I: Input>(input: &mut I) -> Result<Self, Error> {
        let inclusion_fee = Option::<InclusionFee>::decode(input)
            .map_err(|error| error.chain("Could not decode `FeeDetails.inclusion_fee`"))?;
        let _ =
            u64::decode(input).map_err(|error| error.chain("Could not decode `FeeDetails.tip`"))?;
        Ok(Self { inclusion_fee })
    }
}

#[derive(Clone, Decode, Serialize)]
#[serde(rename_all = "camelCase")]
struct InclusionFee {
    base_fee: u64,
    len_fee: u64,
    adjusted_weight_fee: u64,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's `serialize_with` hands the field over by reference"
)]
fn serialize_balance<S: serde::Serializer>(fee: &u64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(fee)
}

async fn query<R: Decode>(
    calls: &RuntimeCalls,
    extensions: &Extensions,
    encoded_xt: Bytes,
    at: Option<&H256>,
    function: &'static str,
    message: &'static str,
) -> Result<R, RpcError> {
    let Ok(length) = u32::try_from(encoded_xt.len()) else {
        return Err(RpcError::from(PaymentError::ExtrinsicTooLong { message }));
    };
    let extrinsic = OpaqueExtrinsic::decode(&mut &encoded_xt[..])
        .map_err(|source| PaymentError::MalformedExtrinsic { message, source: Box::new(source) })?;
    let answer = calls
        .execute(extensions, String::from(function), Bytes((extrinsic, length).encode()), at)
        .await
        .map_err(|cause| match cause {
            memo::Failure::Execution(source) => {
                RpcError::from(PaymentError::Query { message, source })
            }
            failure @ (memo::Failure::Busy
            | memo::Failure::Exceeded { maximum: _ }
            | memo::Failure::Join(_)) => RpcError::Call(failure),
        })?;
    let bytes = match answer {
        memo::Answer::Bytes(bytes) => bytes,
        // reason: only Core and Metadata calls have rendered code facts; payment calls execute.
        memo::Answer::Rendered(_) => unreachable!("payment runtime APIs return SCALE bytes"),
    };
    match R::decode(&mut &bytes[..]) {
        Ok(decoded) => Ok(decoded),
        Err(error) => {
            let source = sp_api::ApiError::FailedToDecodeReturnValue {
                function,
                error,
                raw: Vec::from(&bytes[..]),
            };
            Err(RpcError::from(PaymentError::MalformedFee { message, source: Box::new(source) }))
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Named {
    #[serde(alias = "encoded_xt")]
    encoded_xt: Bytes,
    #[serde(default)]
    at: Option<H256>,
}

fn arguments(params: &Params<'_>) -> Result<(Bytes, Option<H256>), RpcError> {
    if params.as_str().is_some_and(|text| text.trim_ascii_start().starts_with('{')) {
        let named: Named = params.parse().map_err(Box::new)?;
        return Ok((named.encoded_xt, named.at));
    }
    let mut sequence = params.sequence();
    let encoded_xt = sequence.next().map_err(Box::new)?;
    let at = sequence.optional_next().map_err(Box::new)?;
    Ok((encoded_xt, at))
}

async fn query_info(
    params: Params<'static>,
    calls: Arc<RuntimeCalls>,
    extensions: Extensions,
) -> Result<DispatchFee, RpcError> {
    let (encoded_xt, at) = arguments(&params)?;
    query(
        &calls,
        &extensions,
        encoded_xt,
        at.as_ref(),
        "TransactionPaymentApi_query_info",
        "Unable to query dispatch info.",
    )
    .await
}

async fn query_fee_details(
    params: Params<'static>,
    calls: Arc<RuntimeCalls>,
    extensions: Extensions,
) -> Result<FeeDetails, RpcError> {
    let (encoded_xt, at) = arguments(&params)?;
    query(
        &calls,
        &extensions,
        encoded_xt,
        at.as_ref(),
        "TransactionPaymentApi_query_fee_details",
        "Unable to query fee details.",
    )
    .await
}
