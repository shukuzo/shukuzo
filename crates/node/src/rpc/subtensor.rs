use std::fmt;
use std::sync::Arc;

use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::{ErrorObjectOwned, Params};
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::{Decode as _, Encode as _};
use serde::Serialize;
use serde::de::{Error as _, IgnoredAny, MapAccess, Visitor};
use serde::ser::SerializeSeq as _;
use sp_core::H256;
use sp_core::crypto::AccountId32;

use crate::rpc::{RpcError, RuntimeCalls, answer, memo};

#[cfg(test)]
mod tests;

struct Method {
    name: &'static str,
    api: &'static str,
    parameters: &'static [Parameter],
    result: ResultEncoding,
    error: &'static str,
}

enum ResultEncoding {
    Bytes,
    U64,
    OptionU16,
    SubnetPrices,
}

#[derive(Clone)]
enum Answer {
    Bytes(bytes::Bytes),
    U64(u64),
    OptionU16(Option<u16>),
    SubnetPrices(Vec<(u16, u64)>),
}

#[derive(Serialize)]
struct Price<'values> {
    netuid: &'values u16,
    price: &'values u64,
}

struct Parameter {
    name: &'static str,
    kind: Kind,
}

enum Kind {
    U8,
    U16,
    U64,
    AccountId32,
    /// An account's SCALE bytes as a JSON array, decoded once every parameter is read.
    AccountBytes,
    U16List,
}

enum Argument {
    U8(u8),
    U16(u16),
    U64(u64),
    AccountId32(AccountId32),
    AccountBytes(Vec<u8>),
    U16List(Vec<u16>),
}

const HOTKEY: Parameter = Parameter { name: "hotkey", kind: Kind::AccountId32 };
const COLDKEY: Parameter = Parameter { name: "coldkey", kind: Kind::AccountId32 };
const NETUID: Parameter = Parameter { name: "netuid", kind: Kind::U16 };
const UID: Parameter = Parameter { name: "uid", kind: Kind::U16 };
const MECID: Parameter = Parameter { name: "mecid", kind: Kind::U8 };
const METAGRAPH_INDEX: Parameter = Parameter { name: "metagraph_index", kind: Kind::U16List };

const METHODS: &[Method] = &[
    Method {
        name: "subnetInfo_getBlockEmission",
        api: "SubnetInfoRuntimeApi_get_block_emission",
        parameters: &[],
        result: ResultEncoding::U64,
        error: "Unable to get block emission",
    },
    Method {
        name: "subnetInfo_getLockCost",
        api: "SubnetRegistrationRuntimeApi_get_network_registration_cost",
        parameters: &[],
        result: ResultEncoding::U64,
        error: "Unable to get subnet lock cost",
    },
    Method {
        name: "betaBasket_getStakerOwed",
        api: "BetaBasketRuntimeApi_get_root_basket_owed",
        parameters: &[COLDKEY],
        result: ResultEncoding::U64,
        error: "Unable to get root basket owed",
    },
    Method {
        name: "betaBasket_getStakerValidatorOwed",
        api: "BetaBasketRuntimeApi_get_basket_payout",
        parameters: &[HOTKEY, COLDKEY],
        result: ResultEncoding::U64,
        error: "Unable to get staker validator owed",
    },
    Method {
        name: "betaBasket_getValidatorNav",
        api: "BetaBasketRuntimeApi_get_validator_basket_nav",
        parameters: &[HOTKEY],
        result: ResultEncoding::U64,
        error: "Unable to get validator basket NAV",
    },
    Method {
        name: "betaBasket_getTotalNav",
        api: "BetaBasketRuntimeApi_get_root_basket_total_nav",
        parameters: &[],
        result: ResultEncoding::U64,
        error: "Unable to get total basket NAV",
    },
    Method {
        name: "swap_currentAlphaPrice",
        api: "SwapRuntimeApi_current_alpha_price",
        parameters: &[NETUID],
        result: ResultEncoding::U64,
        error: "Unable to get current alpha price",
    },
    Method {
        name: "subnetInfo_getSubnetToPrune",
        api: "SubnetInfoRuntimeApi_get_subnet_to_prune",
        parameters: &[],
        result: ResultEncoding::OptionU16,
        error: "Unable to get subnet to prune",
    },
    Method {
        name: "swap_currentAlphaPriceAll",
        api: "SwapRuntimeApi_current_alpha_price_all",
        parameters: &[],
        result: ResultEncoding::SubnetPrices,
        error: "Unable to get all current alpha prices",
    },
    Method {
        name: "subnetInfo_getSubnetAccountId",
        api: "SubnetInfoRuntimeApi_get_subnet_account_id",
        parameters: &[NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get subnet account ID",
    },
    Method {
        name: "subnetInfo_getColdkeyAutoStakeHotkey",
        api: "SubnetInfoRuntimeApi_get_coldkey_auto_stake_hotkey",
        parameters: &[COLDKEY, NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get coldkey auto stake hotkey",
    },
    Method {
        name: "swap_simSwapTaoForAlpha",
        api: "SwapRuntimeApi_sim_swap_tao_for_alpha",
        parameters: &[NETUID, Parameter { name: "tao", kind: Kind::U64 }],
        result: ResultEncoding::Bytes,
        error: "Unable to simulate tao -> alpha swap",
    },
    Method {
        name: "swap_simSwapAlphaForTao",
        api: "SwapRuntimeApi_sim_swap_alpha_for_tao",
        parameters: &[NETUID, Parameter { name: "alpha", kind: Kind::U64 }],
        result: ResultEncoding::Bytes,
        error: "Unable to simulate alpha -> tao swap",
    },
    Method {
        name: "stakeInfo_getColdkeyLock",
        api: "StakeInfoRuntimeApi_get_coldkey_lock",
        parameters: &[COLDKEY, NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get coldkey lock",
    },
    Method {
        name: "betaBasket_getValidatorBasket",
        api: "BetaBasketRuntimeApi_get_validator_basket",
        parameters: &[HOTKEY],
        result: ResultEncoding::Bytes,
        error: "Unable to get validator basket",
    },
    Method {
        name: "betaBasket_getValidatorSummary",
        api: "BetaBasketRuntimeApi_get_validator_basket_summary",
        parameters: &[HOTKEY],
        result: ResultEncoding::Bytes,
        error: "Unable to get validator basket summary",
    },
    Method {
        name: "betaBasket_getAllBaskets",
        api: "BetaBasketRuntimeApi_get_all_validator_baskets",
        parameters: &[],
        result: ResultEncoding::Bytes,
        error: "Unable to get all validator baskets",
    },
    Method {
        name: "betaBasket_getStakerPositions",
        api: "BetaBasketRuntimeApi_get_root_basket_positions",
        parameters: &[COLDKEY],
        result: ResultEncoding::Bytes,
        error: "Unable to get root basket positions",
    },
    Method {
        name: "neuronInfo_getNeuronsLite",
        api: "NeuronInfoRuntimeApi_get_neurons_lite",
        parameters: &[NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get neurons lite info",
    },
    Method {
        name: "neuronInfo_getNeuronLite",
        api: "NeuronInfoRuntimeApi_get_neuron_lite",
        parameters: &[NETUID, UID],
        result: ResultEncoding::Bytes,
        error: "Unable to get neurons lite info",
    },
    Method {
        name: "neuronInfo_getNeurons",
        api: "NeuronInfoRuntimeApi_get_neurons",
        parameters: &[NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get neurons info",
    },
    Method {
        name: "neuronInfo_getNeuron",
        api: "NeuronInfoRuntimeApi_get_neuron",
        parameters: &[NETUID, UID],
        result: ResultEncoding::Bytes,
        error: "Unable to get neuron info",
    },
    Method {
        name: "subnetInfo_getSubnetInfo",
        api: "SubnetInfoRuntimeApi_get_subnet_info",
        parameters: &[NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get subnet info",
    },
    Method {
        name: "subnetInfo_getSubnetsInfo",
        api: "SubnetInfoRuntimeApi_get_subnets_info",
        parameters: &[],
        result: ResultEncoding::Bytes,
        error: "Unable to get subnets info",
    },
    Method {
        name: "subnetInfo_getSubnetInfo_v2",
        api: "SubnetInfoRuntimeApi_get_subnet_info_v2",
        parameters: &[NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get subnet info",
    },
    Method {
        name: "subnetInfo_getSubnetsInfo_v2",
        api: "SubnetInfoRuntimeApi_get_subnets_info_v2",
        parameters: &[],
        result: ResultEncoding::Bytes,
        error: "Unable to get subnets info",
    },
    Method {
        name: "delegateInfo_getDelegates",
        api: "DelegateInfoRuntimeApi_get_delegates",
        parameters: &[],
        result: ResultEncoding::Bytes,
        error: "Unable to get delegates info",
    },
    Method {
        name: "delegateInfo_getDelegate",
        api: "DelegateInfoRuntimeApi_get_delegate",
        parameters: &[Parameter { name: "delegate_account_vec", kind: Kind::AccountBytes }],
        result: ResultEncoding::Bytes,
        error: "Unable to get delegates info",
    },
    Method {
        name: "delegateInfo_getDelegated",
        api: "DelegateInfoRuntimeApi_get_delegated",
        parameters: &[Parameter { name: "delegatee_account_vec", kind: Kind::AccountBytes }],
        result: ResultEncoding::Bytes,
        error: "Unable to get delegates info",
    },
    Method {
        name: "subnetInfo_getSubnetHyperparams",
        api: "SubnetInfoRuntimeApi_get_subnet_hyperparams",
        parameters: &[NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get subnet info",
    },
    Method {
        name: "subnetInfo_getSubnetHyperparamsV2",
        api: "SubnetInfoRuntimeApi_get_subnet_hyperparams_v2",
        parameters: &[NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get subnet info",
    },
    Method {
        name: "subnetInfo_getAllDynamicInfo",
        api: "SubnetInfoRuntimeApi_get_all_dynamic_info",
        parameters: &[],
        result: ResultEncoding::Bytes,
        error: "Unable to get dynamic subnets info",
    },
    Method {
        name: "subnetInfo_getDynamicInfo",
        api: "SubnetInfoRuntimeApi_get_dynamic_info",
        parameters: &[NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get dynamic subnets info",
    },
    Method {
        name: "subnetInfo_getAllMetagraphs",
        api: "SubnetInfoRuntimeApi_get_all_metagraphs",
        parameters: &[],
        result: ResultEncoding::Bytes,
        error: "Unable to get metagraps",
    },
    Method {
        name: "subnetInfo_getMetagraph",
        api: "SubnetInfoRuntimeApi_get_metagraph",
        parameters: &[NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get dynamic subnets info",
    },
    Method {
        name: "subnetInfo_getAllMechagraphs",
        api: "SubnetInfoRuntimeApi_get_all_mechagraphs",
        parameters: &[],
        result: ResultEncoding::Bytes,
        error: "Unable to get metagraps",
    },
    Method {
        name: "subnetInfo_getMechagraph",
        api: "SubnetInfoRuntimeApi_get_mechagraph",
        parameters: &[NETUID, MECID],
        result: ResultEncoding::Bytes,
        error: "Unable to get dynamic subnets info",
    },
    Method {
        name: "subnetInfo_getSubnetState",
        api: "SubnetInfoRuntimeApi_get_subnet_state",
        parameters: &[NETUID],
        result: ResultEncoding::Bytes,
        error: "Unable to get subnet state info",
    },
    Method {
        name: "subnetInfo_getSelectiveMetagraph",
        api: "SubnetInfoRuntimeApi_get_selective_metagraph",
        parameters: &[NETUID, METAGRAPH_INDEX],
        result: ResultEncoding::Bytes,
        error: "Unable to get selective metagraph",
    },
    Method {
        name: "subnetInfo_getSelectiveMechagraph",
        api: "SubnetInfoRuntimeApi_get_selective_mechagraph",
        parameters: &[NETUID, MECID, METAGRAPH_INDEX],
        result: ResultEncoding::Bytes,
        error: "Unable to get selective metagraph",
    },
];

pub(crate) fn names() -> impl Iterator<Item = &'static str> {
    METHODS.iter().map(|method| method.name)
}

/// Reasons a Subtensor method fails.
#[derive(Debug)]
pub(crate) enum SubtensorError {
    /// The method's runtime result does not decode.
    Malformed {
        /// Subtensor's message of the method.
        message: &'static str,
        source: Box<sp_api::ApiError>,
    },
    /// An account given as bytes does not decode.
    MalformedAccount {
        /// Subtensor's message of the method.
        message: &'static str,
        source: Box<parity_scale_codec::Error>,
    },
    /// The named parameters of the call do not parse.
    MalformedParams(serde_json::Error),
    /// The method's runtime call failed.
    Query {
        /// Subtensor's message of the method.
        message: &'static str,
        source: Arc<sp_blockchain::Error>,
    },
}

impl From<SubtensorError> for ErrorObjectOwned {
    fn from(failure: SubtensorError) -> Self {
        match failure {
            SubtensorError::Malformed { message, source } => {
                Self::owned(1, format!("{message}: {source:?}"), None::<()>)
            }
            SubtensorError::MalformedAccount { message, source } => {
                Self::owned(1, format!("{message}: {source:?}"), None::<()>)
            }
            SubtensorError::MalformedParams(source) => {
                Self::owned(-32602, "Invalid params", Some(format!("{source}")))
            }
            SubtensorError::Query { message, source } => execution_error(message, &source),
        }
    }
}

pub(crate) fn register(calls: RuntimeCalls) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(calls);
    for method in METHODS {
        let _ = module
            .register_async_method(method.name, async move |params, state, extensions| {
                method.call(&state, &extensions, params).await
            })?;
    }
    Ok(module.remove_context())
}

impl Method {
    fn parameters(&self, params: &Params<'_>) -> Result<(Vec<Argument>, Option<H256>), RpcError> {
        if params.is_object() {
            // reason: is_object proved that these params contain a JSON object.
            let json = params.as_str().expect("object parameters contain JSON");
            let mut decoder = serde_json::Deserializer::from_str(json);
            let decoded =
                match serde::Deserializer::deserialize_map(&mut decoder, Named(self.parameters)) {
                    Ok(value) => decoder.end().map(|()| value),
                    Err(error) => Err(error),
                };
            return Ok(decoded.map_err(SubtensorError::MalformedParams)?);
        }
        let mut sequence = params.sequence();
        let mut arguments = Vec::with_capacity(self.parameters.len());
        for parameter in self.parameters {
            arguments.push(match parameter.kind {
                Kind::U8 => Argument::U8(sequence.next().map_err(Box::new)?),
                Kind::U16 => Argument::U16(sequence.next().map_err(Box::new)?),
                Kind::U64 => Argument::U64(sequence.next().map_err(Box::new)?),
                Kind::AccountId32 => Argument::AccountId32(sequence.next().map_err(Box::new)?),
                Kind::AccountBytes => Argument::AccountBytes(sequence.next().map_err(Box::new)?),
                Kind::U16List => Argument::U16List(sequence.next().map_err(Box::new)?),
            });
        }
        Ok((arguments, sequence.optional_next().map_err(Box::new)?))
    }

    /// The runtime call's input: each argument's SCALE bytes in order, an account given as
    /// bytes decoded as Subtensor's method decodes it, after every parameter is read.
    fn input(&self, arguments: &[Argument]) -> Result<Vec<u8>, RpcError> {
        let mut input = Vec::new();
        for argument in arguments {
            argument.encode_to(&mut input).map_err(|source| {
                RpcError::from(SubtensorError::MalformedAccount {
                    message: self.error,
                    source: Box::new(source),
                })
            })?;
        }
        Ok(input)
    }

    async fn call(
        &self,
        calls: &RuntimeCalls,
        extensions: &Extensions,
        params: Params<'_>,
    ) -> Result<Answer, RpcError> {
        let (arguments, at) = self.parameters(&params)?;
        let input = self.input(&arguments)?;
        let answer = calls
            .execute(extensions, String::from(self.api), sp_core::Bytes(input), at.as_ref())
            .await
            .map_err(|cause| {
                answer::call_error(cause, |source| {
                    RpcError::from(SubtensorError::Query { message: self.error, source })
                })
            })?;
        if matches!(self.result, ResultEncoding::Bytes)
            && let Some(response) = extensions.get::<answer::Response>()
            && !response.fits(decimal_array_length(&answer))
        {
            let exceeded = memo::Failure::Exceeded { maximum: response.maximum() };
            return Err(RpcError::Call(exceeded));
        }
        self.result(answer)
    }

    fn result(&self, bytes: bytes::Bytes) -> Result<Answer, RpcError> {
        let result = match self.result {
            ResultEncoding::Bytes => return Ok(Answer::Bytes(bytes)),
            ResultEncoding::U64 => u64::decode(&mut &bytes[..]).map(Answer::U64),
            ResultEncoding::OptionU16 => {
                Option::<u16>::decode(&mut &bytes[..]).map(Answer::OptionU16)
            }
            ResultEncoding::SubnetPrices => {
                Vec::<(u16, u64)>::decode(&mut &bytes[..]).map(Answer::SubnetPrices)
            }
        };
        result.map_err(|error| {
            RpcError::from(SubtensorError::Malformed {
                message: self.error,
                source: Box::new(answer::malformed(self.api, &bytes, error)),
            })
        })
    }
}

/// The JSON length of `answer` as an array of numbers, up to four times its own.
fn decimal_array_length(answer: &[u8]) -> usize {
    let digits: usize = answer
        .iter()
        .map(|byte| match byte {
            0..10 => 1,
            10..100 => 2,
            100.. => 3,
        })
        .sum();
    digits + answer.len().saturating_sub(1) + 2
}

/// The error object of a Subtensor method whose runtime call failed with `failure`, its
/// message `message` prefixed as Subtensor's RPC renders the runtime API's error.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the SDK's blockchain error is an upstream enum"
)]
fn execution_error(message: &str, failure: &sp_blockchain::Error) -> ErrorObjectOwned {
    // reason: the memo shares the error, while the SDK's ApiError::from consumes it.
    let message = match failure {
        sp_blockchain::Error::UnknownBlock(unknown) => {
            let unknown = sp_api::ApiError::UnknownBlock(unknown.clone());
            format!("{message}: {unknown:?}")
        }
        sp_blockchain::Error::RuntimeApiError(error) => format!("{message}: {error:?}"),
        other => format!("{message}: Application({other:?})"),
    };
    ErrorObjectOwned::owned(1, message, None::<()>)
}

impl Serialize for Answer {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Bytes(bytes) => serializer.collect_seq(bytes.iter()),
            Self::U64(value) => value.serialize(serializer),
            Self::OptionU16(value) => value.serialize(serializer),
            Self::SubnetPrices(values) => {
                let mut sequence = serializer.serialize_seq(Some(values.len()))?;
                for (netuid, price) in values {
                    sequence.serialize_element(&Price { netuid, price })?;
                }
                sequence.end()
            }
        }
    }
}

impl Argument {
    fn encode_to(&self, output: &mut Vec<u8>) -> Result<(), parity_scale_codec::Error> {
        match self {
            Self::U8(value) => value.encode_to(output),
            Self::U16(value) => value.encode_to(output),
            Self::U64(value) => value.encode_to(output),
            Self::AccountId32(value) => value.encode_to(output),
            Self::AccountBytes(bytes) => AccountId32::decode(&mut &bytes[..])?.encode_to(output),
            Self::U16List(values) => values.encode_to(output),
        }
        Ok(())
    }
}

/// Whether a named parameter's `key` names the parameter `name` (snake case), as jsonrpsee's
/// `rpc` attribute admits it: by that name or its lower camel case.
fn names_parameter(name: &str, key: &str) -> bool {
    if key == name {
        return true;
    }
    let mut expected = name.split('_');
    let Some(first) = expected.next() else { return false };
    let Some(mut rest) = key.strip_prefix(first) else { return false };
    for word in expected {
        let mut letters = word.chars();
        let Some(initial) = letters.next() else { return false };
        let mut key_letters = rest.chars();
        if key_letters.next() != Some(initial.to_ascii_uppercase()) {
            return false;
        }
        let Some(after) = key_letters.as_str().strip_prefix(letters.as_str()) else {
            return false;
        };
        rest = after;
    }
    rest.is_empty()
}

struct Named(&'static [Parameter]);

impl<'de> Visitor<'de> for Named {
    type Value = (Vec<Argument>, Option<H256>);

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("struct ParamsObject")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut values: Vec<Option<Argument>> =
            core::iter::repeat_with(|| None).take(self.0.len()).collect();
        let mut at = None;
        // Bound: consume one field per pass until the parameter object ends.
        while let Some(name) = map.next_key::<String>()? {
            if name == "at" {
                if at.is_some() {
                    return Err(A::Error::duplicate_field("at"));
                }
                at = Some(map.next_value::<Option<H256>>()?);
                continue;
            }
            // reason: values holds one slot per parameter.
            let found = self
                .0
                .iter()
                .zip(values.iter_mut())
                .find(|(parameter, _)| names_parameter(parameter.name, &name));
            let Some((parameter, slot)) = found else {
                let _ = map.next_value::<IgnoredAny>()?;
                continue;
            };
            if slot.is_some() {
                return Err(A::Error::duplicate_field(parameter.name));
            }
            *slot = Some(match parameter.kind {
                Kind::U8 => Argument::U8(map.next_value()?),
                Kind::U16 => Argument::U16(map.next_value()?),
                Kind::U64 => Argument::U64(map.next_value()?),
                Kind::AccountId32 => Argument::AccountId32(map.next_value()?),
                Kind::AccountBytes => Argument::AccountBytes(map.next_value()?),
                Kind::U16List => Argument::U16List(map.next_value()?),
            });
        }
        let mut arguments = Vec::with_capacity(self.0.len());
        // reason: values holds one slot per parameter.
        for (parameter, value) in self.0.iter().zip(values) {
            let Some(value) = value else { return Err(A::Error::missing_field(parameter.name)) };
            arguments.push(value);
        }
        Ok((arguments, at.unwrap_or(None)))
    }
}
