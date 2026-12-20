//! Serde adapters for the SDK and store settings sent to the serving child.

use core::num::NonZeroU32;

use sc_rpc_server::{IpNetwork, RpcEndpoint, RpcMethods, SubscriptionIdProvider};
use sc_service::config::{RpcBatchRequestConfig, RpcConfiguration};
use serde::{Deserialize, Serialize};
use shukuzo_store::pruning::Pruning;

#[derive(Deserialize, Serialize)]
#[serde(remote = "Pruning")]
pub(crate) struct History {
    states: Option<NonZeroU32>,
    blocks: Option<NonZeroU32>,
}

#[derive(Deserialize, Serialize)]
#[serde(remote = "RpcMethods")]
enum Methods {
    Auto,
    Safe,
    Unsafe,
}

#[derive(Deserialize, Serialize)]
#[serde(remote = "RpcBatchRequestConfig")]
enum Batch {
    Disabled,
    Limit(u32),
    Unlimited,
}

#[derive(Deserialize, Serialize)]
#[serde(remote = "RpcConfiguration")]
pub(crate) struct Rpc {
    #[serde(skip)]
    addr: Option<Vec<RpcEndpoint>>,
    #[serde(skip)]
    id_provider: Option<Box<dyn SubscriptionIdProvider>>,
    #[serde(with = "Methods")]
    methods: RpcMethods,
    max_connections: u32,
    cors: Option<Vec<String>>,
    max_request_size: u32,
    max_response_size: u32,
    max_subs_per_conn: u32,
    port: u16,
    message_buffer_capacity: u32,
    #[serde(with = "Batch")]
    batch_config: RpcBatchRequestConfig,
    rate_limit: Option<NonZeroU32>,
    #[serde(serialize_with = "networks", deserialize_with = "parse_networks")]
    rate_limit_whitelisted_ips: Vec<IpNetwork>,
    rate_limit_trust_proxy_headers: bool,
}

fn networks<S: serde::Serializer>(ips: &[IpNetwork], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(ips.iter().map(|ip| format!("{ip}")))
}

fn parse_networks<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Vec<IpNetwork>, D::Error> {
    Vec::<String>::deserialize(input)?
        .iter()
        .map(|ip| ip.parse().map_err(serde::de::Error::custom))
        .collect()
}
