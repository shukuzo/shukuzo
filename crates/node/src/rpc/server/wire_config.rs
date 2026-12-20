use parity_scale_codec::{Decode, Encode};

#[derive(Decode, Encode)]
pub(crate) enum WireRpcMethods {
    Auto,
    Safe,
    Unsafe,
}

#[derive(Decode, Encode)]
pub(crate) enum WireBatchConfig {
    Disabled,
    Limit(u32),
    Unlimited,
}

#[derive(Decode, Encode)]
pub(crate) enum WireChainType {
    Development,
    Local,
    Live,
    Named(String),
}

#[derive(Decode, Encode)]
pub(crate) struct WireLog {
    pub directives: Vec<String>,
    pub colored: bool,
}

#[derive(Decode, Encode)]
pub(crate) struct WireServingConfiguration {
    pub methods: WireRpcMethods,
    pub max_connections: u32,
    pub cors: Option<Vec<String>>,
    pub max_request_size: u32,
    pub max_response_size: u32,
    pub max_subs_per_conn: u32,
    pub port: u16,
    pub message_buffer_capacity: u32,
    pub batch_config: WireBatchConfig,
    pub rate_limit: Option<u32>,
    pub rate_limit_whitelisted_ips: Vec<String>,
    pub rate_limit_trust_proxy_headers: bool,
    pub impl_name: String,
    pub impl_version: String,
    pub chain_id: String,
    pub chain_name: String,
    pub chain_type: WireChainType,
    pub chain_properties: Vec<u8>,
    pub pruning_states: Option<u32>,
    pub pruning_blocks: Option<u32>,
    pub warp_sync_checkpoint_rpc: bool,
    pub service_methods: Vec<String>,
    pub offchain_runtime_slots: u32,
    pub filter_seed: [u64; 2],
    pub hasher_seed: u64,
    pub log: WireLog,
}
