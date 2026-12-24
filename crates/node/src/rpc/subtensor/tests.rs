use jsonrpsee::proc_macros::rpc;
use jsonrpsee::types::Params;
use parity_scale_codec::Encode as _;
use serde_json::{Value, json};
use sp_core::H256;
use sp_core::crypto::AccountId32;

use crate::rpc::RpcError;

#[rpc(server)]
trait ParametersApi {
    #[method(name = "accounts")]
    fn accounts(
        &self,
        hotkey: AccountId32,
        coldkey: AccountId32,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError>;

    #[method(name = "subnet")]
    fn subnet(&self, netuid: u16, at: Option<H256>) -> Result<(Vec<u8>, Option<H256>), RpcError>;

    #[method(name = "neuron")]
    fn neuron(
        &self,
        netuid: u16,
        uid: u16,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError>;

    #[method(name = "empty")]
    fn empty(&self, at: Option<H256>) -> Result<(Vec<u8>, Option<H256>), RpcError>;

    #[method(name = "auto_stake")]
    fn auto_stake(
        &self,
        coldkey: AccountId32,
        netuid: u16,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError>;

    #[method(name = "tao")]
    fn tao(
        &self,
        netuid: u16,
        tao: u64,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError>;

    #[method(name = "alpha")]
    fn alpha(
        &self,
        netuid: u16,
        alpha: u64,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError>;

    #[method(name = "hotkey")]
    fn hotkey(
        &self,
        hotkey: AccountId32,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError>;

    #[method(name = "coldkey")]
    fn coldkey(
        &self,
        coldkey: AccountId32,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError>;
}

struct Parameters;

impl ParametersApiServer for Parameters {
    fn accounts(
        &self,
        hotkey: AccountId32,
        coldkey: AccountId32,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError> {
        Ok(((hotkey, coldkey).encode(), at))
    }

    fn subnet(&self, netuid: u16, at: Option<H256>) -> Result<(Vec<u8>, Option<H256>), RpcError> {
        Ok((netuid.encode(), at))
    }

    fn neuron(
        &self,
        netuid: u16,
        uid: u16,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError> {
        Ok(((netuid, uid).encode(), at))
    }

    fn empty(&self, at: Option<H256>) -> Result<(Vec<u8>, Option<H256>), RpcError> {
        Ok((().encode(), at))
    }

    fn auto_stake(
        &self,
        coldkey: AccountId32,
        netuid: u16,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError> {
        Ok(((coldkey, netuid).encode(), at))
    }

    fn tao(
        &self,
        netuid: u16,
        tao: u64,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError> {
        Ok(((netuid, tao).encode(), at))
    }

    fn alpha(
        &self,
        netuid: u16,
        alpha: u64,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError> {
        Ok(((netuid, alpha).encode(), at))
    }

    fn hotkey(
        &self,
        hotkey: AccountId32,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError> {
        Ok((hotkey.encode(), at))
    }

    fn coldkey(
        &self,
        coldkey: AccountId32,
        at: Option<H256>,
    ) -> Result<(Vec<u8>, Option<H256>), RpcError> {
        Ok((coldkey.encode(), at))
    }
}

async fn compare(method: &str, reference: &str, parameters: &[String]) {
    let method = crate::rpc::subtensor::METHODS.iter().find(|entry| entry.name == method).unwrap();
    let sdk = ParametersApiServer::into_rpc(Parameters);
    for parameters in parameters {
        let request =
            format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{reference}","params":{parameters}}}"#);
        let expected = sdk.raw_json_request(&request, 1).await.unwrap().0;
        let decoded = method
            .parameters(&Params::new(Some(parameters)))
            .and_then(|(arguments, at)| Ok((method.input(&arguments)?, at)));
        let actual = match decoded {
            Ok(value) => json!({"jsonrpc":"2.0", "id":1, "result":value}),
            Err(error) => {
                json!({"jsonrpc":"2.0", "id":1, "error":jsonrpsee::types::ErrorObjectOwned::from(error)})
            }
        };
        assert_eq!(actual, serde_json::from_str::<Value>(&expected).unwrap(), "{parameters}");
    }
}

#[tokio::test]
async fn account_parameters_match_jsonrpsee() {
    let hotkey = serde_json::to_string(&AccountId32::new([7; 32])).unwrap();
    let coldkey = serde_json::to_string(&AccountId32::new([9; 32])).unwrap();
    let at = serde_json::to_string(&H256::repeat_byte(11)).unwrap();
    compare(
        "betaBasket_getStakerValidatorOwed",
        "accounts",
        &[
            format!("[{hotkey},{coldkey}]"),
            format!("[{hotkey},{coldkey},null]"),
            format!("[{hotkey},{coldkey},{at},true]"),
            format!(r#"{{"coldkey":{coldkey},"at":{at},"hotkey":{hotkey}}}"#),
            format!(r#"{{"hot\u006bey":{hotkey},"coldkey":{coldkey}}}"#),
            format!(r#"{{"hotkey":{hotkey},"coldkey":{coldkey},"unknown":[]}}"#),
            format!(r#"{{"hotkey":{hotkey},"coldkey":{coldkey},"at":null}}"#),
            format!(r#"{{"hotkey":{hotkey},"hotkey":{hotkey},"coldkey":{coldkey}}}"#),
            format!(r#"{{"hotkey":{hotkey},"coldkey":{coldkey},"at":null,"at":null}}"#),
            format!(r#"{{"hotkey":{hotkey},"coldkey":{coldkey},"at":false}}"#),
            format!(r#"{{"coldkey":{coldkey}}}"#),
            format!(r#"{{"hotkey":{hotkey}}}"#),
            format!(r#"{{"hotkey":false,"coldkey":{coldkey}}}"#),
            format!(r#"{{"hotkey":{hotkey},"coldkey":"not-an-address"}}"#),
            format!("[{hotkey}]"),
            "[]".into(),
        ],
    )
    .await;
}

#[tokio::test]
async fn subnet_parameters_match_jsonrpsee() {
    for method in [
        "swap_currentAlphaPrice",
        "neuronInfo_getNeuronsLite",
        "neuronInfo_getNeurons",
        "subnetInfo_getSubnetInfo",
        "subnetInfo_getSubnetInfo_v2",
    ] {
        compare(
            method,
            "subnet",
            &[
                "[65535]".into(),
                "[65535,null]".into(),
                "[65535,null,true]".into(),
                r#"{"netuid":65535}"#.into(),
                r#"{"netuid":65535,"at":null}"#.into(),
                r#"{"netuid":65535,"netuid":65535}"#.into(),
                r#"{"netuid":65536}"#.into(),
                r#"{"netuid":-1}"#.into(),
                r#"{"netuid":null}"#.into(),
                r#"{"netuid":false}"#.into(),
                r#"{"at":null}"#.into(),
                "[]".into(),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn neuron_parameters_match_jsonrpsee() {
    let at = serde_json::to_string(&H256::repeat_byte(11)).unwrap();
    for method in ["neuronInfo_getNeuronLite", "neuronInfo_getNeuron"] {
        compare(
            method,
            "neuron",
            &[
                "[65535,65535]".into(),
                "[1,2]".into(),
                "[0,0,null]".into(),
                format!("[65535,1,{at},true]"),
                format!(r#"{{"uid":2,"at":{at},"netuid":1}}"#),
                r#"{"netuid":1,"uid":2}"#.into(),
                r#"{"netuid":0,"uid":0,"at":null}"#.into(),
                r#"{"netuid":1,"uid":65536}"#.into(),
                r#"{"netuid":1,"uid":-1}"#.into(),
                r#"{"netuid":1,"uid":false}"#.into(),
                r#"{"netuid":1,"uid":null}"#.into(),
                r#"{"netuid":1,"uid":1,"uid":1}"#.into(),
                r#"{"netuid":1}"#.into(),
                r#"{"uid":1}"#.into(),
                "[1]".into(),
                "[]".into(),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn optional_block_parameters_match_jsonrpsee() {
    for method in [
        "subnetInfo_getLockCost",
        "betaBasket_getAllBaskets",
        "subnetInfo_getSubnetsInfo",
        "subnetInfo_getSubnetsInfo_v2",
    ] {
        compare(
            method,
            "empty",
            &[
                "[]".into(),
                "[null]".into(),
                "[null,true]".into(),
                "{}".into(),
                r#"{"at":null}"#.into(),
                r#"{"at":null,"at":null}"#.into(),
                r#"{"unknown":[]}"#.into(),
                r#"{"at":false}"#.into(),
                "[false]".into(),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn coldkey_subnet_parameters_match_jsonrpsee() {
    let coldkey = serde_json::to_string(&AccountId32::new([9; 32])).unwrap();
    let at = serde_json::to_string(&H256::repeat_byte(11)).unwrap();
    for method in ["subnetInfo_getColdkeyAutoStakeHotkey", "stakeInfo_getColdkeyLock"] {
        compare(
            method,
            "auto_stake",
            &[
                format!("[{coldkey},65535]"),
                format!("[{coldkey},65535,null]"),
                format!("[{coldkey},65535,{at},true]"),
                format!(r#"{{"netuid":65535,"at":{at},"coldkey":{coldkey}}}"#),
                format!(r#"{{"coldkey":{coldkey},"netuid":65535,"at":null}}"#),
                format!(r#"{{"coldkey":{coldkey},"netuid":65536}}"#),
                format!(r#"{{"coldkey":{coldkey}}}"#),
                r#"{"coldkey":"not-an-address","netuid":1}"#.into(),
                r#"{"netuid":1}"#.into(),
                "[]".into(),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn basket_account_parameters_match_jsonrpsee() {
    let account = serde_json::to_string(&AccountId32::new([7; 32])).unwrap();
    let at = serde_json::to_string(&H256::repeat_byte(11)).unwrap();
    for (method, parameter) in [
        ("betaBasket_getValidatorBasket", "hotkey"),
        ("betaBasket_getValidatorSummary", "hotkey"),
        ("betaBasket_getStakerPositions", "coldkey"),
    ] {
        compare(
            method,
            parameter,
            &[
                format!("[{account}]"),
                format!("[{account},null]"),
                format!("[{account},{at},true]"),
                format!(r#"{{"{parameter}":{account},"at":{at}}}"#),
                format!(r#"{{"{parameter}":{account},"unknown":[]}}"#),
                format!(r#"{{"{parameter}":{account},"{parameter}":{account}}}"#),
                format!(r#"{{"{parameter}":false}}"#),
                format!(r#"{{"{parameter}":"not-an-address"}}"#),
                format!(r#"{{"{parameter}":{account},"at":false}}"#),
                "{}".into(),
                "[]".into(),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn swap_amount_parameters_match_jsonrpsee() {
    let at = serde_json::to_string(&H256::repeat_byte(11)).unwrap();
    for (method, amount) in
        [("swap_simSwapTaoForAlpha", "tao"), ("swap_simSwapAlphaForTao", "alpha")]
    {
        compare(
            method,
            amount,
            &[
                format!("[65535,{}]", u64::MAX),
                "[0,0,null]".into(),
                format!("[1,1,{at},true]"),
                format!(r#"{{"netuid":65535,"{amount}":{},"at":{at}}}"#, u64::MAX),
                format!(r#"{{"{amount}":0,"at":null,"netuid":0}}"#),
                format!(r#"{{"netuid":1,"{amount}":18446744073709551616}}"#),
                format!(r#"{{"netuid":1,"{amount}":-1}}"#),
                format!(r#"{{"netuid":1,"{amount}":false}}"#),
                format!(r#"{{"netuid":1,"{amount}":"1"}}"#),
                format!(r#"{{"netuid":1,"{amount}":null}}"#),
                format!(r#"{{"netuid":1,"{amount}":1,"{amount}":1}}"#),
                format!(r#"{{"{amount}":1}}"#),
                r#"{"netuid":1}"#.into(),
                "[1]".into(),
                "[]".into(),
            ],
        )
        .await;
    }
}

#[test]
fn decimal_array_length_matches_the_rendered_answer() {
    let every: Vec<u8> = (0..=u8::MAX).collect();
    for answer in [&every[..0], &every[..1], &every] {
        let rendered = serde_json::to_string(answer).unwrap();
        assert_eq!(crate::rpc::subtensor::decimal_array_length(answer), rendered.len());
    }
}

#[test]
fn u8_u16_list_account_bytes_and_alias_duplicates() {
    let selective = crate::rpc::subtensor::METHODS
        .iter()
        .find(|method| method.name == "subnetInfo_getSelectiveMechagraph")
        .unwrap();
    let (args, at) = selective
        .parameters(&Params::new(Some(r#"{"netuid":1,"mecid":2,"metagraph_index":[3,4]}"#)))
        .unwrap();
    assert_eq!(selective.input(&args).unwrap(), (1_u16, 2_u8, vec![3_u16, 4_u16]).encode());
    assert_eq!(at, None);
    let twice = r#"{"netuid":1,"mecid":2,"metagraph_index":[3],"metagraphIndex":[4]}"#;
    assert!(selective.parameters(&Params::new(Some(twice))).is_err());
    let delegate = crate::rpc::subtensor::METHODS
        .iter()
        .find(|method| method.name == "delegateInfo_getDelegate")
        .unwrap();
    let raw = [5_u8; 32];
    let params = format!("[{raw:?}]");
    let (args, at) = delegate.parameters(&Params::new(Some(&params))).unwrap();
    assert_eq!(delegate.input(&args).unwrap(), raw);
    assert_eq!(at, None);
}
