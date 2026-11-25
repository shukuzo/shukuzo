use std::sync::Arc;

use jsonrpsee::RpcModule;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, HeaderBackend as _};
use sc_rpc_api::DenyUnsafe;
use sc_transaction_pool_api::TransactionPool as _;
use serde_json::{Value, json};
use shukuzo_test_support::{generated, history, spec};
use sp_core::crypto::AccountId32;
use sp_core::traits::CallContext;
use sp_core::{H256, Pair as _, sr25519};
use sp_runtime::generic::UncheckedExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::TransactionSource;
use sp_runtime::{ApplyExtrinsicResult, OpaqueExtrinsic};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use substrate_frame_rpc_system::{System, SystemApiServer};

use crate::node;
use crate::rpc::{Node, configured_with_serving};

const NONCE: u32 = 7;

fn signer() -> sr25519::Pair {
    sr25519::Pair::from_seed(&[13; 32])
}

pub(crate) fn signed(nonce: u32) -> OpaqueExtrinsic {
    let key = signer();
    let call = 42_u8;
    UncheckedExtrinsic::<AccountId32, u8, sr25519::Signature, u32>::new_signed(
        call,
        key.public().into(),
        key.sign(&(call, nonce).encode()),
        nonce,
    )
    .into()
}

fn start(directory: &std::path::Path) -> Node {
    // reason: validation's input starts with TransactionSource and the encoded extrinsic; its
    // four-byte nonce precedes the one-byte call.
    let offset = 1 + signed(NONCE).encode().len() - 5;
    let code = generated::transactions(signer().public().into(), NONCE, offset);
    start_code(directory, code)
}

pub(crate) fn start_code(directory: &std::path::Path, code: Vec<u8>) -> Node {
    start_code_with_serving(directory, code, std::thread::available_parallelism().unwrap().get())
}

pub(crate) fn start_code_with_serving(
    directory: &std::path::Path,
    code: Vec<u8>,
    permits: usize,
) -> Node {
    let root = BlakeTwo256::trie_root(vec![(CODE.to_vec(), code.clone())], StateVersion::V1);
    let genesis = history::header(0, H256::zero(), root);
    let mut fork = spec::fork(0, (genesis.hash(), 0));
    fork.authorities =
        vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED).public(), 1)];
    let document =
        serde_json::to_vec(&spec::document("generated", [(CODE.to_vec(), code)], &[fork])).unwrap();
    let (config, command) =
        node::configuration(&document, directory, &["--sync=full", "--rpc-methods=unsafe"], 32);
    configured_with_serving(config, command, &document, permits)
}

fn sdk(node: &Node, deny: DenyUnsafe) -> RpcModule<()> {
    let mut module = SystemApiServer::<H256, AccountId32, u32>::into_rpc(System::new(
        Arc::clone(&node.client),
        Arc::clone(&node.pool),
    ))
    .remove_context();
    let _ = module.extensions_mut().insert(deny);
    module
}

async fn compare(node: &Node, sdk: &RpcModule<()>, method: &str, params: Value) -> Value {
    let request = json!({"jsonrpc":"2.0", "id":1, "method":method, "params":params});
    let expected = node
        .wait(&format!("the SDK answers {method}"), sdk.raw_json_request(&request.to_string(), 1))
        .await
        .unwrap()
        .0;
    let actual = node.call(method, params).await;
    assert_eq!(actual, serde_json::from_str::<Value>(&expected).unwrap());
    actual
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_next_index_matches_sdk_ready_transactions() {
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start(directory.path());
    let sdk = sdk(&node, DenyUnsafe::No);
    let account: AccountId32 = signer().public().into();
    let best = node.client.info().best_hash;
    for pending in 0..=3_u32 {
        if pending != 0 {
            let _ = node
                .wait(
                    "the transaction pool accepts the nonce-bearing transaction",
                    node.pool.submit_one(
                        best,
                        TransactionSource::External,
                        signed(NONCE + pending - 1),
                    ),
                )
                .await
                .unwrap();
        }
        assert_eq!(node.pool.status().ready, pending as usize);
        for method in ["system_accountNextIndex", "account_nextIndex"] {
            for params in [json!([account]), json!({"account": account})] {
                let answer = compare(&node, &sdk, method, params).await;
                assert_eq!(answer["result"], NONCE + pending);
            }
        }
    }
    for method in ["system_accountNextIndex", "account_nextIndex"] {
        for address in ["", "not-an-address", "0x1234"] {
            let answer = compare(&node, &sdk, method, json!([address])).await;
            assert_eq!(answer["error"]["code"], -32602);
        }
    }
    drop(sdk);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_dry_run_matches_sdk_and_runtime() {
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start(directory.path());
    let sdk = sdk(&node, DenyUnsafe::No);
    let best = node.client.info().best_hash;
    let extrinsic = signed(NONCE);
    let encoded = format!("0x{}", hex::encode(extrinsic.encode()));
    let result = node
        .client
        .executor()
        .call(best, "BlockBuilder_apply_extrinsic", &extrinsic.encode(), CallContext::Offchain)
        .unwrap();
    assert_eq!(ApplyExtrinsicResult::decode_all(&mut &result[..]).unwrap(), Ok(Ok(())));
    for method in ["system_dryRun", "system_dryRunAt"] {
        for params in [
            json!([encoded]),
            json!([encoded, null]),
            json!([encoded, best]),
            json!({"extrinsic":encoded, "at":best}),
        ] {
            let answer = compare(&node, &sdk, method, params).await;
            assert_eq!(answer["result"], format!("0x{}", hex::encode(&result)));
        }
        let malformed = compare(&node, &sdk, method, json!(["0xff"])).await;
        assert_eq!(malformed["error"]["code"], 2);
        let missing = compare(&node, &sdk, method, json!([encoded, H256::repeat_byte(99)])).await;
        assert_eq!(missing["error"]["code"], 1);
    }
    drop(sdk);
    node.shutdown().await;
}
