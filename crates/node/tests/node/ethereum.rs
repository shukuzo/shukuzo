use serde::Deserialize;
use shukuzo_core::block::Block;
use shukuzo_store::{BlockTrie, FlatStorage, Store};
use sp_blockchain::HeaderBackend;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declarations {
    format_version: u32,
    repository: String,
    commit: String,
    comment: String,
    declarations: Vec<Declaration>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    rpc_trait: String,
    path: String,
    methods: Vec<String>,
    comment: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format_version: u32,
    repository: String,
    commit: String,
    comment: String,
    shapes: BTreeMap<String, Shape>,
    selectors: BTreeMap<String, Selectors>,
    native_facts: BTreeMap<String, Fact>,
    methods: Vec<Method>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Shape {
    json: String,
    comment: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selectors {
    forms: String,
    meaning: String,
    comment: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Method {
    method: String,
    #[serde(default)]
    served: bool,
    parameters: Vec<Parameter>,
    result: String,
    answer: String,
    selectors: String,
    native_facts: Vec<String>,
    service_facts: Vec<String>,
    below_window: String,
    intended_differences: String,
    comment: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Parameter {
    name: String,
    shape: String,
    optional: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fact {
    reads: Vec<Reading>,
    value: String,
    comment: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
enum Reading {
    #[serde(rename = "HeaderBackend::header")]
    Header,
    #[serde(rename = "HeaderBackend::info")]
    Info,
    #[serde(rename = "HeaderBackend::hash")]
    Hash,
    #[serde(rename = "HeaderBackend::number")]
    Number,
    #[serde(rename = "Store::extrinsics")]
    Extrinsics,
    #[serde(rename = "Backend::state_at")]
    StateAt,
    #[serde(rename = "StateBackend::storage")]
    Storage,
    #[serde(rename = "State::code")]
    Code,
    #[serde(rename = "State::execution_code")]
    ExecutionCode,
}

impl Reading {
    fn public_method(self) {
        match self {
            Self::Header => {
                let _read = <Store as HeaderBackend<Block>>::header;
            }
            Self::Info => {
                let _read = <Store as HeaderBackend<Block>>::info;
            }
            Self::Hash => {
                let _read = <Store as HeaderBackend<Block>>::hash;
            }
            Self::Number => {
                let _read = <Store as HeaderBackend<Block>>::number;
            }
            Self::Extrinsics => {
                let _read = |store: &Store, hash: H256| store.extrinsics(&hash, <[u8]>::len);
            }
            Self::StateAt => {
                let _read = <Store as sc_client_api::Backend<Block>>::state_at;
            }
            Self::Storage => {
                let _read =
                    <BlockTrie<FlatStorage> as sp_state_machine::Backend<BlakeTwo256>>::storage;
            }
            Self::Code => {
                let _read = |state: &BlockTrie<FlatStorage>, context| state.code(context);
            }
            Self::ExecutionCode => {
                let _read = |state: &BlockTrie<FlatStorage>, context| state.execution_code(context);
            }
        }
    }
}

fn manifest() -> Manifest {
    serde_json::from_str(include_str!("../../../../vectors/ethereum/manifest.json")).unwrap()
}

fn declarations() -> Declarations {
    serde_json::from_str(include_str!("../../../../vectors/ethereum/declarations.json")).unwrap()
}

fn nonempty(value: &str) {
    assert_ne!(value.trim(), "");
}

fn public_source(comment: &str, repository: &str, commit: &str) {
    assert!(comment.contains(&format!("{repository}/blob/{commit}/")));
}

#[test]
fn ethereum_manifest_matches_declared_methods() {
    let manifest = manifest();
    let declarations = declarations();
    assert_eq!(manifest.format_version, 1);
    assert_eq!(declarations.format_version, 1);
    assert_eq!(manifest.repository, declarations.repository);
    assert_eq!(declarations.commit, "d1718c99c34cf96abbf2bf09c0e9e48b945c76f5");
    public_source(&declarations.comment, &declarations.repository, &declarations.commit);
    let mut names = BTreeSet::new();
    let mut traits = BTreeMap::new();
    for declaration in &declarations.declarations {
        assert!(traits.insert(declaration.rpc_trait.as_str(), declaration.methods.len()).is_none());
        assert!(declaration.path.starts_with("vendor/frontier/client/rpc-core/src/"));
        public_source(&declaration.comment, &declarations.repository, &declarations.commit);
        assert!(declaration.comment.contains(&declaration.path));
        for method in &declaration.methods {
            assert!(names.insert(method.as_str()), "duplicate {method}");
        }
    }
    assert_eq!(
        traits,
        BTreeMap::from([
            ("EthApi", 36),
            ("EthFilterApi", 7),
            ("EthPubSubApi", 2),
            ("NetApi", 3),
            ("Web3Api", 2),
            ("DebugApi", 5),
        ])
    );
    let methods: BTreeSet<_> =
        manifest.methods.iter().map(|method| method.method.as_str()).collect();
    assert_eq!(methods.len(), manifest.methods.len());
    assert_eq!(methods.len(), 55);
    assert_eq!(methods, names);
    assert_eq!(
        manifest
            .methods
            .iter()
            .filter(|method| method.served)
            .map(|method| method.method.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "eth_protocolVersion",
            "eth_getBlockByNumber",
            "eth_getBlockByHash",
            "eth_getBlockTransactionCountByHash",
            "eth_getTransactionByBlockHashAndIndex",
            "eth_getBlockReceipts",
            "eth_getTransactionReceipt",
            "eth_syncing",
            "eth_coinbase",
            "eth_getBlockTransactionCountByNumber",
            "eth_getTransactionByBlockNumberAndIndex",
            "debug_getRawHeader",
            "debug_getRawBlock",
            "debug_getRawTransaction",
            "debug_getRawReceipts",
            "eth_accounts",
            "eth_blockNumber",
            "eth_chainId",
            "eth_getBalance",
            "eth_getLogs",
            "eth_newFilter",
            "eth_newBlockFilter",
            "eth_newPendingTransactionFilter",
            "eth_getFilterChanges",
            "eth_getFilterLogs",
            "eth_uninstallFilter",
            "eth_subscribe",
            "eth_unsubscribe",
            "eth_getTransactionCount",
            "eth_getCode",
            "eth_getStorageAt",
            "eth_call",
            "eth_estimateGas",
            "eth_gasPrice",
            "eth_feeHistory",
            "eth_maxPriorityFeePerGas",
            "net_version",
            "eth_getUncleCountByBlockHash",
            "eth_getUncleCountByBlockNumber",
            "eth_getUncleByBlockHashAndIndex",
            "eth_getUncleByBlockNumberAndIndex",
            "eth_mining",
            "eth_hashrate",
            "eth_getWork",
            "eth_submitHashrate",
            "eth_submitWork",
            "eth_getTransactionByHash",
            "eth_pendingTransactions",
            "eth_sendTransaction",
            "eth_sendRawTransaction",
            "net_peerCount",
            "net_listening",
            "web3_clientVersion",
            "web3_sha3",
            "debug_getBadBlocks",
        ])
    );
}

#[test]
fn ethereum_manifest_contracts_name_native_reads() {
    let manifest = manifest();
    assert_eq!(manifest.commit.len(), 40);
    assert!(manifest.commit.bytes().all(|byte| byte.is_ascii_hexdigit()));
    public_source(&manifest.comment, &manifest.repository, &manifest.commit);
    for (name, shape) in &manifest.shapes {
        nonempty(name);
        nonempty(&shape.json);
        public_source(&shape.comment, &manifest.repository, &manifest.commit);
    }
    for (name, selectors) in &manifest.selectors {
        nonempty(name);
        nonempty(&selectors.forms);
        nonempty(&selectors.meaning);
        public_source(&selectors.comment, &manifest.repository, &manifest.commit);
    }
    let mut readings = BTreeSet::new();
    for (name, fact) in &manifest.native_facts {
        nonempty(name);
        nonempty(&fact.value);
        public_source(&fact.comment, &manifest.repository, &manifest.commit);
        assert_ne!(fact.reads, [], "fact {name:?}");
        for read in &fact.reads {
            read.public_method();
            let _ = readings.insert(*read);
        }
    }
    let mut facts = BTreeSet::new();
    for method in &manifest.methods {
        nonempty(&method.answer);
        nonempty(&method.below_window);
        public_source(&method.comment, &manifest.repository, &manifest.commit);
        assert!(manifest.shapes.contains_key(&method.result));
        assert!(manifest.selectors.contains_key(&method.selectors));
        let mut parameters = BTreeSet::new();
        let mut optional = false;
        for parameter in &method.parameters {
            nonempty(&parameter.name);
            assert!(parameters.insert(&parameter.name));
            assert!(manifest.shapes.contains_key(&parameter.shape));
            assert!(!optional || parameter.optional);
            optional = parameter.optional;
        }
        for fact in &method.native_facts {
            assert!(manifest.native_facts.contains_key(fact));
            let _ = facts.insert(fact);
        }
        for fact in &method.service_facts {
            nonempty(fact);
        }
    }
    assert_eq!(facts, manifest.native_facts.keys().collect::<BTreeSet<_>>());
    assert_eq!(
        readings,
        BTreeSet::from([
            Reading::Header,
            Reading::Info,
            Reading::Hash,
            Reading::Number,
            Reading::Extrinsics,
            Reading::StateAt,
            Reading::Storage,
            Reading::Code,
            Reading::ExecutionCode,
        ])
    );
}

#[test]
fn ethereum_manifest_intended_differences_are_explicit() {
    for method in manifest().methods {
        assert!(
            !method.intended_differences.trim().is_empty(),
            "{} needs its changed answer and reason, or an explicit reason for preserving it",
            method.method
        );
    }
}

#[test]
fn stock_ethereum_limit_options_are_refused_and_the_log_bound_is_documented() {
    for option in ["--max-past-logs", "--fee-history-limit", "--execute-gas-limit-multiplier"] {
        let error = shukuzo_node::cli::Cli::try_from_iter(["shukuzo", option, "1"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation, "{error}");
        let message = error.to_string();
        assert!(message.starts_with(&format!("error: {option}: refused; ")), "{message}");
    }
    let manifest = manifest();
    for name in ["eth_getLogs", "eth_getFilterLogs", "eth_getFilterChanges"] {
        let row = manifest.methods.iter().find(|row| row.method == name).unwrap();
        assert!(row.intended_differences.contains("10,000-log bound is fixed at stock's default"));
    }
}
