//! Command-line compatibility decisions over SDK-parsed arguments.

use clap::{Arg, ArgAction, ArgMatches, Args, Command, error::ErrorKind, parser::ValueSource};
use sc_cli::DatabasePruningMode;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    Same,
    Refused,
}

#[derive(Clone, Copy)]
enum Values {
    Any,
    Named(&'static [&'static str]),
    Number { first: u32, last: u32 },
}

struct Case {
    values: Values,
    class: Class,
    line: &'static str,
}

enum Preset {
    Text(&'static str),
    Number(u32),
}

struct Default {
    value: Preset,
    line: &'static str,
    overridden_by: Option<&'static str>,
}

struct Row {
    commands: &'static [&'static str],
    argument: &'static str,
    name: &'static str,
    cases: &'static [Case],
    default: Option<Default>,
    alias_of: Option<&'static str>,
}

const POSITIVE_WINDOW: &str = "Use --state-pruning all to keep every finalized block, or a positive number for the window the store keeps.";

macro_rules! refused_reference {
    ($argument:literal, $name:literal, $line:literal) => {
        Row {
            commands: &[""],
            argument: $argument,
            name: $name,
            cases: &[Case { values: Values::Any, class: Class::Refused, line: $line }],
            default: None,
            alias_of: None,
        }
    };
}

// Recorded node-subtensor options that have no SDK parameter set. Their values are never used.
#[derive(Args)]
struct ReferenceParams {
    #[arg(long)]
    sealing: Option<std::ffi::OsString>,
    #[arg(long)]
    initial_consensus: Option<std::ffi::OsString>,
    #[arg(long)]
    max_past_logs: Option<std::ffi::OsString>,
    #[arg(long)]
    fee_history_limit: Option<std::ffi::OsString>,
    #[arg(long)]
    enable_dev_signer: bool,
    #[arg(long)]
    execute_gas_limit_multiplier: Option<std::ffi::OsString>,
    #[arg(long)]
    eth_log_block_cache: Option<std::ffi::OsString>,
    #[arg(long)]
    eth_statuses_cache: Option<std::ffi::OsString>,
    #[arg(long)]
    frontier_backend_type: Option<std::ffi::OsString>,
    #[arg(long)]
    frontier_sql_backend_pool_size: Option<std::ffi::OsString>,
    #[arg(long)]
    frontier_sql_backend_num_ops_timeout: Option<std::ffi::OsString>,
    #[arg(long)]
    frontier_sql_backend_thread_count: Option<std::ffi::OsString>,
    #[arg(long)]
    frontier_sql_backend_cache_size: Option<std::ffi::OsString>,
    #[arg(long)]
    history_backfill: Option<std::ffi::OsString>,
    #[arg(long)]
    enable_warp_sync_checkpoint_rpc: bool,
}

const ROWS: &[Row] = &[
    Row {
        commands: &["", "import", "query", "shell", "prove", "verify", "status", "check-store"],
        argument: "dev",
        name: "dev",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release cannot author a development chain; use node-subtensor --dev, or --chain SPEC to follow one.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["", "import", "query", "shell", "prove", "verify", "status", "check-store"],
        argument: "detailed_log_output",
        name: "detailed-log-output",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release uses its own event format; omit --detailed-log-output.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["", "import", "query", "shell", "prove", "verify", "status", "check-store"],
        argument: "disable_log_color",
        name: "disable-log-color",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release reads NO_COLOR for colour suppression; set NO_COLOR.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["", "import", "query", "shell", "prove", "verify", "status", "check-store"],
        argument: "enable_log_reloading",
        name: "enable-log-reloading",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release cannot reload its filter through RPC; set --log or RUST_LOG at start.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["", "import", "query", "shell", "prove", "verify", "status", "check-store"],
        argument: "tracing_targets",
        name: "tracing-targets",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release cannot run the profiling layer; use --log or RUST_LOG to select logs.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["", "import", "query", "shell", "prove", "verify", "status", "check-store"],
        argument: "tracing_receiver",
        name: "tracing-receiver",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release cannot run the profiling layer; use --log or RUST_LOG to select logs.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "no_private_ip",
        name: "no-private-ip",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release cannot enforce this discovery policy; use node-subtensor for private-address policy.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "allow_private_ip",
        name: "allow-private-ip",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release cannot enforce this discovery policy; use node-subtensor for private-address policy.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "no_mdns",
        name: "no-mdns",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release always disables mDNS; omit --no-mdns.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "discover_local",
        name: "discover-local",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release cannot enable local discovery; use node-subtensor for local discovery.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "kademlia_disjoint_query_paths",
        name: "kademlia-disjoint-query-paths",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "The selected network backend does not implement disjoint queries; use node-subtensor for this policy.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "kademlia_replication_factor",
        name: "kademlia-replication-factor",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "The selected network backend does not read the replication factor; use node-subtensor for this policy.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "ipfs_server",
        name: "ipfs-server",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release has no indexed-transaction server; use node-subtensor to serve IPFS requests.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "sync",
        name: "sync",
        cases: &[
            Case {
                values: Values::Named(&["full", "warp"]),
                class: Class::Same,
                line: "Selects full or warp sync.",
            },
            Case {
                values: Values::Named(&["fast", "fast-unsafe"]),
                class: Class::Refused,
                line: "Shukuzo has no fast sync mode; use --sync warp to prove finality and import the head state, or --sync full to execute from genesis.",
            },
        ],
        default: Some(Default {
            value: Preset::Text("warp"),
            line: "Shukuzo defaults to warp sync; use --sync full to execute from genesis.",
            overridden_by: None,
        }),
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "max_blocks_per_request",
        name: "max-blocks-per-request",
        cases: &[
            Case {
                values: Values::Number { first: 1, last: super::MAX_BLOCKS_PER_REQUEST },
                class: Class::Same,
                line: "Sets the number of blocks requested, up to the peer response maximum of 128.",
            },
            Case {
                values: Values::Number { first: 0, last: 0 },
                class: Class::Refused,
                line: "A block request must be positive; use --max-blocks-per-request 64.",
            },
            Case {
                values: Values::Number { first: super::MAX_BLOCKS_PER_REQUEST + 1, last: u32::MAX },
                class: Class::Refused,
                line: "A peer response holds at most 128 blocks; use --max-blocks-per-request 128.",
            },
        ],
        default: Some(Default {
            value: Preset::Number(super::MAX_BLOCKS_PER_REQUEST),
            line: "Shukuzo defaults to 128 blocks per request; node-subtensor defaults to 64.",
            overridden_by: None,
        }),
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "network_backend",
        name: "network-backend",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release builds the litep2p backend; omit --network-backend.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "node_key",
        name: "node-key",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release reads its network key from a file; use --node-key-file.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "node_key_type",
        name: "node-key-type",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release uses Ed25519 network keys; omit --node-key-type.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "unsafe_force_node_key_generation",
        name: "unsafe-force-node-key-generation",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo generates its network key when none exists; omit --unsafe-force-node-key-generation.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "unsafe_rpc_external",
        name: "unsafe-rpc-external",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release uses --rpc-external for external binding; use that option.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "rpc_max_subscriptions_per_connection",
        name: "rpc-max-subscriptions-per-connection",
        cases: &[Case {
            values: Values::Any,
            class: Class::Same,
            line: "Set the maximum concurrent subscriptions per connection.",
        }],
        default: Some(Default {
            value: Preset::Number(super::RPC_MAX_SUBSCRIPTIONS_PER_CONNECTION),
            line: "Shukuzo currently defaults to 10000 subscriptions per connection; the recorded node-subtensor serves 1024.",
            overridden_by: Some("experimental_rpc_endpoint"),
        }),
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "rpc_max_connections",
        name: "rpc-max-connections",
        cases: &[Case {
            values: Values::Any,
            class: Class::Same,
            line: "Maximum number of RPC server connections.",
        }],
        default: Some(Default {
            value: Preset::Number(super::RPC_MAX_CONNECTIONS),
            line: "Shukuzo currently defaults to 10000 connections; the recorded node-subtensor serves 100.",
            overridden_by: Some("experimental_rpc_endpoint"),
        }),
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "rpc_message_buffer_capacity_per_connection",
        name: "rpc-message-buffer-capacity-per-connection",
        cases: &[
            Case {
                values: Values::Number { first: 1, last: u32::MAX },
                class: Class::Same,
                line: "Sets the subscription message buffer capacity; ordinary response buffers have their own byte bound.",
            },
            Case {
                values: Values::Number { first: 0, last: 0 },
                class: Class::Refused,
                line: "A message channel needs a positive capacity; use --rpc-message-buffer-capacity-per-connection 1.",
            },
        ],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "pool_type",
        name: "pool-type",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "This release has one transaction pool; omit --pool-type.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["", "import"],
        argument: "state_pruning",
        name: "state-pruning",
        cases: &[
            Case {
                values: Values::Named(&["all"]),
                class: Class::Same,
                line: "Keeps finalized states from genesis; displaced forks are not kept.",
            },
            Case {
                values: Values::Number { first: 1, last: u32::MAX },
                class: Class::Same,
                line: "Sets the positive window of finalized states; reopening may narrow or widen it from the first kept block.",
            },
            Case {
                values: Values::Named(&["archive", "archive-canonical"]),
                class: Class::Refused,
                line: "Shukuzo keeps finalized history; keep every state with --state-pruning all.",
            },
            Case {
                values: Values::Number { first: 0, last: 0 },
                class: Class::Refused,
                line: POSITIVE_WINDOW,
            },
        ],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["", "import"],
        argument: "blocks_pruning",
        name: "blocks-pruning",
        cases: &[
            Case {
                values: Values::Named(&["all"]),
                class: Class::Same,
                line: "Keeps finalized bodies from genesis; displaced forks are not kept.",
            },
            Case {
                values: Values::Number { first: 1, last: u32::MAX },
                class: Class::Same,
                line: "Sets the positive count of finalized bodies. A running node requests missing bodies within the new count.",
            },
            Case {
                values: Values::Named(&["archive", "archive-canonical"]),
                class: Class::Refused,
                line: "Shukuzo keeps finalized history; keep every body with --blocks-pruning all.",
            },
            Case {
                values: Values::Number { first: 0, last: 0 },
                class: Class::Refused,
                line: "Use --blocks-pruning all to keep every finalized body, or a positive number for the count the store keeps.",
            },
        ],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["status"],
        argument: "chain",
        name: "chain",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Status reads one running node; use status --uri URI.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["status"],
        argument: "base_path",
        name: "base-path",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Status reads one running node; use status --uri URI.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["status"],
        argument: "prometheus_uri",
        name: "prometheus-uri",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Status reads one running node; use status --uri URI.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["verify"],
        argument: "base_path",
        name: "base-path",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Verification reads the proof and chain document, never a store; omit --base-path.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "enabled",
        name: "offchain-worker",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo has no offchain workers; omit --offchain-worker.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "indexing_enabled",
        name: "enable-offchain-indexing",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo has no offchain indexing; omit --enable-offchain-indexing.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "telemetry_endpoints",
        name: "telemetry-url",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo has no telemetry client; omit --telemetry-url.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "no_telemetry",
        name: "no-telemetry",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo has no telemetry client; omit --no-telemetry.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "keystore_path",
        name: "keystore-path",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo selects its keystore location; omit --keystore-path.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "password",
        name: "password",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo opens its keystore without a password; omit --password.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "password_interactive",
        name: "password-interactive",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo opens its keystore without a password; omit --password-interactive.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &[""],
        argument: "password_filename",
        name: "password-filename",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo opens its keystore without a password; omit --password-filename.",
        }],
        default: None,
        alias_of: None,
    },
    Row {
        commands: &["", "import"],
        argument: "pruning",
        name: "pruning",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Use --state-pruning to set the kept window, or --state-pruning all to keep every finalized block.",
        }],
        default: None,
        alias_of: Some("state_pruning"),
    },
    Row {
        commands: &["", "import"],
        argument: "keep_blocks",
        name: "keep-blocks",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Use --blocks-pruning to set the count of kept bodies; --state-pruning sets the states.",
        }],
        default: None,
        alias_of: Some("blocks_pruning"),
    },
    Row {
        commands: &[""],
        argument: "no_private_ipv4",
        name: "no-private-ipv4",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo has no private-address policy switch; omit --no-private-ipv4.",
        }],
        default: None,
        alias_of: Some("no_private_ip"),
    },
    Row {
        commands: &[""],
        argument: "allow_private_ipv4",
        name: "allow-private-ipv4",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo has no private-address policy switch; omit --allow-private-ipv4.",
        }],
        default: None,
        alias_of: Some("allow_private_ip"),
    },
    Row {
        commands: &[""],
        argument: "rpc_no_batch_requests",
        name: "rpc_no_batch_requests",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Use --rpc-disable-batch-requests to disable JSON-RPC batches.",
        }],
        default: None,
        alias_of: Some("rpc_disable_batch_requests"),
    },
    Row {
        commands: &["", "import", "query", "shell", "prove", "verify", "status", "check-store"],
        argument: "base_path_short",
        name: "-d",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Use --base-path to select the data directory; for verify, omit -d because verification reads no store; for status, use status --uri URI.",
        }],
        default: None,
        alias_of: Some("base_path"),
    },
    Row {
        commands: &["", "import", "query", "shell", "prove", "verify", "status", "check-store"],
        argument: "log_short",
        name: "-l",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Use --log to set the logging filter.",
        }],
        default: None,
        alias_of: Some("log"),
    },
    Row {
        commands: &["", "import", "query", "shell", "prove", "verify", "status", "check-store"],
        argument: "help_short",
        name: "-h",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Use --help to print command help.",
        }],
        default: None,
        alias_of: Some("help"),
    },
    Row {
        commands: &["", "import", "query", "shell", "prove", "verify", "status", "check-store"],
        argument: "version_short",
        name: "-V",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Use --version to print the package version.",
        }],
        default: None,
        alias_of: Some("version"),
    },
    refused_reference!(
        "database",
        "database",
        "Shukuzo uses its own store; omit --database and use --base-path to select its data directory."
    ),
    refused_reference!(
        "database_cache_size",
        "db-cache",
        "Shukuzo manages its store cache; omit --db-cache."
    ),
    refused_reference!(
        "max_runtime_instances",
        "max-runtime-instances",
        "Shukuzo sizes runtime instances from its execution slots; omit --max-runtime-instances."
    ),
    refused_reference!(
        "runtime_cache_size",
        "runtime-cache-size",
        "Shukuzo sizes its runtime cache from its execution slots; omit --runtime-cache-size."
    ),
    refused_reference!(
        "wasm_method",
        "wasm-execution",
        "Shukuzo uses compiled Wasm execution; omit --wasm-execution."
    ),
    refused_reference!(
        "wasmtime_instantiation_strategy",
        "wasmtime-instantiation-strategy",
        "Shukuzo selects its Wasm instantiation strategy; omit --wasmtime-instantiation-strategy."
    ),
    refused_reference!(
        "wasm_runtime_overrides",
        "wasm-runtime-overrides",
        "Shukuzo executes the chain document's selected runtime code; omit --wasm-runtime-overrides."
    ),
    refused_reference!(
        "trie_cache_size",
        "trie-cache-size",
        "Shukuzo shares its store cache; omit --trie-cache-size."
    ),
    refused_reference!(
        "warm_up_trie_cache",
        "warm-up-trie-cache",
        "Shukuzo opens its shared store cache without a warm-up mode; omit --warm-up-trie-cache."
    ),
    refused_reference!(
        "validator",
        "validator",
        "Shukuzo follows finalized history without authoring; use node-subtensor --validator to author blocks."
    ),
    refused_reference!(
        "no_grandpa",
        "no-grandpa",
        "Shukuzo requires GRANDPA finality; omit --no-grandpa."
    ),
    refused_reference!(
        "force_authoring",
        "force-authoring",
        "Shukuzo follows finalized history without authoring; use node-subtensor --force-authoring to author offline."
    ),
    refused_reference!(
        "tmp",
        "tmp",
        "Shukuzo uses a persistent data directory; select it with --base-path and remove it after stopping."
    ),
    refused_reference!(
        "execution_syncing",
        "execution-syncing",
        "The SDK no longer uses this execution-strategy flag; omit --execution-syncing."
    ),
    refused_reference!(
        "execution_import_block",
        "execution-import-block",
        "The SDK no longer uses this execution-strategy flag; omit --execution-import-block."
    ),
    refused_reference!(
        "execution_block_construction",
        "execution-block-construction",
        "The SDK no longer uses this execution-strategy flag; omit --execution-block-construction."
    ),
    refused_reference!(
        "execution_offchain_worker",
        "execution-offchain-worker",
        "The SDK no longer uses this execution-strategy flag; omit --execution-offchain-worker."
    ),
    refused_reference!(
        "execution_other",
        "execution-other",
        "The SDK no longer uses this execution-strategy flag; omit --execution-other."
    ),
    refused_reference!(
        "execution",
        "execution",
        "The SDK no longer uses this execution-strategy flag; omit --execution."
    ),
    refused_reference!(
        "alice",
        "alice",
        "Shukuzo does not select authoring keys through development shortcuts; use node-subtensor --alice for that mode."
    ),
    refused_reference!(
        "bob",
        "bob",
        "Shukuzo does not select authoring keys through development shortcuts; use node-subtensor --bob for that mode."
    ),
    refused_reference!(
        "charlie",
        "charlie",
        "Shukuzo does not select authoring keys through development shortcuts; use node-subtensor --charlie for that mode."
    ),
    refused_reference!(
        "dave",
        "dave",
        "Shukuzo does not select authoring keys through development shortcuts; use node-subtensor --dave for that mode."
    ),
    refused_reference!(
        "eve",
        "eve",
        "Shukuzo does not select authoring keys through development shortcuts; use node-subtensor --eve for that mode."
    ),
    refused_reference!(
        "ferdie",
        "ferdie",
        "Shukuzo does not select authoring keys through development shortcuts; use node-subtensor --ferdie for that mode."
    ),
    refused_reference!(
        "one",
        "one",
        "Shukuzo does not select authoring keys through development shortcuts; use node-subtensor --one for that mode."
    ),
    refused_reference!(
        "two",
        "two",
        "Shukuzo does not select authoring keys through development shortcuts; use node-subtensor --two for that mode."
    ),
    refused_reference!(
        "sealing",
        "sealing",
        "Shukuzo has no sealing control; use node-subtensor --sealing for manual authoring."
    ),
    refused_reference!(
        "initial_consensus",
        "initial-consensus",
        "Shukuzo derives consensus from the chain; omit --initial-consensus."
    ),
    refused_reference!(
        "max_past_logs",
        "max-past-logs",
        "Shukuzo does not use this Frontier control; omit --max-past-logs."
    ),
    refused_reference!(
        "fee_history_limit",
        "fee-history-limit",
        "Shukuzo does not use this Frontier control; omit --fee-history-limit."
    ),
    refused_reference!(
        "enable_dev_signer",
        "enable-dev-signer",
        "Shukuzo has no development signer; omit --enable-dev-signer and sign transactions outside the node."
    ),
    refused_reference!(
        "execute_gas_limit_multiplier",
        "execute-gas-limit-multiplier",
        "Shukuzo does not use this Frontier control; omit --execute-gas-limit-multiplier."
    ),
    refused_reference!(
        "eth_log_block_cache",
        "eth-log-block-cache",
        "Shukuzo manages its Ethereum caches internally; omit --eth-log-block-cache."
    ),
    refused_reference!(
        "eth_statuses_cache",
        "eth-statuses-cache",
        "Shukuzo manages its Ethereum caches internally; omit --eth-statuses-cache."
    ),
    refused_reference!(
        "frontier_backend_type",
        "frontier-backend-type",
        "Shukuzo has no Frontier database; omit --frontier-backend-type and query history with query or Flight SQL."
    ),
    refused_reference!(
        "frontier_sql_backend_pool_size",
        "frontier-sql-backend-pool-size",
        "Shukuzo has no Frontier SQL backend; omit --frontier-sql-backend-pool-size and query history with query or Flight SQL."
    ),
    refused_reference!(
        "frontier_sql_backend_num_ops_timeout",
        "frontier-sql-backend-num-ops-timeout",
        "Shukuzo has no Frontier SQL backend; omit --frontier-sql-backend-num-ops-timeout and query history with query or Flight SQL."
    ),
    refused_reference!(
        "frontier_sql_backend_thread_count",
        "frontier-sql-backend-thread-count",
        "Shukuzo has no Frontier SQL backend; omit --frontier-sql-backend-thread-count and query history with query or Flight SQL."
    ),
    refused_reference!(
        "frontier_sql_backend_cache_size",
        "frontier-sql-backend-cache-size",
        "Shukuzo has no Frontier SQL backend; omit --frontier-sql-backend-cache-size and query history with query or Flight SQL."
    ),
    refused_reference!(
        "history_backfill",
        "history-backfill",
        "Shukuzo derives backfill from its retained history; omit --history-backfill and select retention with --state-pruning."
    ),
    refused_reference!(
        "enable_warp_sync_checkpoint_rpc",
        "enable-warp-sync-checkpoint-rpc",
        "Shukuzo does not serve grandpa_genWarpSyncCheckpoint; omit --enable-warp-sync-checkpoint-rpc and use authenticated warp sync."
    ),
    Row {
        commands: &[""],
        argument: "db",
        name: "db",
        cases: &[Case {
            values: Values::Any,
            class: Class::Refused,
            line: "Shukuzo uses its own store; omit --db and use --base-path to select its data directory.",
        }],
        default: None,
        alias_of: Some("database"),
    },
];

impl Row {
    /// Whether every value of the option is refused.
    fn refused(&self) -> bool {
        self.cases.iter().all(|case| case.class == Class::Refused)
    }

    fn refusal(&self, case: &Case) -> clap::Error {
        clap::Error::raw(
            ErrorKind::ValueValidation,
            format!("{}: refused; {}", self.option(), case.line),
        )
    }

    fn option(&self) -> String {
        if self.name.starts_with('-') {
            String::from(self.name)
        } else {
            format!("--{}", self.name)
        }
    }

    fn case(&self, matches: &ArgMatches) -> &Case {
        let raw = matches.get_raw(self.argument).and_then(|mut values| values.next());
        // reason: the SDK parser accepted the value and the static cases cover its domain.
        self.cases
            .iter()
            .find(|case| match case.values {
                Values::Any => true,
                Values::Named(names) => raw
                    .and_then(|value| value.to_str())
                    .is_some_and(|value| names.iter().any(|name| value.eq_ignore_ascii_case(name))),
                Values::Number { first, last } => {
                    let number = if matches!(self.argument, "state_pruning" | "blocks_pruning") {
                        matches
                            .get_one::<DatabasePruningMode>(self.argument)
                            .copied()
                            .and_then(custom_window)
                    } else {
                        matches.get_one::<u32>(self.argument).copied()
                    };
                    number.is_some_and(|number| (first..=last).contains(&number))
                }
            })
            .expect("SDK value has a compatibility case")
    }
}

/// The number of blocks a custom pruning mode keeps.
fn custom_window(mode: DatabasePruningMode) -> Option<u32> {
    match mode {
        DatabasePruningMode::Custom(number) => Some(number),
        DatabasePruningMode::Archive | DatabasePruningMode::ArchiveCanonical => None,
    }
}

/// Whether every value of a command's option is refused, as its help hides it.
pub fn refused(command: &str, argument: &str) -> bool {
    ROWS.iter()
        .any(|row| row.argument == argument && row.commands.contains(&command) && row.refused())
}

pub(crate) fn command(mut command: Command, scope: &str) -> Command {
    if scope.is_empty() {
        command = sc_cli::OffchainWorkerParams::augment_args(command);
        command = sc_cli::TelemetryParams::augment_args(command);
        command = sc_cli::KeystoreParams::augment_args(command);
        let sdk = sc_cli::RunCmd::augment_args(Command::new("shukuzo"));
        for arg in sdk.get_arguments() {
            if refused(scope, arg.get_id().as_str())
                && !command.get_arguments().any(|existing| existing.get_id() == arg.get_id())
            {
                command = command.arg(arg.clone());
            }
        }
        command = ReferenceParams::augment_args(command);
    }
    command = command
        .disable_help_flag(true)
        .disable_version_flag(true)
        .arg(Arg::new("help").long("help").action(ArgAction::Help).help("Print help"))
        .arg(Arg::new("version").long("version").action(ArgAction::Version).help("Print version"))
        .mut_args(|arg| argument(scope, arg.short(None).alias(None).short_alias(None)));
    for row in ROWS.iter().filter(|row| row.commands.contains(&scope)) {
        if let Some(original) = row.alias_of {
            // reason: every former spelling names an argument on the same command.
            let original = command
                .get_arguments()
                .find(|arg| arg.get_id().as_str() == original)
                .expect("former spelling names an existing argument")
                .clone();
            let mut arg = original
                .id(row.argument)
                .long(None)
                .short(None)
                .default_value(None::<&str>)
                .hide(true);
            if matches!(arg.get_action(), ArgAction::Help | ArgAction::Version) {
                arg = arg.action(ArgAction::SetTrue);
            }
            if arg.get_action().takes_values() {
                arg = arg.value_parser(clap::builder::OsStringValueParser::new());
            }
            arg = if row.name.starts_with('-') {
                arg.short(row.name.chars().nth(1))
            } else {
                arg.long(row.name)
            };
            command = command.arg(arg);
        }
    }
    command
}

pub(crate) fn argument(command: &str, mut arg: Arg) -> Arg {
    if let Some(row) = ROWS
        .iter()
        .find(|row| row.argument == arg.get_id().as_str() && row.commands.contains(&command))
    {
        if row.refused() {
            arg = arg.hide(true);
        }
        if let Some(default) = &row.default {
            arg = match default.value {
                Preset::Text(value) => arg.default_value(value),
                Preset::Number(value) => arg.default_value(format!("{value}")),
            };
        }
    }
    arg
}

/// Whether the argument of `row` on the command at `scope` is the one printed as `invalid`.
fn names_invalid(command: &Command, row: &Row, scope: &str, invalid: &str) -> bool {
    let selected = if scope.is_empty() { Some(command) } else { command.find_subcommand(scope) };
    selected.is_some_and(|selected| {
        selected
            .get_arguments()
            .any(|arg| arg.get_id().as_str() == row.argument && format!("{arg}") == invalid)
    })
}

/// Whether any command takes the argument printed as `printed`.
fn taken(command: &Command, printed: &str) -> bool {
    let subcommands = command.get_subcommands().map(|child| (child.get_name(), child));
    core::iter::once(("", command)).chain(subcommands).any(|(scope, selected)| {
        selected
            .get_arguments()
            .any(|arg| !refused(scope, arg.get_id().as_str()) && format!("{arg}") == printed)
    })
}

pub(crate) fn value_error(command: &mut Command, error: clap::Error) -> clap::Error {
    use clap::error::{ContextKind, ContextValue};

    if !matches!(error.kind(), ErrorKind::InvalidValue | ErrorKind::ValueValidation) {
        return error;
    }
    let Some(ContextValue::String(invalid)) = error.get(ContextKind::InvalidArg) else {
        return error;
    };
    // clap builds subcommands lazily; matching spans every catalogue scope.
    command.build();
    // reason: a spelling some command takes keeps clap's own error for its value.
    if taken(command, invalid) {
        return error;
    }
    let row = ROWS.iter().find(|row| {
        row.refused()
            && row.commands.iter().any(|scope| names_invalid(command, row, scope, invalid))
    });
    match row {
        // reason: catalogue rows contain a case, and wholly refused cases share one remedy.
        Some(row) => row.refusal(row.cases.first().expect("catalogue rows contain a case")),
        None => error,
    }
}

/// Resolves the selected command once, before configuration, and returns its warning lines.
/// Refusals precede warnings, and diagnostics contain no command-line value.
pub fn resolve(matches: &ArgMatches) -> Result<Vec<String>, clap::Error> {
    let (mut command, mut selected) = (String::new(), matches);
    while let Some((name, child)) = selected.subcommand() {
        if !command.is_empty() {
            command.push(' ');
        }
        command.push_str(name);
        selected = child;
    }
    let rows = ROWS.iter().filter(|row| row.commands.contains(&command.as_str()));
    for row in rows.clone() {
        if selected.value_source(row.argument) == Some(ValueSource::CommandLine) {
            let case = row.case(selected);
            if case.class == Class::Refused {
                return Err(row.refusal(case));
            }
        }
    }
    let mut warnings = Vec::new();
    for row in rows {
        let source = selected.value_source(row.argument);
        if matches!(source, None | Some(ValueSource::DefaultValue))
            && let Some(default) = &row.default
            && !default.overridden_by.is_some_and(|argument| selected.contains_id(argument))
        {
            warnings.push(format!("warning: --{}: {}", row.name, default.line));
        }
    }
    Ok(warnings)
}
