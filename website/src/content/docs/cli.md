---
title: CLI
documentTitle: Shukuzo CLI reference
lede: Every command and flag of the shukuzo binary, with defaults and exit statuses.
---

`shukuzo` with no subcommand runs a node. Subcommands run one task and exit.

## Flags of every command

| Flag | Value | Default | Effect |
|---|---|---|---|
| `--log`, `-l` | `DIRECTIVES` | none | Log filter directives, as `RUST_LOG` takes them |
| `--disable-log-color` | | off | Write log lines without terminal colour |
| `--help`, `-h` | | | Prints help (also `shukuzo help [COMMAND]`) |
| `--version`, `-V` | | | Prints the version, as `shukuzo 0.1.5` |

Commands that open a store take `--chain` (default `finney`) and `--base-path` or `-d` ([Base path](/docs/data#base-path)). `verify` takes only `--chain`. `query` and `status` connect to a running node with `--connect` and take neither.

## shukuzo

```sh
shukuzo [OPTIONS]
```

Follow or author blocks and serve JSON-RPC and Flight SQL from one store.

| Flag | Value | Default | Effect |
|---|---|---|---|
| `--chain` | `CHAIN` | `finney` | `finney`, `test_finney`, `dev`, `local` or a chain spec file |
| `--base-path`, `-d` | `PATH` | platform data dir | Data directory ([Backups](/docs/data#base-path)) |
| `--dev` | | off | Default to the dev chain, Alice, forced authoring and a temporary base |
| `--validator` | | off | Run as an authority with installed keys |
| `--alice`, `--bob`, `--charlie`, `--dave`, `--eve`, `--ferdie`, `--one`, `--two` | | Alice with `--dev`, otherwise none | Select one development authority |
| `--force-authoring` | | on with `--dev` | Author without peers |
| `--sealing` | `MODE` | off | Run as an authority with `manual`, `instant` or a positive interval in milliseconds |
| `--no-grandpa` | | off | Follow finality without voting |
| `--name` | `NAME` | development key name or empty | Set the node name |
| `--discover-local` | | on with `--dev` and `--chain local` | Include non-global addresses in peer discovery |
| `--no-mdns` | | on with `--dev` | Disable multicast DNS discovery |
| `--offchain-worker` | `MODE` | `when-authority` | `never` disables workers. With `always` or `when-authority`, workers run only on authorities, as in `node-subtensor` |
| `--tmp` | | on with `--dev` unless a base path is given | A temporary data directory, removed when the node stops |
| `--state-pruning` | `MODE` | `256` (new store) | `archive-canonical`, `archive` or the last `N` finalized states (`--pruning` alias) |
| `--blocks-pruning` | `MODE` | `archive-canonical` (new store) | `archive-canonical`, `archive` or the last `N` finalized bodies (`--keep-blocks` alias) |
| `--sync` | `MODE` | `warp` (live), `full` (local) | `full` or `warp`. `fast` and `fast-unsafe` are invalid |
| `--rpc-external` | | off | Serve JSON-RPC and Flight SQL on every interface, without authentication (`--unsafe-rpc-external` alias) |
| `--rpc-methods` | `SET` | `auto` | JSON-RPC methods to expose: `auto`, `safe` or `unsafe` |
| `--rpc-max-connections` | `COUNT` | up to `10000` | Shared connection limit for JSON-RPC and Flight SQL, sized to memory and open-file limit when omitted |
| `--rpc-max-subscriptions-per-connection` | `COUNT` | `10000` | Maximum subscriptions per JSON-RPC connection |
| `--enable-warp-sync-checkpoint-rpc` | | off | Export [GRANDPA recovery checkpoints](/docs/json-rpc#warp-sync-after-a-forced-grandpa-change) |
| `--enable-query-storage-rpc` | | off | Answer [`state_queryStorage`](/docs/json-rpc#storage-changes-over-a-range) for every caller where the node has the range's storage changes |
| `--rpc-cors` | `ORIGINS` | any with `--dev` or external RPC, local otherwise | Allowed browser origins, comma-separated, or `all` |
| `--rpc-rate-limit` | `COUNT` | off | JSON-RPC calls per minute per connection |
| `--rpc-rate-limit-whitelisted-ips` | `CIDR...` | none | CIDR ranges exempt from the JSON-RPC rate limit |
| `--rpc-rate-limit-trust-proxy-headers` | | off | Trust `Forwarded`, `X-Forwarded-For` and `X-Real-Ip` for the rate-limit whitelist |
| `--prometheus-external` | | off | Serve metrics on every interface |
| `--port` | `PORT` | `30333` | The peer-to-peer port |
| `--listen-addr` | `ADDR...` | none | Peer-to-peer listen addresses, in place of `--port`'s |
| `--rpc-port` | `PORT` | `9944` | The JSON-RPC port |
| `--flight-port` | `PORT` | `8815` | The Flight SQL port |
| `--query-memory` | `BYTES` | host memory less node needs | Shared memory budget for serving and SQL query workers (bytes, or `K`/`M`/`G`/`T`, `KiB`/`MiB`/`GiB`/`TiB`) |
| `--prometheus-port` | `PORT` | `9615` | The metrics port |
| `--no-prometheus` | | off | Serve no metrics |
| `--public-addr` | `ADDR...` | none | Addresses peers reach this node at (include `/ws` for non-authorities, e.g. `/ip4/IP/tcp/30333/ws`) |
| `--bootnodes` | `ADDR...` | spec's boot nodes | Peers to start from, beside the chain spec's |
| `--reserved-nodes` | `ADDR...` | none | Peers to stay connected to |
| `--reserved-only` | | off | Connect only to reserved peers |
| `--node-key-file` | `FILE` | `network/secret_ed25519` | The peer key file, created when absent |
| `--node-key` | `KEY` | none | The peer key, 32 bytes of hex |
| `--keystore-path` | `PATH` | `keystore` | The keystore directory under the chain's data directory |
| `--password` | `PASSWORD` | none | The keystore password |
| `--password-filename` | `PATH` | none | File holding the keystore password |

See [Ports](/docs/ports#when-a-port-is-in-use) for busy listeners.

Omitting pruning flags preserves an existing store's settings ([Pruning](/docs/keeping)).

### Private addresses

The node dials a private address when you name it (`--bootnodes`, `--reserved-nodes`), or when another node reports it and it lies in a network one of this host's interfaces is attached to. It never dials other private addresses, so a node on a rented server leaves the provider's network alone.

### Run a local chain

Start a temporary chain with its Aura authority.

```sh
shukuzo --dev --one
```

The dev authority is `//One` (local roster `//One` through `//Four`). Only roster keys can sign, so pass `--one` to override `--dev`'s Alice default. Run one process per authority with its own `--base-path`.

Set `SUBTENSOR_LOCALNET_RUNTIME_WASM` to a Wasm file to replace the embedded runtime for `dev` or `local`. Pass a clone spec by file.

Every sealing mode accepts `engine_createBlock` and `engine_finalizeBlock` over [JSON-RPC](/docs/json-rpc#methods-served). `manual` waits for a request. `instant` builds on pool imports. An interval seals and finalizes even empty blocks. The timestamp advances one slot per block. Sealing uses the fixed development shield pair and stops GRANDPA voting. Aura rotates shield keys on local import. SQL reads finalized blocks.

### Other Substrate options

Any other Substrate node option is either accepted with no effect, and named once on the `Ignoring options with no effect` line at start, or refused with what to do instead.

| Group | Accepted with no effect | What Shukuzo does instead |
|---|---|---|
| Storage and cache | `--database`, `--db`, `--db-cache`, `--trie-cache-size`, `--warm-up-trie-cache` | Keeps its own databases and caches, 64 to 256 MiB for the store scaled to host memory |
| Runtime | `--execution`, `--execution-block-construction`, `--execution-import-block`, `--execution-offchain-worker`, `--execution-other`, `--execution-syncing`, `--wasm-execution`, `--wasmtime-instantiation-strategy`, `--max-runtime-instances`, `--runtime-cache-size` | Uses wasmtime with 8 node call slots, CPU-scaled serving call slots within `--query-memory`, and a 2-runtime cache |
| Private addresses | `--allow-private-ip`, `--allow-private-ipv4`, `--no-private-ip`, `--no-private-ipv4` | Decides by the networks this host is attached to. See [private addresses](#private-addresses) |
| Network and peers | `--network-backend`, `--in-peers`, `--in-peers-light`, `--out-peers`, `--max-parallel-downloads`, `--max-blocks-per-request`, `--kademlia-disjoint-query-paths`, `--kademlia-replication-factor`, `--ipfs-server`, `--node-key-type`, `--unsafe-force-node-key-generation` | Uses litep2p with 8 outgoing, 32 incoming full and 100 incoming light peers, 128 blocks per request and no IPFS |
| RPC and pool | `--rpc-disable-batch-requests`, `--rpc_no_batch_requests`, `--rpc-max-batch-request-len`, `--rpc-message-buffer-capacity-per-connection`, `--rpc-max-request-size`, `--rpc-max-response-size`, `--pool-kbytes`, `--pool-limit`, `--pool-type`, `--tx-ban-seconds` | Serves batches of any length, a 64-message buffer per connection, 15 MiB requests and 56 MiB answers. The transaction pool keeps the SDK's default limits |
| Telemetry and logs | `--no-telemetry`, `--telemetry-url`, `--tracing-receiver`, `--tracing-targets`, `--detailed-log-output`, `--enable-log-reloading`, `--enable-offchain-indexing` | No telemetry or offchain indexing. Logs use tracing |
| Subtensor | `--initial-consensus`, `--history-backfill` | Reads consensus from the chain and maintains its own history |
| Frontier | `--max-past-logs`, `--fee-history-limit`, `--execute-gas-limit-multiplier`, `--eth-log-block-cache`, `--eth-statuses-cache`, `--frontier-backend-type`, `--frontier-sql-backend-pool-size`, `--frontier-sql-backend-num-ops-timeout`, `--frontier-sql-backend-thread-count`, `--frontier-sql-backend-cache-size` | Serves Ethereum requests from the Shukuzo store |

### Flags Shukuzo refuses

Refused with a one-line message and exit status 2:

| Flag | Answer |
|---|---|
| `--enable-dev-signer` | `Sign transactions locally and submit them with eth_sendRawTransaction` |
| `--experimental-rpc-endpoint` | `Shukuzo serves JSON-RPC at --rpc-port, on every interface with --rpc-external; use those` |
| `--password-interactive` | `Shukuzo asks for no password at a prompt; give it with --password-filename` |
| `--wasm-runtime-overrides` | `Shukuzo runs the chain's own code and its chain spec's codeSubstitutes; remove it` |

## Chain and key commands

All four commands take `--chain` and `--base-path` (`-d`). `--dev` changes the default chain to `dev`.

`build-spec` prints the spec. `--raw` expands genesis. `--node-key` or `--node-key-file` supplies the default boot node's identity. `--disable-default-bootnode` omits that peer.

`key insert` requires `--scheme` (`Sr25519`, `Ed25519` or `Ecdsa`), `--suri` and a four-byte `--key-type`. Use `--keystore-path` to select the keystore and `--password` or `--password-filename` to unlock it.

`key generate-node-key` writes the peer secret to stdout unless you choose one destination with `--file`, `--base-path` or `--default-base-path`. `--bin` writes bytes instead of hex.

`purge-chain` removes the stopped chain's `store/` and `history/`. `-y` skips confirmation.

## shukuzo query

```sh
shukuzo query [OPTIONS] [SQL]
```

Runs SQL on the running node over Flight SQL. Without `SQL` it opens the interactive prompt, or reads statements from piped input. `--format` and `--output` require an inline `SQL` argument.

| Flag | Value | Default | Effect |
|---|---|---|---|
| `--connect` | `URI` | `http://127.0.0.1:8815` | The running node's Flight SQL URI, `http://` or `https://` |
| `--format` | `table`, `json`, `csv`, `parquet` | `table` | Output format |
| `--output` | `PATH` | standard output | Output file (required for `parquet`) |

SQL that begins with a `--` comment goes after a `--` separator:

```sh
shukuzo query -- "-- note"$'\n'"SELECT 1"
```

Each query prints its cost to standard error as `blocks read, bytes fetched, bytes held`. See [SQL](/docs/sql).

## shukuzo status

```sh
shukuzo status [OPTIONS]
```

Prints the running node's chain, peers, kept blocks, history and sync state from one `shukuzo_status` JSON-RPC call. See [Monitoring](/docs/monitoring#status).

| Flag | Value | Default | Effect |
|---|---|---|---|
| `--connect` | `URI` | `http://127.0.0.1:9944` | The running node's JSON-RPC URI, `http://` or `https://` |

## shukuzo prove

```sh
shukuzo prove --output PATH --at BLOCK --key KEY [--trie KEY] [OPTIONS]
shukuzo prove --output PATH --from BLOCK --to BLOCK --entry ENTRY [OPTIONS]
```

Writes a state proof of storage values at one finalized block, or of entries' changes over an interval. It opens the store exclusively, so stop the node first. See [Proofs](/docs/proofs).

| Flag | Value | Default | Effect |
|---|---|---|---|
| `--output` | `PATH` | none, required | The proof file |
| `--at` | `BLOCK` | none | The finalized block whose state a point proof reads, by number or 0x-prefixed hash |
| `--key` | `KEY` | none | A 0x-prefixed storage key to prove, repeatable |
| `--trie` | `KEY` | none | The 0x-prefixed child trie key the `--key` values belong to |
| `--from` | `BLOCK` | none | The first block an interval proof covers |
| `--to` | `BLOCK` | none | The last block, below the file range open at the head |
| `--entry` | `ENTRY` | none | `Pallet.Entry`, a 0x-prefixed child trie key or an `a::b` type path, repeatable |
| `--base-path`, `-d` | `PATH` | platform data dir | The stopped store's data directory |
| `--chain` | `CHAIN` | `finney` | `finney`, `test_finney`, `dev`, `local` or a chain spec file |

`prove` refuses any proof that needs more memory than `verify`'s 256 MiB budget, which holds [one block at a time](/docs/proofs#prove-changes-over-a-range).

## shukuzo verify

```sh
shukuzo verify [OPTIONS] PROOF
```

Checks a proof against the chain spec given by `--chain` and prints the proven values as JSON. It opens no store, so it runs beside a running node.

## shukuzo check-store

```sh
shukuzo check-store [OPTIONS]
```

Checks `store.redb` and `state.redb` exclusively (stop the node first), printing `Store integrity: ok` (exit 0) or `Store integrity: repaired` (exit 3). See [Check a store](/docs/data#check-a-store).

## Exit status

| Event | What happens | Exit status |
|---|---|---|
| SIGINT or SIGTERM to a running node | Prints `Stopping`, waits at most 60 s for tasks, closes the store, prints `Stopped` | 0 |
| A configured hard fork crossed | Prints `Crossed` and stops so the service manager restarts it | 0 |
| A second signal while stopping | Waits only for the GRANDPA voter, up to the deadline, and for the store to close | 130 |
| A signal during start | Stops at once, without waiting for the store to open | 0, or 130 with a second signal |
| A failed start or a failing essential task | Prints one `Error` line with the cause, stops its tasks and closes the store if open | 1 |
| A signal to `query`, `prove`, `verify`, `status` or `check-store` | Stops, leaving the output incomplete | 130 |
| A usage error (unknown flag, bad value or refused option) | Prints the error and usage line, creates nothing | 2 |
| `check-store` repaired the database | Prints `Store integrity: repaired` | 3 |
| A failed synchronization to disk | Prints one `Error` line naming the file, then aborts | Killed by SIGABRT |

## Refusal statuses

| Cause | Flight SQL |
|---|---|
| The block is pruned, not yet imported, or has no kept history or checked header | `NotFound` |
| A malformed or unserved request, or one that conflicts with the store | `InvalidArgument` |
| A memory, concurrency or row limit reached | `ResourceExhausted` |
| The node is stopping, or another client waited a block time for a query worker | `Unavailable` |
| The client read no output for 10 seconds | `DeadlineExceeded` |
| The store's disk failing, or the store missing a record | `Internal` |
| Login, transactions or an unsupported SQL or Flight feature | `Unimplemented` |
| The node has no committed finalized block yet | `FailedPrecondition` |
