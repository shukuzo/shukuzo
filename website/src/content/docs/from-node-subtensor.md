---
title: Migration
documentTitle: Switch from node-subtensor | Shukuzo
lede: What carries over from node-subtensor, what differs and how to run both on one host.
---

Most `node-subtensor` flags, RPC methods and peer protocols carry over unchanged.

## The same

| Area | As on `node-subtensor` |
|---|---|
| Network flags | `--port`, `--listen-addr`, `--bootnodes`, `--reserved-nodes`, `--reserved-only`, `--public-addr`, `--node-key`, `--node-key-file`, `--allow-private-ip`, `--no-private-ip`, `--name`, `--discover-local`, `--no-mdns` |
| Block production | `--validator` with authority keys, development roles and `--sealing`. See [local chains](/docs/cli#run-a-local-chain) |
| `--sync` values | `warp` and `full` |
| Pruning flags | `--state-pruning` (`--pruning`) and `--blocks-pruning` (`--keep-blocks`) with `archive-canonical`, `archive` or a positive count `N`. Defaults are 256 states and all bodies |
| JSON-RPC flags | `--rpc-port`, `--rpc-external` (`--unsafe-rpc-external`), `--rpc-methods`, `--rpc-max-connections`, `--rpc-max-subscriptions-per-connection`, `--rpc-cors`, `--rpc-rate-limit`, `--rpc-rate-limit-whitelisted-ips`, `--rpc-rate-limit-trust-proxy-headers` |
| JSON-RPC limits | Up to 10,000 shared JSON-RPC and Flight SQL connections (sized to host memory and open-file limit) and 10,000 subscriptions per connection |
| Prometheus | `--prometheus-port`, `--prometheus-external`, `--no-prometheus` and the `substrate_*` metrics |
| Keystore and logs | `--keystore-path`, `--password`, `--password-filename`, `-l target=level`, `RUST_LOG`, `--disable-log-color` |
| JSON-RPC methods | Core Substrate (`chain`, `state`, `childstate`, `author`, `system`, `payment`, `chainHead_v1`, `chainSpec_v1`, `transaction_v1`, `transactionWatch_v1`, `archive_v1`), Subtensor's 41 custom methods, and Frontier's 55 Ethereum methods (`eth_*`, `net_*`, `web3_*`, `debug_*`) |
| Peer-to-peer | Block, state and warp requests, GRANDPA and transactions |
| Stopping | SIGINT or SIGTERM. Tasks get at most 60 seconds |
| Bittensor's tools | `btcli` and the Python SDK work unchanged ([btcli and SDK](/docs/bittensor-tools)) |

`rpc_methods` returns the full list of methods from a running node.

## What differs

| Area | In Shukuzo |
|---|---|
| `--chain` | Takes `finney` (default), `dev`, `local` or a chain spec file (raw storage or `runtimeGenesis` config/patch) |
| `--sync` | Defaults to `warp` on live chains (`full` on local). `fast` and `fast-unsafe` are refused |
| Other Substrate flags | Options Shukuzo decides itself, such as cache sizes, pool limits, peer counts and `--no-telemetry`, are accepted with no effect and listed once at start in `Ignoring options with no effect` |
| Override flags | `--experimental-rpc-endpoint`, `--password-interactive` and `--wasm-runtime-overrides` are refused with a one-line remedy (exit status 2) |
| Telemetry | None sent. `telemetryEndpoints` is ignored |
| Busy ports | JSON-RPC (9944) and any specified port must bind. Busy default P2P, Flight SQL or Prometheus ports log `Warning Service disabled` and skip that listener ([Ports](/docs/ports#when-a-port-is-in-use)) |
| Offchain workers | Workers run on authorities by default. The node exposes no offchain storage RPC |
| `archive_v1` | Served when both `--state-pruning archive-canonical` and `--blocks-pruning archive-canonical` are set |
| `shukuzo_status` | Returns chain, store, history and sync state |
| Data layout | Store in `chains/ID/store` under the base path. Finney's `ID` is `bittensor` |
| Database | Flat state (`state.redb`), store (`store.redb`) and immutable history files |
| SQL | Arrow Flight SQL on port 8815. `--rpc-external` opens it with JSON-RPC, and `--query-memory` bounds serving and query memory |
| Peer history sync | Serves and fetches checked `Changes` files over `/<genesis>/shukuzo/history/1` |

See [CLI](/docs/cli#other-substrate-options) for every no-effect and refused option.

## Log lines

By default Shukuzo logs its events and Substrate warnings and errors only (`-l sync=info` restores Substrate's `sync` info lines), so milestones read differently.

| `node-subtensor` | Shukuzo |
|---|---|
| `Warp sync is complete` | `Imported state of #N`, then `Receiving` for archives and windows over 4,096 blocks |
| `Imported #N` | `Imported #N` for each head block. `Synced` marks the end of sync |
| `Running JSON-RPC server: addr=` | `Running JSON-RPC server: addr=` followed by `A,` for one bound address or `A,B` for two |

[Monitoring](/docs/monitoring#log-lines-of-a-healthy-node) lists the lines of a healthy node in order.

## On one host

Both nodes use ports 30333, 9944 and 9615. Give each listener a free port to keep both nodes reachable.

```sh
shukuzo --base-path /srv/shukuzo --state-pruning 100000 \
  --port P2P_PORT --rpc-port RPC_PORT --prometheus-port PROMETHEUS_PORT
```

Use `--no-prometheus` to disable Prometheus, and pass `--connect http://127.0.0.1:RPC_PORT` to `shukuzo status`. Flight SQL (8815) does not clash with `node-subtensor` ([Ports](/docs/ports)).
