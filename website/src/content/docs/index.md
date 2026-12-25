---
title: Documentation
documentTitle: Bittensor node documentation | Shukuzo
lede: Run a Shukuzo node, query Bittensor's chain history and see how it works.
---

Without authority keys Shukuzo follows the chain. With them it authors blocks.

Shukuzo keeps state in one ordered table and history in immutable files, answers JSON-RPC and SQL from that store, and checks every kept state against its block header.

```drawing listeners What connects to a Shukuzo node, and on which port
```

## Why run your own node

Bittensor's public Finney endpoints are shared and rate-limited to about one request per second per IP:

- `wss://entrypoint-finney.opentensor.ai:443`, the main entry point
- `wss://lite.chain.opentensor.ai:443`, a lite node that keeps about the last 300 blocks of state
- `wss://archive.chain.opentensor.ai:443`, an archive node

Your own node answers JSON-RPC locally with no default rate limit and keeps as much history as you choose ([Pruning](/docs/keeping)).

## Start

- [Quick start](/docs/quick-start): build, start on Finney, run a first query
- [Run a local chain](/docs/cli#run-a-local-chain)
- [Build](/docs/build): prerequisites and the two builds
- [Migration](/docs/from-node-subtensor): what is the same and what differs

## Run a node

- [Pruning](/docs/keeping): the default window, a larger one or every block
- [Service](/docs/service): the systemd unit
- [Ports](/docs/ports): the four listeners and their flags
- [Backups](/docs/data): layout, backup and restore
- [Monitoring](/docs/monitoring): status, log lines and Prometheus
- [Upgrading](/docs/upgrading): replace the binary, keep the store
- [Troubleshooting](/docs/troubleshooting): each error and what to do

## Query

- [Public node](/docs/public-node): query ours, with nothing to install
- [SQL](/docs/sql): connect, run statements, export results
- [Relations](/docs/relations): every table and its columns
- [Storage entries](/docs/storage-entries): every entry as a table, and Bittensor's reads
- [Functions](/docs/functions): storage, index and runtime calls
- [Storage examples](/docs/recipes): balances, stake and subnets
- [Block examples](/docs/block-examples): blocks, extrinsics and events
- [JSON-RPC](/docs/json-rpc): methods served and runtime API calls
- [btcli and SDK](/docs/bittensor-tools): Bittensor's tools against your node
- [Proofs](/docs/proofs): prove storage values and verify them

## Understand

- [How it works](/docs/how-it-works): state, history, execution and serving
- [Comparison](/docs/numbers): disk, memory, sync and JSON-RPC figures
- [Glossary](/docs/glossary): the words these pages use

## Reference

- [CLI](/docs/cli): every command and flag
- [Metrics](/docs/metrics): every metric the node serves
- [Logs](/docs/log-events): each log event and when it appears
