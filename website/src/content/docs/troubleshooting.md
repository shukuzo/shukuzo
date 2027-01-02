---
title: Troubleshooting
documentTitle: Bittensor node troubleshooting | Shukuzo
lede: Find the message the node printed and what to do about it.
---

Failed commands print one `Error` line and exit 1. Usage errors print before logging starts and exit 2.

If your problem is not here, ask on [Discord](https://discord.gg/EbV428WbZk).

## Starting

### Refused or unknown option

```text
error: --password-interactive: Shukuzo asks for no password at a prompt; give it with --password-filename
```

See [CLI](/docs/cli#flags-shukuzo-refuses) for refused and no-effect options.

### Invalid pruning value

```text
error: invalid value 'all' for --state-pruning: expected archive-canonical, archive or a positive number
```

`archive` aliases `archive-canonical`, while `all` and `0` are refused ([Pruning](/docs/keeping)).

## Chain spec and store

### Genesis hash alone

```text
the chain spec provides no genesis storage or runtime configuration
```

Supply raw storage or `runtimeGenesis` in the [chain spec](/docs/glossary#chain-spec).

### A changed spec on an existing store

```text
chain spec changes INPUT, which this store has used through block N; restore it, or sync the chain into another store directory
```

Changes to genesis, `blocksPerFile`, or hard forks and code substitutes used through block `N` are refused (entries after `N` are allowed). Restore the original chain spec or sync into a new `--base-path`.

### A contradicting warp checkpoint

```text
the warp sync checkpoint at block N contradicts the stored canonical chain; pass the checkpoint this store was synced with, or sync into a new base path
```

### Another chain's spec on a store

```text
store holds the chain with genesis 0x…; use the chain spec it was created with, or another store directory
```

Pass the store's `--chain` or use another `--base-path`.

### An incompatible store format

```text
the store holds PATH with another type than its format declares; keep it and sync into a new base path
```

Open the store with a release at least as new as the one that wrote it, or follow [Format compatibility](/docs/upgrading#format-compatibility).

### Converting between archive and finite state window

```text
store keeps every state; omit --state-pruning or give --state-pruning archive-canonical
store keeps the states of the last N blocks; omit --state-pruning or give it a number of blocks
```

Archive and windowed state stores cannot convert. Omit `--state-pruning` to keep the stored mode, or use a new `--base-path` ([Pruning](/docs/keeping#change-what-a-store-keeps)).

### Missing host function for a newer runtime

```text
block #N runs code that needs host function NAME, which this Shukuzo lacks; a newer Shukuzo runs it
```

Follow [Upgrading](/docs/upgrading).

## Ports

See [When a port is in use](/docs/ports#when-a-port-is-in-use) for which listeners stop startup and which log `Warning Service disabled`.

### Flight SQL port in use

```text
bind the Flight SQL listener at 127.0.0.1:8815: Address already in use (os error 98); free it or set another with --flight-port
```

The port may be taken on IPv4 or IPv6 ([IPv4 and IPv6](/docs/ports#ipv4-and-ipv6)).

### Prometheus port in use

```text
bind the Prometheus listener at 127.0.0.1:9615: Address already in use (os error 98); free it or set another with --prometheus-port
```

Disable metrics with `--no-prometheus`, or see [On one host](/docs/from-node-subtensor#on-one-host) when running beside `node-subtensor`.

### JSON-RPC port in use

```text
bind the JSON-RPC listener at 127.0.0.1:9944: Address already in use (os error 98); free it or set another with --rpc-port
```

Point `shukuzo status --connect` at the new port after moving it. See [On one host](/docs/from-node-subtensor#on-one-host) when running beside `node-subtensor`.

## Sync and peers

### Fast sync requested

```text
error: invalid value 'fast' for --sync: expected full or warp
```

Omit `--sync` for `warp` on live chains, or pass `--sync full`.

### No peers

```text
Waiting for 3 peers to warp, 0 connected
```

Outside warp, a node without peers reports `no connected sync peers` and warns after 60 seconds without progress (a dev authority needs no peers). Check outbound access to port 30333 and the spec's boot nodes, or pass `--bootnodes` or `--reserved-nodes`.

## Querying and status

### Reading a store the node holds

```text
another Shukuzo process has this store open; stop it, or query it through its Flight SQL URI
```

Offline commands (`prove`, `check-store`, `purge-chain`) require a stopped node (`purge-chain` prints `the store is in use by a running node`). Use `shukuzo query` while the node runs.

### Passing `--base-path` or `--chain` to `query`

```text
error: unexpected argument '--base-path' found
```

`shukuzo query` connects to a running node over Flight SQL. To query a stopped store, run a local `--reserved-only` node on a copy ([Backups](/docs/data#back-up-a-store)).

### A block outside the kept history

```text
declarations: no history is kept at block N
```

The block is before the first kept state or past the finalized head. `shukuzo status` shows the kept range (`History   states #N to #M`).

### A command that cannot find the store

```text
no store at PATH; pass the --base-path and --chain the node runs with
```

`--chain` defaults to `finney`. Pass it for other chains.

### Status with no node reachable

```text
query shukuzo_status at http://127.0.0.1:9944/: …
```

Start the node, or pass `--connect http://HOST:PORT` with its JSON-RPC port.

### Nothing listening at the Flight SQL address

```text
no node answers at 127.0.0.1:8815. Start the node, or name another with --connect.
```

Confirm the node logged `Running Flight SQL server` and connect with `http://`, because the port itself has no TLS.

### No secure connection to a node behind a TLS proxy

```text
no secure connection to node.example.org: transport error: invalid peer certificate: …
```

The text after the address is the reason. `invalid peer certificate` means that your system does not trust the proxy's certificate, or that it is for another name or has expired.

### Duplicate column names in JSON or Parquet export

```text
Schema error: JSON has duplicate object key "block" at row …
Schema error: duplicate export field "block" at row
```

Rename duplicate columns with `AS`, or export with `--format csv`.

## Proofs

### An interval reaching the open file range

```text
an interval proof can end at block N at the latest: later blocks are in the file range still open, and become provable once the store writes it
```

Interval proofs cover closed file ranges. Set `--to` below the open head range (starting at `applied` in `shukuzo status`).

### A proof over the verification budget

```text
the proof needs more than the 256 MiB a verifier allows, so prove fewer blocks or keys
```

`prove` wrote nothing. Prove a shorter range or fewer entries.

## Disk

### Disk full

```text
No space left on device
```

If a sync to disk fails, the node aborts with SIGABRT after printing:

```text
cannot synchronize PATH: …
```

Free space and restart. The store opens at its last synced state.

## Stopping by itself

### A stop after 22 days

```text
panicked at 'attempt to add with overflow', vendor/litep2p/src/protocol/mdns.rs:167
```

Every 30 seconds a node looks for others on its local network and numbers each search. In versions up to 0.1.4, that number reaches its limit after 22 days without a restart, and the node exits. No data is affected. Start the node again and [upgrade](/docs/upgrading) to 0.1.5 or newer. Until then, `--no-mdns` turns this search off.

## Store integrity

Stop the node and run `shukuzo check-store --base-path PATH` to check `store.redb` and `state.redb` ([Check a store](/docs/data#check-a-store)).
