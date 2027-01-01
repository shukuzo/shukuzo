---
title: Quick start
documentTitle: Run a Bittensor node | Shukuzo
lede: Get Shukuzo, start a node on Finney and run a first query.
---

[Docker](/docs/docker) runs a node with one command.

## 1. Get the binary

Each [release](https://github.com/shukuzo/shukuzo/releases/latest) has a binary for Linux on x86-64 and ARM and for macOS on Apple silicon. To build it from source instead, install the [prerequisites](/docs/build#prerequisites) and run:

```sh
git clone https://github.com/shukuzo/shukuzo
cd shukuzo
cargo build --locked --release -p shukuzo
```

Put `shukuzo` on your `PATH`.

## 2. Start a node

Finney's [raw chain spec](/docs/glossary#chain-spec) and boot nodes are built in, so no `--chain` or `--bootnodes` is needed. For a local dev chain, see [Run a local chain](/docs/cli#run-a-local-chain).

```sh
shukuzo --base-path /srv/shukuzo --state-pruning 100000
```

- `--base-path` sets the data directory (store at `/srv/shukuzo/chains/bittensor/store`).
- `--state-pruning 100000` keeps the last 100,000 [finalized](/docs/glossary#finalized) states (a [pruning window](/docs/glossary#pruning-window)). Without it a new store keeps 256 finalized states and every block's body.

### On a Mac

Leave `--base-path` out to keep the data in `~/Library/Application Support/shukuzo`, or name a directory of yours.

- The node pauses while the Mac sleeps and catches up when it wakes. `caffeinate -i shukuzo` keeps the Mac awake while the node runs.
- macOS may ask whether the program may find devices on your local network. The node runs with either answer.
- If macOS refuses to open a binary that a browser downloaded, run `xattr -d com.apple.quarantine shukuzo`.

## 3. Watch it reach the head

Logs go to standard error ([Logs](/docs/log-events)).

```text
2026-12-18 16:01:27.463Z    Starting Shukuzo 0.1.4 on Bittensor as a full node
2026-12-18 16:01:27.684Z   Compiling runtime 0x47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f, 60,000 heap pages
2026-12-18 16:01:28.038Z     Genesis 0x2f0555cc76fc2840a25a6ea3b9637146806f1f44b090c175ffde2a7e5ab36c03
2026-12-18 16:01:28.101Z   Compiling runtime 0x739c4e2fd73553e1f28e3eb3559111ffc78b19067d371af24a28d036460c8c77, 60,000 heap pages
2026-12-18 16:01:28.543Z     Created store at /srv/shukuzo/chains/bittensor/store
2026-12-18 16:01:28.543Z     Syncing in warp mode
2026-12-18 16:01:33.550Z     Waiting for 3 peers to warp, 0 connected
```

The node also logs its bound listeners and memory plan at start ([Listeners](/docs/log-events#listeners)). Under [warp sync](/docs/glossary#warp-sync) (the default), look for `Verified finality`, `Imported state` and `Receiving history`. At the [head](/docs/glossary#head) it prints `Synced`, then `Live` every minute. Earlier headers, bodies and justifications arrive under `Backfilling`.

### Check it

In a second terminal:

```sh
shukuzo status
```

```text
Shukuzo 0.1.4  running 12m00s  observed 0.4 s ago

Chain     best #9,744,365  finalized #9,744,363  40 peers
Store     drained #9,744,351  applied #9,740,287
History   states #9,644,364 to #9,744,363, complete
Sync      live
Serving   RPC http://127.0.0.1:9944/
```

Or over JSON-RPC:

```sh
curl -s -H 'Content-Type: application/json' http://127.0.0.1:9944 \
  -d '{"jsonrpc":"2.0","id":1,"method":"system_health","params":[]}'
```

```text
{"jsonrpc":"2.0","id":1,"result":{"peers":40,"isSyncing":false,"shouldHavePeers":true}}
```

## 4. Run a first query

`shukuzo query` connects to the running node's Flight SQL port (`--connect` defaults to `http://127.0.0.1:8815`).

```sh
shukuzo query "SELECT block, timestamp, encode(hash, 'hex') AS hash FROM blocks ORDER BY block DESC LIMIT 5"
```

Results print as a table with row count and time. A cost line (`blocks read, bytes fetched, bytes held`) goes to standard error.

As JSON:

```sh
shukuzo query --format json \
  "SELECT block, encode(hash, 'hex') AS hash FROM blocks ORDER BY block DESC LIMIT 5"
```

For Flight SQL clients, browser gRPC-Web and query limits, see [SQL](/docs/sql#other-flight-sql-clients).

## 5. Stop the node

Press Ctrl-C or send SIGTERM. The node waits up to 60 seconds for tasks, closes the store and prints `Stopped`. A second signal skips the wait, closes the store and exits 130 ([Service](/docs/service#stop-the-node)).

```text
2026-12-17 18:36:55.720Z    Stopping on SIGINT
2026-12-17 18:36:58.019Z     Stopped after 11m57s, store at #9744363
```

Restarting reopens the store, prints `Opened` with its size, best and finalized blocks, and continues from there.

Startup failures print one `Error` line ([Troubleshooting](/docs/troubleshooting)). If `node-subtensor` runs on the same host, move the conflicting ports ([On one host](/docs/from-node-subtensor#on-one-host)).
