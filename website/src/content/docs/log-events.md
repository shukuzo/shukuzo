---
title: Logs
documentTitle: Bittensor node logs | Shukuzo
lede: Read the node's startup, sync, import and shutdown messages.
---

The node writes events to standard error and command results to standard output. Read the UTC time to the millisecond, then the action or severity in the next eleven columns.

```text
2026-12-18 16:03:00.037Z    Imported #9750443
```

Library messages and debug or trace lines keep their level, target, message and fields. Production builds omit trace. Filter with `-l target=level` or `RUST_LOG` ([Monitoring](/docs/monitoring#log-format-and-filtering)), and disable colour with `--disable-log-color` or a nonempty `NO_COLOR`.

## Start

```text
2026-12-18 16:01:27.463Z    Starting Shukuzo 0.1.4 on Bittensor as a full node
2026-12-18 16:01:27.684Z   Compiling runtime 0x47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f, 60,000 heap pages
2026-12-18 16:01:28.038Z     Genesis 0x2f0555cc76fc2840a25a6ea3b9637146806f1f44b090c175ffde2a7e5ab36c03
2026-12-18 16:01:28.543Z     Created store at /srv/shukuzo/chains/bittensor/store
2026-12-18 16:01:28.543Z     Syncing in warp mode
```

Under `--sealing`, `Starting` prints `as an authority, sealing <value>`. `Compiling runtime` appears when a needed runtime is missing from the local cache.

| Message | When it appears |
|---|---|
| `Ignoring options with no effect` | The first line lists any [options](/docs/cli#other-substrate-options) Shukuzo accepts without using |
| `Keeping finalized history only` | A pruning flag was set to `archive`, equivalent to `archive-canonical` |
| `Loading` | An existing store opens |
| `Finishing` | The node finishes closing a [file range](/docs/glossary#file-range) an earlier run began |
| `Created` or `Opened` | A new store gives its path. An existing store adds its size, best and finalized blocks |
| `Resumed` | A file range still awaits closing |
| `Syncing` | The node starts in warp mode, or names the block it continues from in full mode |

## Listeners

```text
2026-12-18 16:01:28.548Z   Listening on /ip4/127.0.0.1/tcp/30333/ws/p2p/12D3KooWPraj1GfNmqUVHSrmytsMUY3WuAtd1xJXyYhurmBpKEuU
2026-12-18 16:01:28.550Z     Running JSON-RPC server: addr=127.0.0.1:9944,[::1]:9944
2026-12-18 16:01:28.550Z     Running Flight SQL server: addr=127.0.0.1:8815,[::1]:8815
2026-12-18 16:01:28.550Z      Memory plan: …
2026-12-18 16:01:28.550Z       Query memory: …
2026-12-18 16:01:28.551Z     Running Prometheus server: addr=127.0.0.1:9615
```

`Running` prints resolved ports when bound to port 0. JSON-RPC formats one socket as `addr=A,` and two as `addr=A,B`. `Memory plan` breaks down the node, connection and serving budgets from available memory or `--query-memory`, and `Query memory` prints the SQL worker image size, pool budget and worker cap.

`Serving history` lists closed file ranges available to peers (omitted when none).

| Warning | What to check |
|---|---|
| `Service disabled` | The named default [port](/docs/ports) is busy. The line gives the flag to move it |
| `Public listeners` | Lists all exposed listeners. Put them behind an authenticating TLS proxy ([Ports](/docs/ports)) |
| `Cannot raise the open file limit` | Check `LimitNOFILE` in the [service](/docs/service) unit |

## Reaching the head

```text
2026-12-18 16:01:33.550Z     Waiting for 3 peers to warp, 0 connected
2026-12-18 16:01:35.549Z   Connected to 2 peers in 7.0 s
2026-12-18 16:01:44.704Z    Verified finality to #9750435 in 16.2 s
2026-12-18 16:01:51.549Z Downloading state of #9750435, 87.2 MiB from 4 peers
2026-12-18 16:02:36.556Z   Importing state of #9750435
2026-12-18 16:02:59.549Z    Imported state of #9750435, 738 MiB in 1m13s
```

During [warp sync](/docs/glossary#warp-sync), catch-up and waits, the node polls every five seconds and skips unchanged lines. Use `shukuzo_status` or [metrics](/docs/metrics) for current values.

- `Connected` logs the first peer connection (with elapsed time) and reconnects after zero peers.
- `Downloading finality proofs` leads to `Verified finality` and `Downloading the target block`. If the node needs a peer that can prove finality or serve the target state, `Waiting` says which.
- `Downloading state` counts verified bytes received.
- `Recording hashes` follows the chain back to the first kept state. `Receiving history` and `Received history` mark the start and end of forward history sync. `Building history` shows the climb to the target, peers sending and rates for received and executed blocks.
- `Syncing #N` shows the best block, target when known, finalized block and peers. It adds any execution in progress or reason for waiting. Speed uses up to a minute of catch-up samples after warp. `Imported` with a block count summarizes catch-up.

## Following the head

```text
2026-12-18 16:03:00.037Z    Imported #9750443
2026-12-18 16:03:00.432Z    Imported #9750444
2026-12-18 16:03:00.564Z      Synced to #9750444, finalized #9750441
2026-12-18 16:04:01.549Z        Live #9750449, finalized #9750446, 14 peers
```

`Synced` marks the switch to following the head outside warp and major sync with no outstanding wait. An announcement one block ahead does not interrupt it. An Aura authority with `--force-authoring` and a known slot duration can follow the head without peers, as can a node with `--sealing`. `Live` prints every minute.

`Imported #N` marks a new best block outside major sync. Other imports add the full hash and `on a fork`. `Reorg` names the common ancestor, new best and head it replaces. `Waiting at #N` explains what holds up progress.

### Stalled

Outside warp, `Warning Stalled` appears after 60 seconds without a best-block advance or head execution. While live, forced Aura waits five slots and interval sealing waits five intervals, with a minimum of 60 seconds in both cases. Manual and instant sealing have no live deadline.

The line gives the last block, peer count, discovered external addresses and listen addresses. It includes the times of the last import and last peer departure when known.

## Backfill

```text
2026-12-18 16:02:59.549Z Backfilling #9748480 to genesis, 0%
2026-12-18 16:03:59.550Z Backfilling #9588736 to genesis, 1%, 2,662 blocks/s
```

`Backfilling` tracks headers, bodies and justifications below the starting state. It appears on first progress, then at most once a minute while moving, with speed after the first line. `Waiting` names a block no peer serves. `Received` reports how long it took to arrive. `Backfilled` marks completion at genesis or the retention limit.

## Stop and hard forks

```text
2026-12-18 16:04:05.476Z    Stopping on SIGTERM
2026-12-18 16:04:05.639Z     Stopped after 2m38s, store at #9750447
```

`Stopping` names the first stop signal. After one second, `Waiting` lists the remaining tasks, any range still closing and the time left. After the 60-second task deadline, `Warning Still waiting for the store to close` names any tasks that may hold it.

`Stopped` gives the uptime, the committed block the next start resumes from when available, and any tasks still running. `Crossed` names a configured hard fork and exits 0 so the service manager restarts under the new authority set.

## Errors and diagnostics

`Error` gives a failed command's cause and exit status. See [Troubleshooting](/docs/troubleshooting).

| Filter | Messages |
|---|---|
| `-l shukuzo::sync=debug` | `Refused finality proof` and `Refused history` identify the peer and reason. `Spent duplicate request budget` names a peer repeating requests. `Backfill requests` reports changed byte and request counts at most once a minute |
| `-l shukuzo::network=debug` | `Disconnecting peer` gives the number of reputation reports, the latest peer and reason |
| `-l shukuzo::query=debug` | `Query finished` includes the result's status |
