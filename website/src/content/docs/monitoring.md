---
title: Monitoring
documentTitle: Monitor a Bittensor node | Shukuzo
lede: Check a running node, follow its log lines and alert on its metrics.
---

## Status

```sh
shukuzo status
```

```text
Shukuzo 0.1.0  running 2h35m  observed 0.7 s ago

Chain     best #9,744,365  finalized #9,744,363  40 peers
Store     drained #9,744,351  applied #9,740,287
History   states #0 to #9,744,363, complete
Sync      live
Serving   RPC http://127.0.0.1:9944/
```

`status` makes one `shukuzo_status` request to the node's JSON-RPC port (`--connect`, default `http://127.0.0.1:9944`), so it needs no store and works with `--no-prometheus`.

| Field | Meaning |
|---|---|
| `running`, `observed` | Uptime and status age |
| `best`, `finalized`, `peers` | Best block, [finalized](/docs/glossary#finalized) block and connected peers |
| `drained` | Block through which finalized changes are written to history. A restart replays finalized blocks above it |
| `applied` | Block through which closed file ranges are applied to flat state |
| `History` | Requested state interval through the committed head: `complete` or `gap from #N` at the first missing state |
| `Sync` | Sync phase (`live`, `warp`, `headers`, `history`, `sync`, `waiting`) and any wait reason or rate |

## Is it ready

`/health/readiness` returns 200 when `shouldHavePeers` is false or the node has peers and is not syncing, and 500 otherwise. Check `system_health` over JSON-RPC:

```sh
curl -s -H 'Content-Type: application/json' http://127.0.0.1:9944 \
  -d '{"jsonrpc":"2.0","id":1,"method":"system_health","params":[]}'
```

```text
{"jsonrpc":"2.0","id":1,"result":{"peers":40,"isSyncing":false,"shouldHavePeers":true}}
```

`isSyncing` is false once the node follows the head. The `History` line of `shukuzo status` says whether state history is complete.

## Log lines of a healthy node

A new node under [warp sync](/docs/glossary#warp-sync) logs these milestones in order:

1. `Starting`, `Created`, `Running` and `Listening` with bound RPC, Flight SQL, Prometheus and peer addresses.
2. `Connected` when the first peers join.
3. `Verified finality` and `Imported state` at the target block.
4. `Receiving history` and `Received history` for archives and windows longer than one file range.
5. `Synced` once following the [head](/docs/glossary#head), then `Live` every minute, with `Backfilling` for older headers, bodies and justifications.

On restart, `Opened` reports store size, best and finalized blocks, `Serving history` lists closed ranges available to peers, and the node continues in full mode or resumes `Receiving history` while `history/` is present. See [Logs](/docs/log-events) for sample output and every event.

## Log format and filtering

Logs write to standard error in UTC with an action or severity column. [Logs](/docs/log-events) covers the format and colour flags.

`-l target=level` and `RUST_LOG` filter as on `node-subtensor`. By default the node shows its own events at info level and Substrate's warnings and errors. `-l sync=info` restores Substrate's `sync` information lines. See [Errors and diagnostics](/docs/log-events#errors-and-diagnostics) for debug targets such as `shukuzo::sync=debug`.

## What to alert on

- `substrate_block_height{status="finalized"}` against the network's head, for sync.
- `shukuzo_block_height{status="drained"}` and `{status="applied"}` following it. A widening gap between the two means closing falls behind.
- `shukuzo_block_height{status="first_kept"}`, the oldest served state.
- `shukuzo_status_age_seconds`, for a stale status.

### Warnings and errors in the log

| Message | Meaning |
|---|---|
| `Warning Stalled` | No head progress within the [block production deadline](/docs/log-events#stalled) |
| `Warning Public listeners` | A listener was exposed on every interface without authentication or encryption |
| `Warning Service disabled` | A default listener address was busy |
| `Warning Cannot serve history` | A peer asked for a history file of 4 GiB or more |
| `Warning Cannot raise the open file limit` | Check `LimitNOFILE` in the [service](/docs/service) unit |
| `Warning Still waiting for the store to close` | Store still open past the 60-second task deadline |

[Metrics](/docs/metrics) lists every metric, and [Logs](/docs/log-events) every log event.

## What no metric reports

Watch `Building history` and `Backfilling` in the log for sync and backfill progress, and see [Disk use](/docs/data#disk-use) for storage measurement.
