---
title: Metrics
documentTitle: Bittensor node metrics | Shukuzo
lede: Every metric the node serves on its Prometheus endpoint, grouped by subject.
---

The endpoint is `http://127.0.0.1:9615/metrics` by default. [Ports](/docs/ports#prometheus) covers `--prometheus-port`, `--prometheus-external` and `--no-prometheus`. [Monitoring](/docs/monitoring#what-to-alert-on) says which metrics to alert on.

## Substrate's metrics

The endpoint serves Substrate's `substrate_*` metrics, such as peer counts, Tokio threads, RPC calls and the transaction pool, except `substrate_database_cache_bytes` and `substrate_state_cache_bytes`, which `shukuzo_cache_bytes{cache}` replaces. These matter most:

| Metric | Kind | Meaning |
|---|---|---|
| `substrate_block_height{status="best"}` | gauge | The best block |
| `substrate_block_height{status="finalized"}` | gauge | The finalized block |
| `substrate_block_height{status="sync_target"}` | gauge | Highest block peers announce, or the best block when none do |
| `substrate_process_start_time_seconds` | gauge | When the process started |

## Store writes and reads

| Metric | Kind | Meaning |
|---|---|---|
| `shukuzo_written_bytes_total{file}` | counter | Logical bytes the store writes to redb pages, slots and history files |
| `shukuzo_read_bytes_total{file}` | counter | Bytes read from redb files |
| `shukuzo_syncs_total{file}` | counter | Syncs to disk, by file and directory |
| `shukuzo_commits_total{file,flush}` | counter | Store commits |
| `shukuzo_flush_seconds{file}` | histogram | Seconds per flushed commit |
| `shukuzo_state_read_seconds{block}` | histogram | Seconds per state read, at the head or at a historical block |
| `shukuzo_open_files` | gauge | History-file descriptors the store holds |
| `shukuzo_open_files_limit` | gauge | The process's open-file limit |
| `shukuzo_generations{status}` | gauge | In-memory generations by status: `active`, `frozen` or `borrowed` |
| `shukuzo_publications` | gauge | Live store publications, each holding a database read transaction |
| `shukuzo_cache_bytes{cache}` | gauge | Payload bytes each cache's eviction counts: `nodes` holds storage values and rebuilt trie nodes, `files` holds parts of history files |
| `shukuzo_cache_entries{cache}` | gauge | Entries each runtime cache map holds |
| `shukuzo_call_memo_bytes` | gauge | Bytes held by the JSON-RPC call memo |
| `shukuzo_read_cache_bytes` | gauge | Bytes held by the serving process's cache of store reads |

Commits wait on frozen and borrowed generations.

## Blocks and status

| Metric | Kind | Meaning |
|---|---|---|
| `shukuzo_block_height{status="drained"}` | gauge | Block up to which finalized changes reached the history |
| `shukuzo_block_height{status="applied"}` | gauge | Block up to which closing updated the flat state |
| `shukuzo_block_height{status="first_kept"}` | gauge | First block whose state the node serves |
| `shukuzo_status_age_seconds` | gauge | Seconds since the status was last published |
| `shukuzo_executing_block_seconds` | gauge | Seconds the executing head block has run, absent when idle |
| `shukuzo_import_waits_total` | counter | Block imports that waited for the store to drain |
| `shukuzo_block_execution_seconds` | histogram | Seconds per executed head block |
| `shukuzo_block_commit_seconds` | histogram | Seconds per committed import |
| `shukuzo_block_finality_seconds` | histogram | Seconds per finality commit |

`shukuzo status` reports `drained`, `applied` and `first_kept`.

## History

| Metric | Kind | Meaning |
|---|---|---|
| `shukuzo_closing_seconds` | histogram | Seconds per closed file range or snapshot |
| `shukuzo_backfill_range_seconds` | histogram | Seconds per backfilled file range |
| `shukuzo_gap_batch_seconds` | histogram | Seconds per committed batch of authenticated gap blocks |

## Serving

| Metric | Kind | Meaning |
|---|---|---|
| `shukuzo_sql_statement_seconds` | histogram | Seconds per served SQL statement |
| `shukuzo_flight_call_seconds{call}` | histogram | Seconds per Flight SQL call |
| `shukuzo_sql_stack_refusals_total` | counter | Statements refused after hitting the worker stack limit |
| `shukuzo_sql_preemptions_total` | counter | Statement preemptions for serving memory, including internal retries |
| `rpc_transaction_{validation,in_block,finalized,dropped,invalid,error}_time` | histogram | Seconds per stage of a submitted transaction, one histogram per stage |

## Start

| Metric | Kind | Meaning |
|---|---|---|
| `shukuzo_start_seconds{phase}` | gauge | Seconds of each start phase, `chain`, `load`, `prune`, `client` and `network`, once per process |
