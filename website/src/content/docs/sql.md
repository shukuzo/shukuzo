---
title: SQL
documentTitle: Query Bittensor history with SQL | Shukuzo
lede: Run SQL against a node's history from the command line, the interactive prompt or any Flight SQL client.
spot: query
---

[Relations](/docs/relations) lists every table and catalog, and [Functions](/docs/functions) covers storage lookups, account and 20-byte EVM address indexes (`events('0x...')`, including 12-zero-padded `EVM.Log` topics, and `keys('0x...')`) and runtime calls.

## Connect to a running node

`shukuzo query` connects to the running node's Flight SQL port (`--connect` defaults to `http://127.0.0.1:8815`). A node behind a TLS proxy takes `--connect https://node.example.org`, and its certificate is checked against the roots your system trusts.

```sh
shukuzo query "SELECT block, timestamp, encode(hash, 'hex') AS hash FROM blocks ORDER BY block DESC LIMIT 5"
shukuzo query --format json "SELECT block, encode(hash, 'hex') AS hash FROM blocks ORDER BY block DESC LIMIT 5"
shukuzo query
```

With no SQL argument, `shukuzo query` opens the interactive prompt, or runs piped and redirected statements without one.

> **Warning** The Flight SQL port has no authentication or encryption. Read [Ports](/docs/ports#flight-sql) before exposing it with `--rpc-external`.

### What a result looks like

Table output formats binary values as full `0x`-prefixed lowercase hex and prints a row count and elapsed time at the bottom. Every query writes its cost (`blocks read, bytes fetched, bytes held`) to standard error.

Statements are read-only and run at the [finalized](/docs/glossary#finalized) head captured at start unless `VERSION AS OF`, `TIMESTAMP AS OF`, `\at` or the `shukuzo-at` header selects an earlier block.

## Formats

| `--format` | Writes |
|---|---|
| `table` | Aligned table (default) |
| `json` | Array of row objects with nested values and `null` |
| `csv` | Header plus rows. Nested values are text, `NULL` is unquoted empty, and empty text is `""` |
| `parquet` | Parquet file (requires `--output`), keeping nested Arrow types and `shukuzo.status` schema metadata |

`--format` and `--output` require an inline `SQL` argument (not the prompt or piped input). `--output PATH` writes to `PATH` atomically on completion, leaving no file if the query fails or is interrupted. JSON and Parquet refuse duplicate column names. Rename them with `AS`.

## The interactive prompt

End each SQL statement with `;`. Prompt commands take one line:

| Command | Effect |
|---|---|
| `\tables` | List the relations at the selected block |
| `\tables PATTERN` | List only the relations whose `Pallet.Name` contains the pattern, in any case. `%` stands for any text |
| `\schema NAME` | Describe one relation |
| `\at BLOCK` | Run following statements at a finalized block number or 0x-prefixed hash |
| `\head` | Follow the finalized head |
| `\help` | Print prompt commands |
| `\quit` | Exit (or Ctrl-D) |

The up arrow brings back the statements of this session. Ctrl-C stops a running statement and keeps the prompt and its `\at` block.

Four catalogs group relations at the selected block: `chain` (default, fixed tables and current storage), `changes`, `events` and `calls` ([Relations](/docs/relations)).

Names keep their case without quotes: `SubtensorModule.TotalHotkeyAlpha`, `changes.SubtensorModule.SubnetTAO`, `events.System.ExtrinsicFailed`. `DESCRIBE` and `information_schema.{tables,columns,routines,parameters}` show schemas without a scan:

```sql
DESCRIBE SubtensorModule.TotalHotkeyAlpha;
```

| column_name | data_type | is_nullable |
|---|---|---|
| key_0 | Utf8 | YES |
| key_1 | UInt16 | YES |
| block | UInt32 | NO |
| timestamp | Timestamp(ms, "UTC") | YES |
| value | UInt64 | YES |

`\at` pins following statements to an earlier block:

```sql
\at 8868000
SELECT value AS number FROM System.Number;
SELECT value AS balances_total_issuance FROM Balances.TotalIssuance;
\head
SELECT value AS number FROM System.Number;
```

### Selecting a block or time

`VERSION AS OF` and `TIMESTAMP AS OF` select a block or UTC instant inside any statement:

```sql
SELECT value AS number FROM System.Number VERSION AS OF 8868000;
SELECT block, timestamp FROM blocks TIMESTAMP AS OF '2026-08-18T09:06:01Z' ORDER BY block DESC LIMIT 1;
```

- On `Pallet.Entry`, they read state at block `N`. On history tables (`blocks`, `extrinsics`, `calls`, `events`, `changes.*`, `events.*`, `calls.*`), they cap rows at `block <= N` and pin the schema to block `N`, which lets you read items dropped or changed by a later runtime upgrade.
- `VERSION AS OF` accepts only an integer literal or `$N` parameter (no block hash or expression).
- `TIMESTAMP AS OF` accepts an RFC 3339 timestamp with offset, `YYYY-MM-DD` (its first instant in UTC), `$N` or a constant expression such as `now() - INTERVAL '1 hour'`, resolving to the last block at or before that instant.
- Neither may exceed the session's pinned block (`\at`, `shukuzo-at` or the finalized head).

## Check the cost and plan

`EXPLAIN` prints the plan (scan direction, row limits, index seeks) without running the query. `EXPLAIN ANALYZE` runs it and appends a cost row:

```sql
EXPLAIN SELECT hash FROM blocks WHERE block BETWEEN 8870600 AND 8870609
```

## Other Flight SQL clients

Arrow Flight SQL clients connect over plain gRPC:

- Go ADBC Flight SQL driver and `pyarrow.flight`: `grpc://127.0.0.1:8815`
- Arrow JDBC driver: `jdbc:arrow-flight-sql://127.0.0.1:8815/?useEncryption=false`

Parameters are `$1`, `$2`, … or `?` in the order they stand, never both in one statement. Prepared statements are stateless, so clients must pass back the handle returned by `DoPut` (JDBC 17+, ADBC 12+, arrow-rs 52+). The `shukuzo-at` request header pins a finalized block by number or 0x-prefixed hash. `shukuzo.status` is in schema metadata and `shukuzo-cost` in gRPC trailers.

The same port answers gRPC-Web (`application/grpc-web+proto`) and `OPTIONS` preflights under `--rpc-cors`, so a browser can query it through an HTTP/2 proxy with TLS. The last message of an answer, marked `0x80`, carries the trailers. An answer that ends without it is incomplete. An error before the first message has its status in the response headers instead.

To run a query in one round trip instead of `GetFlightInfo` followed by `DoGet`, send `CommandStatementQuery` (or `CommandPreparedStatementQuery`) packed in `google.protobuf.Any` directly as the `DoGet` ticket, with `shukuzo-at` in request metadata if needed:

```rust
let ticket = Ticket::new(
    CommandStatementQuery { query: "SELECT 1".into(), transaction_id: None }
        .as_any()
        .encode_to_vec(),
);
let stream = client.do_get(ticket).await?;
```

Statements run in isolated worker processes starting at 24 MiB and drawing from the shared `--query-memory` budget (auto-sized when omitted). One that needs more than is free waits for others to finish. When all workers are busy, the next free one goes to the client address that has the fewest. Once a client without one has waited for a block time, a statement that has run at least as long ends with `Unavailable` and can be sent again. Behind a proxy on the node's machine, the client address is the last one in `X-Forwarded-For`. Connections allow 128 concurrent HTTP/2 streams, 4 MiB requests (with no separate statement token cap), 8 MiB result messages, 10 s for a request to arrive and 10 s for a stalled result stream (`DeadlineExceeded`).

Each scan runs on one core by design, so clients scanning a long block range can split it across concurrent queries. A hash `JOIN` builds the side estimated to be smaller (or the left side when there is no estimate or the join cannot swap) and pushes its keys into the other side's scan, as an `IN` list up to 8,192 distinct keys and 512 KiB. Put the more selective side on the left when row counts are unknown.

## Querying a stopped store

`shukuzo query` requires a running node. See [Back up a store](/docs/data#back-up-a-store) to run a local node against a restored copy.
