<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="media/shukuzo-dark.svg" />
    <img src="media/shukuzo.svg" width="332" alt="Shukuzo" />
  </picture>
</h1>

<p align="center">
  <strong>A small, lean, queryable Subtensor node for Bittensor.</strong>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a>&nbsp;&nbsp;&nbsp;
  <a href="#compared-with-node-subtensor">Benchmarks</a>&nbsp;&nbsp;&nbsp;
  <a href="#how-it-works">How it works</a>&nbsp;&nbsp;&nbsp;
  <a href="#architecture">Architecture</a>&nbsp;&nbsp;&nbsp;
  <a href="#build">Build</a>&nbsp;&nbsp;&nbsp;
  <a href="#documentation">Docs</a>
</p>

---

Shukuzo is a full Bittensor node written in Rust. It keeps the entire Finney archive from genesis in **413 GB** (about 10× less disk than `node-subtensor`), runs in about **1 GB of RAM**, serves **12× the JSON-RPC throughput** (`34,088` vs `2,781 req/s` on 4 cores), and exposes **1,926 decoded SQL tables** over Arrow Flight SQL with no indexer to build.

Every kept state is checked against its authenticated block header before commit. Without authority keys it follows the chain; with authority keys it authors blocks. It serves Substrate JSON-RPC, Subtensor's 41 custom methods and Frontier's 55 Ethereum methods, so `btcli` and the Bittensor SDK work unchanged.

## Quick start

Run a Finney node with Docker (JSON-RPC on `:9944`, Arrow Flight SQL on `:8815`, P2P on `:30333`, Prometheus on `:9615`):

```sh
docker run -d --name shukuzo --restart unless-stopped --stop-timeout 300 \
  --network host -v shukuzo:/data ghcr.io/shukuzo/node
```

Or run the binary directly with full archive retention and query finalized chain history with SQL:

```sh
shukuzo --state-pruning archive-canonical
shukuzo query "SELECT count(*) AS blocks FROM blocks"
```

Point `btcli`, the Bittensor SDK or any Web3 client at the local RPC endpoint:

```sh
btcli --network ws://127.0.0.1:9944 query balance --coldkey 5HKgun2NsgGUsJkamtEXHno5HiSrjnEAWq3zEUaJicfEHCy9
```

## Compared with node-subtensor

Measured on Finney against `node-subtensor` on the same hardware. Full methodology and per-workload results are in the [benchmarks](https://shukuzo.dev/docs/numbers).

| Metric | Shukuzo | `node-subtensor` |
|---|---|---|
| Whole Finney archive on disk | **413 GB** | ~4.3 TB |
| Disk growth per block | **42.4 KB** | ~441 KB |
| Warp sync to head | **75 s** (938 MB RAM) | 245 s (5.52 GB RAM) |
| 10,000 live WebSocket subscriptions | **802 MB** | 3.81 GB |
| Mixed JSON-RPC throughput (4 cores) | **34,088 req/s** | 2,781 req/s |
| RPC tail latency at 64 clients (p99) | **10.5 ms** | 156 ms |
| Peak RAM under RPC load (4 cores) | **562 MB** | 2.90 GB |
| Built-in SQL tables | **1,926** | None |

## How it works

- **Packed history instead of an append-only trie.** Substrate retains history by never deleting trie nodes. Shukuzo keeps one ordered state table plus immutable checksummed change files, rebuilding the trie only to verify each block's state root against its header.
- **History on demand.** Default sync keeps the last 256 finalized states and every block body; `--state-pruning N` and `--blocks-pruning N` keep rolling windows; `--state-pruning archive-canonical` retains every block from genesis in 413 GB.
- **SQL from the store.** Storage entries, change logs, blocks, calls and events decode directly from runtime metadata into Arrow tables with `VERSION AS OF` time travel, served over Arrow Flight SQL for `shukuzo`, ADBC, JDBC and `pyarrow.flight`.
- **Isolated serving.** JSON-RPC, subscriptions and Flight SQL run in a bounded serving process under `--query-memory`, so heavy or hostile clients cannot starve block import or exhaust node memory.

## Architecture

| Crate | Scope |
|---|---|
| [`shukuzo-core`](crates/core) | SCALE decoding, Arrow schema alignment, Merkle state roots and memory budgets |
| [`shukuzo-store`](crates/store) | Checksummed history files, ordered state backend, finality verification and proofs |
| [`shukuzo-executor`](crates/executor) | Wasmtime runtime execution with bounded memory and compiled module caching |
| [`shukuzo-sql`](crates/sql) | DataFusion SQL engine over storage, history, blocks, calls, events and time travel |
| [`shukuzo-flight`](crates/flight) | Arrow Flight SQL server over gRPC |
| [`shukuzo-node`](crates/node) | Bittensor service assembly, Subtensor and Frontier JSON-RPC, sync and CLI |
| [`shukuzo-workers`](crates/workers) | Linux zygote and isolated worker pool for serving and SQL execution |
| [`shukuzo-allocator`](crates/allocator) | Hard-bounded process memory allocator shared across serving and workers |
| [`shukuzo-kernel`](crates/kernel) | Shared wire limits, fixed types and invariants |
| [`shukuzo-wasm-form`](crates/wasm-form) | Wasm module rewriting for deterministic execution |
| [`shukuzo-wasm-memory`](crates/wasm-memory) | Bounded Wasm linear memory |
| [`shukuzo`](crates/shukuzo) | Binary entrypoint and interactive SQL shell |

## Build

Requires Rust `1.100.0` (`rust-toolchain.toml`), `clang`, `libclang-dev` and `protoc` (on macOS, Xcode command line tools and Homebrew's `protobuf`).

On Debian or Ubuntu:

```sh
sudo apt-get install -y build-essential clang libclang-dev protobuf-compiler
```

Build the release binary (`target/release/shukuzo`):

```sh
cargo build --locked --release -p shukuzo
```

This project follows PlainStyle.

## Documentation

| Guide | Covers |
|---|---|
| [Operating a node](docs/OPERATING.md) | Service setup, pruning, JSON-RPC, proofs, metrics and upgrades |
| [Querying with SQL](docs/QUERYING.md) | Tables, time travel, Flight SQL clients and exports |
| [Building on the crates](docs/CRATES.md) | Rust crate APIs, examples and contributor checks |
| [Specification](SHUKUZO.md) | Architecture, invariants and wire contracts |
| [Substrate notes](SUBSTRATE.md) | Pinned SDK behavior and boundaries |
| [Security](SECURITY.md) | Vulnerability reporting |

## License

Apache-2.0. See [LICENSE](LICENSE).
