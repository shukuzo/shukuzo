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
  <a href="#benchmarks">Benchmarks</a>&nbsp;&nbsp;&nbsp;
  <a href="#build">Build</a>&nbsp;&nbsp;&nbsp;
  <a href="#docs">Docs</a>
</p>

---

Drop-in Rust replacement for `node-subtensor` with 10× less disk, a fraction of the memory, 12× the JSON-RPC throughput, and SQL over decoded chain state and history built in.

Every kept state is verified against its block header before commit. `btcli`, the Bittensor SDK and Ethereum JSON-RPC clients work unchanged.

## Quick start

```sh
docker run -d --name shukuzo --restart unless-stopped --stop-timeout 300 \
  --network host -v shukuzo:/data ghcr.io/shukuzo/shukuzo
```

The default sync keeps the last 256 finalized states and all block bodies. Pass `--state-pruning archive-canonical` for the full archive from genesis.

Connect `btcli` or the Bittensor SDK to `ws://127.0.0.1:9944`, ADBC and `pyarrow.flight` to `grpc://127.0.0.1:8815`, and JDBC to `jdbc:arrow-flight-sql://127.0.0.1:8815/?useEncryption=false`, or run SQL from the command line:

```sh
shukuzo query "SELECT block, timestamp, encode(hash, 'hex') AS hash FROM blocks ORDER BY block DESC LIMIT 5"
```

To try it without a node of your own, point the same tools at our [public node](https://shukuzo.org/docs/public-node), `finney.shukuzo.org`.

## Benchmarks

Measured on Finney against `node-subtensor` on the same hardware ([methodology](https://shukuzo.org/docs/numbers)).

| Metric | Shukuzo | `node-subtensor` |
|---|---|---|
| Whole Finney archive | **413 GB** | ~4.3 TB |
| Warp sync to head | **75 s** (938 MB) | 245 s (5.52 GB) |
| Mixed JSON-RPC (4 cores) | **34,088 req/s** | 2,781 req/s |
| RPC p99 latency (64 clients) | **10.5 ms** | 156 ms |
| Peak RAM under RPC load | **562 MB** | 2.90 GB |
| 10,000 WebSocket subscriptions | **802 MB** | 3.81 GB |
| Built-in SQL tables | **2,000+** | None |

## Build

Requires a C compiler and `protoc` (Xcode command line tools and Homebrew `protobuf` on macOS). Rust is pinned in `rust-toolchain.toml`.

```sh
cargo build --locked --release -p shukuzo
```

## Docs

Documentation lives in [website/src/content/docs](website/src/content/docs) and is published at [shukuzo.org/docs](https://shukuzo.org/docs).

- [Quick start](website/src/content/docs/quick-start.md)
- [SQL](website/src/content/docs/sql.md)
- [JSON-RPC](website/src/content/docs/json-rpc.md)
- [CLI reference](website/src/content/docs/cli.md)

## License

MIT. See [LICENSE](LICENSE).
