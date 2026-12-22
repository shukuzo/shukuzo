# Shukuzo

Shukuzo is a full Bittensor node. Without authority keys it follows the chain. With the chain's authority keys it authors blocks. It checks each state against the block header and serves JSON-RPC, SQL and Flight SQL from one store.

The specification is [SHUKUZO.md](SHUKUZO.md). [Operating a node](docs/OPERATING.md) covers service setup, paths, backups and metrics. See [JSON-RPC](docs/OPERATING.md#json-rpc) for the served interface and [options](docs/OPERATING.md#options) for every option the node takes. [Run a local chain](docs/OPERATING.md#run-a-local-chain).

This project follows PlainStyle. See the [Apache-2.0 licence](LICENSE).

## Build

Run the build commands from the supplied checkout root with rustup's Cargo on PATH. `rust-toolchain.toml` pins Rust 1.100.0, clippy, rust-analyzer, rust-src, rustfmt and the `thumbv7em-none-eabi` target. The first build needs network access for those downloads, the locked crates.io dependencies and the pinned SDK.

Cargo's duplicate `sc-informant` warning is expected because the pinned Subtensor repository ships both `vendor/polkadot-sdk/substrate/client/informant` and `vendor/sc-informant`, and the standard build uses the latter.

On x86-64 Debian, install the native build tools and the curl client used below.

```sh
sudo apt-get install -y build-essential clang libclang-dev protobuf-compiler git curl
```

On macOS, the Xcode command line tools provide clang and the C++ compiler. Install `protoc` from Homebrew's `protobuf` package.

Build the release binary.

```sh
cargo build --locked --profile production -p shukuzo
```

The binary is `target/production/shukuzo`. The `production` profile links with LTO. To build a debug binary at `target/debug/shukuzo`, use the default profile.

```sh
cargo build --locked -p shukuzo
```

From the checkout root, add the production directory to this shell's PATH and check the version.

```sh
export PATH="$PWD/target/production:$PATH"
command shukuzo --version
git rev-parse HEAD
sha256sum target/production/shukuzo
```

Expect version `0.1.0`. Keep the commit and executable SHA-256 to identify the build. On macOS use `shasum -a 256` for the executable. If you set a custom Cargo target directory, use its production subdirectory in both paths.

## Docker

```sh
docker run -d --name shukuzo --restart unless-stopped --stop-timeout 300 \
  --network host -v shukuzo:/data ghcr.io/shukuzo/node
```

The image is the release binary on distroless `cc`, run as user 65532 with its store in the `/data` volume. To build it from a checkout, build the release binary and run `docker build -t shukuzo .`.

## Develop

[Build on the crates](docs/CRATES.md) covers public APIs, examples and contributor checks.

## Chain spec

`--chain` takes `finney` (default), `dev`, `local` or a chain spec file. The file can supply raw storage or a `runtimeGenesis` config or patch. Finney's raw spec is built into the binary: it is `vectors/chain/finney/source.json.zst` decompressed, Subtensor's `chainspecs/raw_spec_finney.json` at commit `14cde6410fe8ec81a940e290c56f94a632a0988d` of `https://github.com/RaoFoundation/subtensor`, 12,144,055 bytes with SHA-256 `f280b687a838ad73bf4e825a03f2807ee4363c3d13a5cb55a1f7f5c876b7f105`, as `provenance.json` beside it records.

The store refuses changes to its genesis, code substitutes and hard forks already used through its finalized head. Future hard forks can change. A changed trusted checkpoint at or below that head must agree with the stored canonical chain.

## Where data goes

The [data directory](docs/OPERATING.md#data-directory) section describes base paths and files.

## Starting a node

```sh
shukuzo
```

The node's executor has 8 call slots, and the serving process's has one per CPU, at least 8, within its share of `--query-memory`. Each caches up to 16 runtimes, filled on demand (a node at the head holds one or two; each further runtime adds about 30 MiB resident, over the 0.95 to 1.05 GiB an archive holds idle). Bound the cores with the process's CPU affinity, such as systemd's `CPUAffinity`.

See [options](docs/OPERATING.md#options) for the flags Shukuzo uses, ignores or refuses.

To retain and serve every Finney state and body, follow [Serve Finney history from genesis](docs/OPERATING.md#serve-finney-history-from-genesis).

### Where sync starts and what the node keeps

| Choice | What happens |
|---|---|
| a new store | In warp mode the node proves finality from the chain spec's trusted checkpoint to a target block W, starts at the state selected below and works forward to W, applying exact changes received from peers or executing a block when no accepted changes cover it, checking each resulting state root against its authenticated header, then hands off to the SDK at W. |
| a store holding finalized state | While `history/` exists beside `store/`, the node resumes history from its committed head. After hand-off it follows on in full from its finalized head. Keep both directories together across restarts. |
| no pruning flags | A new store keeps the states of the last 256 finalized blocks and the body of every block, as the SDK's node does by default. An existing store keeps what it recorded. |
| `--state-pruning N` | Keeps the states of the last N finalized blocks and prunes older ones as the head moves. A window longer than one file range starts at `max(0, W + 1 − N)`; a shorter window or one exactly a file range long starts at W and grows as new blocks arrive. |
| `--state-pruning archive-canonical` | Starts from the chain spec's genesis state and keeps every finalized state. A store whose history starts later needs a new base path for this sync. |
| `--blocks-pruning N` | The store serves the bodies of the last N finalized blocks and the empty genesis body. |
| `--blocks-pruning archive-canonical` (the default of a new store) | Keeps every block's body. The node also fetches bodies below its starting state and checks them against their authenticated headers. |
| `archive` for either flag | Keeps what `archive-canonical` keeps, and the start says so: the store keeps finalized history, never displaced forks. |

A window starting below the chain's trusted warp checkpoint is refused; choose a smaller count or start an archive in an empty base path. A chain whose first hard fork follows genesis has no genesis state and starts at W. On a chain with a genesis state, `--sync full` starts a new store at genesis and executes blocks in order.

A pruning flag left out of the command line leaves its stored value. Another positive `--state-pruning` number changes a window: narrowing refuses older reads immediately and lets pruning remove their files; widening grows from the first kept block as the head advances. The number and first kept block are recorded together before recovery. A store keeping all states and one keeping a finite window never become each other; a request to convert between them is refused. `--blocks-pruning` takes another value at any start. Narrowing removes older bodies. Widening asks peers for missing bodies within the new count and verifies each against its authenticated header.

### What a first run prints

Logs go to standard error and command results to standard output. These lines illustrate a first run with `--base-path /srv/shukuzo` and the default ports.

```text
2026-12-18 16:01:27.463Z    Starting Shukuzo 0.1.0 on Bittensor as a full node
2026-12-18 16:01:27.684Z   Compiling runtime 0x47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f, 60,000 heap pages
2026-12-18 16:01:28.038Z     Genesis 0x2f0555cc76fc2840a25a6ea3b9637146806f1f44b090c175ffde2a7e5ab36c03
2026-12-18 16:01:28.101Z   Compiling runtime 0x739c4e2fd73553e1f28e3eb3559111ffc78b19067d371af24a28d036460c8c77, 60,000 heap pages
2026-12-18 16:01:28.543Z     Created store at /srv/shukuzo/chains/bittensor/store
2026-12-18 16:01:28.543Z     Syncing in warp mode
2026-12-18 16:01:28.548Z     Running Prometheus server: addr=127.0.0.1:9615
2026-12-18 16:01:28.550Z   Listening on /ip4/127.0.0.1/tcp/30333/ws/p2p/12D3KooWPraj1GfNmqUVHSrmytsMUY3WuAtd1xJXyYhurmBpKEuU
2026-12-18 16:01:28.550Z   Listening on /ip6/::1/tcp/30333/ws/p2p/12D3KooWPraj1GfNmqUVHSrmytsMUY3WuAtd1xJXyYhurmBpKEuU
2026-12-18 16:01:28.550Z     Running JSON-RPC server: addr=127.0.0.1:9944,[::1]:9944
2026-12-18 16:01:28.550Z     Running Flight SQL server: addr=127.0.0.1:8815,[::1]:8815
2026-12-18 16:01:33.550Z     Waiting for 3 peers to warp, 0 connected
2026-12-18 16:01:35.549Z   Connected to 2 peers in 7.0 s
2026-12-18 16:01:44.704Z    Verified finality to #9750435 in 16.2 s
2026-12-18 16:01:51.549Z Downloading state of #9750435, 87.2 MiB from 4 peers
2026-12-18 16:02:36.556Z   Importing state of #9750435
2026-12-18 16:02:59.549Z    Imported state of #9750435, 738 MiB in 1m13s
2026-12-18 16:03:00.037Z    Imported 7 blocks through #9750442 in 0.5 s
2026-12-18 16:03:00.037Z    Imported #9750443
2026-12-18 16:03:00.432Z    Imported #9750444
2026-12-18 16:03:00.564Z      Synced to #9750444, finalized #9750441
```

Each `Listening` line gives one address with the peer ID. The node announces Flight SQL before it starts serving. Check readiness with the RPC and SQL requests in [Status](docs/OPERATING.md#status).

`Synced` marks the switch to following the head. The node reports each new best block as `Imported #N` and writes a `Live` line every minute. During warp, catch-up and waits it checks for changed progress every five seconds. `Backfilling` tracks earlier headers, bodies and justifications.

On restart, `Opened` gives the size of the store and its best and finalized blocks. See [disk use](docs/OPERATING.md#disk-use) for allocated space. A store with finalized state resumes in full mode. An interrupted warp resumes in warp mode until it imports finalized state.

The log shows UTC to the millisecond. Use `--log TARGET=LEVEL` or `RUST_LOG` to change the default of Shukuzo information and SDK warnings and errors. For example, `--log shukuzo::sync=debug` shows peer refusals. See [SHUKUZO section 10.1](SHUKUZO.md#101-operator-output) for the full vocabulary.

Stop the node with SIGINT (Ctrl-C) or SIGTERM. It prints `Stopping`, waits at most 60 seconds for its tasks, closes the store and prints `Stopped` with the store's committed block. Store closure has no time bound. A second signal skips the remaining ordinary task and runtime-join waits. The node still waits for the voter acknowledgement until the shutdown deadline and for the store to close, then exits with status 130.

## Status

[Check status](docs/OPERATING.md#status) through the running node.

## Querying

Use [SQL](docs/QUERYING.md) to query finalized history and export results. See [JSON-RPC](docs/OPERATING.md#json-rpc) for the methods the node serves.

## Upgrading

Follow [upgrading](docs/OPERATING.md#upgrading) to preserve the store and its chain inputs.
