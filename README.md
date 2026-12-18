# Shukuzo

Shukuzo is a Bittensor node that keeps finalized history. It follows Finney through the SDK's sync, checks each state it builds against the root in the block header, stores flat state and immutable history files, and serves the SDK's JSON-RPC, SQL and Flight SQL.

The specification is [SHUKUZO.md](SHUKUZO.md). [Operating a node](docs/OPERATING.md) covers service setup, paths, backups and metrics. See [JSON-RPC](docs/OPERATING.md#json-rpc) for the served interface and [options](docs/OPERATING.md#options) for every option the node takes.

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

Every command follows Finney unless `--chain PATH` names another chain's raw chain spec file; `--chain finney` names Finney too. Finney's raw spec is built into the binary: it is `vectors/chain/finney/source.json.zst` decompressed, Subtensor's `chainspecs/raw_spec_finney.json` at commit `14cde6410fe8ec81a940e290c56f94a632a0988d` of `https://github.com/RaoFoundation/subtensor`, 12,144,055 bytes with SHA-256 `f280b687a838ad73bf4e825a03f2807ee4363c3d13a5cb55a1f7f5c876b7f105`, as `provenance.json` beside it records.

A plain (non-raw) spec is refused. The store refuses changes to its genesis, code substitutes and hard forks already used through its finalized head. Future hard forks can change. A changed trusted checkpoint at or below that head must agree with the stored canonical chain.

## Where data goes

The [data directory](docs/OPERATING.md#data-directory) section describes base paths and files.

## Starting a node

```sh
shukuzo
```

The executor has 64 call slots and caches up to 16 runtimes, filled on demand (a node at the head holds one or two; each further runtime adds about 30 MiB resident, 1.1 GiB at 16 against 0.7 GiB idle). Bound the cores with the process's CPU affinity, such as systemd's `CPUAffinity`.

Options of other Substrate nodes are accepted. Those that change nothing on Shukuzo are named once at start, so they can be removed; [options](docs/OPERATING.md#options) lists what Shukuzo does for each.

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

Logs go to standard error and command results to standard output. This example shows a fresh start with `--base-path /srv/shukuzo --db-cache 4096` and the default ports. The first line names the options that have no effect. Timestamps and the peer ID are illustrative.

```text
2026-11-13T03:22:21.474102Z  INFO shukuzo::node: Options no_effect="--db-cache"
2026-11-13T03:22:21.486311Z  INFO shukuzo::node: Shukuzo version="0.1.0" chain="Bittensor"
2026-11-13T03:22:22.558920Z  INFO shukuzo::node: Genesis hash="0x2f0555cc76fc2840a25a6ea3b9637146806f1f44b090c175ffde2a7e5ab36c03"
2026-11-13T03:22:23.630117Z  INFO shukuzo::store: Data path="/srv/shukuzo/chains/bittensor/store" new=true
2026-11-13T03:22:23.630402Z  INFO shukuzo::sync: Sync mode="warp"
2026-11-13T03:22:23.751846Z  INFO shukuzo::status: Status phase="warp" step="waiting for peers" peers=0
2026-11-13T03:22:23.920231Z  INFO shukuzo::network: P2P addresses="/ip6/::/tcp/30333/ws,/ip4/0.0.0.0/tcp/30333/ws" peer_id="12D3KooW…"
2026-11-13T03:22:23.920518Z  INFO shukuzo::serve: RPC addresses="127.0.0.1:9944,[::1]:9944"
2026-11-13T03:22:23.920740Z  INFO shukuzo::serve: Flight SQL addresses="127.0.0.1:8815,[::1]:8815"
2026-11-13T03:22:23.920802Z  INFO shukuzo::serve: Prometheus addresses="127.0.0.1:9615"
```

The events you see depend on the log filter, sync progress and available peers. `Connected` reports the first peer. Under warp, `Warp` reports verified finality proofs and imported state. `Receiving` reports the history range, peer refusals and completion. `Live` reports that the node is following the head. `Backfill` reports earlier headers, bodies and justifications. `Status` is written every 5 seconds.

The `P2P` line lists configured addresses. The node reports the Flight SQL addresses before starting the serving task. Check readiness with the RPC and SQL requests in [Status](docs/OPERATING.md#status).

When a restarted store holds finalized state, the node reports `mode="full"`. A warp start interrupted before importing finalized state resumes in warp mode. On reopen `Data.bytes` counts the apparent length of `store.redb` and the sizes of distinct referenced immutable files. See [disk use](docs/OPERATING.md#disk-use) for allocated space.

Each line is a UTC time, the level, the target, the event word and its fields as `name=value`. Colour is on when standard error is a terminal and `NO_COLOR` is unset or empty. `--log TARGET=LEVEL` and `RUST_LOG` filter as on the SDK's node: by default Shukuzo's events are shown with the SDK's warnings and errors, and `--log sync=info` restores an SDK target's information. The events and their fields are listed in [SHUKUZO section 10.1](SHUKUZO.md#101-operator-output).

Stop the node with SIGINT (Ctrl-C) or SIGTERM. It prints `Stopping`, waits at most 60 seconds for its tasks, closes the store and prints `Stopped` with the block the store closed at. Store closure has no time bound. A second signal skips the remaining ordinary task and runtime-join waits. The node still waits for the voter acknowledgement until the shutdown deadline and for the store to close, then exits with status 130.

## Status

[Check status](docs/OPERATING.md#status) through the running node.

## Querying

Use [SQL](docs/QUERYING.md) to query finalized history and export results. See [JSON-RPC](docs/OPERATING.md#json-rpc) for the methods the node serves.

## Upgrading

Follow [upgrading](docs/OPERATING.md#upgrading) to preserve the store and its chain inputs.
