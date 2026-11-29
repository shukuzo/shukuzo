# Shukuzo

Shukuzo is a Bittensor node that keeps finalized history. It follows Finney through the SDK's sync, executes the blocks it keeps and checks each block's state root against its header, stores flat state and immutable history files, and serves the SDK's JSON-RPC, SQL and Flight SQL. It also imports the finalized blocks of an SDK archive database, checking every block against its header.

The specification is [SHUKUZO.md](SHUKUZO.md). [Operating a node](docs/OPERATING.md) covers service setup, paths, backups and metrics. See [JSON-RPC compatibility](docs/OPERATING.md#json-rpc-compatibility) for the served interface.

This project follows PlainStyle. See the [Apache-2.0 licence](LICENSE).

## Build

Run the build commands from the supplied checkout root with rustup's Cargo on PATH. `rust-toolchain.toml` pins Rust 1.100.0, clippy, rust-analyzer, rust-src, rustfmt and the `thumbv7em-none-eabi` target. The first build needs network access for those downloads, the locked crates.io dependencies and the pinned SDK.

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

## Develop

[Build on the crates](docs/CRATES.md) covers public APIs, examples and contributor checks.

## Chain spec

Commands that open a local store take `--chain PATH`, a raw chain spec file. There are no built-in chain names. `--chain finney` is refused because `finney` is not a file.

Finney's raw spec is in this repository at `vectors/chain/finney/source.json`. It is Subtensor's `chainspecs/raw_spec_finney.json` at commit `14cde6410fe8ec81a940e290c56f94a632a0988d` of `https://github.com/RaoFoundation/subtensor`: 12,144,055 bytes, SHA-256 `f280b687a838ad73bf4e825a03f2807ee4363c3d13a5cb55a1f7f5c876b7f105`, as `provenance.json` beside it records. Copy it, or fetch it from Subtensor and check the hash:

```sh
cp vectors/chain/finney/source.json raw_spec_finney.json
sha256sum raw_spec_finney.json
```

On macOS, check the hash with this command.

```sh
shasum -a 256 raw_spec_finney.json
```

A plain (non-raw) spec is refused. The store refuses changes to its genesis, code substitutes, timestamp binding, index aliases and hard forks already used through its finalized head. Future hard forks can change. A changed trusted checkpoint at or below that head must agree with the stored canonical chain.

## Where data goes

The [data directory](docs/OPERATING.md#data-directory) section describes base paths and files.

## Starting a node

```sh
shukuzo --chain raw_spec_finney.json
```

`--history-executions N` sets the number of historical execution slots, from 1 to 253 slots, with 1 by default. The executor has 64 call slots for the head and one per historical execution slot. Its cache holds up to two head runtimes and one runtime per historical execution slot.

To retain and serve every Finney state and body, follow [Serve Finney history from genesis](docs/OPERATING.md#serve-finney-history-from-genesis).

### What the node keeps and executes

| Choice | What happens |
|---|---|
| `--sync warp` (the default) | The node proves finality from the chain spec's trusted checkpoint to the current head, downloads the head's state, and follows the head. Behind the head it fetches the headers, kept bodies and available finality justifications, newest first, through SDK block requests to its peers, and executes them, checking every block's state root. |
| `--sync full` | The node imports and executes every block from genesis before it follows the head; on Finney that is millions of blocks. It is accepted where the spec's first hard fork is genesis, as in Finney's spec, or once the store holds imported finalized state. |
| no pruning flags | A new store keeps the states of the last 256 finalized blocks and the body of every block, as a default node-subtensor does. An existing store keeps what it recorded. |
| `--state-pruning N` | The store keeps the states of the last N finalized blocks and prunes older ones as the head moves. Execution stops at the window's first block, which starts from a state received from peers. Old spellings are refused with their replacement in the migration page. |
| `--state-pruning all` | Keeps every state from genesis. Under warp sync it fetches and executes every block behind the warp target, back to genesis. |
| `--blocks-pruning N` | The store serves the bodies of the last N finalized blocks and the empty genesis body. |
| `--blocks-pruning all` (the default of a new store) | Keeps every block's body. Under warp sync the node fetches every body behind the warp target, back to genesis, and serves them to its peers. |
| `archive`, `archive-canonical` for either flag | Refused: keep every state with `--state-pruning all`, every body with `--blocks-pruning all`. |
| `--pruning` | Refused: use `--state-pruning N` or `--state-pruning all`. |

A pruning flag left out of the command line leaves its stored value. Another positive `--state-pruning` number changes a window: narrowing refuses older reads immediately and lets pruning remove their files; widening grows from the first kept block as the head advances. The number and first kept block are recorded together before recovery. A store keeping all states and one keeping a finite window never become each other; a request to convert between them is refused. `--blocks-pruning` takes another value at any start. Narrowing removes older bodies. Widening asks peers for missing bodies within the new count and verifies each against its authenticated header.

### What a first run prints

Logs go to standard error and command results to standard output. Compatibility notices precede the logs and remain visible with logging disabled; [docs/COMPATIBILITY.md](docs/COMPATIBILITY.md) lists the current arguments and default differences. This example shows logfmt for a fresh warp start with base path `/srv/shukuzo` and the default ports. Timestamps and the peer ID are illustrative.

```text
2026-11-13T03:22:21.486Z INFO  Shukuzo version=0.1.0 chain=Bittensor
2026-11-13T03:22:22.558Z INFO  Genesis hash=0x2f0555cc76fc2840a25a6ea3b9637146806f1f44b090c175ffde2a7e5ab36c03
2026-11-13T03:22:23.630Z INFO  Data path=/srv/shukuzo/chains/bittensor/store new=true
2026-11-13T03:22:23.630Z INFO  Sync mode=warp
2026-11-13T03:22:23.751Z INFO  Status phase=warp step="waiting for peers" peers=0
2026-11-13T03:22:23.920Z INFO  P2P addresses=/ip6/::/tcp/30333/ws,/ip4/0.0.0.0/tcp/30333/ws peer_id=12D3KooW…
2026-11-13T03:22:23.920Z INFO  RPC addresses=127.0.0.1:9944,[::1]:9944
2026-11-13T03:22:23.920Z INFO  Flight SQL addresses=127.0.0.1:8815,[::1]:8815
```

The events you see depend on the log filter, sync progress and available peers. `Connected` reports the first peer. Under warp, `Warp` reports verified finality proofs and imported state. `Live` reports that the node is following the head. `Backfill`, `Execution` and `Closed` report historical fetches, execution and written file ranges. On a terminal one `Status` line is redrawn at the bottom. Elsewhere it is written once a minute.

The `P2P` line lists configured addresses. The node reports the Flight SQL addresses before starting the serving task. Check readiness with the RPC and SQL requests in [Status](docs/OPERATING.md#status).

When a restarted store holds finalized state, the node reports `mode=full`. A warp start interrupted before importing finalized state resumes in warp mode. On reopen `Data.bytes` counts the apparent length of `store.redb` and the sizes of distinct referenced immutable files. See [disk use](docs/OPERATING.md#disk-use) for allocated space.

On a terminal lines have local times and colour; elsewhere they are logfmt with a UTC time, or carry the journald priority prefix under systemd. `--log-format json` writes one JSON object per line. A nonempty `NO_COLOR` turns colour off. `--log target=level` and `RUST_LOG` filter as on Subtensor's node: by default Shukuzo's events are shown with the SDK's warnings and errors, and `--log sync=info` restores an SDK target's information. The events and their fields are listed in [SHUKUZO section 10.1](SHUKUZO.md#101-operator-output).

Stop the node with SIGINT (Ctrl-C) or SIGTERM. It prints `Stopping`, waits at most 60 seconds for its tasks, closes the store and prints `Stopped` with the block the store closed at. Store closure has no time bound. A second signal skips the remaining ordinary task and runtime-join waits. The node still waits for the voter acknowledgement until the shutdown deadline and for the store to close, then exits with status 130.

### Starting from an SDK archive

[Import finalized blocks](docs/OPERATING.md#import-finalized-blocks) before starting the node.

## Status

[Check status](docs/OPERATING.md#status) through the running node.

## Querying

[Query a node](docs/QUERYING.md) covers JSON-RPC, SQL, exports and proof verification.

## Upgrading

Follow [upgrading](docs/OPERATING.md#upgrading) to preserve the store and its chain inputs.
