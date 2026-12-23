---
title: Glossary
documentTitle: Bittensor node glossary | Shukuzo
lede: The words these pages use, Shukuzo's and Bittensor's.
---

### Alpha

A subnet's token, traded against TAO in its pool and not fungible across subnets. Storage counts it in rao.

### Archive

A node that keeps every finalized state and block body from genesis (`--state-pruning archive-canonical --blocks-pruning archive-canonical`), which `archive_v1` JSON-RPC requires.

### Base path

Root data directory set by `--base-path` (default `~/.local/share/shukuzo` on Linux, `~/Library/Application Support/shukuzo` on macOS). Finney data lives under `chains/bittensor/`.

### Block time

Subtensor produces one block every 12 seconds, 7,200 a day.

### Chain spec

JSON file defining a chain's name, id, boot nodes and genesis (raw storage or `runtimeGenesis` config or patch). `--chain` takes `finney` (default), `dev`, `local` or a file path.

### Coldkey

Key owning funds, hotkeys and subnet ownership, used to sign transfers, staking and registration. Addresses use SS58 prefix 42 and start with 5.

### Drained

Block through which finalized changes are written from memory to history. `applied` is the block through which closed ranges are applied to flat state. `shukuzo status` reports both.

### Epoch

The step at the end of each tempo where Yuma Consensus combines validators' weights into ranks, trust and incentive, and the subnet's accumulated alpha is paid to the hotkeys holding each UID.

### File range

Consecutive block window (`shukuzo.blocksPerFile`, 4,096 on Finney). When its last block finalizes, the range closes into at most one immutable checksummed file per kind (`Changes`, `Snapshot`, `Merkle`, `Bodies`, `Block`, `Index`).

### Finalized

A block a GRANDPA justification covers. Shukuzo keeps the history of finalized blocks, and SQL reads the finalized head unless `VERSION AS OF`, `TIMESTAMP AS OF` or `\at` selects another block.

### Finney

Bittensor mainnet (`--chain finney`, chain spec id `bittensor`).

### Head

Newest block of the chain. The finalized head is the newest finalized block.

### History sync

Warp-sync phase building history from starting state `S` to target `W` (for archives or windows over one file range) by applying peer `Changes` files or executing missing blocks and verifying every state root.

### Hotkey

Operational subnet key owned by a coldkey. It holds a UID, sets weights and serves an axon.

### Kept block

Block whose state (`--state-pruning`) or body (`--blocks-pruning`) the store retains.

### Metagraph

A subnet's per-neuron state, with each UID's hotkey, stake, scores, emission and axon.

### Netuid

Integer identifying a subnet. Netuid 0 is the root network (TAO staking, no miners or alpha).

### Network names

Bittensor's tools name four networks: `finney` (mainnet), `test` (testnet), `devnet` (development chain) and `local` (`ws://127.0.0.1:9944`). Shukuzo embeds `finney`, `dev` and `local`. A file selects another chain.

### Pruning window

Last `N` finalized states (`--state-pruning`, default 256) or bodies (`--blocks-pruning`, default all) a store keeps. `N` can change on an existing store. Switching states between archive and a window requires a new store.

### Rao

The base unit of TAO. 1 TAO is 10⁹ rao. Storage holds amounts in rao, and SQL returns them as stored.

### Relation

A table that SQL reads: fixed tables (`blocks`, `extrinsics`, `events`, `calls`, `runtimes`, `chains`, `metadata`), storage tables (`Pallet.Entry` in `chain`, `changes.Pallet.Entry` in `changes`), or typed tables (`events.Pallet.Event`, `calls.Pallet.method`).

### Runtime

The chain's code, held in the `:code` storage entry, which executes blocks and answers runtime API calls. Its metadata declares every storage entry, call, event, runtime API and view function with its types.

### spec_version

Runtime version number, incremented on Finney upgrades and listed in `runtimes`.

### State root

The hash in a block's header that commits to the state after that block. Every block committed to the store is checked against its header's state root.

### Storage entry

One storage item of a pallet, named `Pallet.Entry`, such as `System.Number`. SQL reads its values at a block as `System.Number` and its changes as `changes.System.Number`, typed by the runtime's metadata.

### Subnet

An independent incentive market, identified by its netuid, with an owner, miners, validators and a pool pairing TAO with its alpha.

### TAO

Bittensor's native token, capped at 21 million. Its base unit is rao.

### Tempo

Subnet epoch interval in blocks (default 360, about 72 minutes). The range is 360 to 50,400, with smaller values on some older subnets.

### UID

A neuron's slot on a subnet, held by the hotkey registered to it. A subnet holds at most `max_allowed_uids` neurons, 256 by default. Registering on a full subnet evicts the lowest-ranked neuron no longer immune.

### Warp sync

Default sync mode on live chains. The node proves finality from the checkpoint to target `W`, builds history from a [starting state](/docs/keeping#how-sync-reaches-the-head) to `W`, then follows the head.
