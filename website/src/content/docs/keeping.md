---
title: Pruning
documentTitle: Bittensor archive node or recent blocks | Shukuzo
lede: Choose how many finalized states and block bodies a node keeps.
spot: keep
---

`--state-pruning` sets kept states and `--blocks-pruning` kept block bodies, determining what the node fetches, how far back it answers and disk use.

| You want | Flags | What the node keeps |
|---|---|---|
| The default | none | Last 256 finalized states and every block's body |
| A larger state window | `--state-pruning N` | Last `N` finalized states and every block's body |
| A bounded state and body window | `--state-pruning N --blocks-pruning N` | Last `N` finalized states and bodies |
| Every block (archive) | `--state-pruning archive-canonical` | Every finalized state and every block's body |

`N` is a positive number of [finalized](/docs/glossary#finalized) blocks. Every mode retains headers as it acquires them. One GRANDPA justification can finalize several blocks, so a block can have a kept header without its own justification.

## Keep the default

```sh
shukuzo --base-path /srv/shukuzo
```

A new store defaults to 256 finalized states and every block body (matching Substrate), pruning older states as the head advances.

## Keep a larger state window

```sh
shukuzo --base-path /srv/shukuzo --state-pruning 100000
```

Runtime API calls, state reads and SQL storage queries work at every block in the [pruning window](/docs/glossary#pruning-window). Add `--blocks-pruning 100000` to prune older bodies.

`--pruning` and `--keep-blocks` are aliases of `--state-pruning` and `--blocks-pruning`, and `archive` means `archive-canonical` for either. Any other word, `all` included, and `0` are refused with exit status 2.

## Keep every block

```sh
shukuzo --base-path /srv/shukuzo \
  --state-pruning archive-canonical --blocks-pruning archive-canonical
```

An [archive](/docs/glossary#archive) node serves `archive_v1` JSON-RPC methods and SQL history from genesis (413 GB on Finney at block #9,744,274).

### Serving history to peers

A complete archive advertises `/<genesis>/shukuzo/history/1` on the DHT and serves closed `Changes` files to syncing peers. Behind NAT or a cloud firewall, open the P2P port (`30333` by default) and pass `--public-addr` with the reachable address and `/ws` transport (non-authorities listen on WebSocket):

```sh
shukuzo --base-path /srv/shukuzo \
  --state-pruning archive-canonical --blocks-pruning archive-canonical \
  --public-addr /ip4/203.0.113.10/tcp/30333/ws
```

Use `/dns/archive.example/tcp/30333/ws` for a hostname, and omit `/ws` for an authority ([Ports](/docs/ports#p2p)).

## How sync reaches the head

Under `--sync warp`, the default on live chains, the node proves finality to a target block `W` and picks its starting state `S` by its state window:

- `archive-canonical`: genesis, `S = 0`.
- `N` longer than one file range (4,096 blocks): `S = max(0, W + 1 - N)`, with the state at `S` fetched from peers. A window reaching below the chain's warp checkpoint is refused. Choose a smaller window or start an archive in a new base path.
- `N` up to one file range: `S = W`, growing as new blocks arrive.

From `S` the node builds history forward to `W`, applying `Changes` files from Shukuzo peers or executing the blocks no file covers, and checks every [state root](/docs/glossary#state-root) against its header. At `W` it follows the head. Under `--blocks-pruning archive-canonical` it fetches bodies, headers and justifications below `S` and checks each body against its header.

`--sync full` starts a new store at genesis and executes blocks in order.

## Change what a store keeps

Restarting without a pruning flag keeps the stored setting.

- A different `--state-pruning N` resizes a window. Narrowing refuses reads below the new window at once and lets pruning remove older files. Widening grows from the first kept block as the head advances.
- Archive and windowed stores never convert into each other. The request is refused, the store stays intact, and a new base path is required.
- `--blocks-pruning` changes at any start. Narrowing removes older bodies. Widening fetches the missing bodies from peers and checks each against its header.
