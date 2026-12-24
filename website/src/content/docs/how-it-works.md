---
title: How it works
documentTitle: How Shukuzo stores the Bittensor chain
lede: How Shukuzo stores state and history, what it checks, what it keeps from Substrate and what it serves.
spot: state
---

## State is one ordered table

Substrate stores state as a trie in a key-value database. A read walks a path of nodes, and each block rewrites the path from leaf to root. Shukuzo stores state as one ordered table of keys and values in `state.redb`, the way the runtime reads it.

The trie exists as a commitment, computed with Substrate's trie code for each block's [state root](/docs/glossary#state-root). Every storage key begins with hashes of its pallet and [storage entry](/docs/glossary#storage-entry) names, making a small main trie with one subtree per entry.

```drawing storage-key The SubnetTAO key for subnet 5 above its table row. The key holds the pallet's hash, the entry's hash and the subnet's number
```

For every block the node records each entry's commitment. One entry's history can then be checked against a header without the rest of the state.

## History is what changed

Substrate keeps history by never deleting a trie node. Shukuzo keeps each block's changes per storage entry. When a [file range](/docs/glossary#file-range) of 4,096 blocks closes, the node writes at most one checksummed file of each kind (`Changes`, `Snapshot`, `Merkle`, `Bodies`, `Block`, `Index`), with a region for each changed entry. Unchanged entries take no region because their prior commitment proves them.

```drawing history-files Packed history files for a range of blocks, with one region per changed storage entry
```

The newest blocks, before their range closes, are read from the same committed changes, so a query sees no seam. Files keep the raw bytes the chain wrote, and each block's runtime metadata turns them into typed columns at query time. Pruning removes whole files as the window moves.

## What the node checks and syncs

Every block's state is checked against the state root of its authenticated header before it is committed.

Under [warp sync](/docs/glossary#warp-sync), the default on live chains, the node proves finality to a target block, then builds history forward to it from a starting state that depends on [what it keeps](/docs/keeping#how-sync-reaches-the-head). It applies `Changes` files from Shukuzo peers where they cover a range and executes the blocks no file covers.

```drawing sync-order The order of work under warp sync
```

At the target the node follows the head live, and backfills earlier headers, bodies and justifications below the starting state in the background when keeping them.

The trust inputs are the chain spec's genesis hash and its list of hard forks. On Finney, history below the warp checkpoint is verified forward from genesis, and the checkpoint is checked when that walk reaches it.

## What stays Substrate's

Shukuzo builds on one pinned revision of Subtensor's Polkadot SDK and keeps no fork of it. Networking, sync, consensus verification and the client stay Substrate's. Shukuzo replaces the storage backend and the transaction pool, serves its own JSON-RPC handlers beside the SDK's and adds the peer history protocol `/<genesis>/shukuzo/history/1`. Substrate peers sync from a Shukuzo node as from any other.

Finney uses Aura for blocks and GRANDPA for finality. Shukuzo checks Aura and BABE headers and supports legacy and post-quantum Aura and GRANDPA keys. A block it [authors](/docs/cli#run-a-local-chain) executes once and enters the same checked store as a peer block. The node saves its GRANDPA votes before sending them.

Runtime code runs on Shukuzo's executor, built on Substrate's Wasmtime configuration, allocator and host functions, and gives the same state roots as Substrate's executor across all 196 Finney runtimes.

## What the node serves

The node answers Substrate's [JSON-RPC](/docs/json-rpc), Subtensor's 40 catalogue queries, `payment_*` and Frontier's Ethereum RPC (`eth_*`, `net_*`, `web3_*`, `debug_*`) at the head and every kept block, and accepts transactions into its pool. Serving and SQL queries run in isolated processes under one shared memory budget so heavy client traffic cannot starve block import or consensus. Peers fetch blocks, states, warp proofs and history files from it.

[SQL](/docs/sql) over Flight SQL exposes storage entries (`chain`, `changes`), typed events (`events`), typed calls (`calls`), blocks, extrinsics, runtimes and metadata with no indexer and no schema to write. Each query decodes with the runtime of the block it reads, chosen by `VERSION AS OF` or `TIMESTAMP AS OF`, and aligns fields across runtime upgrades. Runtime APIs and view functions run as scalar SQL functions at any kept block.

[`prove`](/docs/proofs) writes finality-bearing proofs of storage values and entry changes, verified against the chain spec without a store.
