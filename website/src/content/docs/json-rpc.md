---
title: JSON-RPC
documentTitle: Bittensor JSON-RPC | Shukuzo
lede: Point Substrate, Subtensor or Ethereum applications at Shukuzo's JSON-RPC, and call runtime APIs at any kept block.
---

The node serves JSON-RPC on `127.0.0.1:9944` and `[::1]:9944`, over HTTP and WebSocket. [Ports](/docs/ports#json-rpc) covers exposing and rate-limiting it.

## Methods served

With `--dev --sealing=manual`, `rpc_methods` lists 199 methods: 102 Substrate (100 without `--sealing`), 41 Subtensor (42 with [recovery checkpoint export](#warp-sync-after-a-forced-grandpa-change), 200 total), 55 Frontier Ethereum and `shukuzo_status`.

| Group | Methods |
|---|---|
| `chain_*`, `subscribe_newHead`, `unsubscribe_newHead` | 21, blocks, headers and subscriptions |
| `state_*` | 23, storage, runtime calls, metadata, proofs |
| `childstate_*` | 7, child trie reads and proofs |
| `system_*` | 20, node info, health, peers, `system_dryRun` |
| `author_*` | 9 Substrate (transactions, watches, keys) plus Subtensor's `author_generatePqConsensusKeys` |
| `payment_*` | 2, `payment_queryInfo` and `payment_queryFeeDetails` |
| `chainHead_v1_*`, `chainSpec_v1_*` | 12, JSON-RPC spec |
| `transaction_v1_*`, `transactionWatch_v1_*` | 4, transaction submission spec |
| `archive_v1_*` | Active when `--state-pruning` and `--blocks-pruning` are `archive-canonical` |
| Subtensor catalogue queries | 40: `subnetInfo_*` (20), `betaBasket_*` (8), `neuronInfo_*` (4), `swap_*` (4), `delegateInfo_*` (3), `stakeInfo_*` (1) |
| Frontier Ethereum RPC | 55: `eth_*` (45), `net_*` (3), `web3_*` (2), `debug_getRaw*` and `debug_getBadBlocks` (5) |
| Others | `account_nextIndex`, `rpc_methods`, `shukuzo_status`, and `babe_epochAuthorship` under BABE |

`author_generatePqConsensusKeys` (unsafe) takes positional `[suri, scheme, account]` (pass `null` to omit `suri` or `scheme`, default `ml-dsa-44`), returning SCALE bytes for the Aura and GRANDPA public keys and both proofs of possession.

In any `--sealing` mode, `engine_createBlock` builds (and optionally finalizes) a block and `engine_finalizeBlock` finalizes by hash. Offchain workers have no storage RPC, and `grandpa_genWarpSyncCheckpoint` is unavailable.

## Warp sync after a forced GRANDPA change

After a forced change restores finality without a handoff signed by the previous voters, nodes joining by warp sync need a trusted checkpoint.

1. Start a trusted node that followed the recovery with `--enable-warp-sync-checkpoint-rpc` (works including under `--rpc-methods safe`).
2. Pick a block finalized by the recovered voters whose header signals no authority change and whose GRANDPA justification the node holds (plus its state if another rotation has occurred).
3. Call `grandpa_genRecoveryWarpSyncCheckpoint` with the block hash and check the genesis hash, block hash, signing set ID, voters and weights against independent recovery records.
4. Add the returned `grandpaWarpSyncCheckpoint` (with `finalizedJustification`) to the top level of the chain spec and distribute it to serving peers and joining nodes. Nodes verify its signatures on load. Confirm joining nodes finalize past the checkpoint under the recovered set ID.

## Storage changes over a range

`state_queryStorage` lists every change of the given keys between two blocks. It is an unsafe method, so `--rpc-external` refuses it. Start the node with `--enable-query-storage-rpc` to answer it for every caller where the node has the range's storage changes. No other unsafe method opens, and a range that needs a read of every block stays refused.

## Pin a finalized block

Without a block hash, successive calls can observe different heads. Fetch a hash with `chain_getFinalizedHead` and pass it to every `state_*`, `chain_*`, `payment_*` and Subtensor read in the snapshot.

## Subtensor custom methods and Ethereum RPC

Subtensor's 40 catalogue queries read the given kept block (defaulting to best). Numeric methods (`subnetInfo_getBlockEmission`, `swap_currentAlphaPrice`) return JSON numbers. Struct and list methods (`subnetInfo_getAllMetagraphs`, `neuronInfo_getNeuronsLite`) return SCALE bytes as a JSON byte array, matching `node-subtensor`.

```sh
curl -s -H 'Content-Type: application/json' http://127.0.0.1:9944 \
  -d '{"jsonrpc":"2.0","id":1,"method":"subnetInfo_getBlockEmission","params":[]}'
```

The 55 Frontier Ethereum methods share the same port: `latest` maps to the native best block, `safe` and `finalized` to the finalized block, and EIP-1898 `blockHash` selectors resolve Ethereum block hashes.

## Submit a transaction

`author_submitExtrinsic`, `author_submitAndWatchExtrinsic`, `transaction_v1_broadcast`, `transactionWatch_v1_submitAndWatch` and `eth_sendRawTransaction` validate through the runtime and enter Shukuzo's transaction pool. `eth_sendTransaction` always fails with `no signer available` because the node holds no Ethereum signer. The pool holds up to 8,192 ready transactions in 20 MiB, a tenth of that for future ones, and bans a rejected transaction for 1,800 seconds.

Runtime rejections fail with RPC error 1010 (`Invalid Transaction`) and `Custom error: N` for Subtensor codes (e.g. 2 for `BalanceTooLow`, 6 for `RateLimitExceeded`).

## Call any runtime API through `state_call`

Call any runtime API declared at a kept block via `state_call`, `chainHead_v1_call` or `archive_v1_call`, naming it `Api_method` with SCALE-encoded hex arguments (`0x0100` is subnet 1 as little-endian `u16`):

```sh
curl -s -H 'Content-Type: application/json' http://127.0.0.1:9944 \
  -d '{"jsonrpc":"2.0","id":1,"method":"state_call","params":["SubnetInfoRuntimeApi_get_dynamic_info","0x0100"]}'
```

```text
{"jsonrpc":"2.0","id":1,"result":"0x0104e2ee75ea11e4c5b7f5dac2e7…"}
```

Runtime upgrades update the callable set without a Shukuzo release.

## The same call through SQL

In SQL, call the same method as `SubnetInfoRuntimeApi.get_dynamic_info(1, block => 8874496)` without manual SCALE encoding or decoding. See [Functions](/docs/functions#runtime-api-calls).
