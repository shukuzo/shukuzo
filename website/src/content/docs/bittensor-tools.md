---
title: btcli and SDK
documentTitle: btcli and the Bittensor SDK on your own node | Shukuzo
lede: Bittensor's own tools, btcli and the Python package, read through a Shukuzo node unchanged.
---

## Point btcli at the node

`--network` takes the node's JSON-RPC address:

```sh
btcli --network ws://127.0.0.1:9944 query timestamp
```

```text
timestamp
  block  8874496
   unix  1787090712.0
    iso  2026-08-18T22:05:12+00:00
```

```sh
btcli --network ws://127.0.0.1:9944 query balance \
  --coldkey 5HKgun2NsgGUsJkamtEXHno5HiSrjnEAWq3zEUaJicfEHCy9
```

```text
τ0.047400762
```

```sh
btcli --network ws://127.0.0.1:9944 subnets show 1
```

```text
subnet 1 (Apex)

           name  Apex
          state  started
  pool emission  on
          tempo  99
           burn  τ0.000500000
        neurons  256/256
```

`--network local` targets the default port unless `BT_CHAIN_ENDPOINT` overrides it.

## Point the Python package at the node

```python
import bittensor as bt

sub = bt.Subtensor("ws://127.0.0.1:9944")
sub.subnets.metagraph(1)
```

| Field | Value |
|---|---|
| `netuid` | 1 |
| `name` | Apex |
| `block` | 8874496 |
| `neurons` | 256 |

## What was run

`bittensor` 11.3.2 and `btcli` 11.3.2 matched `node-subtensor` output across read queries (block info, timestamps, balances, stakes, hotkey ownership, subnet info, hyperparameters, neurons and metagraphs) at Finney block 8,874,496. Those checks covered reads, not transactions.

## Reads at earlier blocks

Historical reads such as `btcli query block-info --block 8874000` work at any block the node keeps. [Pruning](/docs/keeping) sets that window.

## Methods the tools call

- Chain: `chain_getBlock`, `chain_getBlockHash`, `chain_getFinalizedHead`, `chain_getHead`, `chain_getHeader`
- State: `state_call`, `state_getKeysPaged`, `state_getRuntimeVersion`, `state_getStorageAt`, `state_queryStorageAt`
- Subscription: `chain_subscribeNewHeads`

[JSON-RPC](/docs/json-rpc) lists every method Shukuzo serves.
