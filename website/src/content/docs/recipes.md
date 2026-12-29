---
title: Storage examples
documentTitle: Bittensor SQL examples for balances, stake and subnets | Shukuzo
lede: Look up a coldkey’s balance and stake, read a subnet’s metagraph and follow its reserves block by block.
---

Run with [`shukuzo query`](/docs/sql). Results are from Finney at finalized block 8,874,496. Amounts are in [rao](/docs/glossary#rao).

## Balance history

Save every change of a wallet's free balance as `wallet.csv`, in TAO and with its exact time. Install [Docker](https://docs.docker.com/get-started/get-docker/), open a terminal, paste this command and replace `YOUR_ADDRESS` with your coldkey's address.

```sh
docker run --rm ghcr.io/shukuzo/shukuzo query --connect http://finney.shukuzo.org:8815 --format csv "SELECT timestamp, value.data.free / 1e9 AS tao FROM changes.System.Account WHERE key_0 = 'YOUR_ADDRESS'" > wallet.csv
```

| timestamp | tao |
|---|---|
| 2026-12-28T13:02:36Z | 1.956557221 |
| 2026-12-28T14:21:36Z | 1.95645784 |
| 2026-12-28T14:37:12Z | 1.842253538 |

Staked TAO is not included. The first run downloads Shukuzo, about 114 MB. The rows come from the [public node](/docs/public-node).

## What a coldkey's free balance is

```sql
SELECT value.data.free AS free_rao,
  value.data.reserved AS reserved_rao
FROM System.Account
WHERE key_0 = '5DUVmdoXELPDF3aKQJ3i1dojMgMhjvF5Zxxs5grEMafE5XpU'
```

| free_rao | reserved_rao |
|---|---|
| 12343365 | 0 |

## What the balance was at an earlier block

The balance drop from block 8,870,576 matches the [fees on two calls](/docs/block-examples#what-one-account-signed-with-its-outcome-and-fee).

```sql
SELECT value.data.free AS free_rao,
  value.data.reserved AS reserved_rao
FROM System.Account VERSION AS OF 8870576
WHERE key_0 = '5DUVmdoXELPDF3aKQJ3i1dojMgMhjvF5Zxxs5grEMafE5XpU'
```

| free_rao | reserved_rao |
|---|---|
| 15173359 | 0 |

## Where a coldkey has stake

The runtime converts the coldkey's shares to stake.

```sql
SELECT s.netuid AS netuid, s.hotkey AS hotkey, s.stake AS stake_rao
FROM UNNEST(StakeInfoRuntimeApi.get_stake_info_for_coldkey(
  '5DUVmdoXELPDF3aKQJ3i1dojMgMhjvF5Zxxs5grEMafE5XpU'
)) AS positions(s)
ORDER BY netuid, hotkey
```

| netuid | hotkey | stake_rao |
|---|---|---|
| 0 | `5GKH9FPPnWSUoeeTJp19wVtd84XqFW4pyK2ijV2GsFbhTrP1` | 693099424 |
| 9 | `5GKH9FPPnWSUoeeTJp19wVtd84XqFW4pyK2ijV2GsFbhTrP1` | 406760 |
| 10 | `5GKH9FPPnWSUoeeTJp19wVtd84XqFW4pyK2ijV2GsFbhTrP1` | 504 |

## What subnet 13's metagraph is at the head

The [metagraph](/docs/glossary#metagraph) lists a subnet's neurons by [UID](/docs/glossary#uid). Emission is in alpha rao.

```sql
SELECT n.uid AS uid, n.hotkey AS hotkey,
       n.incentive AS incentive, n.emission AS emission_rao
FROM UNNEST(NeuronInfoRuntimeApi.get_neurons_lite(13)) AS neurons(n)
ORDER BY uid
```

| uid | hotkey | incentive | emission_rao |
|---|---|---|---|
| 0 | `5HKUWPLxToNpCdZ1GCLmqDpE6vWdwBhVRda9W8JJVbKMnus7` | 87 | 197963594 |
| 1 | `5DPnPzuBov7BFLY8D39qXkbaNpB5pcX5LBxHkZGcro52kHTU` | 77 | 173831518 |
| 2 | `5Eq6jTeFeixzNUd4qNTAsiHJdt5M283sSnAUszdKPdcq7du3` | 79 | 179163883 |

## How subnet 99’s reserves changed

TAO and alpha pool reserves are the inputs to a subnet's price.

```sql
SELECT block,
       SubtensorModule.SubnetTAO(99, block => block) AS tao_rao,
       SubtensorModule.SubnetAlphaIn(99, block => block) AS alpha_rao
FROM blocks
WHERE block BETWEEN 8870576 AND 8870703
ORDER BY block
```

| block | tao_rao | alpha_rao |
|---|---|---|
| 8870576 | 693731010869 | 205258626226249 |
| 8870577 | 693731241338 | 205258694416738 |
| 8870578 | 693731471802 | 205258762605787 |
| 8870579 | 693731702261 | 205258830793394 |

To sample a longer range, read from `generate_series(8000000, 8870703, 50000) AS t(block)` instead of `blocks` and drop the `WHERE`. [Functions](/docs/functions) shows the same by time.

## What subnet 1's tempo and neuron count are

[`Tempo`](/docs/glossary#tempo) is the epoch length in blocks. `SubnetworkN` is the registered neuron count.

```sql
SELECT SubtensorModule.Tempo(1) AS tempo,
       SubtensorModule.SubnetworkN(1) AS neurons
```

| tempo | neurons |
|---|---|
| 99 | 256 |
