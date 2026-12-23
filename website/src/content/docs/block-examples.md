---
title: Block examples
documentTitle: Bittensor SQL examples for calls, transfers and registrations | Shukuzo
lede: Find what an account signed, what it paid, which transfers involved it and who registered on a subnet.
---

Run with [`shukuzo query`](/docs/sql). Results cover Finney blocks 8,870,576 to 8,870,703. Amounts are in [rao](/docs/glossary#rao).

## What one account signed, with its outcome and fee

`c.call = 0` selects the outer signed call, and `phase.ApplyExtrinsic` links it to its outcome and fee events.

```sql
SELECT c.block, c.extrinsic, c.pallet, c.name,
       e.name = 'ExtrinsicSuccess' AS success, f.value.actual_fee AS fee_rao
FROM calls AS c
JOIN events AS e
  ON e.block = c.block AND e.phase.ApplyExtrinsic = c.extrinsic
LEFT JOIN events.TransactionPayment.TransactionFeePaid AS f
  ON f.block = c.block AND f.phase.ApplyExtrinsic = c.extrinsic
 AND f.block BETWEEN 8870576 AND 8870703
WHERE c.address.Id = '5DUVmdoXELPDF3aKQJ3i1dojMgMhjvF5Zxxs5grEMafE5XpU'
  AND c.call = 0 AND c.block BETWEEN 8870576 AND 8870703
  AND e.block BETWEEN 8870576 AND 8870703
  AND e.pallet = 'System' AND e.name IN ('ExtrinsicSuccess', 'ExtrinsicFailed')
ORDER BY c.block, c.extrinsic
```

| block | extrinsic | pallet | name | success | fee_rao |
|---|---|---|---|---|---|
| 8870661 | 25 | SubtensorModule | swap_stake | true | 2090731 |
| 8870672 | 13 | SubtensorModule | move_stake | true | 739263 |

## Which transfers went to or from an account

```sql
SELECT block, event, value.from AS sender,
       value.to AS recipient, value.amount AS amount_rao
FROM events.Balances.Transfer
WHERE block BETWEEN 8870576 AND 8870703
  AND '5DUVmdoXELPDF3aKQJ3i1dojMgMhjvF5Zxxs5grEMafE5XpU' IN (value.from, value.to)
ORDER BY block, event
```

| block | event | sender | recipient | amount_rao |
|---|---|---|---|---|
| 8870661 | 212 | `5EYCAe5jLQhn6ofDSvqF6iY53erXNkwhyE1aCEgvi1NNs91F` | `5DUVmdoXELPDF3aKQJ3i1dojMgMhjvF5Zxxs5grEMafE5XpU` | 106000000 |
| 8870661 | 215 | `5DUVmdoXELPDF3aKQJ3i1dojMgMhjvF5Zxxs5grEMafE5XpU` | `5EYCAe5jLQhn6ofDSwCxSr781CvL133gpwCLFfdmi3LgRGUs` | 106000000 |

## Which hotkeys registered on subnet 13

`NeuronRegistered` uses tuple fields: `_0` for subnet, `_1` for UID and `_2` for hotkey.

```sql
SELECT block, value._1 AS uid, value._2 AS hotkey
FROM events.SubtensorModule.NeuronRegistered
WHERE value._0 = 13 AND block BETWEEN 8870576 AND 8870703
ORDER BY block, event
```

| block | uid | hotkey |
|---|---|---|
| 8870680 | 224 | `5DF6riRZfhpuAhv8hJpBhPd8CYdbznRNkj2CKwHz5u384wNs` |
| 8870680 | 220 | `5FRU3GX5g1J2dvAvgstrgAWPrXvBzmfXAvUJVa3jPxLcw6CB` |

## When each block was produced

UTC start of the block's slot.

```sql
SELECT block, timestamp
FROM blocks
WHERE block BETWEEN 8870576 AND 8870580
ORDER BY block
```

| block | timestamp |
|---|---|
| 8870576 | `2026-08-18T09:01:12Z` |
| 8870577 | `2026-08-18T09:01:24Z` |
| 8870578 | `2026-08-18T09:01:36Z` |
| 8870579 | `2026-08-18T09:01:48Z` |
| 8870580 | `2026-08-18T09:02:00Z` |

See [Storage examples](/docs/recipes) for balances, stake and subnet reserves.
