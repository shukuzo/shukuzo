---
title: Storage entries
documentTitle: Bittensor storage entries in SQL | Shukuzo
lede: Every storage entry as current state and change history, how values nest, and where each read of btcli and the Bittensor SDK lives.
---

Each [storage entry](/docs/glossary#storage-entry) the selected block's runtime declares is two tables:

- `Pallet.Entry`, in the default `chain` catalog, has one row per key present at the selected block.
- `changes.Pallet.Entry`, in the `changes` catalog, has one row per kept block where a key's final value changed.

Columns align across runtime upgrades. When an upgrade changes a field's type, reads spanning it are refused with the blocks and both declarations.

| Column | Type | Meaning |
|---|---|---|
| `key_0` … `key_N` | Each key part's type | Key parts in declared order (none for a plain value) |
| `block` | `UInt32` | Block of the key's last write (in `chain`) or the change (in `changes`) |
| `timestamp` | `Timestamp(ms, "UTC")` | Slot start of `block` (`NULL` at block 0) |
| `value` | The value's type | Decoded value (`NULL` in `changes` when the key was removed) |

A key part under a reversible hasher (`Blake2_128Concat`, `Twox64Concat`, `Identity`) decodes to its type (SS58 text for accounts). Under a one-way hasher (`Blake2_256`, `Twox128`), it is the digest bytes.

## A plain value

`System.Number` has no key columns:

```sql
SELECT block, timestamp, value FROM System.Number
```

## A map

`SubtensorModule.SubnetTAO` maps [subnet](/docs/glossary#subnet) [netuid](/docs/glossary#netuid) (`key_0`) to pool TAO in [rao](/docs/glossary#rao) (`value`).

```sql
SELECT count(*) AS subnets FROM SubtensorModule.SubnetTAO
```

## A double map

`SubtensorModule.Keys` maps netuid (`key_0`) and [UID](/docs/glossary#uid) (`key_1`) to the [hotkey](/docs/glossary#hotkey) (`value`, SS58 text).

```sql
SELECT count(*) AS hotkeys
FROM SubtensorModule.Keys VERSION AS OF 8874496
WHERE key_0 = 1
```

## A list value

Vector entries store 1-based lists in `value`. `SubtensorModule.Incentive` holds one list per subnet mechanism in UID order, so UID `k.key_1` sits at `i.value[k.key_1 + 1]`. `Dividends`, `Emission`, `Consensus`, `ValidatorTrust`, `ValidatorPermit`, `Active` and `LastUpdate` share this layout ([metagraph example](/docs/recipes#what-subnet-13s-metagraph-is-at-the-head)).

## Nested values

| Type | Arrow form | Read it with |
|---|---|---|
| Struct | Struct | `value.field` or `value['field']` |
| Enum | Struct with `tag`, the active arm's name, and one field per arm | `value.tag`, `value.ApplyExtrinsic`, `value.Module.name` |
| Single-field unnamed variant | The arm's field holds the inner value | `c.address.Id`, `e.phase.ApplyExtrinsic` |
| Multi-field unnamed variant | Tuple fields `_0`, `_1`, … | `e.value._0`, `e.value._2` |
| `Option` at the root | `NULL` for `None` | `value IS NULL` |
| `Option` inside a value | Enum of `None` and `Some` | `value.tag`, `value.Some` |
| Vector or list | List, counted from 1 | `cardinality(value)`, `value[1]` |
| Account | SS58 text (`Utf8`) | `'5FHxxe8Z…'`, `ss58(X'…')`, `from_ss58('5…')` |
| Byte vector, byte array | `Binary`, `FixedSizeBinary(N)` | `encode(value, 'hex')` |
| 128-bit integer | `Decimal256(39, 0)` | Arithmetic or `CAST` |
| Call or event in storage | Struct of `pallet`, `name`, `encoded` | `events.Pallet.Event` or `calls.Pallet.method` |
| Recursive type | Raw SCALE bytes (`Binary`) | `encode(value, 'hex')` |

[`to_json(value)`](/docs/functions#to_json) turns any of them into JSON text.

Subtracting unsigned integers yields a signed result without a cast.

## Absent keys and unchanged blocks

- Absent keys have no row in `Pallet.Entry`. Call [`Pallet.Entry(keys...)`](/docs/functions#storage-lookup-functions) for the declared default, or `NULL` if optional.
- `changes.Pallet.Entry` omits blocks where a write left the value unchanged.
- Unwritten entries have no rows in `changes`, and their per-block commitment proves them unchanged.

## Bittensor's reads

`btcli query` and the Bittensor SDK read storage entries or runtime API methods. Below, a bare name such as `Tempo` is a `SubtensorModule` entry, read as `SubtensorModule.Tempo` and `changes.SubtensorModule.Tempo`. `Api.method` is a [runtime API call](/docs/functions#runtime-api-calls).

| Read | Returns | In Shukuzo |
|---|---|---|
| `metagraph` | A subnet's full per-neuron state | `SubnetInfoRuntimeApi.get_metagraph`, or [from neuron data](/docs/recipes#what-subnet-13s-metagraph-is-at-the-head) |
| `neurons` | Every neuron on a subnet | `NeuronInfoRuntimeApi.get_neurons`, `NeuronInfoRuntimeApi.get_neurons_lite` |
| `subnets` | Info for every subnet | `Tempo`, `Burn`, `SubnetworkN`, `SubnetEmissionEnabled` ([example](/docs/recipes#what-subnet-1s-tempo-and-neuron-count-are)) |
| `subnet-hyperparameters` | All hyperparameters of a subnet | `SubnetInfoRuntimeApi.get_subnet_hyperparams_v3` |
| `burn` | Burn cost to register on a subnet | `Burn` |
| `balance` | A [coldkey](/docs/glossary#coldkey)'s free [TAO](/docs/glossary#tao) | `System.Account` ([example](/docs/recipes#what-a-coldkeys-free-balance-is)) |
| `uid` | A hotkey's UID on a subnet | `Uids` |
| `hotkey-owner` | Coldkey that owns a hotkey | `Owner` |
| `owned-hotkeys` | Every hotkey a coldkey owns | `OwnedHotkeys` |
| `netuids-for-hotkey` | Every subnet a hotkey is registered on | `IsNetworkMember` |
| `stake` | [Alpha](/docs/glossary#alpha) a coldkey stakes to a hotkey on a subnet | `StakeInfoRuntimeApi.get_stake_info_for_hotkey_coldkey_netuid` |
| `stake-for-coldkey` | Every stake position of a coldkey | `StakeInfoRuntimeApi.get_stake_info_for_coldkey` |
| `total-alpha-staked` | Total alpha staked on a subnet | `TotalAlphaStaked` |
| `alpha-price` | Subnet spot price, TAO per alpha | `SwapRuntimeApi.current_alpha_price` |
| `quote-stake` | Simulated stake with alpha out, fee and slippage | `SwapRuntimeApi.sim_swap_tao_for_alpha` |
| `delegates` | Every delegate hotkey, take and registrations | `DelegateInfoRuntimeApi.get_delegates` |
| `delegate-take` | Hotkey's take with allowed bounds | `Delegates`, `MinDelegateTake`, `MaxDelegateTake` |
| `children` | Parent hotkey's children on a subnet | `ChildKeys` |
| `parents` | Child hotkey's parents on a subnet | `ParentKeys` |
| `weights` | Validators' weight rows on a subnet | `Weights` |
| `bonds` | Validators' bond rows on a subnet | `Bonds` |
| `timelocked-weight-commits` | Pending encrypted weight commits | `TimelockedWeightCommits` |
| `epoch-status` | Where a subnet is in its [epoch](/docs/glossary#epoch) | `Tempo`, `LastEpochBlock`, `BlocksSinceLastStep`, `PendingEpochAt`, `SubnetEpochIndex`, `SubnetInfoRuntimeApi.get_next_epoch_start_block` |
| `blocks-since-last-update` | Blocks since a neuron last set weights | `LastUpdate` |
| `immunity-period` | Blocks a new neuron is immune from deregistration | `ImmunityPeriod` |
| `weights-rate-limit` | Blocks a hotkey waits between weight sets | `WeightsSetRateLimit` |
| `identity` | Coldkey's on-chain identity | `IdentitiesV2` |
| `subnet-identity` | Subnet's identity metadata | `SubnetIdentitiesV3` |
| `timestamp` | Block time | `blocks.timestamp` or `Timestamp.Now` ([example](/docs/block-examples#when-each-block-was-produced)) |

Tables return stored values: amounts in rao, and weights, bonds and scores as `u16` from 0 to 65,535.
