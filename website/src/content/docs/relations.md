---
title: Relations
documentTitle: Bittensor SQL tables | Shukuzo
lede: Every relation Shukuzo's SQL serves, with its columns, their types and a statement for each.
---

Every [relation](/docs/glossary#relation) available in `FROM`. For storage lookups, account indexes and runtime calls, see [Functions](/docs/functions).

## All relations

| Relation | Catalog | Holds |
|---|---|---|
| [`blocks`](#blocks) | `chain` | One row per finalized header, with UTC slot `timestamp` |
| [`extrinsics`](#extrinsics) | `chain` | One row per extrinsic in each kept block body |
| [`calls`](#calls) | `chain` | One row per call in each extrinsic, nested calls included |
| [`calls.Pallet.method`](#calls) | `calls` | Typed arguments for one call variant |
| [`events`](#events) | `chain` | One row per event deposited in each block |
| [`events.Pallet.Event`](#events) | `events` | Typed fields for one event variant |
| [`Pallet.Entry`](/docs/storage-entries) | `chain` | Storage entry at the selected block, one row per key |
| [`changes.Pallet.Entry`](/docs/storage-entries) | `changes` | Every kept block where a storage entry's final value changed |
| [`runtimes`](#runtimes) | `chain` | Consecutive block runs executed by each runtime code |
| [`metadata`](#metadata) | `chain` | Declared entries, events, calls, errors, constants, APIs and views across runtimes |
| [`chains`](#chains) | `chain` | The chain's identity and properties from its chain spec |

`VERSION AS OF` and `TIMESTAMP AS OF` apply to `blocks`, `extrinsics`, `calls`, `events`, storage tables and the `changes`, `events` and `calls` catalogs. See [SQL](/docs/sql#what-a-result-looks-like) for block pinning.

Columns use Arrow types. Accounts are SS58 text, hashes are 32 bytes written as `X'…'` and shown with `encode(hash, 'hex')`, and timestamps are UTC milliseconds.

## `blocks`

One row per finalized block, in ascending `block` order.

| Column | Type | Meaning |
|---|---|---|
| `block` | `UInt32` | Block number |
| `timestamp` | `Timestamp(ms, "UTC")` | Start of the header's Aura or BABE slot (`NULL` at block 0) |
| `hash` | `FixedSizeBinary(32)` | Block hash |
| `parent_hash` | `FixedSizeBinary(32)` | Parent block hash |
| `state_root` | `FixedSizeBinary(32)` | Header state root |
| `extrinsics_root` | `FixedSizeBinary(32)` | Header extrinsics root |
| `header` | `BinaryView` | SCALE-encoded header |

```sql
SELECT block, timestamp, encode(hash, 'hex') AS hash
FROM blocks
ORDER BY block DESC
LIMIT 5
```

## `extrinsics`

One row per extrinsic in every kept block body, from block 1.

| Column | Type | Meaning |
|---|---|---|
| `block` | `UInt32` | Block number |
| `timestamp` | `Timestamp(ms, "UTC")` | Block UTC slot time |
| `extrinsic` | `UInt32` | Zero-based position in the block body |
| `address` | Enum struct (`tag`, `Id`, `Raw`, `Address32`, `Address20`) | Signer address (`NULL` for unsigned extrinsics) |
| `extensions` | Enum struct by version | Transaction extensions in declared order |
| `hash` | `FixedSizeBinary(32)` | Blake2-256 hash of `encoded` |
| `size` | `UInt32` | Byte length of `encoded` |
| `encoded` | `BinaryView` | SCALE-encoded extrinsic including its compact length prefix |

```sql
SELECT block, extrinsic, address.Id AS signer, size
FROM extrinsics
WHERE block = 8874490 AND address.Id IS NOT NULL
ORDER BY extrinsic
LIMIT 5
```

Filters on `address.Id` and `hash` read an index.

## `calls`

One row per call in each extrinsic. `call = 0` is the extrinsic's own call. Nested calls, such as those inside `Utility.batch`, follow with the same `address`. The `calls` catalog has one typed table `calls.Pallet.method` per call variant, with its decoded fields in `value`.

| Column | Type | Meaning |
|---|---|---|
| `block` | `UInt32` | Block number |
| `timestamp` | `Timestamp(ms, "UTC")` | Block UTC slot time |
| `extrinsic` | `UInt32` | Position of the enclosing extrinsic in the block |
| `call` | `UInt32` | Position in the extrinsic's call tree, `0` for the outer call |
| `address` | Enum struct | Signer address (`NULL` for unsigned extrinsics) |
| `pallet` | `Utf8View` | Pallet name |
| `name` | `Utf8View` | Call variant name |
| `encoded` | `BinaryView` | SCALE bytes of the call (`call = 0` holds the full call tree) |

```sql
SELECT block, extrinsic, call, address.Id AS signer, pallet, name
FROM calls
WHERE block = 8870605
ORDER BY extrinsic, call
LIMIT 10
```

A typed table such as `calls.SubtensorModule.set_weights`, or a filter on `pallet` and `name`, skips blocks without that call.

## `events`

One row per event in each block, from block 1. The `events` catalog has one typed table `events.Pallet.Event` per event variant, with the decoded `value` in place of `pallet`, `name` and `encoded`.

| Column | Type | Meaning |
|---|---|---|
| `block` | `UInt32` | Block number |
| `timestamp` | `Timestamp(ms, "UTC")` | Block UTC slot time |
| `event` | `UInt32` | Zero-based position in the block's events |
| `phase` | Enum struct (`tag`, `ApplyExtrinsic`) | `phase.ApplyExtrinsic` identifies the extrinsic that deposited the event |
| `pallet` | `Utf8View` | Pallet name |
| `name` | `Utf8View` | Event variant name |
| `topics` | `List(FixedSizeBinary(32))` | Event topics |
| `encoded` | `BinaryView` | SCALE bytes of the event |

```sql
SELECT c.block, c.extrinsic, c.pallet, c.name, e.value.dispatch_error AS failure
FROM calls AS c
JOIN events.System.ExtrinsicFailed AS e
  ON e.block = c.block AND e.phase.ApplyExtrinsic = c.extrinsic
WHERE c.block = 8870605 AND e.block = 8870605 AND c.call = 0
ORDER BY c.extrinsic
```

## Storage entries

See [Storage entries](/docs/storage-entries) for `Pallet.Entry` and `changes.Pallet.Entry` columns, nested types and Bittensor reads.

## `runtimes`

One row per run of consecutive blocks executed by the same runtime code.

| Column | Type | Meaning |
|---|---|---|
| `first_block`, `last_block` | `UInt32` | Inclusive block range executed by this code |
| `spec_name`, `impl_name` | `Utf8` | Runtime spec and implementation names |
| `spec_version`, `impl_version`, `authoring_version`, `transaction_version` | `UInt32` | Runtime version numbers |
| `system_version` | `UInt8` | System metadata version |
| `code_hash` | `FixedSizeBinary(32)` | Hash of the code that ran, substitutes included |
| `apis` | `List(Struct(id, version))` | Declared runtime API IDs and versions |
| `metadata` | `BinaryView` | Binary `state_getMetadata` response for this code |

```sql
SELECT first_block, last_block, spec_name, spec_version, encode(code_hash, 'hex') AS code_hash
FROM runtimes
ORDER BY first_block DESC
LIMIT 5
```

## `metadata`

One row per uninterrupted declaration of a storage entry, event, call, error, constant, runtime API method or view function.

| Column | Type | Meaning |
|---|---|---|
| `kind` | `Utf8` | `entry`, `event`, `call`, `error`, `constant`, `api`, `view` |
| `pallet`, `name` | `Utf8` | Declaring pallet or API, and item name |
| `first_block`, `last_block` | `UInt32` | Inclusive block range where this declaration held |
| `pallet_index`, `index` | `UInt8` | SCALE indices where the item has them |
| `arguments`, `type`, `value` | `Utf8` | Declared arguments, type, and default or constant value |
| `description` | `Utf8` | Documentation text from the runtime metadata |

```sql
SELECT first_block, last_block, arguments, type, value
FROM metadata
WHERE kind = 'entry' AND pallet = 'SubtensorModule' AND name = 'ChildKeys'
ORDER BY first_block
```

## `chains`

One row describing the chain and its chain spec properties. Missing properties are `NULL`.

| Column | Type | Meaning |
|---|---|---|
| `id` | `Utf8` | Chain spec id (`bittensor` on Finney) |
| `name` | `Utf8` | Chain spec name (`Bittensor`) |
| `ss58_format` | `UInt16` | `properties.ss58Format` (`42` on Finney) |
| `token_symbol` | `Utf8` | `properties.tokenSymbol` (`TAO` on Finney) |
| `token_decimals` | `UInt8` | `properties.tokenDecimals` (`9` on Finney) |

```sql
SELECT id, name, ss58_format, token_symbol, token_decimals FROM chains
```
