---
title: Functions
documentTitle: Bittensor storage and runtime calls in SQL | Shukuzo
lede: Read storage keys at any block or time, find every place an account appears, call runtime APIs and view functions, and convert SS58 addresses.
---

`information_schema.routines` and `information_schema.parameters` list every function and its parameters.

## All functions

| Function | Kind | Returns |
|---|---|---|
| [`Pallet.Entry(...)`](#storage-lookup-functions) | Scalar | One storage key's value or declared default |
| [`Api.method(...)`](#runtime-api-calls) | Scalar | A runtime API method's decoded result |
| [`Pallet.function(...)`](#view-functions) | Scalar | A pallet view function's decoded result |
| [`keys(account)`](#keys-and-events-by-account) | Table | Every block where a storage key started or stopped naming `account` |
| [`events(account)`](#keys-and-events-by-account) | Table | Every event whose payload names `account` |
| [`ss58(bytes)`](#ss58-and-from_ss58) | Scalar | A 32-byte account encoded in the chain's SS58 format |
| [`from_ss58(address)`](#ss58-and-from_ss58) | Scalar | The 32-byte account of a valid SS58 address for this chain |
| [`to_json(value)`](#to_json) | Scalar | A value, nested ones included, as JSON text |

Storage lookups, runtime API calls and view functions accept an optional final `block => N` or `timestamp => T` argument, defaulting to the statement's block. `NULL` maps to `None` for `Option<T>` parameters and otherwise returns `NULL`, including for `block` and `timestamp`. When a declaration has changed incompatibly since, a call at a constant `block` or `timestamp` returns the type declared at that block. A function the statement's block no longer declares still answers at the blocks that declared it, so give it a `block` or `timestamp`.

## Storage lookup functions

Call any storage entry as `Pallet.Entry(key_0, ...)`. Absent keys return the declared default, or `NULL` for optional entries. An account is an SS58 address or its 32 bytes (`X'…'`).

```sql
SELECT SubtensorModule.SubnetTAO(5, block => 8870703) AS subnet_tao
```

Read nested struct fields with brackets, or with a dot as in `.data.free`:

```sql
SELECT System.Account(
  '5HKgun2NsgGUsJkamtEXHno5HiSrjnEAWq3zEUaJicfEHCy9',
  block => 8868000
)['data']['free'] AS free
```

Pass `block => block` from `blocks` to read a key across a range of blocks, or `timestamp => timestamp` to read it by time:

```sql
SELECT block, SubtensorModule.ChildKeys(
  '5Ew3RCEpTDnigdxpJ5uqiKMSFUNKY9ic8Dk1QMCio1YVHfNT', 1, block => block
) AS children
FROM blocks
WHERE block BETWEEN 8870576 AND 8870580
ORDER BY block
```

Sample a long range with `generate_series(start, stop, step)`, which looks up its points alone instead of scanning `blocks` or `changes.*`:

```sql
SELECT b AS block, SubtensorModule.TotalIssuance(block => b) AS total_issuance
FROM generate_series(7126600, 9754600, 105120) AS t(b)
```

By time, the step is an interval:

```sql
SELECT ts AS timestamp, SubtensorModule.TotalIssuance(timestamp => ts) AS total_issuance
FROM generate_series(
  TIMESTAMP '2025-12-24T00:00:00Z',
  TIMESTAMP '2026-12-01T00:00:00Z',
  INTERVAL '14 days'
) AS t(ts)
```

Compare two blocks. Subtracting unsigned values gives a signed difference:

```sql
SELECT key_0, value - SubtensorModule.SubnetTAO(key_0, block => 8870599) AS difference
FROM SubtensorModule.SubnetTAO VERSION AS OF 8870600
ORDER BY key_0
LIMIT 5
```

## Runtime API calls

Call any runtime API declared in the block's metadata as `Api.method(inputs...)`. Shukuzo encodes the inputs, executes on that block's post-state and decodes the result into typed Arrow fields.

```sql
SELECT d.netuid AS netuid, d.tao_in AS tao_in
FROM (SELECT SubnetInfoRuntimeApi.get_dynamic_info(1, block => 8874496) AS d)
```

```text
netuid    tao_in
     1    25162319062623
```

Omit inputs for zero-argument methods:

```sql
SELECT Core.version(block => 8870703)['spec_version'] AS spec
```

`DESCRIBE` and `EXPLAIN` type the result without calling the runtime. Runtimes with metadata V14 declare no runtime APIs, so they have no API functions. `runtimes` holds their version and metadata.

## View functions

Pallet view functions (metadata V16+) are called as `Pallet.function(inputs...)`. Query `metadata` (`kind = 'view'`) or `information_schema.parameters` for signatures:

```sql
SELECT parameter_mode, parameter_name, data_type
FROM information_schema.parameters
WHERE specific_name = 'SubtensorModule.ChildKeys'
ORDER BY parameter_mode, ordinal_position
```

## `keys` and `events` by account

Two table functions read the store's account index instead of scanning tables:

- `keys(account)` returns `(block, timestamp, pallet, name, key, present)` whenever a storage key starts (`present = true`) or stops (`present = false`) naming `account` in a reversible key part. Updating the value leaves no row.
- `events(account)` returns `(block, timestamp, event, phase, pallet, name, topics, encoded)` for every event whose payload names `account`.

Both functions accept an SS58 account (or 32-byte `X'…'`) or a 20-byte EVM address (`'0x…'` or 20-byte `X'…'`); `events('0x…')` also matches 12-zero-padded `EVM.Log` topics where the runtime indexes `H256`. Comparing an account, `H160` or `H256` column (or `EVM.Log` topic) of an `events.Pallet.Event` table with one value reads the same index.

```sql
SELECT block, pallet, name, key, present
FROM keys(ss58(X'fe72cf3000ee3e66c6d592a76ad140e80996406d30e64b3bdc540e401884f3a2'))
WHERE block BETWEEN 8870577 AND 8870703
ORDER BY block, pallet, name, key
LIMIT 5
```

```sql
SELECT block, event, pallet, name
FROM events('5FHxxe8ZKYaNmGcSLdG5ekxXeZDhQnk9cbpHdsJW8RunGpSs')
WHERE block BETWEEN 8870577 AND 8870703
  AND pallet = 'TransactionPayment' AND name = 'TransactionFeePaid'
ORDER BY block, event
LIMIT 6
```

`VERSION AS OF` and `TIMESTAMP AS OF` do not apply to table functions. Filter with `WHERE block ...` or `WHERE timestamp ...`.

## `ss58` and `from_ss58`

SQL represents accounts as SS58 text using `properties.ss58Format` (42 on Finney). `ss58(bytes)` encodes 32 bytes, also given as `'0x…'` text. `from_ss58(address)` decodes an address and rejects any other prefix.

```sql
SELECT ss58(X'e89aa995790e0a9113e236b1d7bda74005f5d3e0e369a2c8e869f920f130d516') AS address,
       encode(from_ss58('5HKgun2NsgGUsJkamtEXHno5HiSrjnEAWq3zEUaJicfEHCy9'), 'hex') AS raw
```

## `to_json`

`to_json(value)` writes any value as the JSON that `--format json` gives for it, for clients that cannot show nested columns. `NULL` stays `NULL`.

```sql
SELECT to_json(value) AS account
FROM System.Account VERSION AS OF 8868000
WHERE key_0 = '5HKgun2NsgGUsJkamtEXHno5HiSrjnEAWq3zEUaJicfEHCy9'
```
