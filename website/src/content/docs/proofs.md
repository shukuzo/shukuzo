---
title: Proofs
documentTitle: Bittensor storage proofs | Shukuzo
lede: Prove storage values at a block or an entry's changes over a range, and verify them from the chain spec.
---

Proofs attest chain storage, not SQL query results.

## Prove values at one block

`prove` locks the store, so stop the node first ([Reading a store the node holds](/docs/troubleshooting#reading-a-store-the-node-holds)).

```sh
shukuzo prove --base-path /srv/shukuzo --at 8874496 \
  --key 0x26aa394eea5630e07c48ae0c9558cef702a5c1b19ab7a04f536c519aca4983ac --output point.proof
```

`--at` takes a finalized block with a kept justification, by number or 0x-prefixed hash. The key here is `System.Number`. `prove` prints nothing on success. This proof is 168,159 bytes and verifies in 0.91 s. See [`shukuzo prove`](/docs/cli#shukuzo-prove) for all flags, including repeatable `--key` and child-trie `--trie`.

A storage key starts with `twox128` of its pallet and entry, followed by any hashed map keys. A point proof bundles the block header, its authority-set finality proof and a storage proof against the header's [state root](/docs/glossary#state-root).

## Verify a proof

```sh
shukuzo verify point.proof
```

```text
{"genesis_hash":"0x2f0555cc76fc2840a25a6ea3b9637146806f1f44b090c175ffde2a7e5ab36c03","block":{"number":8874496,"hash":"0x69e08164e5370c6d8698a6d171a9c320e5b4f6b2bb18656d70fd62b3eca65640","state_root":"0x8379cf917c8c73eb2a869d393f68db3df577cda0de642794fb85bc40b4ff1b50"},"trie":null,"rows":[{"key":"0x26aa394eea5630e07c48ae0c9558cef702a5c1b19ab7a04f536c519aca4983ac","value":"0x006a8700"}],"chain_specification_hash":"0x6398da062439c472f30cce72f39e9ba31e61b309fbfaae45119b9a78bfdf882c"}
```

`0x006a8700` is 8,874,496 in SCALE. `verify` reads the proof and chain spec (`--chain`, default `finney`), so it runs beside a live node. Hard forks come from the local spec, never the proof. On Finney, proofs below the trusted checkpoint verify from genesis.

| Field | Proof | Meaning |
|---|---|---|
| `genesis_hash` | Both | The chain's genesis hash |
| `block` | Point | The block's `number`, `hash` and `state_root` |
| `trie` | Point | The child trie's key, or null for the main trie |
| `rows` | Point | Each proven `key` and its `value` in hex, null where absent |
| `blocks` | Interval | The block numbers the proof covers |
| `chain_specification_hash` | Both | The hash of the chain spec `verify` used |

## Prove changes over a range

```sh
shukuzo prove --base-path /srv/shukuzo --from 8874397 --to 8874496 \
  --entry System.Number --output range.proof
```

`--entry` is repeatable (`Pallet.Entry`, 0x-prefixed child trie key or `a::b` index type path). See [`shukuzo prove`](/docs/cli#shukuzo-prove) for all flags.

Interval proofs cover closed history files, so `--to` must stay below the open [file range](/docs/glossary#file-range) (`applied` in `shukuzo status`). Ranges reaching into it are [refused](/docs/troubleshooting#an-interval-reaching-the-open-file-range).

`prove` writes and `verify` reads an interval block by block, so `verify`'s 256 MiB memory budget holds one block and the range's headers, not the whole file, and `prove` refuses only a proof that needs more. Releases up to 0.1.4 refuse a file over 256 MiB. On Finney, a 100-block `System.Number` proof (`8874397..=8874496`) is 2.28 MB (verifies in 0.91 s), and a 1,000-block proof (`8873497..=8874496`) is 19.40 MB (1.06 s).

An interval proof bundles the range's header identities, finality proof, starting values, per-block changes and history-file identities so recipients can fetch and check the files against proven commitments.
