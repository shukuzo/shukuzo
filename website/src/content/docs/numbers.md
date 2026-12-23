---
title: Comparison
documentTitle: Shukuzo compared with node-subtensor
lede: Shukuzo and node-subtensor side by side on Finney and local networks, from disk and memory to JSON-RPC throughput, WebSocket scale and compatibility.
---

All benchmarks ran on an Intel Core i9-13900 with 64 GB of RAM and NVMe, comparing Shukuzo with `node-subtensor` v507 on the same Finney data and CPU limits. The Finney archive ran from genesis through spec 508. MB, GB and TB are decimal unless noted as MiB or GiB.

## Disk

| Measure | Shukuzo | node-subtensor |
|---|---|---|
| Whole Finney archive at block #9,744,274 | 413 GB | ~4.3 TB |
| Archive size per block | 42.4 KB | ~441 KB |
| A day of history, 7,200 blocks | 305 MB | ~3.2 GB |
| Pruned live node, 256 states and bodies | 1.36 GB | not measured |
| Written to disk during warp sync | 2.24 GB | 2.36 GB |

Shukuzo's archive is 413,462,561,154 bytes: 410.6 GB in `store/` and 2.82 GB in `executor/`.

Bittensor's docs recorded a `node-subtensor` archive of ~3.5 TB at block #7,929,000 on 28 March 2026 (441 KB/block), extrapolating to ~4.3 TB at #9,744,274, in line with operator reports of 4 to 5 TB.

Bytes written during warp sync are the median of three syncs with `--state-pruning 256 --blocks-pruning 256`, ranging from 2.23 to 2.28 GB.

## Memory

| Measure | Shukuzo | node-subtensor |
|---|---|---|
| Warp sync to the head (resident) | 938 MB | 5.52 GB |
| Live Finney archive, idle at the head | ~1.0 GB | not measured |
| 10,000 live WebSocket subscriptions, peak | 802 MB | 3.81 GB |
| Peak under mixed JSON-RPC load, 4 cores | 562 MB | 2.90 GB |
| Peak under mixed JSON-RPC load, 1 core (64 clients) | 1.18 GB | 7.54 GB |
| Heavy concurrent load under a 4 GB memory limit | Stays up, 0 errors | Out of memory in 6 s |

Each cached historical runtime adds about 30 MB resident on an archive node. Under a 4 GB container limit with slow-reading traffic, Shukuzo bounds serving and query memory rather than getting OOM-killed.

## JSON-RPC throughput and scale

### Mixed workload under concurrency

Both nodes ran on the same Finney store with mixed reads (headers, storage, runtime versions and runtime API calls) and zero errors:

| Workload | Shukuzo | node-subtensor |
|---|---|---|
| 1 core, 16 concurrent clients | 14,666 req/s (2.0 ms p99) | 672 req/s (177 ms p99) |
| 1 core, 64 concurrent clients | 14,332 req/s (8.2 ms p99) | 970 req/s (524 ms p99) |
| 2 cores, peak throughput | 21,307 req/s (34 ms p99) | 1,962 req/s (336 ms p99) |
| 4 cores, peak throughput | 34,088 req/s (10.5 ms p99) | 2,781 req/s (590 ms p99) |

At 4 cores Shukuzo delivers 12.3× peak throughput (12.6× at 64 clients, 10.5 ms vs 156 ms p99), 14.8× less CPU per thousand requests, and zero block lag.

### 10,000 WebSockets and live subscriptions

Measured on 4 cores with 9,999 concurrent connections and zero errors:

| Measure | Shukuzo | node-subtensor |
|---|---|---|
| 10,000 idle WebSockets (memory added) | 45.7 MB (4.6 KB/conn) | 265 MB (26.5 KB/conn) |
| 10,000 active WebSockets burst | 22,919 req/s, 693 MB peak | 22,326 req/s, 2.20 GB peak |
| 10,000 live subscriptions (30 s, CPU & peak RAM) | 2.55 s CPU, 802 MB peak | 12.3 s CPU, 3.81 GB peak |
| Memory after subscriptions close | 643 MB | 3.77 GB |

Across 10,000 live `chain_newHeads`, `state_runtimeVersion` and `eth_newHeads` subscriptions, Shukuzo uses 4.8× less CPU and peak memory while holding 1.8 ms median health checks.

### Point reads and runtime API calls

Single-client point reads at the head:

| Call | Shukuzo | node-subtensor |
|---|---|---|
| `state_getStorage` (small key) | 0.081 ms | 0.109 ms |
| `chain_getHeader` | 0.082 ms | 0.104 ms |
| `state_getStorage` (`:code`, 6.8 MB) | 13.6 ms | 17.9 ms |
| `state_queryStorageAt`, 100 keys (median, p99) | 0.216 ms, 0.238 ms | 0.71 ms, 5.27 ms |

Runtime API calls at five uncached blocks:

| Runtime API call | Shukuzo | node-subtensor |
|---|---|---|
| `SubnetInfoRuntimeApi_get_all_metagraphs` | 0.60 to 0.94 s | 3.24 to 6.60 s |
| `SubnetInfoRuntimeApi_get_all_dynamic_info` at an old block | 69.7 ms cold, 3.9 to 4.4 ms warm | 73 ms |
| `NeuronInfoRuntimeApi_get_neurons_lite`, subnet 13 | 3.6 to 5.0 ms | not measured |

## Sync and restarts

| Measure | Shukuzo | node-subtensor |
|---|---|---|
| Warp sync to the head, 4 cores | 75 s | 245 s |
| Restart on the Finney archive until live | 2.7 s | 11.1 s |
| Clean stop (`SIGTERM`) | 0.4 s | not measured |
| `kill -9` to answering JSON-RPC | 1.68 s | 11.7 s |
| `kill -9` to the next finalized block | 9.73 s | 14.3 s |

Warp sync ran on 4 cores with `--state-pruning 256 --blocks-pruning 256`, from process start to finalized head. `kill -9` figures are medians of five kills. Time to the next finalized block includes Finney's 12-second block interval.

## SQL

`shukuzo query` round trips over Flight SQL on the Finney archive, the median and 99th percentile of 10 runs after 2 warm-ups. `node-subtensor` has no SQL.

| Query | Rows | Median | 99th percentile |
|---|---|---|---|
| [Point block lookup at the head](/docs/relations#blocks) | 1 | 3.0 ms | 3.2 ms |
| One account's fee events, 128 blocks | 82 | 5.4 ms | 5.7 ms |
| Events by kind, 128 blocks | 6 | 6.5 ms | 6.9 ms |
| Every extrinsic's outcome and fee, 10 blocks | 189 | 9.1 ms | 9.3 ms |
| One account's activity, 128 blocks | 25 | 14.2 ms | 14.3 ms |
| Subnet 13 metagraph at the head | 256 | 21.9 ms | 22.3 ms |

### Queries during live imports

ADBC and PyArrow clients read each extrinsic's call, outcome, weight and fees over Flight SQL while following Finney on an archive copy (full row read):

| Blocks | Rows | ADBC | PyArrow |
|---|---|---|---|
| 100 | 2,255 | 35.4 ms | 29.0 ms |
| 300 | 7,454 | 97.7 ms | 69.4 ms |
| 1,217 | 26,308 | 232.2 ms | 219.0 ms |

## Finney state snapshots

`try-runtime create-snapshot` ran against Shukuzo and `node-subtensor` v507 (`--state-pruning 4096`, 16 efficiency cores, live import):

| Measure | Shukuzo | node-subtensor |
|---|---|---|
| Finalized head, #9,749,371 | 266.2 s | 514.3 s |
| Peak node RSS at the head | 915 MiB | 5.16 GiB |
| An hour earlier, #9,749,070 | 164.8 s | 352.5 s |
| Peak node RSS at the earlier block | 778 MiB | 5.54 GiB |

Each snapshot was about 1.07 GB. At each height both nodes returned identical 5.76 million trie records (every key, value and reference count), and every state root matched its block header.

## Local networks

Two Shukuzo and two `node-subtensor` v507 nodes ran on Subtensor's unmodified local specs: all four authored with legacy keys on `local`, and Shukuzo and v507 swapped ML-DSA authoring and verification roles for sole genesis authority `One` (Aura and GRANDPA) on `ml-local`. After restarting at finalized block 4, all four agreed on every hash and state root through block 10.

The [local network image](/docs/docker#run-a-local-network) built from Shukuzo has 106.1 MB of compressed layers, 15.3% smaller than the 125.2 MB in Subtensor's v507 image for `linux/amd64`.

### Startup and memory

Production builds of Shukuzo and `node-subtensor` v507 ran with an empty database and no peers on `--dev --sealing=manual` and on Subtensor's 1.08 GB clone chain spec with `--sealing=250`:

| Measure | Shukuzo | node-subtensor |
|---|---|---|
| Dev, first health reply | 2.87 s | 6.51 s |
| Dev, steady RSS | 139 MiB | 845 MiB |
| Dev, clean shutdown | 128 ms | 45 ms |
| Clone, first health reply | 40.3 s | 46.8 s |
| Clone, steady RSS | 575 MiB | 6,889 MiB |
| Clone, clean shutdown | 210 ms | 1,028 ms |

Ten seconds after the first health reply on the clone chain, Shukuzo had finalized 42 blocks vs 28 on `node-subtensor`.

### Subtensor compatibility suites

Shukuzo passed all 198 tests in 55 files across seven unchanged Subtensor suites with zero skips:

| Suite | Passed | Wall time |
|---|---|---|
| Moonwall `dev` | 61/61 | 154.0 s |
| `zombienet_subnets` | 1/1 | 58.1 s |
| `zombienet_coldkey_swap` | 7/7 | 78.1 s |
| `zombienet_staking` | 27/27 | 293.9 s |
| `zombienet_evm` | 77/77 | 342.8 s |
| `zombienet_shield` | 23/23 | 1,499.5 s |
| Protected CLI | 2/2 | 336.4 s |

In Docker, the Shukuzo localnet image passed all 112 Rust SDK end-to-end tests and matched `node-subtensor` v507 across all 185 Python tests with zero differences (116 passing and 67 identical failures on the fast runtime, plus both emission tests passing on the standard runtime).
