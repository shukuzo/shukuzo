---
title: Upgrading
documentTitle: Upgrade a Bittensor node | Shukuzo
lede: Replace the shukuzo binary and keep the node's store.
---

A Subtensor runtime upgrade needs no Shukuzo upgrade unless the new runtime adds a host function the binary lacks, since the runtime lives in chain state and Shukuzo [runs it](/docs/how-it-works).

## Upgrade a node

1. Stop the node and wait for its `Stopped` line. Under systemd, run `sudo systemctl stop shukuzo`.
2. Replace the binary (`/usr/local/bin/shukuzo` under [Service](/docs/service)) with the one of a new [release](https://github.com/shukuzo/shukuzo/releases/latest) or a new [build](/docs/build).
3. Start the node with the same `--base-path` (and `--chain` if not Finney).

In Docker, pull the new image and run the same command ([Docker](/docs/docker#upgrade)).

Spec changes to genesis, `blocksPerFile`, or hard forks and code substitutes used through the finalized head are refused. Future ones are accepted.

## Compiled runtimes

Compiled runtimes in `executor/` are a local cache. On start, the node removes files for other engines or pruned runtimes and compiles any missing runtime before serving. Metadata and SQL declarations are built on first use.

## Format compatibility

Store formats are fixed at version 1. On an incompatible format or newer version, the node refuses to open the store. Keep it and sync into a new `--base-path`, or open it with a Shukuzo release at least as new as the one that wrote it.
