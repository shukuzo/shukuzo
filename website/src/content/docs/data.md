---
title: Backups
documentTitle: Back up a Bittensor node | Shukuzo
lede: Where the node writes data, and how to back up, restore and check a store.
---

## Base path

`--base-path DIR` sets the [base path](/docs/glossary#base-path) under which the node writes all data.

| System | Default base path |
|---|---|
| Linux | `~/.local/share/shukuzo`, or `$XDG_DATA_HOME/shukuzo` where that is set |
| macOS | `~/Library/Application Support/shukuzo` |

Each chain lives under `chains/ID/` (the chain spec's id). Finney's store is `chains/bittensor/store`, the testnet's `chains/bittensor-testnet/store`.

`prove`, `check-store` and `purge-chain` need an exclusive lock (stop the node first) and the same `--base-path` (plus `--chain` if not Finney). `purge-chain` removes `store/` and `history/`.

## Layout

Under `chains/bittensor/`:

| Path | Holds | Back up |
|---|---|---|
| `store/` | `store.redb`, `state.redb`, `block-times-1`, `executions/`, `pending/` and content-addressed history files | Yes |
| `history/` | Progress and received history files during forward history sync, removed at hand-off | Yes, together with the same stopped `store/` when present |
| `network/secret_ed25519` | The peer key, which fixes the node's peer ID | Yes |
| `keystore/` | Local consensus and author keys | Yes |
| `executor/` | Compiled runtimes and their versions, rebuilt when absent | No |

Edit nothing under `store/` by hand. Keep `executor/` private to the node, since it maps native code from those files while running.

## Back up a store

Stop the node before copying. A live copy is not a backup. Paths below match the [systemd unit](/docs/service).

1. Stop the node and wait for its `Stopped` line.

   ```sh
   sudo systemctl stop shukuzo
   ```

2. Copy `store/`, `network/`, `keystore/` and `history/` if present, preserving attributes (`cp -a` or `rsync -a`).

   ```sh
   mkdir -p BACKUP_BASE/chains/bittensor
   cp -a /var/lib/shukuzo/chains/bittensor/store \
         /var/lib/shukuzo/chains/bittensor/network \
         /var/lib/shukuzo/chains/bittensor/keystore \
         BACKUP_BASE/chains/bittensor/
   ```

   If `--node-key-file` points outside the base path, include it in the backup.

3. Verify a restored working copy (never the backup itself) with `shukuzo check-store --base-path WORKING_BASE` ([Check a store](#check-a-store)).

4. Start the node.

To query a backup offline, start a node on a restored working copy with `--reserved-only` and free local ports, then connect `shukuzo query` to its Flight SQL port:

```sh
shukuzo --base-path WORKING_BASE \
  --listen-addr /ip4/127.0.0.1/tcp/0/ws --rpc-port 29944 --flight-port 28815 \
  --no-prometheus --reserved-only
```

## Restore a store

1. Stop the node.
2. Put the copied `chains/bittensor/` contents back under any base path with the service account's ownership and private-key permissions.
3. Start the node with that base path (and `--chain` if not Finney).

The store records no path, so any base path works. To stand up an additional node from a copy of a stopped node rather than restoring the same node, copy `store/` only (omit `network/` and `keystore/`) so the new node generates its own peer ID. A chain spec that changes the store's genesis or a past hard fork is refused ([Chain spec and store](/docs/troubleshooting#chain-spec-and-store)).

## Disk use

[Pruning](/docs/keeping) sets how much a store keeps, and [Comparison](/docs/numbers#disk) gives Finney's sizes.

`state.redb` and `store.redb` keep the room of rows they no longer hold and fill it with new ones, so the two files rarely get smaller. Pruned history is whole files, which are deleted. Measure space with `du` and `df`:

```sh
df -h /var/lib/shukuzo
du -sk /var/lib/shukuzo/chains/bittensor
```

The size in the `Opened` line is the length of `store.redb` plus the history files it references.

## Check a store

```sh
shukuzo check-store --base-path /var/lib/shukuzo
```

```text
Store integrity: ok
```

`check-store` verifies the layout and runs redb's full integrity check on `store.redb` and `state.redb` offline (stop the node first). It exits 0 on success, or prints `Store integrity: repaired` and exits 3 when redb repaired damage. Opening can recover the databases before checking, so keep an untouched copy first.
