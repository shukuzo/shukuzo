---
title: Service
documentTitle: Run a Bittensor node under systemd | Shukuzo
lede: Run a node under systemd, read its logs in the journal and stop it without losing work.
---

## Install the files

```sh
sudo useradd --system --user-group --no-create-home \
  --shell /usr/sbin/nologin shukuzo
sudo install -m 755 shukuzo /usr/local/bin/shukuzo
```

Get the binary first ([Quick start](/docs/quick-start#1-get-the-binary)). `StateDirectory=shukuzo` creates `/var/lib/shukuzo` owned by `shukuzo`.

## The unit

```ini
[Unit]
Description=Shukuzo node
Wants=network-online.target
After=network-online.target

[Service]
User=shukuzo
Group=shukuzo
StateDirectory=shukuzo
ExecStart=/usr/local/bin/shukuzo \
  --base-path /var/lib/shukuzo \
  --state-pruning archive-canonical --blocks-pruning archive-canonical
KillSignal=SIGTERM
TimeoutStopSec=300
Restart=always
RestartSec=10
LimitNOFILE=1048576
OOMPolicy=continue

[Install]
WantedBy=multi-user.target
```

Save as `/etc/systemd/system/shukuzo.service`. Adjust the pruning flags for a windowed node ([Pruning](/docs/keeping)). For a full archive serving history behind NAT, add `--public-addr` with the reachable P2P port ([Serving history to peers](/docs/keeping#serving-history-to-peers)).

| Setting | Purpose |
|---|---|
| `KillSignal=SIGTERM` | Starts the node's orderly stop |
| `TimeoutStopSec=300` | Gives the stop more than the node's 60-second task wait |
| `Restart=always` | Restarts on exit unless stopped with `systemctl stop` |
| `LimitNOFILE=1048576` | Sets the hard open-file limit the node raises itself to |
| `OOMPolicy=continue` | Keeps the node running if an external memory limit kills the isolated serving process or a SQL worker. The node respawns serving |

At startup the node raises its open-file limit to the hard limit, logging `Warning Cannot raise the open file limit` on failure. The store refuses to open if the hard limit is below 4,096. Above that, a history file closes when the limit is reached and opens again at its next read.

## Start it

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now shukuzo
```

## Read the logs

```sh
journalctl -u shukuzo -f
```

Find failures and stalls with `journalctl -u shukuzo -g 'Error |Warning Stalled'`.

See [Monitoring](/docs/monitoring) for healthy log lines and [Logs](/docs/log-events) for every event.

## Stop the node

```sh
sudo systemctl stop shukuzo
```

Store close is unbounded, so set `TimeoutStopSec` above 60 seconds (like Docker's `--stop-timeout 300`). If killed before closing (SIGKILL or power loss), the node recovers its last flushed state and re-fetches newer blocks. See [Exit status](/docs/cli#exit-status) and [Stop and hard forks](/docs/log-events#stop-and-hard-forks) for shutdown signals, deadlines and log lines.

## Restarts

`Restart=always` restarts after failures (status 1) and hard-fork `Crossed` exits (status 0). Configuration errors fail on every restart. Check the `Error` line in [Troubleshooting](/docs/troubleshooting).

On a disk sync failure, the node logs one `Error` line naming the file and aborts with SIGABRT rather than recording unflushed bytes.

## One process per store

Only one process can open a store. While the service runs, `prove` and `check-store` exit with the error below, and `purge-chain` exits with `the store is in use by a running node`.

```text
2026-12-17 18:25:26.448Z       Error another Shukuzo process has this store open; stop it, or query it through its Flight SQL URI (exit status 1)
```

Inspect a running node through its ports with `shukuzo query` (Flight SQL) or `shukuzo status` (JSON-RPC).
