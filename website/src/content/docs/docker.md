---
title: Docker
documentTitle: Run a Bittensor node in Docker | Shukuzo
lede: Run a Shukuzo node on Finney with one Docker command.
---

```sh
docker run -d --name shukuzo --restart unless-stopped --stop-timeout 300 \
  --network host -v shukuzo:/data ghcr.io/shukuzo/shukuzo
```

The node warp-syncs to the head. Flags after the image name pass to `shukuzo`, as in `ghcr.io/shukuzo/shukuzo --state-pruning 100000` ([Pruning](/docs/keeping)).

| Flag | Why |
|---|---|
| `--network host` | Uses host bindings: P2P on all interfaces, and RPC, Flight SQL and Prometheus on localhost ([Ports](/docs/ports)) |
| `--restart unless-stopped` | Restarts after a failure or hard-fork `Crossed` exit |
| `--stop-timeout 300` | Gives the node time to close its store. Docker kills it after 10 seconds by default |
| `-v shukuzo:/data` | Persists the store at `/data/shukuzo/chains/bittensor/store` |

In Docker Compose these are `network_mode: host`, `restart: unless-stopped`, `stop_grace_period: 300s` and a volume at `/data`.

## Use it

```sh
docker logs -f shukuzo
docker exec shukuzo shukuzo status
docker exec -it shukuzo shukuzo query
```

JSON-RPC answers at `http://127.0.0.1:9944` and Flight SQL at `http://127.0.0.1:8815` on the host.

## Upgrade

```sh
docker pull ghcr.io/shukuzo/shukuzo
docker stop shukuzo
docker rm shukuzo
```

Then re-run the `docker run` command. It reuses the existing volume.

## The image

Built for `linux/amd64` and `linux/arm64` on distroless `cc` (glibc, no shell), running as UID 65532. For a bind-mounted host directory at `/data`, pass `--user "$(id -u):$(id -g)"` (or `user: "1000:1000"` in Docker Compose) to match the directory's owner without changing host ownership, or give the directory to UID 65532.

To build from source, build the binary ([Build](/docs/build)) and run `docker build -t shukuzo .`.

## Run a local network

Build `Dockerfile.localnet` with the release binary at `target/release/shukuzo`. It takes the scripts and fast runtime from Subtensor's v507 `linux/amd64` image (`sha256:17ab4b44804911888247a034f8dfb081ba1472335278ad3310a7e3b711e1a3c6`).

It runs Subtensor's `localnet.sh` unchanged (`True` selects the fast runtime by default, `False` the standard runtime, and `--no-purge` keeps databases) and uses P2P ports 30334-30336, RPC ports 9944-9946 and Subtensor's health check.

```sh
docker build -f Dockerfile.localnet -t shukuzo-localnet .
docker run --rm -p 127.0.0.1:9944:9944 shukuzo-localnet True
```
