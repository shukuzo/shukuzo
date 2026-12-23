---
title: Ports
documentTitle: Bittensor node ports | Shukuzo
lede: The node's four listeners, their default bindings and how to expose them.
---

| Service | Default port | Default bind | Exposed by |
|---|---|---|---|
| P2P | 30333 (`--port`) | Every interface, IPv4 and IPv6 | Open by default |
| JSON-RPC | 9944 (`--rpc-port`) | `127.0.0.1` and `::1` | `--rpc-external` |
| Flight SQL | 8815 (`--flight-port`) | `127.0.0.1` and `::1` | `--rpc-external` |
| Prometheus | 9615 (`--prometheus-port`) | `127.0.0.1` | `--prometheus-external` |

```text
2026-12-18 16:01:28.548Z     Running Prometheus server: addr=127.0.0.1:9615
2026-12-18 16:01:28.550Z   Listening on /ip4/127.0.0.1/tcp/30333/ws/p2p/12D3KooWPraj1GfNmqUVHSrmytsMUY3WuAtd1xJXyYhurmBpKEuU
2026-12-18 16:01:28.550Z   Listening on /ip6/::1/tcp/30333/ws/p2p/12D3KooWPraj1GfNmqUVHSrmytsMUY3WuAtd1xJXyYhurmBpKEuU
2026-12-18 16:01:28.550Z     Running JSON-RPC server: addr=127.0.0.1:9944,[::1]:9944
2026-12-18 16:01:28.550Z     Running Flight SQL server: addr=127.0.0.1:8815,[::1]:8815
```

For `--bootnodes`, use a reachable `Listening` address rather than loopback.

## Firewall

Allow inbound 30333 for peers and keep 9944, 9615 and 8815 on localhost. Port 9933 is unused (JSON-RPC serves HTTP and WebSocket on 9944), and the node sends no telemetry.

## P2P

Carries Substrate's peer-to-peer protocols (block, state, warp and light requests, GRANDPA, transactions) and Shukuzo's history protocol `/<genesis>/shukuzo/history/1`. Authorities listen on TCP and other nodes on WebSocket unless `--listen-addr` sets the addresses. If the node needs peers and has none, check outbound connections to port 30333 and the spec's boot nodes ([No peers](/docs/troubleshooting#no-peers)).

## JSON-RPC

`/health/readiness` returns 200 when `shouldHavePeers` is false or the node has peers and is not syncing, and 500 otherwise ([JSON-RPC](/docs/json-rpc)).

- `--rpc-methods auto`, the default, serves unsafe methods only on localhost and the safe set externally unless `--rpc-methods unsafe`.
- No rate limit by default. `--rpc-rate-limit`, `--rpc-rate-limit-whitelisted-ips` and `--rpc-rate-limit-trust-proxy-headers` configure rate limiting.
- Under `--dev`, any origin is allowed unless `--rpc-cors` restricts it. Otherwise localhost listeners allow local browser origins (`localhost`, `127.0.0.1`, `https://polkadot.js.org`) and require a local `Host` header. External listeners allow any origin and host unless `--rpc-cors` restricts them.
- Requests are limited to 15 MiB and answers to 56 MiB. Batches have no length limit. JSON-RPC and Flight SQL share one connection limit (sized to host memory and open-file limit, up to 10,000, configurable with `--rpc-max-connections`), with up to 10,000 subscriptions per connection (`--rpc-max-subscriptions-per-connection`).

## Prometheus

Serves metrics at `http://127.0.0.1:9615/metrics` ([Metrics](/docs/metrics)). `--no-prometheus` disables it. `shukuzo status` works without it.

## Flight SQL

Serves SQL over kept relations, runtime API calls and view functions. `shukuzo query` and Arrow Flight SQL clients (ADBC, Arrow JDBC) connect over `http://` ([SQL](/docs/sql)).

> **Warning** JSON-RPC, Flight SQL and Prometheus have no authentication or TLS. `--rpc-external` and `--prometheus-external` log `Warning Public listeners`. Expose them only behind an authenticating TLS reverse proxy.

## When a port is in use

All four ports are checked before the store opens. JSON-RPC (9944) and any specified port or address (including `--port` and `--listen-addr`) must bind or startup stops. If a default P2P (30333), Flight SQL (8815) or Prometheus (9615) address is busy, the node logs `Warning Service disabled` and skips that listener (without P2P it only dials out). See [Troubleshooting](/docs/troubleshooting#ports) and [On one host](/docs/from-node-subtensor#on-one-host).

## IPv4 and IPv6

JSON-RPC and Flight SQL bind separate IPv4 and IPv6 sockets on the same port. Without IPv6, they bind IPv4 and log the bound address.

`--rpc-external` listens on `0.0.0.0` and `[::]`. A busy IPv6 port follows the same rule as IPv4.
