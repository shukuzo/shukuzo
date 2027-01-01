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

At startup the node logs its bound listeners ([Listeners](/docs/log-events#listeners)). For `--bootnodes`, use a reachable `Listening` address rather than loopback.

## Firewall

Allow inbound 30333 for peers and keep 9944, 9615 and 8815 on localhost. Port 9933 is unused (JSON-RPC serves HTTP and WebSocket on 9944), and the node sends no telemetry.

## P2P

Carries Substrate's peer-to-peer protocols (block, state, warp and light requests, GRANDPA, transactions) and Shukuzo's history protocol `/<genesis>/shukuzo/history/1`. Authorities listen on TCP and other nodes on WebSocket unless `--listen-addr` sets the addresses. Behind NAT or a firewall, open port 30333 and name the reachable address with `--public-addr` ([Serving history to peers](/docs/keeping#serving-history-to-peers)). If the node needs peers and has none, check outbound connections to port 30333 and the spec's boot nodes ([No peers](/docs/troubleshooting#no-peers)).

## JSON-RPC

Serves JSON-RPC plus HTTP `/health` and `/health/readiness` probes ([Is it ready](/docs/monitoring#is-it-ready), [JSON-RPC](/docs/json-rpc)).

- `--rpc-methods auto`, the default, serves unsafe methods only on localhost and the safe set externally unless `--rpc-methods unsafe`.
- No rate limit by default. `--rpc-rate-limit`, `--rpc-rate-limit-whitelisted-ips` and `--rpc-rate-limit-trust-proxy-headers` configure rate limiting.
- Under `--dev`, any origin is allowed unless `--rpc-cors` restricts it. Otherwise localhost listeners allow local browser origins (`localhost`, `127.0.0.1`, `https://polkadot.js.org`) and require a local `Host` header. External listeners allow any origin and host unless `--rpc-cors` restricts them.
- Request, response, connection and subscription limits are listed in [CLI](/docs/cli#shukuzo) (`--rpc-max-connections`, `--rpc-max-subscriptions-per-connection` and [RPC and pool](/docs/cli#other-substrate-options)).

## Prometheus

Serves metrics at `http://127.0.0.1:9615/metrics` ([Metrics](/docs/metrics)). `--no-prometheus` disables it. `shukuzo status` works without it.

## Flight SQL

Serves SQL over kept relations, runtime API calls and view functions. `shukuzo query` connects over `http://`, or over `https://` to a TLS proxy, while ADBC, `pyarrow.flight` and Arrow JDBC connect over plain gRPC ([SQL](/docs/sql#other-flight-sql-clients)).

> **Warning** JSON-RPC, Flight SQL and Prometheus have no authentication or TLS. `--rpc-external` and `--prometheus-external` log `Warning Public listeners`. Expose them only behind an authenticating TLS reverse proxy.

A [Caddy](https://caddyserver.com) site that serves JSON-RPC and Flight SQL on one domain, over TLS:

```text
node.example.org {
	@flight header Content-Type application/grpc*
	reverse_proxy /arrow.flight.protocol.FlightService/* h2c://127.0.0.1:8815
	reverse_proxy @flight h2c://127.0.0.1:8815
	reverse_proxy 127.0.0.1:9944 {
		header_up Host {upstream_hostport}
	}
}
```

Routing `/arrow.flight.protocol.FlightService/*` alongside `@flight` sends browser `OPTIONS` preflights to port 8815. Start the node with `--rpc-methods safe`, because every request reaches it from localhost, and add authentication to the site unless anyone may use it. For browser clients, pass `--rpc-cors https://app.example.org` (localhost listeners only allow local origins by default) and let `OPTIONS` preflights bypass authentication. Clients, `shukuzo query` and `shukuzo status` among them, then connect to `https://node.example.org`.

## When a port is in use

All four ports are checked before the store opens. JSON-RPC (9944) and any specified port or address (including `--port` and `--listen-addr`) must bind or startup stops. If a default P2P (30333), Flight SQL (8815) or Prometheus (9615) address is busy, the node logs `Warning Service disabled` and skips that listener (without P2P it only dials out). See [Troubleshooting](/docs/troubleshooting#ports) and [On one host](/docs/from-node-subtensor#on-one-host).

## IPv4 and IPv6

JSON-RPC and Flight SQL bind separate IPv4 and IPv6 sockets on the same port. Without IPv6, they bind IPv4 and log the bound address.

`--rpc-external` listens on `0.0.0.0` and `[::]`. A busy IPv6 port follows the same rule as IPv4.
