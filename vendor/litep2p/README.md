# litep2p

[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE) [![Crates.io](https://img.shields.io/crates/v/litep2p.svg)](https://crates.io/crates/litep2p) [![docs.rs](https://img.shields.io/docsrs/litep2p.svg)](https://docs.rs/litep2p/latest/litep2p/)

`litep2p` is a [`libp2p`](https://libp2p.io/)-compatible *peer-to-peer (P2P)* networking library

## Features

* Supported protocols:
  * `/ipfs/ping/1.0.0`
  * `/ipfs/identify/1.0.0`
  * `/ipfs/kad/1.0.0`
  * `/ipfs/bitswap/1.2.0`
  * Multicast DNS
  * Notification protocol
  * Request-response protocol
  * API for creating custom protocols 
* Supported transports:
  * TCP
  * QUIC
  * WebRTC
  * WebSocket (WS + WSS)

## Usage

`litep2p` has taken a different approach with API design and as such is not a drop-in replacement for [`rust-libp2p`](https://github.com/libp2p/rust-libp2p/). Below is a sample usage of the library:

```rust
use futures::StreamExt;
use litep2p::{
    config::ConfigBuilder,
    protocol::{libp2p::ping, request_response::ConfigBuilder as RequestResponseConfigBuilder},
    transport::{quic::config::Config as QuicConfig, tcp::config::Config as TcpConfig},
    Litep2p, ProtocolName,
};

// simple example which enables `/ipfs/ping/1.0.0` and `/request/1` protocols
// and TCP and QUIC transports and starts polling events
#[tokio::main]
async fn main() {
    // enable IPFS PING protocol
    let (ping_config, mut ping_event_stream) = ping::Config::default();

    // enable `/request/1` request-response protocol
    let (req_resp_config, mut req_resp_handle) =
        RequestResponseConfigBuilder::new(ProtocolName::Static("/request/1"))
            .with_max_size(1024)
            .build();

    // build `Litep2pConfig` object
    let config = ConfigBuilder::new()
        .with_tcp(TcpConfig {
            listen_addresses: vec![
                "/ip6/::1/tcp/0".parse().expect("valid address"),
                "/ip4/127.0.0.1/tcp/0".parse().expect("valid address"),
            ],
            ..Default::default()
        })
        .with_quic(QuicConfig {
            listen_addresses: vec!["/ip4/127.0.0.1/udp/0/quic-v1"
                .parse()
                .expect("valid address")],
            ..Default::default()
        })
        .with_libp2p_ping(ping_config)
        .with_request_response_protocol(req_resp_config)
        .build();

    // build `Litep2p` object
    let mut litep2p = Litep2p::new(config).unwrap();

    loop {
        tokio::select! {
            _event = litep2p.next_event() => {},
            _event = req_resp_handle.next() => {},
            _event = ping_event_stream.next() => {},
        }
    }
}
```

See[`examples`](https://github.com/altonen/litep2p/tree/master/examples) for more details on how to use the library

## Copying

MIT license

## Local patches (over upstream 0.9.5)

- **Accept retry on descriptor exhaustion** (`src/transport/common/listener.rs`, `src/transport/{tcp,websocket}/mod.rs`): `SocketListener` skips queued-connection errors and retries listener-level failures (`EMFILE`/`ENFILE`) after a 1 s backoff with one `warn` per episode instead of terminating the listener.
- **Clean half-close** (`src/transport/common/listener.rs`, `src/transport/tcp/connection.rs`, `src/transport/websocket/{connection,stream}.rs`, `src/crypto/noise/mod.rs`): accepted TCP sockets set `SO_LINGER { 1, 0 }`. Clean inbound disconnects flush the underlying stream, send `SHUT_WR`, drain peer EOF, and wait up to 2 s for kernel send-queue drain before closing; stalled drops reset immediately without TCP orphans.
- **One noise frame per flush** (`src/crypto/noise/mod.rs`, `src/transport/{tcp,websocket}/{config,connection,mod}.rs`): what is written before a flush goes into one frame of up to 65,519 bytes and one write to the socket; upstream sent the header and the body of every yamux frame on their own. The buffers grow with what is sent, and `noise_write_buffer_size` is gone.
- **Backpressure of slow peers** (`src/substream/mod.rs`): sent bytes leave the count of waiting ones, so `Sink` takes no more than 64 KiB ahead of a peer that does not read, and a flush is over once everything is written. Upstream queued without a bound.
- **Bound on unread data** (`src/yamux/mod.rs`, `src/transport/{tcp,websocket}/connection.rs`): a connection has at most 128 streams and 64 MiB of receive windows; upstream allows 512 and 1 GiB.
- **Incoming connection cap and slot accounting** (`src/transport/manager/{limits,mod}.rs`, `src/transport/{tcp,websocket}/mod.rs`): `ConnectionLimits` clamps incoming connections (negotiating plus established) at 256 and releases slots on `PendingInboundFailure`, reject, or `accept()` failure.
- **Guaranteed close reporting** (`src/transport/{tcp,websocket}/connection.rs`, `src/protocol/protocol_set.rs`): `report_connection_closed` finishes notifying every protocol and always notifies the transport manager once on every exit path.
- **Protocols end with the transport service** (`src/protocol/{transport_service,notification/mod,libp2p/identify}.rs`): a notification protocol exits once its service closes instead of polling it again, and the close logs at `debug`.
- **Dial retry and address scoring** (`src/transport/manager/{address,mod}.rs`, `src/transport/{tcp,websocket}/mod.rs`, `src/lib.rs`): `dial(peer)` retries untried addresses when one opens and fails negotiation (while `dial_address()` reports its own failure), dials a failed address again only once every address has failed, and falls back to an ephemeral local port when a `SO_REUSEPORT` dial hits `AddrNotAvailable`/`AddrInUse`.
- **Names resolved by the system** (`Cargo.toml`, `src/transport/common/listener.rs`, `src/transport/{tcp,websocket}/mod.rs`): a DNS address is looked up like every other name on the host, with its hosts file and name servers, and all its IP addresses are dialed at once; upstream asked Google's servers and took the first. `hickory-resolver` is gone.
- **Private addresses of others** (`src/transport/common/{listener,reach}.rs`, `src/transport/manager/{address,handle,mod}.rs`, `src/protocol/{transport_service,mdns}.rs`, `src/protocol/libp2p/kademlia/mod.rs`): an address record knows whether the operator named it or another node reported it. A reported private address is dialed only in a network one of the host's interfaces is attached to, checked after name resolution. An mDNS datagram from another network is dropped. `GetProvidersSuccess` adds the addresses itself and leaves them out, since the user can only add addresses as its own.
- **Known peers bounded** (`src/transport/manager/{address,handle,mod,types}.rs`, `src/protocol/libp2p/kademlia/routing_table.rs`): the transport manager holds 4,096 peers at rest. Another one takes the place of the idle peer with the worst address that the operator did not name. A Kademlia query starts with peers that are connected or have an address that did not fail, and with all of them once every address has failed.
- **Dial failures reach the protocols** (`src/transport/manager/{handle,mod}.rs`): a dial command that cannot start is reported as `DialFailure` like one that fails later, and a dial its transport refuses leaves the peer disconnected. The report names the addresses of every transport.
- **Requests waiting for one dial** (`src/protocol/request_response/mod.rs`): every request made while a peer is dialed is sent once it connects or fails with the dial; a second one replaced the first.
- **First message with the protocol name** (`src/transport/{tcp,websocket}/{connection,substream}.rs`, `src/multistream_select/{negotiated,length_delimited,protocol,dialer_select,listener_select}.rs`, `src/protocol/libp2p/ping/mod.rs`, `src/protocol/request_response/{mod,handle}.rs`, `src/protocol/libp2p/bitswap/mod.rs`): a substream of a protocol with one name sends its first message behind the name instead of waiting a round trip for the answer. A peer without the protocol is noticed at the first read and reported as `UnsupportedProtocol` as before, and one that closes the substream before the name is sent as an error.
- **Addresses without a peer id** (`src/transport/manager/handle.rs`): `/ip4/…/tcp/<port>` of a known peer is accepted, as the peer id is appended to it anyway.
- **Identify observed address filtering** (`src/protocol/libp2p/identify.rs`): discard `observed_addr` values that do not match the active connection's TCP/WebSocket transport and a local listener.
- **Private addresses kept from the Internet** (`src/protocol/libp2p/identify.rs`, `src/transport/mod.rs`, `src/transport/{tcp,websocket}/connection.rs`, `src/transport/manager/{handle,mod}.rs`): a peer whose socket has a public address, which `Endpoint` holds beside the dialed name, is told only the public listen addresses and those the user added as public, each once and with the peer id; upstream sent every address of every interface twice.
- **Kademlia query hardening and provider lookup** (`src/protocol/libp2p/kademlia/mod.rs`, `src/protocol/libp2p/kademlia/query/{mod,find_node,get_providers}.rs`): fail peers that answer queries with unexpected or undecodable messages without polluting routing tables or storage, and stop `GetProviders` at the closest `replication_factor` peers with matching parallelism. A lookup of nodes ends when the closest peers it knows have answered, no longer when enough of any have.
- **Unused transports and dependencies removed** (`Cargo.toml`, `build.rs`, `src/transport/mod.rs`, `src/crypto/{mod,ed25519}.rs`, `src/multistream_select/dialer_select.rs`): dropped uncompiled QUIC/WebRTC/TLS sources, the unused `yasna` and `x509-parser` dependencies, and tests requiring the dropped `quickcheck`/`futures_ringbuf` dev-dependencies; `mockall` is a dev-dependency.
- **Provider announcements** (`src/addresses.rs`, `src/protocol/libp2p/kademlia/{config,handle,mod,store}.rs`, `src/protocol/libp2p/kademlia/query/mod.rs`): announce the local node as provider once it has a public address, again when its addresses change, every hour, and a minute after an announcement nobody answered. Its own keys no longer share the capped store with the records of other nodes.
- **mDNS over weeks and network changes** (`src/protocol/mdns.rs`): the query number wraps instead of overflowing, which stopped a node after 65,535 queries, and the multicast group is joined at every query, so a node may start without a network or move to another one.
- **Idle connections probed** (`src/transport/common/listener.rs`, `src/transport/{tcp,websocket}/mod.rs`): TCP keepalive ends a connection whose peer went away without closing it after a minute, as a machine that wakes from sleep needs. Link-local IPv4 addresses are not announced, as link-local IPv6 ones already were not.
- **Bounded inbound notification room** (`src/substream/mod.rs`, `src/protocol/notification/{config,connection,handle,mod,negotiation,types}.rs`): inbound notification streams acquire permits from a shared per-protocol room semaphore before reading past the backpressure boundary and transfer the permit with the notification, capping queued unread notifications across all peers.
- **Provider store byte accounting** (`src/protocol/libp2p/kademlia/store.rs`): provider records are weighed by encoded size in fixed places and evicted oldest-first from the peers holding the most places.
