// Copyright 2023 litep2p developers
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

use crate::{
    crypto::ed25519::Keypair,
    mock::substream::{DummySubstream, MockSubstream},
    protocol::{
        request_response::{
            ConfigBuilder, DialOptions, PeerContext, RequestResponseError, RequestResponseEvent,
            RequestResponseHandle, RequestResponseProtocol,
        },
        InnerTransportEvent, SubstreamError, TransportService,
    },
    substream::Substream,
    transport::{
        manager::{limits::ConnectionLimitsConfig, SupportedTransport, TransportManager},
        tcp::config::Config as TcpConfig,
        KEEP_ALIVE_TIMEOUT,
    },
    types::{RequestId, SubstreamId},
    BandwidthSink, Error, Litep2p, PeerId, ProtocolName,
};

use futures::StreamExt;
use tokio::sync::mpsc::Sender;

use std::{collections::HashSet, task::Poll};

// create new protocol for testing
fn protocol() -> (
    RequestResponseProtocol,
    RequestResponseHandle,
    TransportManager,
    Sender<InnerTransportEvent>,
) {
    let (manager, handle) = TransportManager::new(
        Keypair::generate(),
        HashSet::from_iter([SupportedTransport::Tcp]),
        BandwidthSink::new(),
        8usize,
        ConnectionLimitsConfig::default(),
    );

    let peer = PeerId::random();
    let (transport_service, tx) = TransportService::new(
        peer,
        ProtocolName::from("/notif/1"),
        Vec::new(),
        std::sync::Arc::new(Default::default()),
        handle,
        KEEP_ALIVE_TIMEOUT,
    );
    let (config, handle) =
        ConfigBuilder::new(ProtocolName::from("/req/1")).with_max_size(1024).build();

    (
        RequestResponseProtocol::new(transport_service, config),
        handle,
        manager,
        tx,
    )
}

#[tokio::test]
#[cfg(debug_assertions)]
#[should_panic]
async fn connection_closed_twice() {
    let (mut protocol, _handle, _manager, _tx) = protocol();

    let peer = PeerId::random();
    protocol.on_connection_established(peer).await.unwrap();
    assert!(protocol.peers.contains_key(&peer));

    protocol.on_connection_established(peer).await.unwrap();
}

#[tokio::test]
#[cfg(debug_assertions)]
async fn connection_established_twice() {
    let (mut protocol, _handle, _manager, _tx) = protocol();

    let peer = PeerId::random();
    protocol.on_connection_established(peer).await.unwrap();
    assert!(protocol.peers.contains_key(&peer));

    protocol.on_connection_closed(peer).await;
    assert!(!protocol.peers.contains_key(&peer));

    protocol.on_connection_closed(peer).await;
}

#[tokio::test]
#[cfg(debug_assertions)]
#[should_panic]
async fn unknown_outbound_substream_opened() {
    let (mut protocol, _handle, _manager, _tx) = protocol();
    let peer = PeerId::random();

    match protocol
        .on_outbound_substream(
            peer,
            SubstreamId::from(1337usize),
            Substream::new_mock(
                peer,
                SubstreamId::from(0usize),
                Box::new(MockSubstream::new()),
            ),
            None,
        )
        .await
    {
        Err(Error::InvalidState) => {}
        _ => panic!("invalid return value"),
    }
}

#[tokio::test]
#[cfg(debug_assertions)]
#[should_panic]
async fn unknown_substream_open_failure() {
    let (mut protocol, _handle, _manager, _tx) = protocol();

    match protocol
        .on_substream_open_failure(
            SubstreamId::from(1338usize),
            SubstreamError::ConnectionClosed,
        )
        .await
    {
        Err(Error::InvalidState) => {}
        _ => panic!("invalid return value"),
    }
}

#[tokio::test]
async fn cancel_unknown_request() {
    let (mut protocol, _handle, _manager, _tx) = protocol();

    let request_id = RequestId::from(1337usize);
    assert!(!protocol.pending_outbound_cancels.contains_key(&request_id));
    assert!(protocol.on_cancel_request(request_id).is_ok());
}

#[tokio::test]
async fn substream_event_for_unknown_peer() {
    let (mut protocol, _handle, _manager, _tx) = protocol();

    // register peer
    let peer = PeerId::random();
    protocol.on_connection_established(peer).await.unwrap();
    assert!(protocol.peers.contains_key(&peer));

    match protocol
        .on_substream_event(peer, RequestId::from(1337usize), None, Ok(vec![13, 37]))
        .await
    {
        Err(Error::InvalidState) => {}
        _ => panic!("invalid return value"),
    }
}

#[tokio::test]
async fn inbound_substream_error() {
    let (mut protocol, _handle, _manager, _tx) = protocol();

    // register peer
    let peer = PeerId::random();
    protocol.on_connection_established(peer).await.unwrap();
    assert!(protocol.peers.contains_key(&peer));

    let mut substream = MockSubstream::new();
    substream
        .expect_poll_next()
        .times(1)
        .return_once(|_| Poll::Ready(Some(Err(SubstreamError::ConnectionClosed))));

    // register inbound substream from peer
    protocol
        .on_inbound_substream(
            peer,
            None,
            Substream::new_mock(peer, SubstreamId::from(0usize), Box::new(substream)),
        )
        .await
        .unwrap();

    // poll the substream and get the failure event
    assert_eq!(protocol.pending_inbound_requests.len(), 1);
    let (peer, request_id, event, substream) =
        protocol.pending_inbound_requests.next().await.unwrap();

    match protocol.on_inbound_request(peer, request_id, event, substream).await {
        Err(Error::InvalidData) => {}
        _ => panic!("invalid return value"),
    }
}

// when a peer who had an active inbound substream disconnects, verify that the substream is removed
// from `pending_inbound_requests` so it doesn't generate new wake-up notifications
#[tokio::test]
async fn disconnect_peer_has_active_inbound_substream() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();

    let (mut protocol, mut handle, _manager, _tx) = protocol();

    // register new peer
    let peer = PeerId::random();
    protocol.on_connection_established(peer).await.unwrap();

    // register inbound substream from peer
    protocol
        .on_inbound_substream(
            peer,
            None,
            Substream::new_mock(
                peer,
                SubstreamId::from(0usize),
                Box::new(DummySubstream::new()),
            ),
        )
        .await
        .unwrap();

    assert_eq!(protocol.pending_inbound_requests.len(), 1);

    // disconnect the peer and verify that no events are read from the handle
    // since no outbound request was initiated
    protocol.on_connection_closed(peer).await;

    futures::future::poll_fn(|cx| match handle.poll_next_unpin(cx) {
        Poll::Pending => Poll::Ready(()),
        event => panic!("read an unexpected event from handle: {event:?}"),
    })
    .await;
}

// when user initiates an outbound request and `RequestResponseProtocol` tries to open an outbound
// substream to them and it fails, the failure should be reported to the user. When the remote peer
// later disconnects, this failure should not be reported again.
#[tokio::test]
async fn request_failure_reported_once() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();

    let (mut protocol, mut handle, _manager, _tx) = protocol();

    // register new peer
    let peer = PeerId::random();
    protocol.on_connection_established(peer).await.unwrap();

    // initiate outbound request
    //
    // since the peer wasn't properly registered, opening substream to them will fail
    let request_id = RequestId::from(1337usize);
    let error = protocol
        .on_send_request(
            peer,
            request_id,
            vec![1, 2, 3, 4],
            DialOptions::Reject,
            None,
        )
        .unwrap_err();
    protocol.report_request_failure(peer, request_id, error).await.unwrap();

    match handle.next().await {
        Some(RequestResponseEvent::RequestFailed {
            peer: request_peer,
            request_id,
            error,
        }) => {
            assert_eq!(request_peer, peer);
            assert_eq!(request_id, RequestId::from(1337usize));
            assert!(matches!(error, RequestResponseError::Rejected(_)));
        }
        event => panic!("unexpected event: {event:?}"),
    }

    // disconnect the peer and verify that no events are read from the handle
    // since the outbound request failure was already reported
    protocol.on_connection_closed(peer).await;

    futures::future::poll_fn(|cx| match handle.poll_next_unpin(cx) {
        Poll::Pending => Poll::Ready(()),
        event => panic!("read an unexpected event from handle: {event:?}"),
    })
    .await;
}

// every request made while the peer is being dialed is answered, also when the dial fails
#[tokio::test]
async fn requests_waiting_for_a_dial_all_fail() {
    for connected in [false, true] {
        let (mut protocol, mut handle, manager, _tx) = protocol();
        let mut manager = Some(manager);
        let peer = PeerId::random();
        protocol.service.add_known_address(
            &peer,
            std::iter::once("/ip4/127.0.0.1/tcp/8888".parse().unwrap()),
        );

        for request_id in [1usize, 2] {
            protocol
                .on_send_request(
                    peer,
                    RequestId::from(request_id),
                    vec![1, 2, 3, 4],
                    DialOptions::Dial,
                    None,
                )
                .unwrap();
            // Only the first request asks the manager for a dial.
            manager.take();
        }

        // The service does not know the connection, so opening the substreams fails.
        if connected {
            protocol.on_connection_established(peer).await.unwrap();
        } else {
            protocol.on_dial_failure(peer).await;
        }

        for expected in [1usize, 2] {
            match futures::poll!(handle.next()) {
                Poll::Ready(Some(RequestResponseEvent::RequestFailed { request_id, .. })) =>
                    assert_eq!(request_id, RequestId::from(expected)),
                event => panic!("unexpected event: {event:?}"),
            }
        }
    }
}

#[tokio::test]
async fn unknown_protocol_is_reported_as_unsupported() {
    let node = |names: &[&'static str]| {
        let mut config = crate::config::ConfigBuilder::new().with_tcp(TcpConfig {
            listen_addresses: vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()],
            ..Default::default()
        });
        let mut handles = Vec::new();
        for name in names {
            let (protocol, handle) =
                ConfigBuilder::new(ProtocolName::from(*name)).with_max_size(1024).build();
            config = config.with_request_response_protocol(protocol);
            handles.push(handle);
        }
        (Litep2p::new(config.build()).unwrap(), handles)
    };
    let (mut server, mut server_handles) = node(&["/known/1"]);
    let (mut client, mut client_handles) = node(&["/known/1", "/unknown/1"]);
    let peer = *server.local_peer_id();
    client.add_known_address(peer, server.listen_addresses().cloned());
    tokio::spawn(async move { while server.next_event().await.is_some() {} });
    tokio::spawn(async move { while client.next_event().await.is_some() {} });
    tokio::spawn(async move {
        while let Some(event) = server_handles[0].next().await {
            if let RequestResponseEvent::RequestReceived {
                request_id,
                request,
                ..
            } = event
            {
                server_handles[0].send_response(request_id, request);
            }
        }
    });

    for handle in &mut client_handles {
        handle.send_request(peer, vec![1, 3, 3, 7], DialOptions::Dial).await.unwrap();
    }
    assert!(matches!(
        client_handles[0].next().await,
        Some(RequestResponseEvent::ResponseReceived { response, .. }) if response == [1, 3, 3, 7]
    ));
    assert!(matches!(
        client_handles[1].next().await,
        Some(RequestResponseEvent::RequestFailed {
            error: RequestResponseError::UnsupportedProtocol,
            ..
        })
    ));
}

#[tokio::test(start_paused = true)]
async fn inbound_request_has_the_request_timeout() {
    let (mut protocol, _handle, _manager, _tx) = protocol();
    let peer = PeerId::random();
    protocol.peers.insert(peer, PeerContext::new());

    let mut substream = MockSubstream::new();
    substream.expect_poll_next().returning(|_| Poll::Pending);
    let substream = Substream::new_mock(peer, SubstreamId::from(0usize), Box::new(substream));
    protocol.on_inbound_substream(peer, None, substream).await.unwrap();

    let (_, _, request, _) =
        tokio::time::timeout(protocol.timeout * 2, protocol.pending_inbound_requests.next())
            .await
            .unwrap()
            .unwrap();
    assert!(request.is_err());
}
