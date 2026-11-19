use crate::rpc::server::framing::{HostFilter, Last, Method, Path, Refusal};

const MAX: usize = 64;

#[test]
fn queued_request_boundary_uses_the_body_framing_without_changing_bytes() {
    for request in [
        &b"POST / HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello"[..],
        b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3;x=y\r\nhel\r\n2\r\nlo\r\n0\r\n\r\n",
        b"GET / HTTP/1.1\r\nConnection: upgrade\r\n\r\n",
    ] {
        for step in 1..=request.len() {
            let mut queued = super::Queued::default();
            let mut received = Vec::new();
            for piece in request.chunks(step) {
                received.extend_from_slice(piece);
                let end = queued.end(&received, 4096);
                assert_eq!(received, request[..received.len()]);
                assert_eq!(end.is_some_and(|end| end <= received.len()), received.len() == request.len());
            }
            received.extend_from_slice(b"next request stays unchanged");
            assert_eq!(queued.end(&received, 4096), Some(request.len()));
        }
    }
}

/// Frames `stream` fed whole and one byte at a time: the head and the body, which both feedings
/// agree on, and what the whole feeding leaves after them.
fn framed(stream: &[u8]) -> Result<(crate::rpc::server::framing::Head, Vec<u8>, Vec<u8>), Refusal> {
    let whole = frame(stream, stream.len());
    let bytewise = frame(stream, 1);
    assert_eq!(
        format!("{:?}", bytewise.map(|(head, body, _)| (head, body))),
        format!("{:?}", whole.as_ref().map(|(head, body, _)| (head, body))),
        "byte-wise framing differs"
    );
    whole
}

fn frame(
    stream: &[u8],
    step: usize,
) -> Result<(crate::rpc::server::framing::Head, Vec<u8>, Vec<u8>), Refusal> {
    let mut buffer = Vec::new();
    let mut pieces = stream.chunks(step);
    let mut pending = loop {
        match Last::default().head(&mut buffer, HostFilter::On)? {
            Some(pending) => break pending,
            None => buffer.extend_from_slice(pieces.next().expect("a complete head")),
        }
    };
    loop {
        if let Some(body) = pending.body(&mut buffer, MAX)? {
            let bytes = body.bytes(&buffer).to_vec();
            let rest = buffer.split_off(body.buffered());
            return Ok((pending.head, bytes, rest));
        }
        buffer.extend_from_slice(pieces.next().expect("a complete body"));
    }
}

#[test]
fn chunked_body_keeps_the_receive_allocation() {
    let mut buffer = b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n7\r\naaaaaaa\r\n6\r\nbbbbbb\r\n0\r\n\r\n".to_vec();
    let mut pending = Last::default().head(&mut buffer, HostFilter::On).unwrap().unwrap();
    let allocation = buffer.as_ptr();
    let capacity = buffer.capacity();
    let body = pending.body(&mut buffer, 13).unwrap().unwrap();
    assert_eq!(body.bytes(&buffer), b"aaaaaaabbbbbb");
    assert_eq!(body.bytes(&buffer).as_ptr(), allocation);
    assert_eq!(buffer.capacity(), capacity);
}

#[test]
fn content_length_and_chunked_bodies_frame_alike_in_any_pieces() {
    let (head, body, rest) = framed(
        b"POST /x HTTP/1.1\r\nHost: localhost:1\r\nContent-Type: application/json\r\nContent-Length: 5\r\n\r\nhelloGET",
    )
    .unwrap();
    assert_eq!(
        (head.method, head.path, head.keep_alive, head.json),
        (Some(Method::Post), Path::Rpc, true, true)
    );
    assert_eq!(head.host.as_deref(), Some("localhost:1"));
    assert_eq!((body.as_slice(), rest.as_slice()), (&b"hello"[..], &b"GET"[..]));
    let (_, body, rest) = framed(
        b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3;a=b\r\nhel\r\n2\r\nlo\r\n0\r\n\r\nX",
    )
    .unwrap();
    assert_eq!((body.as_slice(), rest.as_slice()), (&b"hello"[..], &b"X"[..]));
    let (head, body, _) =
        framed(b"GET /health?x=1 HTTP/1.0\r\nConnection: keep-alive\r\n\r\n").unwrap();
    assert_eq!((head.path, head.http11, head.keep_alive), (Path::Health, false, true));
    assert_eq!(body.as_slice(), b"");
}

#[test]
fn ambiguous_framing_is_refused() {
    for (stream, refusal) in [
        (
            &b"POST / HTTP/1.1\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n"[..],
            Refusal::Head,
        ),
        (b"POST / HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 1\r\n\r\n", Refusal::Head),
        (b"POST / HTTP/1.1\r\nContent-Length: +1\r\n\r\n", Refusal::Head),
        (b"POST / HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n", Refusal::Head),
        (b"POST / HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n", Refusal::Head),
        (b"GARBAGE\r\n\r\n", Refusal::Head),
        (b"POST / HTTP/1.1\r\nContent-Length: 65\r\n\r\n", Refusal::TooLarge),
        (
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\nabc\r\n0\r\n\r\n",
            Refusal::Body,
        ),
        (
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3;x\nabc\r\n0\r\n\r\n",
            Refusal::Body,
        ),
        (
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nTrailer: x\r\n\r\n",
            Refusal::Body,
        ),
        (b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n41\r\n", Refusal::Body),
        (b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabcX", Refusal::Body),
    ] {
        let mut buffer = stream.to_vec();
        let refused = match Last::default().head(&mut buffer, HostFilter::On) {
            Err(refusal) => refusal,
            Ok(pending) => {
                let mut pending = pending.expect("a complete head");
                let mut body = buffer.clone();
                body.extend_from_slice(&[b'a'; 80]);
                pending.body(&mut body, MAX).expect_err("a refused body")
            }
        };
        assert_eq!(refused, refusal, "{}", String::from_utf8_lossy(stream));
    }
}

#[test]
fn chunk_extensions_are_bounded_per_body() {
    let extension = "e".repeat(10 * 1024);
    let stream = format!(
        "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n1;{extension}\r\na\r\n1;{extension}\r\nb\r\n0\r\n\r\n"
    );
    let mut buffer = stream.into_bytes();
    let mut pending = Last::default().head(&mut buffer, HostFilter::On).unwrap().unwrap();
    assert_eq!(pending.body(&mut buffer, MAX).unwrap_err(), Refusal::Body);
    let stream = format!(
        "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n1;{extension}\r\na\r\n0\r\n\r\n"
    );
    let mut buffer = stream.into_bytes();
    let mut pending = Last::default().head(&mut buffer, HostFilter::On).unwrap().unwrap();
    let body = pending.body(&mut buffer, MAX).unwrap().unwrap();
    assert_eq!(body.bytes(&buffer), b"a");
}

#[test]
fn oversized_heads_are_refused_before_they_complete() {
    let mut buffer = b"GET / HTTP/1.1\r\n".to_vec();
    buffer.resize(crate::rpc::server::framing::HEAD_BYTES + 1, b'a');
    let refusal = Last::default().head(&mut buffer, HostFilter::On).unwrap_err();
    assert_eq!(refusal, Refusal::HeadTooLarge);
    let mut lines = b"GET / HTTP/1.1\r\n".to_vec();
    for index in 0..=crate::rpc::server::framing::HEADERS {
        lines.extend_from_slice(format!("x-{index}: 1\r\n").as_bytes());
    }
    lines.extend_from_slice(b"\r\n");
    let refusal = Last::default().head(&mut lines, HostFilter::On).unwrap_err();
    assert_eq!(refusal, Refusal::HeadTooLarge);
}

/// A head repeating the last head byte for byte takes its facts and its body's length; a head
/// differing in one byte is parsed, and an upgrade request is never taken for a later head.
#[test]
fn a_repeated_head_takes_the_last_heads_facts() {
    let request = |length: usize, body: &str| {
        format!(
            "POST / HTTP/1.1\r\nContent-Type: application/json\r\nOrigin: http://a.test\r\nContent-Length: {length}\r\n\r\n{body}"
        )
    };
    let mut last = Last::default();
    let mut buffer = [request(2, "{}"), request(2, "[]"), request(3, "[1]")].concat().into_bytes();
    let mut bodies = Vec::new();
    let mut heads = Vec::new();
    while !buffer.is_empty() {
        let mut pending = last.head(&mut buffer, HostFilter::On).unwrap().unwrap();
        let body = pending.body(&mut buffer, MAX).unwrap().unwrap();
        bodies.push(body.bytes(&buffer).to_vec());
        let _ = buffer.drain(..body.buffered());
        heads.push(format!("{:?}", pending.head));
    }
    assert_eq!(bodies, [b"{}".to_vec(), b"[]".to_vec(), b"[1]".to_vec()]);
    assert_eq!(heads[0], heads[1]);
    let upgrade = "GET / HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    let mut buffer = upgrade.repeat(2).into_bytes();
    for _ in 0..2 {
        assert!(last.head(&mut buffer, HostFilter::On).unwrap().unwrap().upgrade.is_some());
    }
}

#[test]
fn upgrade_shares_retained_header_values_with_the_handshake() {
    let mut bytes = b"GET / HTTP/1.1\r\nconnection: upgrade\r\nupgrade: websocket\r\n\
        sec-websocket-version: 13\r\nsec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\nforwarded: "
        .to_vec();
    bytes.extend(core::iter::repeat_n(b'x', 64 * 1024));
    bytes.extend_from_slice(b"\r\n\r\n");
    let pending = Last::default().head(&mut bytes, HostFilter::On).unwrap().unwrap();
    let retained = pending.head.forwarded.as_ref().unwrap().as_bytes();
    let handshake = pending.upgrade.as_ref().unwrap().headers()["forwarded"].as_bytes();
    assert_eq!(retained, handshake);
    assert_eq!(retained.as_ptr(), handshake.as_ptr());
}
