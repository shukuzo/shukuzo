use crate::rpc::server::framing::{
    self, BodyRefusal, HeadRefusal, HostFilter, Method, Path, Version,
};

#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    Head(HeadRefusal),
    Body(BodyRefusal),
}

const MAX: usize = 64;

#[test]
fn queued_request_boundary_uses_the_body_framing_without_changing_bytes() {
    for request in [
        &b"POST / HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello"[..],
        b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3;x=y\r\nhel\r\n2\r\nlo\r\n0\r\n\r\n",
        b"GET / HTTP/1.1\r\nConnection: upgrade\r\n\r\n",
    ] {
        for step in 1..=request.len() {
            let mut queued = framing::Queued::default();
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
fn framed(stream: &[u8]) -> Result<(framing::Head, Vec<u8>, Vec<u8>), Refusal> {
    let whole = frame(stream, stream.len());
    let bytewise = frame(stream, 1);
    assert_eq!(
        format!("{:?}", bytewise.map(|(head, body, _)| (head, body))),
        format!("{:?}", whole.as_ref().map(|(head, body, _)| (head, body))),
        "byte-wise framing differs"
    );
    whole
}

fn frame(stream: &[u8], step: usize) -> Result<(framing::Head, Vec<u8>, Vec<u8>), Refusal> {
    let mut buffer = Vec::new();
    let mut pieces = stream.chunks(step);
    let mut pending = loop {
        match framing::head(&mut buffer, HostFilter::On).map_err(Refusal::Head)? {
            Some(pending) => break pending,
            None => buffer.extend_from_slice(pieces.next().expect("a complete head")),
        }
    };
    loop {
        if let Some(body) = pending.body(&mut buffer, MAX).map_err(Refusal::Body)? {
            let bytes = body.bytes(&buffer).to_vec();
            let rest = buffer.split_off(body.buffered());
            return Ok((pending.head, bytes, rest));
        }
        buffer.extend_from_slice(pieces.next().expect("a complete body"));
    }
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
    assert_eq!((head.path, head.version, head.keep_alive), (Path::Health, Version::Http10, true));
    assert_eq!(body.as_slice(), b"");
}

#[test]
fn ambiguous_framing_is_refused() {
    for (stream, refusal) in [
        (
            &b"POST / HTTP/1.1\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n"[..],
            Refusal::Head(HeadRefusal::Head),
        ),
        (
            b"POST / HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 1\r\n\r\n",
            Refusal::Head(HeadRefusal::Head),
        ),
        (b"POST / HTTP/1.1\r\nContent-Length: +1\r\n\r\n", Refusal::Head(HeadRefusal::Head)),
        (b"POST / HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n", Refusal::Head(HeadRefusal::Head)),
        (
            b"POST / HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n",
            Refusal::Head(HeadRefusal::Head),
        ),
        (b"GARBAGE\r\n\r\n", Refusal::Head(HeadRefusal::Head)),
        (b"POST / HTTP/1.1\r\nContent-Length: 65\r\n\r\n", Refusal::Body(BodyRefusal::TooLarge)),
        (
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\nabc\r\n0\r\n\r\n",
            Refusal::Body(BodyRefusal::Body),
        ),
        (
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3;x\nabc\r\n0\r\n\r\n",
            Refusal::Body(BodyRefusal::Body),
        ),
        (
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nTrailer: x\r\n\r\n",
            Refusal::Body(BodyRefusal::Body),
        ),
        (
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n41\r\n",
            Refusal::Body(BodyRefusal::Body),
        ),
        (
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabcX",
            Refusal::Body(BodyRefusal::Body),
        ),
    ] {
        let mut buffer = stream.to_vec();
        let refused = match framing::head(&mut buffer, HostFilter::On) {
            Err(refusal) => Refusal::Head(refusal),
            Ok(pending) => {
                let mut pending = pending.expect("a complete head");
                let mut body = buffer.clone();
                body.extend_from_slice(&[b'a'; 80]);
                Refusal::Body(pending.body(&mut body, MAX).expect_err("a refused body"))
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
    let mut pending = framing::head(&mut buffer, HostFilter::On).unwrap().unwrap();
    assert_eq!(pending.body(&mut buffer, MAX).unwrap_err(), BodyRefusal::Body);
    let stream = format!(
        "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n1;{extension}\r\na\r\n0\r\n\r\n"
    );
    let mut buffer = stream.into_bytes();
    let mut pending = framing::head(&mut buffer, HostFilter::On).unwrap().unwrap();
    let body = pending.body(&mut buffer, MAX).unwrap().unwrap();
    assert_eq!(body.bytes(&buffer), b"a");
}

#[test]
fn oversized_heads_are_refused_before_they_complete() {
    let mut buffer = b"GET / HTTP/1.1\r\n".to_vec();
    buffer.resize(framing::HEAD_BYTES + 1, b'a');
    let refusal = framing::head(&mut buffer, HostFilter::On).unwrap_err();
    assert_eq!(refusal, HeadRefusal::HeadTooLarge);
    let mut lines = b"GET / HTTP/1.1\r\n".to_vec();
    for index in 0..=framing::HEADERS {
        lines.extend_from_slice(format!("x-{index}: 1\r\n").as_bytes());
    }
    lines.extend_from_slice(b"\r\n");
    let refusal = framing::head(&mut lines, HostFilter::On).unwrap_err();
    assert_eq!(refusal, HeadRefusal::HeadTooLarge);
}

#[test]
fn duplicate_host_connection_transition_and_cumulative_chunk_overflow() {
    let (duplicate_host, _, _) =
        framed(b"GET / HTTP/1.1\r\nHost: localhost:1\r\nHost: localhost:2\r\n\r\n").unwrap();
    assert!(duplicate_host.host.is_none());
    let (keep_alive, _, _) =
        framed(b"GET / HTTP/1.1\r\nConnection: close\r\nConnection: keep-alive\r\n\r\n").unwrap();
    assert!(keep_alive.keep_alive);
    let mut buffer = format!(
        "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n21\r\n{}\r\n20\r\n{}\r\n0\r\n\r\n",
        "a".repeat(33),
        "b".repeat(32)
    )
    .into_bytes();
    let mut pending = framing::head(&mut buffer, HostFilter::On).unwrap().unwrap();
    assert_eq!(pending.body(&mut buffer, MAX).unwrap_err(), BodyRefusal::Body);
    let mut queued = framing::Queued::default();
    assert_eq!(queued.end(b"GARBAGE\r\n\r\n", 4096), None);
}
