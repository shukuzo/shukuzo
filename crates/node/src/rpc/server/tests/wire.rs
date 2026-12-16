//! Raw HTTP and WebSocket requests and answers.

use core::net::SocketAddr;
use core::time::Duration;
use std::io::{Read as _, Write as _};
use std::net::TcpStream;

use serde_json::{Value, json};

/// The pause between two pieces a case writes separately, long enough for the server to read
/// the first alone.
pub(crate) const PAUSE: Duration = Duration::from_millis(50);
/// The response headers the servers are compared by.
const NAMED: [&str; 13] = [
    "content-type",
    "content-length",
    "transfer-encoding",
    "connection",
    "upgrade",
    "sec-websocket-accept",
    "vary",
    "access-control-allow-origin",
    "access-control-allow-methods",
    "access-control-allow-headers",
    "access-control-allow-credentials",
    "access-control-expose-headers",
    "access-control-max-age",
];

/// One HTTP response: status, the `NAMED` headers in the order sent, and the body's bytes.
#[derive(PartialEq)]
pub(crate) struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

const _: () = assert!(size_of::<Response>() == 56, "a response is a status and two vectors");

/// One server WebSocket frame.
#[derive(PartialEq)]
pub(crate) struct Frame {
    pub fin: bool,
    pub opcode: u8,
    pub payload: Vec<u8>,
}

const _: () = assert!(size_of::<Frame>() == 32, "a frame is two bytes and a vector");

/// Whether a client frame ends its message.
#[derive(Clone, Copy)]
pub(crate) enum Fin {
    Final,
    More,
}

/// Whether the server has closed the connection that `parse` reads.
#[derive(Clone, Copy)]
pub(crate) enum Connection {
    Open,
    Closed,
}

impl core::fmt::Debug for Response {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        #[expect(clippy::disallowed_methods, reason = "the body is only shown to a person")]
        let body = String::from_utf8_lossy(&self.body);
        let shown: String = body.chars().take(300).collect();
        write!(f, "[{} {:?} {shown}]", self.status, self.headers)
    }
}

impl core::fmt::Debug for Frame {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        #[expect(clippy::disallowed_methods, reason = "the payload is only shown to a person")]
        let payload = String::from_utf8_lossy(&self.payload);
        let shown: String = payload.chars().take(300).collect();
        write!(f, "[{} {:x} {shown}]", u8::from(self.fin), self.opcode)
    }
}

/// What a server wrote on one connection: its HTTP responses, the WebSocket frames after a 101,
/// and the bytes left that parse as neither.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Answer {
    pub responses: Vec<Response>,
    pub frames: Vec<Frame>,
    pub rest: Vec<u8>,
}

impl Answer {
    /// The number of WebSocket frames.
    pub(crate) fn frame_count(&self) -> usize {
        self.frames.len()
    }

    /// Whether a complete HTTP response arrived.
    pub(crate) fn has_responses(&self) -> bool {
        !self.responses.is_empty()
    }

    /// The status of the first HTTP response.
    pub(crate) fn first_status(&self) -> u16 {
        self.responses.first().expect("the answer holds a response").status
    }
}

/// The bytes of `bytes` at `range`, which the caller keeps inside them.
fn part<Range: core::slice::SliceIndex<[u8], Output = [u8]>>(bytes: &[u8], range: Range) -> &[u8] {
    bytes.get(range).expect("the range lies within the bytes")
}

/// The value of the header `name` among `fields`.
fn field<'fields>(fields: &'fields [(String, String)], name: &str) -> Option<&'fields str> {
    fields.iter().find(|(field, _)| field == name).map(|(_, value)| value.as_str())
}

/// The responses and frames complete in `bytes`; once the connection is `Closed` a body without
/// a length runs to the end.
pub(crate) fn parse(bytes: &[u8], connection: Connection) -> Answer {
    let mut answer = Answer::default();
    let mut at = 0;
    let mut upgraded = false;
    while !upgraded {
        let Some(head) =
            part(bytes, at..).array_windows::<4>().position(|window| window == b"\r\n\r\n")
        else {
            break;
        };
        let text = core::str::from_utf8(part(bytes, at..at + head)).expect("a head is UTF-8");
        let mut lines = text.split("\r\n");
        let line = lines.next().expect("a split has a first piece");
        let code = line.split(' ').nth(1).expect("a status line has a code");
        let status: u16 = code.parse().expect("a status code is a number");
        let mut fields: Vec<(String, String)> = Vec::new();
        for header in lines {
            let (name, value) = header.split_once(':').expect("a header line has a colon");
            fields.push((name.trim_ascii().to_ascii_lowercase(), String::from(value.trim_ascii())));
        }
        let start = at + head + 4;
        let body = if (100..200).contains(&status) || status == 204 || status == 304 {
            Some((Vec::new(), start))
        } else if let Some(length) = field(&fields, "content-length") {
            let length = length.parse::<usize>().expect("a content length is a number");
            if bytes.len() >= start + length {
                Some((Vec::from(part(bytes, start..start + length)), start + length))
            } else {
                None
            }
        } else if field(&fields, "transfer-encoding")
            .is_some_and(|coding| coding.contains("chunked"))
        {
            dechunk(part(bytes, start..)).map(|(body, used)| (body, start + used))
        } else if matches!(connection, Connection::Closed) {
            Some((Vec::from(part(bytes, start..)), bytes.len()))
        } else {
            None
        };
        let Some((body, next)) = body else { break };
        upgraded = status == 101;
        answer.responses.push(Response {
            status,
            headers: fields
                .into_iter()
                .filter(|(name, _)| NAMED.contains(&name.as_str()))
                .collect(),
            body,
        });
        at = next;
    }
    if upgraded {
        at = frames_from(bytes, at, &mut answer.frames);
    }
    answer.rest = Vec::from(part(bytes, at..));
    answer
}

/// Pushes the frames complete in `bytes` from `at` onto `frames`, and returns where they end.
pub(crate) fn frames_from(bytes: &[u8], mut at: usize, frames: &mut Vec<Frame>) -> usize {
    loop {
        let rest = part(bytes, at..);
        let Some(&[first, second]) = rest.first_chunk() else { break };
        assert_eq!(second & 0x80, 0, "a server frame is unmasked");
        let (header, length) = match second & 0x7F {
            126 => {
                let Some(&size) = rest.get(2..).and_then(|tail| tail.first_chunk()) else { break };
                (4, usize::from(u16::from_be_bytes(size)))
            }
            127 => {
                let Some(&size) = rest.get(2..).and_then(|tail| tail.first_chunk()) else { break };
                (10, usize::try_from(u64::from_be_bytes(size)).expect("a length fits usize"))
            }
            short => (2, usize::from(short)),
        };
        let Some(payload) = rest.get(header..header + length) else { break };
        // reason: a server pings once at the upgrade and then every 30 s (jsonrpsee-server
        // 0.24.11 `transport/ws.rs:209-215`); where that ping falls among answers is timing.
        if first & 0x0F != 0x9 {
            frames.push(Frame {
                fin: first & 0x80 != 0,
                opcode: first & 0x0F,
                payload: Vec::from(payload),
            });
        }
        at += header + length;
    }
    at
}

/// A chunked body complete at the start of `bytes`, and the bytes it used.
fn dechunk(bytes: &[u8]) -> Option<(Vec<u8>, usize)> {
    let mut body = Vec::new();
    let mut at = 0;
    loop {
        let line = part(bytes, at..).array_windows::<2>().position(|window| window == b"\r\n")?;
        let size = core::str::from_utf8(part(bytes, at..at + line)).expect("a chunk size is UTF-8");
        let size = usize::from_str_radix(
            size.split(';').next().expect("a split has a first piece").trim_ascii(),
            16,
        )
        .expect("a chunk size is hexadecimal");
        at += line + 2;
        if size == 0 {
            let end =
                part(bytes, at..).array_windows::<2>().position(|window| window == b"\r\n")?;
            return Some((body, at + end + 2));
        }
        if bytes.len() < at + size + 2 {
            return None;
        }
        body.extend_from_slice(part(bytes, at..at + size));
        at += size + 2;
    }
}

/// A connection to `address`; a read waits for the server to answer or close.
fn connect(address: &SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(address, shukuzo_test_utils::wait::ANSWER)
        .expect("the server accepts connections");
    stream.set_nodelay(true).expect("a connected stream sets no delay");
    stream
}

/// `bytes` with every `{host}` replaced by `address`.
pub(crate) fn hosted(bytes: &[u8], address: &SocketAddr) -> Vec<u8> {
    let host = format!("{address}");
    let mut output = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if part(bytes, at..).starts_with(b"{host}") {
            output.extend_from_slice(host.as_bytes());
            at += 6;
        } else {
            output.extend_from_slice(part(bytes, at..=at));
            at += 1;
        }
    }
    output
}

/// A POST of `body` from an allowed origin, the connection closed after its answer.
pub(crate) fn post(body: &str) -> Vec<u8> {
    post_with(body, "")
}

/// A POST of `body` with the extra header lines `fields`, each ending in CRLF.
fn post_with(body: &str, fields: &str) -> Vec<u8> {
    format!(
        "POST / HTTP/1.1\r\nHost: {{host}}\r\nOrigin: http://allowed.test\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{fields}Connection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// A JSON-RPC call of `method` with `params` and `id`.
pub(crate) fn call(id: &Value, method: &str, params: &Value) -> String {
    format!("{}", json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
}

/// A masked client frame of `opcode`, which ends its message when `fin` is `Final`.
pub(crate) fn frame(fin: Fin, opcode: u8, payload: &[u8]) -> Vec<u8> {
    let length = payload.len();
    let ending: u8 = match fin {
        Fin::Final => 0x80,
        Fin::More => 0,
    };
    let mut frame = vec![ending | opcode];
    if length < 126 {
        frame.push(0x80 | u8::try_from(length).expect("a short length fits a byte"));
    } else if let Ok(medium) = u16::try_from(length) {
        frame.push(0x80 | 0x7E);
        frame.extend_from_slice(&medium.to_be_bytes());
    } else {
        frame.push(0x80 | 0x7F);
        frame.extend_from_slice(
            &u64::try_from(length).expect("a length fits sixty-four bits").to_be_bytes(),
        );
    }
    // reason: a zero masking key leaves the payload as written.
    frame.extend_from_slice(&[0; 4]);
    frame.extend_from_slice(payload);
    frame
}

/// The WebSocket upgrade request.
pub(crate) const UPGRADE: &str = "GET / HTTP/1.1\r\nHost: {host}\r\nOrigin: http://allowed.test\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

/// What the server at `address` writes when `pieces` are written in turn, `pause` apart, read
/// until `done` holds of what arrived or the server closes.
pub(crate) fn exchange<F: Fn(&Answer) -> bool>(
    address: &SocketAddr,
    pieces: &[&[u8]],
    pause: Duration,
    done: F,
) -> Answer {
    let mut stream = connect(address);
    for (index, piece) in pieces.iter().enumerate() {
        if index > 0 {
            let (_gate, wait) = std::sync::mpsc::sync_channel::<()>(0);
            assert_eq!(wait.recv_timeout(pause), Err(std::sync::mpsc::RecvTimeoutError::Timeout));
        }
        // reason: a server that refuses early may close before the client wrote everything.
        if stream.write_all(&hosted(piece, address)).is_err() {
            break;
        }
    }
    let mut received = Vec::new();
    let mut chunk = [0_u8; 1 << 12];
    loop {
        let answer = parse(&received, Connection::Open);
        if done(&answer) {
            return answer;
        }
        match stream.read(&mut chunk) {
            Ok(0) => return parse(&received, Connection::Closed),
            Ok(read) => received.extend_from_slice(part(&chunk, ..read)),
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {
                return parse(&received, Connection::Closed);
            }
            Err(error) => {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the bytes are only shown to a person"
                )]
                let shown = String::from_utf8_lossy(&received);
                unreachable!("{address}: the connection failed with {error} after {shown}");
            }
        }
    }
}

/// The answer of a case that ends when the server closes the connection.
pub(crate) fn closed(_: &Answer) -> bool {
    false
}
