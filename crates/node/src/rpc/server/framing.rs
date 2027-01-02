//! One HTTP/1.1 request framed from a connection's read buffer: the head by `httparse`, the body
//! by `Content-Length` or `chunked`, each refused where its framing is ambiguous. The body is
//! handed on only when complete, so how its bytes arrive never changes the answer.

use crate::rpc::server::input::Receipt;

/// hyper's bound on a request's header lines (`proto/h1/role.rs:31`).
const HEADERS: usize = 100;
/// hyper's default read buffer bound, the most bytes a request head may take
/// (`proto/h1/io.rs:23`).
pub(crate) const HEAD_BYTES: usize = 8192 + 4096 * 100;
/// hyper's bound on a request target (`proto/h1/role.rs`, `MAX_URI_LEN`).
const TARGET_BYTES: usize = 65_534;
/// hyper's bound on the chunk extensions of one body (`proto/h1/decode.rs:20`).
const EXTENSION_BYTES: usize = 16 * 1024;
/// Most hexadecimal digits of a chunk size: sixteen fill a `u64`.
const MAX_SIZE_DIGITS: u8 = 16;
/// Most decimal digits of a `usize`, for 64 bits.
const MAX_DECIMAL_DIGITS: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Method {
    Post,
    Get,
    /// Answered as GET is, without the body (hyper's `Server::encode`).
    Head,
    Options,
}

/// What the request's path names: the SDK's health proxy owns two paths and serves every other
/// path as JSON-RPC (`substrate/client/rpc-servers/src/middleware/node_health.rs`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Path {
    Rpc,
    Health,
    Readiness,
}

#[derive(Debug)]
pub(crate) enum Length {
    Fixed(u64),
    Chunked(Chunked),
}

/// The facts of one request head the answer reads; every other header is dropped with the head.
#[derive(Debug)]
pub(crate) struct Head {
    /// `None` for a method outside the four, which is refused as GET is and whose text is not kept.
    pub method: Option<Method>,
    pub path: Path,
    pub version: Version,
    /// The connection stays open after the answer, by the version's default and `Connection`.
    pub keep_alive: bool,
    /// jsonrpsee's accepted JSON content types (`jsonrpsee-server` `transport/http.rs:20-28`).
    pub json: bool,
    /// The single `Host` value, absent when repeated or not text, read only for the Host filter.
    pub host: Option<String>,
    /// The authority of an absolute-form target.
    pub authority: Option<String>,
    pub origin: Option<http::HeaderValue>,
    /// The proxy headers sc-rpc-server reads a rate-limit key from, in its order.
    pub forwarded: Option<http::HeaderValue>,
    pub forwarded_for: Option<http::HeaderValue>,
    pub real_ip: Option<http::HeaderValue>,
}

/// Why a request head is refused before a request is framed; each closes the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeadRefusal {
    /// A malformed or ambiguous head: hyper's 400.
    Head,
    /// hyper's 431: too many header lines or a head over `HEAD_BYTES`.
    HeadTooLarge,
    /// hyper's 414.
    TargetTooLong,
}

/// Why a request body is refused before it reaches JSON-RPC; each closes the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BodyRefusal {
    /// A declared length over the request bound: jsonrpsee's 413 before the body is read.
    TooLarge,
    /// A malformed or oversized chunked body: jsonrpsee's 500 for a body error.
    Body,
}

/// The decoding position inside a chunked body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Chunk {
    Size {
        size: u64,
        digits: u8,
    },
    /// Spaces or tabs after the size, before its extension or line end (hyper's `SizeLws`).
    SizeLws {
        size: u64,
    },
    Extension {
        size: u64,
    },
    SizeLf {
        size: u64,
    },
    Data(u64),
    DataCr,
    DataLf,
    EndCr,
    EndLf,
}

/// A request whose head is read and whose body is still arriving.
#[derive(Debug)]
pub(crate) struct Pending {
    pub head: Head,
    pub header_bytes: usize,
    /// The whole head, kept only for a WebSocket upgrade request (soketto's `is_upgrade_request`).
    pub upgrade: Option<http::Request<()>>,
    pub length: Length,
    /// `100 Continue` is owed: the client waits for it before it sends the body.
    pub continue_owed: bool,
    pub input: Option<std::sync::Arc<Receipt>>,
}

/// A complete body in the receive allocation, including in-place decoded chunks.
#[derive(Debug)]
pub(crate) struct Body(usize);

impl Body {
    pub(crate) fn bytes<'buffer>(&self, buffer: &'buffer [u8]) -> &'buffer [u8] {
        buffer.get(..self.0).expect("a complete body lies within its buffer")
    }
    pub(crate) fn buffered(&self) -> usize {
        self.0
    }

    /// Removes the body, which has been read, from `buffer`.
    pub(crate) fn leave(&self, buffer: &mut Vec<u8>) {
        assert!(self.0 <= buffer.len());
        #[expect(
            clippy::disallowed_methods,
            reason = "the assertion above bounds the range by the buffer's length"
        )]
        let _ = buffer.drain(..self.0);
    }
}

/// The end of a request's input: nothing of its body is left in the buffer. It holds whether the
/// connection serves a request after it.
pub(crate) struct Ended(bool);

impl Ended {
    pub(crate) const fn keep_alive(&self) -> bool {
        self.0
    }
}

/// The HTTP version of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Version {
    Http10,
    Http11,
}

impl Version {
    fn from_minor(minor: Option<u8>) -> Self {
        if minor == Some(1) { Self::Http11 } else { Self::Http10 }
    }
}

/// Whether a request's `Host` is read for the Host filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HostFilter {
    /// `Host` is not read.
    Off,
    /// `Host` is kept in the head.
    On,
}

/// Reads the head of the request at the start of `buffer`, drains it and returns the request
/// whose body follows, or `None` when the head is incomplete; its Host is kept where `filter`
/// is on, as the Host filter reads it. Request header allocations end with the request.
pub(crate) fn head(
    buffer: &mut Vec<u8>,
    filter: HostFilter,
) -> Result<Option<Pending>, HeadRefusal> {
    let Some((consumed, mut pending)) = parse(buffer, filter)? else { return Ok(None) };
    pending.header_bytes = consumed;
    assert!(consumed <= buffer.len());
    #[expect(
        clippy::disallowed_methods,
        reason = "the assertion above keeps the head within the buffer"
    )]
    let _ = buffer.drain(..consumed);
    Ok(Some(pending))
}

/// The request whose head starts `buffer`, and the head's length in bytes; `None` when the head
/// is incomplete.
fn parse(buffer: &[u8], filter: HostFilter) -> Result<Option<(usize, Pending)>, HeadRefusal> {
    let mut headers = [httparse::EMPTY_HEADER; HEADERS];
    let mut request = httparse::Request::new(&mut headers);
    let consumed = match request.parse(buffer) {
        Ok(httparse::Status::Complete(consumed)) => consumed,
        Ok(httparse::Status::Partial) if buffer.len() > HEAD_BYTES => {
            return Err(HeadRefusal::HeadTooLarge);
        }
        Ok(httparse::Status::Partial) => return Ok(None),
        Err(httparse::Error::TooManyHeaders) => return Err(HeadRefusal::HeadTooLarge),
        Err(_) => return Err(HeadRefusal::Head),
    };
    if consumed > HEAD_BYTES {
        return Err(HeadRefusal::HeadTooLarge);
    }
    // reason: a complete parse sets the method, the target and the version.
    let (Some(method), Some(target), Some(version)) =
        (request.method, request.path, request.version)
    else {
        unreachable!("httparse completed")
    };
    if target.len() > TARGET_BYTES {
        return Err(HeadRefusal::TargetTooLong);
    }
    let version = Version::from_minor(Some(version));
    let mut head = Head {
        method: match method {
            "POST" => Some(Method::Post),
            "GET" => Some(Method::Get),
            "HEAD" => Some(Method::Head),
            "OPTIONS" => Some(Method::Options),
            _ => None,
        },
        path: Path::Rpc,
        version,
        keep_alive: version == Version::Http11,
        json: false,
        host: None,
        authority: None,
        origin: None,
        forwarded: None,
        forwarded_for: None,
        real_ip: None,
    };
    let uri: http::Uri = match target.parse() {
        Ok(uri) => uri,
        Err(_) => return Err(HeadRefusal::Head),
    };
    head.path = match uri.path() {
        "/health" => Path::Health,
        "/health/readiness" => Path::Readiness,
        _ => Path::Rpc,
    };
    head.authority = uri.authority().map(|authority| String::from(authority.as_str()));
    let length = Length::parse(request.headers, head.version)?;
    let (upgrading, expect_continue) = read_headers(request.headers, filter, &mut head)?;
    let upgrade =
        if upgrading { upgrade_request(request.headers, method, uri, &head)? } else { None };
    let continue_owed =
        expect_continue && head.version == Version::Http11 && !matches!(length, Length::Fixed(0));
    let pending = Pending { head, header_bytes: 0, upgrade, length, continue_owed, input: None };
    Ok(Some((consumed, pending)))
}

/// Reads the fields of `headers` the answer depends on into `head`; returns whether a `Connection`
/// field names an upgrade and whether `Expect: 100-continue` was requested.
fn read_headers(
    headers: &[httparse::Header<'_>],
    filter: HostFilter,
    head: &mut Head,
) -> Result<(bool, bool), HeadRefusal> {
    let mut host_fields: usize = 0;
    let mut content_type = None;
    let mut upgrading = false;
    let mut expect_continue = false;
    for header in headers {
        let name = header.name;
        let value = header.value;
        if name.eq_ignore_ascii_case("connection") {
            // reason: hyper's field-by-field transition (`proto/h1/role.rs:310-318`): while the
            // exchange is kept, a field naming `close` ends it; once ended, a field must name
            // `keep-alive` to keep it.
            head.keep_alive = if head.keep_alive {
                !contains(value, b"close")
            } else {
                contains(value, b"keep-alive")
            };
            upgrading |= contains(value, b"upgrade");
        } else if filter == HostFilter::On && name.eq_ignore_ascii_case("host") {
            host_fields += 1;
            // reason: jsonrpsee reads a Host that `HeaderValue::to_str` refuses as absent
            // (`read_header_value`): visible ASCII and tab only.
            head.host = if host_fields == 1
                && value.iter().all(|byte| *byte == b'\t' || (b' '..=b'~').contains(byte))
            {
                Some(String::from(
                    core::str::from_utf8(value).expect("visible ASCII and tab are UTF-8"),
                ))
            } else {
                None
            };
        } else if name.eq_ignore_ascii_case("content-type") {
            // reason: `HeaderMap::get`, which jsonrpsee and the SDK read, gives a field's first
            // value; so for each field below.
            let _ = content_type.get_or_insert(value);
        } else if name.eq_ignore_ascii_case("expect") {
            expect_continue = value.eq_ignore_ascii_case(b"100-continue");
        } else if name.eq_ignore_ascii_case("origin") {
            first(&mut head.origin, value)?;
        } else if name.eq_ignore_ascii_case("forwarded") {
            first(&mut head.forwarded, value)?;
        } else if name.eq_ignore_ascii_case("x-forwarded-for") {
            first(&mut head.forwarded_for, value)?;
        } else if name.eq_ignore_ascii_case("x-real-ip") {
            first(&mut head.real_ip, value)?;
        }
    }
    head.json = content_type.is_some_and(|value| {
        [
            "application/json",
            "application/json; charset=utf-8",
            "application/json;charset=utf-8",
            "application/json-rpc",
            "application/json-rpc;charset=utf-8",
            "application/json-rpc; charset=utf-8",
        ]
        .iter()
        .any(|accepted| value.eq_ignore_ascii_case(accepted.as_bytes()))
    });
    Ok((upgrading, expect_continue))
}

/// The whole request head, kept when it is a WebSocket upgrade request.
fn upgrade_request(
    headers: &[httparse::Header<'_>],
    method: &str,
    uri: http::Uri,
    head: &Head,
) -> Result<Option<http::Request<()>>, HeadRefusal> {
    if !headers.iter().any(|header| header.name.eq_ignore_ascii_case("upgrade")) {
        return Ok(None);
    }
    let mut whole = http::Request::builder().method(method).uri(uri);
    for header in headers {
        let retained = if header.name.eq_ignore_ascii_case("origin") {
            head.origin.as_ref()
        } else if header.name.eq_ignore_ascii_case("forwarded") {
            head.forwarded.as_ref()
        } else if header.name.eq_ignore_ascii_case("x-forwarded-for") {
            head.forwarded_for.as_ref()
        } else if header.name.eq_ignore_ascii_case("x-real-ip") {
            head.real_ip.as_ref()
        } else {
            None
        };
        let value = match retained {
            Some(value) if value.as_bytes() == header.value => value.clone(),
            _ => value_of(header.value)?,
        };
        whole = whole.header(header.name, value);
    }
    let Ok(whole) = whole.body(()) else { return Err(HeadRefusal::Head) };
    Ok(if soketto::handshake::http::is_upgrade_request(&whole) { Some(whole) } else { None })
}

impl Pending {
    pub(crate) fn read_limit(&self, maximum: usize) -> usize {
        match self.length {
            Length::Fixed(length) => usize::try_from(length).expect("an admitted body length"),
            Length::Chunked(_) => maximum,
        }
    }

    /// Ends a request answered without its `body`: what has arrived of it leaves `buffer`, whole or
    /// given up as hyper gives up what does not arrive at once.
    pub(crate) fn end(
        &self,
        buffer: &mut Vec<u8>,
        body: &Result<Option<Body>, BodyRefusal>,
    ) -> Ended {
        let whole = if let Ok(Some(body)) = body {
            body.leave(buffer);
            true
        } else {
            buffer.clear();
            false
        };
        Ended(whole && self.head.keep_alive && !self.continue_owed)
    }

    /// Advances the body over `buffer`, draining what chunked decoding consumed, and returns the
    /// complete body once it has arrived. A declared length over `max_body` is refused before
    /// any body byte is read, after the layers that answer without the body.
    pub(crate) fn body(
        &mut self,
        buffer: &mut Vec<u8>,
        max_body: usize,
    ) -> Result<Option<Body>, BodyRefusal> {
        match &mut self.length {
            Length::Fixed(length) => match usize::try_from(*length) {
                Ok(length) if length > max_body => Err(BodyRefusal::TooLarge),
                Ok(length) if buffer.len() >= length => Ok(Some(Body(length))),
                Ok(_) => Ok(None),
                Err(_) => Err(BodyRefusal::TooLarge),
            },
            Length::Chunked(chunked) => {
                let start = chunked.decoded;
                let (consumed, done) = chunked.scan(ChunkBytes::Decode(buffer), start, max_body)?;
                assert!(chunked.decoded <= consumed && consumed <= buffer.len());
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the assertion above keeps the drained range within the buffer"
                )]
                let _ = buffer.drain(chunked.decoded..consumed);
                Ok(if done { Some(Body(chunked.decoded)) } else { None })
            }
        }
    }
}

/// The same framing rules find a queued request's end without decoding or owning its body.
impl Length {
    fn parse(headers: &[httparse::Header<'_>], version: Version) -> Result<Self, HeadRefusal> {
        let mut declared = None;
        let mut chunked = false;
        for header in headers {
            if header.name.eq_ignore_ascii_case("content-length") {
                if declared.is_some() {
                    return Err(HeadRefusal::Head);
                }
                let Ok(digits) = core::str::from_utf8(header.value) else {
                    return Err(HeadRefusal::Head);
                };
                if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(HeadRefusal::Head);
                }
                let Ok(length) = digits.parse::<u64>() else { return Err(HeadRefusal::Head) };
                declared = Some(length);
            } else if header.name.eq_ignore_ascii_case("transfer-encoding") {
                if chunked
                    || version == Version::Http10
                    || !header.value.eq_ignore_ascii_case(b"chunked")
                {
                    return Err(HeadRefusal::Head);
                }
                chunked = true;
            }
        }
        match (declared, chunked) {
            (Some(_), true) => Err(HeadRefusal::Head),
            (Some(length), false) => Ok(Self::Fixed(length)),
            (None, true) => Ok(Self::Chunked(Chunked::DEFAULT)),
            (None, false) => Ok(Self::Fixed(0)),
        }
    }
}

/// A readonly cursor stops queue reception after one complete next request. In particular,
/// an upgrade can retain only one receive's read-ahead before WebSocket frame admission.
#[derive(Default)]
pub(crate) struct Queued(Phase);

#[derive(Default)]
enum Phase {
    #[default]
    Head,
    Chunked {
        head: usize,
        cursor: usize,
        decoder: Chunked,
    },
    End(usize),
    Invalid,
}

impl Queued {
    pub(crate) fn end(&mut self, buffer: &[u8], maximum: usize) -> Option<usize> {
        if matches!(self.0, Phase::Head) {
            let mut headers = [httparse::EMPTY_HEADER; HEADERS];
            let mut request = httparse::Request::new(&mut headers);
            match request.parse(buffer) {
                Ok(httparse::Status::Partial) if buffer.len() <= HEAD_BYTES => return None,
                Ok(httparse::Status::Complete(head)) if head <= HEAD_BYTES => {
                    self.0 = match Length::parse(
                        request.headers,
                        Version::from_minor(request.version),
                    ) {
                        Ok(Length::Fixed(length)) => match usize::try_from(length) {
                            Ok(length) => match head.checked_add(length) {
                                Some(end) => Phase::End(end),
                                None => Phase::Invalid,
                            },
                            Err(_) => Phase::Invalid,
                        },
                        Ok(Length::Chunked(decoder)) => Phase::Chunked { head, cursor: 0, decoder },
                        Err(_) => Phase::Invalid,
                    };
                }
                _ => self.0 = Phase::Invalid,
            }
        }
        if let Phase::Chunked { head, cursor, decoder } = &mut self.0 {
            match decoder.scan(
                ChunkBytes::Preview(
                    buffer.get(*head..).expect("a parsed head lies within its buffer"),
                ),
                *cursor,
                maximum,
            ) {
                Ok((consumed, true)) => self.0 = Phase::End(*head + consumed),
                Ok((consumed, false)) => *cursor = consumed,
                Err(_) => self.0 = Phase::Invalid,
            }
        }
        match self.0 {
            Phase::End(end) => Some(end),
            Phase::Head | Phase::Chunked { head: _, cursor: _, decoder: _ } | Phase::Invalid => {
                None
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct Chunked {
    chunk: Chunk,
    extensions: usize,
    decoded: usize,
}

enum ChunkBytes<'bytes> {
    Decode(&'bytes mut [u8]),
    Preview(&'bytes [u8]),
}

impl ChunkBytes<'_> {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Decode(bytes) => bytes,
            Self::Preview(bytes) => bytes,
        }
    }
    fn copy(&mut self, start: usize, taken: usize, decoded: usize) {
        if let Self::Decode(bytes) = self {
            assert!(decoded <= start && start + taken <= bytes.len());
            #[expect(
                clippy::disallowed_methods,
                reason = "the assertion above keeps the source and the destination within the bytes"
            )]
            bytes.copy_within(start..start + taken, decoded);
        }
    }
}

impl Chunked {
    /// A decoder at the start of a body, before its first chunk size.
    const DEFAULT: Self =
        Self { chunk: Chunk::Size { size: 0, digits: 0 }, extensions: 0, decoded: 0 };

    /// Decodes `raw` from the current chunk position: the bytes consumed and whether the last
    /// chunk ended. A bare LF, a trailer, a chunk size beyond `u64` or extensions over
    /// `EXTENSION_BYTES` are refused.
    fn scan(
        &mut self,
        mut raw: ChunkBytes<'_>,
        mut at: usize,
        max_body: usize,
    ) -> Result<(usize, bool), BodyRefusal> {
        // Bound: consume framing bytes or chunk data until the body or input ends.
        while let Some(byte) = raw.bytes().get(at).copied() {
            self.chunk = match self.chunk {
                Chunk::Size { size, digits } => match char::from(byte).to_digit(16) {
                    Some(digit) if digits < MAX_SIZE_DIGITS => {
                        Chunk::Size { size: (size << 4_u32) | u64::from(digit), digits: digits + 1 }
                    }
                    Some(_) => return Err(BodyRefusal::Body),
                    None if digits == 0 => return Err(BodyRefusal::Body),
                    None => match byte {
                        b'\t' | b' ' => Chunk::SizeLws { size },
                        b';' => Chunk::Extension { size },
                        b'\r' => Chunk::SizeLf { size },
                        _ => return Err(BodyRefusal::Body),
                    },
                },
                Chunk::SizeLws { size } => match byte {
                    b'\t' | b' ' => Chunk::SizeLws { size },
                    b';' => Chunk::Extension { size },
                    b'\r' => Chunk::SizeLf { size },
                    _ => return Err(BodyRefusal::Body),
                },
                Chunk::Extension { size } => match byte {
                    b'\r' => Chunk::SizeLf { size },
                    b'\n' => return Err(BodyRefusal::Body),
                    _ if self.extensions >= EXTENSION_BYTES => return Err(BodyRefusal::Body),
                    _ => {
                        self.extensions += 1;
                        Chunk::Extension { size }
                    }
                },
                Chunk::SizeLf { size } => match (byte, size) {
                    (b'\n', 0) => Chunk::EndCr,
                    (b'\n', size) => Chunk::Data(size),
                    _ => return Err(BodyRefusal::Body),
                },
                Chunk::Data(left) => {
                    let available = raw.bytes().len() - at;
                    let taken = match usize::try_from(left) {
                        Ok(left) => left.min(available),
                        Err(_) => available,
                    };
                    if self.decoded + taken > max_body {
                        return Err(BodyRefusal::Body);
                    }
                    raw.copy(at, taken, self.decoded);
                    self.decoded += taken;
                    at += taken;
                    // reason: `taken` is at most `left`, which it came from.
                    let left = left - u64::try_from(taken).expect("a taken length fits 64 bits");
                    self.chunk = if left == 0 { Chunk::DataCr } else { Chunk::Data(left) };
                    continue;
                }
                Chunk::DataCr if byte == b'\r' => Chunk::DataLf,
                Chunk::DataLf if byte == b'\n' => Chunk::Size { size: 0, digits: 0 },
                Chunk::EndCr if byte == b'\r' => Chunk::EndLf,
                Chunk::EndLf if byte == b'\n' => return Ok((at + 1, true)),
                Chunk::DataCr | Chunk::DataLf | Chunk::EndCr | Chunk::EndLf => {
                    return Err(BodyRefusal::Body);
                }
            };
            at += 1;
        }
        Ok((at, false))
    }
}

/// A field's first value, as `HeaderMap::get` gives it.
fn first(field: &mut Option<http::HeaderValue>, value: &[u8]) -> Result<(), HeadRefusal> {
    if field.is_none() {
        *field = Some(value_of(value)?);
    }
    Ok(())
}

/// A header value `httparse` accepted, which `http` accepts too: both refuse control bytes but
/// tab and allow obs-text.
fn value_of(value: &[u8]) -> Result<http::HeaderValue, HeadRefusal> {
    let Ok(value) = http::HeaderValue::from_bytes(value) else { return Err(HeadRefusal::Head) };
    Ok(value)
}

/// Whether a comma-separated header value lists `token`, as hyper and soketto read `Connection`.
fn contains(value: &[u8], token: &[u8]) -> bool {
    value.split(|byte| *byte == b',').any(|item| item.trim_ascii().eq_ignore_ascii_case(token))
}

/// One answer's status line, in the request's version: hyper speaks HTTP/1.0 to an HTTP/1.0
/// client (`Conn::enforce_version`).
pub(crate) fn status(buffer: &mut Vec<u8>, status: http::StatusCode, version: Version) {
    buffer.extend_from_slice(match version {
        Version::Http11 => b"HTTP/1.1 ",
        Version::Http10 => b"HTTP/1.0 ",
    });
    buffer.extend_from_slice(status.as_str().as_bytes());
    buffer.push(b' ');
    // reason: every status this server answers has a canonical reason phrase.
    buffer.extend_from_slice(
        status.canonical_reason().expect("every served status has a reason phrase").as_bytes(),
    );
    buffer.extend_from_slice(b"\r\n");
}

/// One header line.
pub(crate) fn header(buffer: &mut Vec<u8>, name: &str, value: &[u8]) {
    buffer.extend_from_slice(name.as_bytes());
    buffer.extend_from_slice(b": ");
    buffer.extend_from_slice(value);
    buffer.extend_from_slice(b"\r\n");
}

/// The head's end: hyper's `connection` header where it writes one, then `content-length`
/// unless the answer switches protocols.
pub(crate) fn end(buffer: &mut Vec<u8>, connection: Option<&str>, length: Option<usize>) {
    if let Some(connection) = connection {
        header(buffer, "connection", connection.as_bytes());
    }
    match length {
        Some(length) => {
            buffer.extend_from_slice(b"content-length: ");
            length_end(buffer, length);
        }
        None => buffer.extend_from_slice(b"\r\n"),
    }
}

/// A `content-length` value's digits and the head's end.
pub(crate) fn length_end(buffer: &mut Vec<u8>, length: usize) {
    let mut digits = [0_u8; MAX_DECIMAL_DIGITS];
    let mut at = digits.len();
    let mut left = length;
    // Bound: dividing by ten consumes one digit until the quotient is zero.
    loop {
        at -= 1;
        // reason: a decimal digit is below 10.
        *digits.get_mut(at).expect("a usize has at most twenty digits") =
            b'0' + u8::try_from(left % 10).expect("a decimal digit is below ten");
        left /= 10;
        if left == 0 {
            break;
        }
    }
    buffer.extend_from_slice(digits.get(at..).expect("the digits start within their buffer"));
    buffer.extend_from_slice(b"\r\n\r\n");
}

#[cfg(test)]
mod tests;
