//! The point entries: `chain_getHeader`, `chain_getBlockHash`/`chain_getHead`,
//! `state_getStorage`/`state_getStorageAt` and `state_getRuntimeVersion`/`chain_getRuntimeVersion`,
//! the one implementation of each, answered below jsonrpsee's method wrapper. Each parses its
//! params as the SDK's generated code does (`jsonrpsee-proc-macros` 0.24.11
//! `render_server.rs:374-395`), positional or named, checks `SharedPage` and the serving read
//! cache inline without blocking the event-loop thread, and resolves misses asynchronously via the
//! single-flight coalescer.

use core::fmt;
use std::io::Write as _;
use std::sync::Arc;

use jsonrpsee::types::error::ErrorCode;
use jsonrpsee::types::{ErrorObjectOwned, Id, Params};
use parity_scale_codec::{Encode as _, Output};
use sc_rpc_api::chain;
use serde::de::{Error as _, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer as _};
use serde_json::value::RawValue;
use shukuzo_core::block::Header;
use shukuzo_core::memory::Charge;
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use sp_core::storage::StorageKey;
use sp_rpc::number::NumberOrHex;
use sp_runtime::generic::DigestItem;

use crate::rpc::answer::{Answer, Request, Response};
use crate::rpc::concurrency::Permits;
use crate::rpc::remote::cache::{Leased, StorageBytes};
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::server::{Entries, Entry};
use crate::rpc::{HashParams, RpcError};

pub(crate) fn entries(client: Arc<RemoteClient>) -> Entries {
    let header = Arc::new(Point::Header(Arc::clone(&client)));
    let block_hash = Arc::new(Point::BlockHash(Arc::clone(&client)));
    let storage = Arc::new(Point::Storage(Arc::clone(&client)));
    let runtime_version = Arc::new(Point::RuntimeVersion(client));
    vec![
        ("chain_getHeader", Entry::CachedPoint(header)),
        ("chain_getBlockHash", Entry::CachedPoint(Arc::clone(&block_hash))),
        ("chain_getHead", Entry::CachedPoint(block_hash)),
        ("state_getStorage", Entry::CachedPoint(Arc::clone(&storage))),
        ("state_getStorageAt", Entry::CachedPoint(storage)),
        ("state_getRuntimeVersion", Entry::CachedPoint(Arc::clone(&runtime_version))),
        ("chain_getRuntimeVersion", Entry::CachedPoint(runtime_version)),
    ]
}

pub(crate) enum Point {
    Header(Arc<RemoteClient>),
    BlockHash(Arc<RemoteClient>),
    Storage(Arc<RemoteClient>),
    RuntimeVersion(Arc<RemoteClient>),
    #[cfg(test)]
    Render(Arc<tests::Renderer>),
}

/// What answers a point entry.
pub(crate) enum Prepared {
    Found(Found),
    Read(Read),
    List {
        client: Arc<RemoteClient>,
        raw: Box<str>,
    },
    #[cfg(test)]
    RenderList {
        render: Arc<tests::Renderer>,
    },
}

/// One read of the node that a point entry waits for.
pub(crate) enum Read {
    Header { client: Arc<RemoteClient>, hash: H256 },
    BlockHash { client: Arc<RemoteClient>, height: u32 },
    Storage { client: Arc<RemoteClient>, hash: H256, key: StorageKey },
    RuntimeVersion { client: Arc<RemoteClient>, hash: H256 },
}

/// What a point entry found, still to be written as its answer.
pub(crate) enum Found {
    Header(Option<Arc<Header>>),
    Block(Option<H256>),
    Storage(StorageBytes),
    Json(Arc<[u8]>),
}

impl Point {
    /// What `params` name: its value where a cache holds it, or else the read that finds it.
    pub(crate) fn open(&self, params: &Params<'_>) -> Result<Prepared, RpcError> {
        Ok(match self {
            Self::Header(client) => {
                let hash = target(client, hash(params)?.as_ref());
                match client.backend().try_cached_header(&hash) {
                    Some(header) => Prepared::Found(Found::Header(Some(header))),
                    None => Prepared::Read(Read::Header { client: Arc::clone(client), hash }),
                }
            }
            Self::BlockHash(client) => open_block_hash(client, &parse_block_hash_arg(params)?)?,
            Self::Storage(client) => {
                let StorageParams { key, hash } = parse_storage_params(params)?;
                let hash = target(client, hash.as_ref());
                match client.backend().try_cached_storage(&hash, None, &key.0) {
                    Some(value) => Prepared::Found(Found::Storage(value)),
                    None => Prepared::Read(Read::Storage { client: Arc::clone(client), hash, key }),
                }
            }
            Self::RuntimeVersion(client) => {
                let hash = target(client, hash(params)?.as_ref());
                match client.backend().try_cached_runtime_version_json(&hash) {
                    Some(json) => Prepared::Found(Found::Json(json)),
                    None => {
                        Prepared::Read(Read::RuntimeVersion { client: Arc::clone(client), hash })
                    }
                }
            }
            #[cfg(test)]
            Self::Render(render) => return tests::open_render(render, params),
        })
    }
}

fn target(client: &RemoteClient, hash: Option<&H256>) -> H256 {
    match hash {
        Some(hash) => *hash,
        None => client.info().best_hash,
    }
}

impl Prepared {
    /// The answer without a wait, `None` where a read or its room has to be waited for.
    pub(crate) fn try_answer(
        &self,
        id: &Id<'_>,
        limit: usize,
        request: &Request,
    ) -> Option<Result<Answer, RpcError>> {
        let Self::Found(found) = self else { return None };
        let answer = found
            .envelope_len(id, limit)
            .and_then(|total| request.try_answer(total, |output| found.write_envelope(id, output)));
        if matches!(answer, Err(RpcError::Busy)) { None } else { Some(answer) }
    }

    /// The answer, once `permits` admit the read it needs.
    pub(crate) async fn answer<F: Future<Output = Permits>>(
        self,
        permits: F,
        id: &Id<'_>,
        limit: usize,
        request: &Request,
    ) -> Result<Answer, RpcError> {
        let found = match self {
            Self::Found(found) => found,
            Self::Read(read) => read.found(permits.await).await?,
            Self::List { client, raw } => {
                return resolve_block_list(client, raw, permits.await, id, request).await;
            }
            #[cfg(test)]
            Self::RenderList { render } => tests::render_list(render, permits.await).await?,
        };
        let beside = match &found {
            Found::Storage(Some(value)) => Leased::<Charge>::bytes(value.len()),
            Found::Header(_) | Found::Block(_) | Found::Storage(None) | Found::Json(_) => 0,
        };
        let total = found.envelope_len(id, limit)?;
        request.answer_async(total, beside, |output| found.write_envelope(id, output)).await
    }
}

impl Read {
    pub(crate) async fn found(self, permits: Permits) -> Result<Found, RpcError> {
        match self {
            Self::Header { client, hash } => client
                .backend()
                .header_async(permits, &hash)
                .await
                .map(Found::Header)
                .map_err(chain_error),
            Self::BlockHash { client, height } => client
                .backend()
                .block_hash_async(permits, height)
                .await
                .map(Found::Block)
                .map_err(chain_error),
            Self::Storage { client, hash, key } => client
                .backend()
                .storage_async(permits, &hash, None, key.0)
                .await
                .map(Found::Storage)
                .map_err(crate::rpc::flight_state_error),
            Self::RuntimeVersion { client, hash } => {
                let code = client
                    .backend()
                    .state_code_async(permits, &hash)
                    .await
                    .map_err(|error| crate::rpc::client_error(*error))?;
                Ok(Found::Json(match client.backend().try_cached_runtime_version_json(&hash) {
                    Some(cached) => cached,
                    None => crate::rpc::remote::cache::runtime_version_json(&code.version.0),
                }))
            }
        }
    }
}

impl Found {
    /// The bytes of its answer to `id`, which `limit` bounds.
    fn envelope_len(&self, id: &Id<'_>, limit: usize) -> Result<usize, RpcError> {
        let payload = match self {
            Self::Header(Some(header)) => header_json_len(header),
            Self::Block(Some(_)) => 4 + 2 * H256::len_bytes(),
            Self::Storage(Some(value)) => value.len().saturating_mul(2).saturating_add(4),
            Self::Json(json) => json.len(),
            Self::Header(None) | Self::Block(None) | Self::Storage(None) => b"null".len(),
        };
        let fixed = crate::rpc::answer::PREFIX.len() + br#","result":"#.len() + b"}".len();
        let total = crate::rpc::answer::id_len(id)?.saturating_add(fixed).saturating_add(payload);
        if total > limit { Err(RpcError::Exceeded { maximum: limit }) } else { Ok(total) }
    }

    fn write_envelope(&self, id: &Id<'_>, output: &mut Vec<u8>) {
        output.extend_from_slice(crate::rpc::answer::PREFIX.as_bytes());
        match id {
            Id::Null => output.extend_from_slice(b"null"),
            Id::Number(number) => write!(output, "{number}").expect("a Vec accepts every write"),
            Id::Str(_) => {
                serde_json::to_writer(&mut *output, id).expect("measured request id serializes");
            }
        }
        output.extend_from_slice(br#","result":"#);
        match self {
            Self::Header(Some(header)) => header_json(header, output),
            Self::Block(Some(hash)) => bytes(hash.as_bytes(), output),
            Self::Storage(Some(value)) => bytes(value, output),
            Self::Json(json) => output.extend_from_slice(json),
            Self::Header(None) | Self::Block(None) | Self::Storage(None) => {
                output.extend_from_slice(b"null");
            }
        }
        output.push(b'}');
    }
}

async fn resolve_block_list(
    client: Arc<RemoteClient>,
    raw: Box<str>,
    permits: Permits,
    id: &Id<'_>,
    request: &Request,
) -> Result<Answer, RpcError> {
    let response = request.response(id)?;
    let owned_id = id.clone().into_owned();
    blocking(permits, move || stream_block_list(&client, &raw, &response, &owned_id)).await
}

fn open_block_hash(
    client: &Arc<RemoteClient>,
    argument: &BlockHashArg<'_>,
) -> Result<Prepared, RpcError> {
    Ok(match argument {
        BlockHashArg::Best => Prepared::Found(Found::Block(Some(client.info().best_hash))),
        BlockHashArg::Single(value) => {
            let Ok(height) = u32::try_from(*value) else { return Err(block_number_error(value)) };
            match client.backend().try_cached_block_hash(height) {
                Some(hash) => Prepared::Found(Found::Block(Some(hash))),
                None => Prepared::Read(Read::BlockHash { client: Arc::clone(client), height }),
            }
        }
        BlockHashArg::List(raw) => {
            Prepared::List { client: Arc::clone(client), raw: Box::from(*raw) }
        }
    })
}

fn chain_error(error: Box<sp_blockchain::Error>) -> RpcError {
    RpcError::Chain(chain::error::Error::Client(error))
}

// Match the SDK's chain backend before it calls the client.
fn block_number_error(value: &NumberOrHex) -> RpcError {
    RpcError::Chain(chain::error::Error::Other(format!(
        "`{value:?}` > u32::MAX, the max block number is u32."
    )))
}

fn invalid_params(message: &str) -> RpcError {
    RpcError::Refuse(Box::new(ErrorObjectOwned::owned(
        ErrorCode::InvalidParams.code(),
        "Invalid params",
        Some(String::from(message)),
    )))
}

async fn blocking<T: Send + 'static, F: FnOnce() -> Result<T, RpcError> + Send + 'static>(
    permits: Permits,
    work: F,
) -> Result<T, RpcError> {
    // reason: the SDK returns an internal error if a blocking callback panics.
    match tokio::task::spawn_blocking(move || {
        let _permits_guard = permits;
        work()
    })
    .await
    {
        Ok(answer) => answer,
        Err(_) => Err(RpcError::Refuse(Box::new(ErrorObjectOwned::from(ErrorCode::InternalError)))),
    }
}

/// The optional block hash a call names, as its only param.
fn hash(params: &Params<'_>) -> Result<Option<H256>, RpcError> {
    let named = crate::rpc::parameters(params, |sequence| {
        Ok(HashParams { hash: sequence.optional_next().map_err(Box::new)? })
    })?;
    Ok(named.hash)
}

enum BlockHashArg<'params> {
    Best,
    Single(NumberOrHex),
    List(&'params str),
}

#[derive(Deserialize)]
struct RawBlockHashParams<'params> {
    #[serde(borrow)]
    hash: Option<&'params RawValue>,
}

#[derive(Deserialize)]
struct StorageParams {
    key: StorageKey,
    hash: Option<H256>,
}

const LIST_OR_VALUE_ERROR: &str = "data did not match any variant of untagged enum ListOrValue";

fn parse_block_hash_arg<'params>(
    params: &'params Params<'params>,
) -> Result<BlockHashArg<'params>, RpcError> {
    let raw = crate::rpc::parameters(params, |sequence| {
        Ok(RawBlockHashParams { hash: sequence.optional_next().map_err(Box::new)? })
    })?;
    let Some(raw) = raw.hash else { return Ok(BlockHashArg::Best) };
    let text = raw.get().trim_ascii_start();
    if text == "null" {
        return Ok(BlockHashArg::Best);
    }
    if text.starts_with('[') {
        return Ok(BlockHashArg::List(text));
    }
    let Ok(value) = serde_json::from_str::<NumberOrHex>(text) else {
        return Err(invalid_params(LIST_OR_VALUE_ERROR));
    };
    Ok(BlockHashArg::Single(value))
}

fn parse_storage_params(params: &Params<'_>) -> Result<StorageParams, RpcError> {
    Ok(crate::rpc::parameters(params, |sequence| {
        Ok(StorageParams {
            key: sequence.next().map_err(Box::new)?,
            hash: sequence.optional_next().map_err(Box::new)?,
        })
    })?)
}

/// Streams a JSON array of block numbers directly into a budgeted `Writer`, stopping immediately
/// on the first error or once output would exceed `response.maximum()`.
fn stream_block_list(
    client: &RemoteClient,
    raw: &str,
    response: &Response,
    id: &Id<'_>,
) -> Result<Answer, RpcError> {
    crate::rpc::answer::render(response, id, &[], |writer| {
        writer.append(b"[")?;
        let mut deserializer = serde_json::Deserializer::from_str(raw);
        let mut visitor = BlockListVisitor { client, writer, count: 0, error: None };
        let parsed = deserializer.deserialize_seq(&mut visitor);
        if let Some(error) = visitor.error.take() {
            return Err(error);
        }
        parsed.map_err(|_error| invalid_params(LIST_OR_VALUE_ERROR))?;
        deserializer.end().map_err(|_error| invalid_params(LIST_OR_VALUE_ERROR))?;
        writer.append(b"]")?;
        Ok(())
    })
}

struct BlockListVisitor<'work, 'writer, W> {
    client: &'work RemoteClient,
    writer: &'writer mut crate::rpc::answer::Writer<W>,
    count: usize,
    error: Option<RpcError>,
}

impl<'de, W: AsRef<[jsonrpsee::Extensions]>> Visitor<'de> for &mut BlockListVisitor<'_, '_, W> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON array of block numbers")
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<(), S::Error> {
        // Bound: consumes one element per iteration until EOF or the writer hits `maximum`.
        while let Some(value) = seq.next_element::<NumberOrHex>()? {
            let Ok(height) = u32::try_from(value) else {
                self.error = Some(block_number_error(&value));
                return Err(S::Error::custom("block number out of range"));
            };
            let hash = match self.client.hash(height).map_err(crate::rpc::read_block) {
                Ok(hash) => hash,
                Err(error) => {
                    self.error = Some(error);
                    return Err(S::Error::custom("block hash read failed"));
                }
            };
            if let Err(error) = write_block_list_entry(self.writer, self.count, hash.as_ref()) {
                self.error = Some(error);
                return Err(S::Error::custom("block hash write failed"));
            }
            self.count += 1;
        }
        Ok(())
    }
}

fn write_block_list_entry<W: AsRef<[jsonrpsee::Extensions]>>(
    writer: &mut crate::rpc::answer::Writer<W>,
    count: usize,
    hash: Option<&H256>,
) -> Result<(), RpcError> {
    if count > 0 {
        writer.append(b",")?;
    }
    match hash {
        Some(hash) => writer.bytes(hash.as_bytes())?,
        None => writer.append(b"null")?,
    }
    Ok(())
}

/// Bytes as `sp_core::bytes::serialize` prints them: a string of `0x` and lowercase hex.
fn bytes(value: &[u8], output: &mut Vec<u8>) {
    output.extend_from_slice(b"\"0x");
    Hex(output).write(value);
    output.push(b'"');
}

/// An `Output` that appends each byte written to it as two lowercase hex digits.
struct Hex<'buffer>(&'buffer mut Vec<u8>);

impl Output for Hex<'_> {
    fn write(&mut self, bytes: &[u8]) {
        crate::rpc::answer::hex(self.0, bytes);
    }
}

/// Exact serialized JSON byte length of `header`, matching `header_json` without allocating.
pub(crate) fn header_json_len(header: &Header) -> usize {
    let number_hex_digits = if header.number == 0 {
        1
    } else {
        usize::try_from(header.number.bit_width().div_ceil(4)).expect("hex digit count fits usize")
    };
    let fixed = br#"{"parentHash":"","number":"0x","stateRoot":"","extrinsicsRoot":"","digest":{"logs":[]}}"#.len()
        + 3 * (2 + 2 * H256::len_bytes())
        + number_hex_digits;
    let mut logs_len: usize = 0;
    for (index, log) in header.digest.logs.iter().enumerate() {
        if index > 0 {
            logs_len = logs_len.saturating_add(1);
        }
        let encoded = digest_item_encoded_len(log);
        logs_len = logs_len.saturating_add(4).saturating_add(encoded.saturating_mul(2));
    }
    fixed.saturating_add(logs_len)
}

fn digest_item_encoded_len(item: &DigestItem) -> usize {
    match item {
        DigestItem::Other(data) => (0_u8, data).encoded_size(),
        DigestItem::Consensus(engine, data) => (4_u8, engine, data).encoded_size(),
        DigestItem::Seal(engine, data) => (5_u8, engine, data).encoded_size(),
        DigestItem::PreRuntime(engine, data) => (6_u8, engine, data).encoded_size(),
        DigestItem::RuntimeEnvironmentUpdated => 8_u8.encoded_size(),
    }
}

/// A header as its serde derive prints it (`sp-runtime` `generic/header.rs`): its fields in
/// order, the hashes as `0x` hex, the number as `U256`'s `0x` hex without leading zeros, and each
/// digest log as `0x` hex of its SCALE bytes.
pub(crate) fn header_json(header: &Header, output: &mut Vec<u8>) {
    output.extend_from_slice(br#"{"parentHash":"#);
    bytes(header.parent_hash.as_bytes(), output);
    output.extend_from_slice(br#","number":"0x"#);
    write!(output, "{:x}", header.number).expect("a Vec accepts every write");
    output.extend_from_slice(br#"","stateRoot":"#);
    bytes(header.state_root.as_bytes(), output);
    output.extend_from_slice(br#","extrinsicsRoot":"#);
    bytes(header.extrinsics_root.as_bytes(), output);
    output.extend_from_slice(br#","digest":{"logs":["#);
    for (index, log) in header.digest.logs.iter().enumerate() {
        if index > 0 {
            output.push(b',');
        }
        output.extend_from_slice(b"\"0x");
        digest_item(log, &mut Hex(output));
        output.push(b'"');
    }
    output.extend_from_slice(b"]}}");
}

/// `item`'s SCALE bytes, as `DigestItemRef`'s `Encode` makes them (`sp-runtime`
/// `generic/digest.rs:405-415`) without the `Vec` its `encode` returns.
/// reason: `DigestItemType`, whose discriminants are these leading bytes (`digest.rs:201-209`),
/// is private to `sp-runtime`; the property test compares every kind with the SDK's bytes.
fn digest_item(item: &DigestItem, output: &mut Hex<'_>) {
    match item {
        DigestItem::Other(data) => (0_u8, data).encode_to(output),
        DigestItem::Consensus(engine, data) => (4_u8, engine, data).encode_to(output),
        DigestItem::Seal(engine, data) => (5_u8, engine, data).encode_to(output),
        DigestItem::PreRuntime(engine, data) => (6_u8, engine, data).encode_to(output),
        DigestItem::RuntimeEnvironmentUpdated => 8_u8.encode_to(output),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn rendered(render: &Renderer, params: Params<'_>) -> Result<Found, RpcError> {
        let mut payload = Vec::new();
        render(params, &mut payload)?;
        Ok(Found::Json(Arc::from(payload)))
    }

    pub(crate) fn open_render(
        render: &Arc<Renderer>,
        params: &Params<'_>,
    ) -> Result<Prepared, RpcError> {
        if matches!(parse_block_hash_arg(params), Ok(BlockHashArg::List(_))) {
            return Ok(Prepared::RenderList { render: Arc::clone(render) });
        }
        rendered(render.as_ref(), params.clone()).map(Prepared::Found)
    }

    pub(crate) async fn render_list(
        render: Arc<Renderer>,
        permits: Permits,
    ) -> Result<Found, RpcError> {
        blocking(permits, move || rendered(render.as_ref(), Params::new(None))).await
    }

    pub(crate) type Renderer =
        dyn Fn(Params<'_>, &mut Vec<u8>) -> Result<(), RpcError> + Send + Sync;

    /// A xorshift sequence.
    struct Seeded(u64);

    impl Seeded {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        /// Empty, one byte, 64 bytes, or up to 300.
        fn payload(&mut self) -> Vec<u8> {
            let length = match self.next() % 4 {
                0 => 0,
                1 => 1,
                2 => 64,
                _ => self.next() % 300,
            };
            (0..length).map(|_| self.next() as u8).collect()
        }

        fn hash(&mut self) -> H256 {
            let mut bytes = [0_u8; 32];
            for chunk in bytes.chunks_mut(8) {
                chunk.copy_from_slice(&self.next().to_le_bytes());
            }
            H256(bytes)
        }
    }

    /// The writer prints every generated header as `serde_json` prints it: every digest item
    /// kind, empty and long payloads, and the numbers at each hex digit boundary.
    #[test]
    fn headers_print_as_serde_prints_them() {
        let numbers = [0, 1, 15, 16, 255, 256, 4095, 4096, 65_535, 65_536, u32::MAX - 1, u32::MAX];
        let mut seeded = Seeded(0x9E37_79B9_7F4A_7C15);
        for case in 0..2_000_usize {
            let logs = (0..seeded.next() % 5)
                .map(|_| {
                    let id = (seeded.next() as u32).to_le_bytes();
                    match seeded.next() % 5 {
                        0 => DigestItem::PreRuntime(id, seeded.payload()),
                        1 => DigestItem::Consensus(id, seeded.payload()),
                        2 => DigestItem::Seal(id, seeded.payload()),
                        3 => DigestItem::Other(seeded.payload()),
                        _ => DigestItem::RuntimeEnvironmentUpdated,
                    }
                })
                .collect();
            let header = Header {
                parent_hash: seeded.hash(),
                number: match numbers.get(case) {
                    Some(number) => *number,
                    None => seeded.next() as u32,
                },
                state_root: seeded.hash(),
                extrinsics_root: seeded.hash(),
                digest: sp_runtime::generic::Digest { logs },
            };
            let mut written = Vec::new();
            header_json(&header, &mut written);
            assert_eq!(header_json_len(&header), written.len(), "{header:?}");
            assert_eq!(
                String::from_utf8(written).unwrap(),
                serde_json::to_string(&header).unwrap(),
                "{header:?}"
            );
        }
    }

    const MAX_ANSWER_BYTES: usize = 1 << 20;

    #[tokio::test]
    async fn a_value_without_room_takes_none() {
        let root = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 10).unwrap());
        let connection = crate::rpc::concurrency::Connection::new(
            Arc::new(crate::rpc::concurrency::Pool::new(1, None)),
            4,
        );
        let request = Request::admitted(MAX_ANSWER_BYTES, 1024, connection, &root).await.unwrap();
        let remaining = root.remaining();
        let answer = |length| {
            let value = Some(bytes::Bytes::from(vec![0xCD; length]));
            Prepared::Found(Found::Storage(value)).try_answer(
                &Id::Number(1),
                MAX_ANSWER_BYTES,
                &request,
            )
        };
        let oversized = answer(MAX_ANSWER_BYTES).unwrap().err().unwrap();
        assert!(matches!(oversized, RpcError::Exceeded { maximum: MAX_ANSWER_BYTES }));
        assert!(answer(64 << 10).is_none());
        assert_eq!(root.remaining(), remaining);
        drop(request);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn uncached_storage_refusal_reports_busy() {
        let block = H256::repeat_byte(9);
        let transport = crate::rpc::remote::tests::scripted(move |request, _| match request {
            crate::boundary::wire::Request::StateGet(_) => {
                Ok(crate::rpc::remote::tests::unfinalized(Some(vec![0xAA_u8; 8192])))
            }
            other => panic!("unexpected request: {other:?}"),
        });
        let memory = Arc::new(shukuzo_core::memory::Budget::try_new(1024).unwrap());
        let reader = crate::rpc::remote::tests::make_reader(
            &shukuzo_workers::shared_page::Snapshot::initial(&[1; 32], 0),
        );
        let backend = Arc::new(crate::rpc::remote::backend::RemoteBackend::within(
            &memory,
            crate::boundary::BoundaryClient::new(transport),
            Arc::clone(&reader),
            512,
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let executor = crate::rpc::remote::executor::RemoteCallExecutor::try_new(
            Arc::clone(&backend),
            Arc::new(|_, _| panic!("unexpected form")),
        )
        .unwrap();
        let client = Arc::new(RemoteClient::new(backend, executor, reader));
        let read = Read::Storage { client, hash: block, key: StorageKey(Vec::from(b"k")) };
        let error = read.found(crate::rpc::tests::point_permits().await).await.err().unwrap();
        assert!(matches!(error, RpcError::Busy));
    }
}
