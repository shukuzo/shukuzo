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
use sc_rpc_api::state::Error;
use serde::de::{Error as _, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer as _};
use serde_json::value::RawValue;
use shukuzo_core::block::Header;
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use sp_core::storage::StorageKey;
use sp_rpc::number::NumberOrHex;
use sp_runtime::generic::DigestItem;

use crate::rpc::answer::{Answer, Request, Response};
use crate::rpc::concurrency::Permits;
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

pub(crate) enum PointStart {
    Done(Result<Answer, RpcError>),
    Pending(Prepared),
}

pub(crate) enum Prepared {
    Header {
        client: Arc<RemoteClient>,
        hash: H256,
    },
    BlockHash {
        client: Arc<RemoteClient>,
        height: u32,
    },
    BestHash(H256),
    Storage {
        client: Arc<RemoteClient>,
        hash: H256,
        key: StorageKey,
    },
    RuntimeVersion {
        client: Arc<RemoteClient>,
        hash: H256,
    },
    List {
        client: Arc<RemoteClient>,
        raw: Box<str>,
    },
    #[cfg(test)]
    RenderList {
        render: Arc<tests::Renderer>,
    },
}

impl Point {
    pub(crate) fn open(
        &self,
        id: &Id<'_>,
        params: &Params<'_>,
        limit: usize,
        request: &Request,
    ) -> PointStart {
        match self {
            Self::Header(client) => {
                let hash = match hash(params) {
                    Ok(found) => target(client, found.as_ref()),
                    Err(error) => return PointStart::Done(Err(error)),
                };
                let Some(found) = client.backend().try_cached_header(&hash) else {
                    return PointStart::Pending(Prepared::Header {
                        client: Arc::clone(client),
                        hash,
                    });
                };
                let result =
                    try_write_envelope(id, header_json_len(&found), limit, request, |output| {
                        header_json(&found, output)
                    });
                or_defer(result, || Prepared::Header { client: Arc::clone(client), hash })
            }
            Self::BlockHash(client) => open_block_hash(client, id, params, limit, request),
            Self::Storage(client) => {
                let StorageParams { key, hash } = match parse_storage_params(params) {
                    Ok(parsed) => parsed,
                    Err(error) => return PointStart::Done(Err(error)),
                };
                let hash = target(client, hash.as_ref());
                let Some(hit) = client.backend().try_cached_storage(&hash, None, &key.0) else {
                    return PointStart::Pending(Prepared::Storage {
                        client: Arc::clone(client),
                        hash,
                        key,
                    });
                };
                or_defer(try_write_storage(id, hit.as_deref(), limit, request), || {
                    Prepared::Storage { client: Arc::clone(client), hash, key }
                })
            }
            Self::RuntimeVersion(client) => {
                open_runtime_version(client, id, params, limit, request)
            }
            #[cfg(test)]
            Self::Render(render) => {
                if matches!(parse_block_hash_arg(params), Ok(BlockHashArg::List(_))) {
                    return PointStart::Pending(Prepared::RenderList {
                        render: Arc::clone(render),
                    });
                }
                PointStart::Done(tests::render_point(
                    id,
                    params.clone(),
                    limit,
                    request,
                    render.as_ref(),
                ))
            }
        }
    }
}

fn or_defer<F: FnOnce() -> Prepared>(result: Result<Answer, RpcError>, defer: F) -> PointStart {
    match result {
        Ok(answer) => PointStart::Done(Ok(answer)),
        Err(RpcError::Busy) => PointStart::Pending(defer()),
        Err(error) => PointStart::Done(Err(error)),
    }
}

fn open_runtime_version(
    client: &Arc<RemoteClient>,
    id: &Id<'_>,
    params: &Params<'_>,
    limit: usize,
    request: &Request,
) -> PointStart {
    let hash = match hash(params) {
        Ok(found) => target(client, found.as_ref()),
        Err(error) => return PointStart::Done(Err(error)),
    };
    let snap = client.shared_page().snapshot();
    let Some(version_json) = client.backend().read_cache().runtime_version_json(&hash, &snap)
    else {
        return PointStart::Pending(Prepared::RuntimeVersion { client: Arc::clone(client), hash });
    };
    let result = try_write_envelope(id, version_json.len(), limit, request, |output| {
        output.extend_from_slice(&version_json);
    });
    or_defer(result, || Prepared::RuntimeVersion { client: Arc::clone(client), hash })
}

fn open_block_hash(
    client: &Arc<RemoteClient>,
    id: &Id<'_>,
    params: &Params<'_>,
    limit: usize,
    request: &Request,
) -> PointStart {
    let argument = match parse_block_hash_arg(params) {
        Ok(argument) => argument,
        Err(error) => return PointStart::Done(Err(error)),
    };
    match argument {
        BlockHashArg::Best => {
            let best = client.info().best_hash;
            let result =
                try_write_envelope(id, block_payload_len(Some(&best)), limit, request, |output| {
                    block(Some(&best), output);
                });
            or_defer(result, || Prepared::BestHash(best))
        }
        BlockHashArg::Single(value) => {
            let Ok(height) = u32::try_from(value) else {
                return PointStart::Done(Err(block_number_error(&value)));
            };
            let Some(found) = client.backend().try_cached_block_hash(height) else {
                return PointStart::Pending(Prepared::BlockHash {
                    client: Arc::clone(client),
                    height,
                });
            };
            let result =
                try_write_envelope(id, block_payload_len(Some(&found)), limit, request, |output| {
                    block(Some(&found), output);
                });
            or_defer(result, || Prepared::BlockHash { client: Arc::clone(client), height })
        }
        BlockHashArg::List(raw) => {
            PointStart::Pending(Prepared::List { client: Arc::clone(client), raw: Box::from(raw) })
        }
    }
}

fn target(client: &RemoteClient, hash: Option<&H256>) -> H256 {
    match hash {
        Some(hash) => *hash,
        None => client.info().best_hash,
    }
}

impl Prepared {
    pub(crate) async fn resolve_for(
        self,
        permits: Permits,
        id: &Id<'_>,
        limit: usize,
        request: &Request,
    ) -> Result<Answer, RpcError> {
        match self {
            Self::Header { client, hash } => {
                let header = client
                    .backend()
                    .header_async(permits, &hash)
                    .await
                    .map_err(|error| RpcError::Chain(chain::error::Error::Client(error)))?;
                let payload_len = header.as_deref().map(header_json_len).unwrap_or(b"null".len());
                write_envelope_async(id, payload_len, limit, request, |output| match header {
                    Some(header) => header_json(&header, output),
                    None => output.extend_from_slice(b"null"),
                })
                .await
            }
            Self::BlockHash { client, height } => {
                let found = client
                    .backend()
                    .block_hash_async(permits, height)
                    .await
                    .map_err(|error| RpcError::Chain(chain::error::Error::Client(error)))?;
                write_envelope_async(
                    id,
                    block_payload_len(found.as_ref()),
                    limit,
                    request,
                    |output| {
                        block(found.as_ref(), output);
                    },
                )
                .await
            }
            Self::BestHash(best) => {
                drop(permits);
                write_envelope_async(id, block_payload_len(Some(&best)), limit, request, |output| {
                    block(Some(&best), output);
                })
                .await
            }
            Self::Storage { client, hash, key } => {
                let value = client
                    .backend()
                    .storage_async(permits, &hash, None, key.0)
                    .await
                    .map_err(|error| crate::rpc::state_error(Error::Client(error)))?;
                let payload_len = storage_payload_len(value.as_deref(), limit)?;
                write_envelope_async(id, payload_len, limit, request, |output| {
                    match value.as_deref() {
                        Some(bytes_value) => bytes(bytes_value, output),
                        None => output.extend_from_slice(b"null"),
                    }
                })
                .await
            }
            Self::RuntimeVersion { client, hash } => {
                resolve_runtime_version(&client, &hash, permits, id, limit, request).await
            }
            Self::List { client, raw } => {
                resolve_block_list(client, raw, permits, id, request).await
            }
            #[cfg(test)]
            Self::RenderList { render } => {
                tests::resolve_render_list(render, permits, id, limit, request).await
            }
        }
    }
}

async fn resolve_runtime_version(
    client: &RemoteClient,
    hash: &H256,
    permits: Permits,
    id: &Id<'_>,
    limit: usize,
    request: &Request,
) -> Result<Answer, RpcError> {
    let code = client
        .backend()
        .state_code_async(permits, hash)
        .await
        .map_err(|error| crate::rpc::client_error(*error))?;
    let snap = client.shared_page().snapshot();
    if let Some(version_json) = client.backend().read_cache().runtime_version_json(hash, &snap) {
        return write_envelope_async(id, version_json.len(), limit, request, |output| {
            output.extend_from_slice(&version_json);
        })
        .await;
    }
    let encoded = serde_json::to_vec(&code.version.0).map_err(|error| {
        crate::rpc::client_error(sp_blockchain::Error::Backend(shukuzo_core::error::report(&error)))
    })?;
    write_envelope_async(id, encoded.len(), limit, request, |output| {
        output.extend_from_slice(&encoded);
    })
    .await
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

fn envelope_total_bytes(
    id_len: usize,
    payload_len: usize,
    limit: usize,
) -> Result<usize, RpcError> {
    let prefix_len = crate::rpc::answer::PREFIX
        .len()
        .checked_add(id_len)
        .and_then(|sum| sum.checked_add(br#","result":"#.len()))
        .ok_or(RpcError::Exceeded { maximum: limit })?;
    let total = prefix_len
        .checked_add(payload_len)
        .and_then(|sum| sum.checked_add(1))
        .ok_or(RpcError::Exceeded { maximum: limit })?;
    if total > limit {
        return Err(RpcError::Exceeded { maximum: limit });
    }
    Ok(total)
}

fn write_envelope_into<F: FnOnce(&mut Vec<u8>)>(
    id: &Id<'_>,
    write_payload: F,
    output: &mut Vec<u8>,
) {
    output.extend_from_slice(crate::rpc::answer::PREFIX.as_bytes());
    match id {
        Id::Null => output.extend_from_slice(b"null"),
        Id::Number(number) => write!(output, "{number}").expect("a Vec accepts every write"),
        Id::Str(_) => {
            serde_json::to_writer(&mut *output, id).expect("measured request id serializes");
        }
    }
    output.extend_from_slice(br#","result":"#);
    write_payload(output);
    output.push(b'}');
}

fn try_write_envelope<F: FnOnce(&mut Vec<u8>)>(
    id: &Id<'_>,
    payload_len: usize,
    limit: usize,
    request: &Request,
    write_payload: F,
) -> Result<Answer, RpcError> {
    let total = envelope_total_bytes(crate::rpc::answer::id_len(id)?, payload_len, limit)?;
    request.try_answer(total, |output| write_envelope_into(id, write_payload, output))
}

async fn write_envelope_async<F: FnOnce(&mut Vec<u8>)>(
    id: &Id<'_>,
    payload_len: usize,
    limit: usize,
    request: &Request,
    write_payload: F,
) -> Result<Answer, RpcError> {
    let total = envelope_total_bytes(crate::rpc::answer::id_len(id)?, payload_len, limit)?;
    request
        .answer_async(total, |output| {
            write_envelope_into(id, write_payload, output);
        })
        .await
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

fn storage_payload_len(value: Option<&[u8]>, limit: usize) -> Result<usize, RpcError> {
    match value {
        Some(value) => value
            .len()
            .checked_mul(2)
            .and_then(|hex| hex.checked_add(4))
            .ok_or(RpcError::Exceeded { maximum: limit }),
        None => Ok(b"null".len()),
    }
}

fn try_write_storage(
    id: &Id<'_>,
    value: Option<&[u8]>,
    limit: usize,
    request: &Request,
) -> Result<Answer, RpcError> {
    let payload_len = storage_payload_len(value, limit)?;
    try_write_envelope(id, payload_len, limit, request, |output| match value {
        Some(value) => bytes(value, output),
        None => output.extend_from_slice(b"null"),
    })
}

const fn block_payload_len(hash: Option<&H256>) -> usize {
    match hash {
        Some(_) => 4 + 2 * H256::len_bytes(),
        None => b"null".len(),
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

/// An optional block hash as serde prints it.
fn block(hash: Option<&H256>, output: &mut Vec<u8>) {
    match hash {
        Some(hash) => bytes(hash.as_bytes(), output),
        None => output.extend_from_slice(b"null"),
    }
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
fn header_json_len(header: &Header) -> usize {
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

    pub(crate) async fn resolve_render_list(
        render: Arc<Renderer>,
        permits: Permits,
        id: &Id<'_>,
        limit: usize,
        request: &Request,
    ) -> Result<Answer, RpcError> {
        let payload = blocking(permits, move || {
            let mut payload = Vec::new();
            render(Params::new(None), &mut payload, limit)?;
            Ok(payload)
        })
        .await?;
        write_envelope_async(id, payload.len(), limit, request, |output| {
            output.extend_from_slice(&payload);
        })
        .await
    }

    pub(crate) fn render_point(
        id: &Id<'_>,
        params: Params<'_>,
        limit: usize,
        request: &Request,
        render: &Renderer,
    ) -> Result<Answer, RpcError> {
        let _ = envelope_total_bytes(crate::rpc::answer::id_len(id)?, 0, limit)?;
        let mut payload = Vec::new();
        render(params, &mut payload, limit)?;
        try_write_envelope(id, payload.len(), limit, request, |output| {
            output.extend_from_slice(&payload);
        })
    }

    pub(crate) type Renderer =
        dyn Fn(Params<'_>, &mut Vec<u8>, usize) -> Result<(), RpcError> + Send + Sync;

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

    #[tokio::test]
    async fn oversized_storage_value_is_rejected_before_hex_encoding() {
        let root = Arc::new(shukuzo_core::memory::Budget::try_new(8 << 20).unwrap());
        let connection =
            crate::rpc::concurrency::Connection::new(Arc::new(tokio::sync::Semaphore::new(1)), 4);
        let limit = 4096;
        let request = Request::admitted(limit, 1024, connection, &root).await.unwrap();
        let remaining_before = root.remaining();
        let oversized = vec![0xAB; 2 << 20];
        let error =
            try_write_storage(&Id::Number(1), Some(&oversized), limit, &request).err().unwrap();
        assert!(matches!(error, RpcError::Exceeded { maximum } if maximum == limit));
        assert_eq!(root.remaining(), remaining_before);
        drop(request);
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn large_storage_value_refuses_before_allocating_when_answers_exhausted() {
        let root = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 10).unwrap());
        let connection =
            crate::rpc::concurrency::Connection::new(Arc::new(tokio::sync::Semaphore::new(1)), 4);
        let request = Request::admitted(8 << 20, 1024, connection, &root).await.unwrap();
        let remaining_before = root.remaining();
        let large = vec![0xCD; 64 << 10];
        let error =
            try_write_storage(&Id::Number(1), Some(&large), 8 << 20, &request).err().unwrap();
        assert!(matches!(error, RpcError::Busy));
        assert_eq!(root.remaining(), remaining_before);
        drop(request);
        assert_eq!(root.remaining(), root.limit());
    }
}
