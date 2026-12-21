//! The point entries: `chain_getHeader`, `chain_getBlockHash`/`chain_getHead`,
//! `state_getStorage`/`state_getStorageAt` and `state_getRuntimeVersion`/`chain_getRuntimeVersion`,
//! the one implementation of each, answered below jsonrpsee's method wrapper. Each parses its
//! params as the SDK's generated code does (`jsonrpsee-proc-macros` 0.24.11
//! `render_server.rs:374-395`), positional or named, checks `SharedPage` and the serving read
//! cache inline without blocking the event-loop thread, and resolves misses asynchronously via the
//! single-flight coalescer.

use std::io::Write as _;
use std::sync::Arc;

use jsonrpsee::types::Params;
use parity_scale_codec::{Encode as _, Output};
use sc_rpc_api::chain;
use sc_rpc_api::state::Error;
use serde::Deserialize;
use shukuzo_core::block::Header;
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use sp_core::storage::StorageKey;
use sp_rpc::list::ListOrValue;
use sp_rpc::number::NumberOrHex;
use sp_runtime::generic::DigestItem;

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

type ListRead = dyn FnOnce(&mut Vec<u8>) -> Result<(), RpcError> + Send;

pub(crate) enum Point {
    Header(Arc<RemoteClient>),
    BlockHash(Arc<RemoteClient>),
    Storage(Arc<RemoteClient>),
    RuntimeVersion(Arc<RemoteClient>),
    #[cfg(test)]
    Render(Arc<tests::Renderer>),
}

pub(crate) enum PointStart {
    Done(Result<(), RpcError>),
    Pending(Prepared),
}

pub(crate) enum Prepared {
    Header { client: Arc<RemoteClient>, hash: H256 },
    BlockHash { client: Arc<RemoteClient>, height: u32 },
    Storage { client: Arc<RemoteClient>, hash: H256, key: StorageKey },
    RuntimeVersion { client: Arc<RemoteClient>, hash: H256 },
    List(Box<ListRead>),
}

impl Point {
    pub(crate) fn start(
        &self,
        params: &Params<'_>,
        limit: usize,
        output: &mut Vec<u8>,
    ) -> PointStart {
        match self.prepare(params, limit, output) {
            Ok(Some(read)) => PointStart::Pending(read),
            Ok(None) => PointStart::Done(Ok(())),
            Err(error) => PointStart::Done(Err(error)),
        }
    }

    fn prepare(
        &self,
        params: &Params<'_>,
        limit: usize,
        output: &mut Vec<u8>,
    ) -> Result<Option<Prepared>, RpcError> {
        match self {
            Self::Header(client) => {
                let hash = target(client, hash(params)?.as_ref());
                let Some(found) = client.backend().try_cached_header(&hash) else {
                    return Ok(Some(Prepared::Header { client: Arc::clone(client), hash }));
                };
                header_json(&found, output);
            }
            Self::BlockHash(client) => {
                let number = parse_block_hash_params(params)?;
                match number {
                    None => block(Some(&client.info().best_hash), output),
                    Some(ListOrValue::Value(value)) => {
                        let height =
                            u32::try_from(value).map_err(|_error| block_number_error(&value))?;
                        let Some(found) = client.backend().try_cached_block_hash(height) else {
                            return Ok(Some(Prepared::BlockHash {
                                client: Arc::clone(client),
                                height,
                            }));
                        };
                        block(Some(&found), output);
                    }
                    Some(ListOrValue::List(list)) => {
                        let client = Arc::clone(client);
                        return Ok(Some(Prepared::List(Box::new(move |buffer| {
                            block_list(&client, list, limit, buffer)
                        }))));
                    }
                }
            }
            Self::Storage(client) => {
                let StorageParams { key, hash } = parse_storage_params(params)?;
                let hash = target(client, hash.as_ref());
                let Some(hit) = client.backend().try_cached_storage(&hash, None, &key.0) else {
                    return Ok(Some(Prepared::Storage { client: Arc::clone(client), hash, key }));
                };
                write_storage_value(hit.as_deref(), limit, output)?;
            }
            Self::RuntimeVersion(client) => {
                let hash = target(client, hash(params)?.as_ref());
                let Some(code) = client.backend().try_cached_state_code(&hash) else {
                    return Ok(Some(Prepared::RuntimeVersion { client: Arc::clone(client), hash }));
                };
                write_runtime_version(&code.version.0, output)?;
            }
            #[cfg(test)]
            Self::Render(render) => {
                if matches!(parse_block_hash_params(params), Ok(Some(ListOrValue::List(_)))) {
                    let render = Arc::clone(render);
                    return Ok(Some(Prepared::List(Box::new(move |buffer| {
                        render(Params::new(None), buffer, limit)
                    }))));
                }
                render(params.clone(), output, limit)?;
            }
        }
        Ok(None)
    }
}

fn target(client: &RemoteClient, hash: Option<&H256>) -> H256 {
    match hash {
        Some(hash) => *hash,
        None => client.info().best_hash,
    }
}

impl Prepared {
    pub(crate) async fn resolve(
        self,
        permits: Permits,
        limit: usize,
        mut output: Vec<u8>,
    ) -> (Vec<u8>, Result<(), RpcError>) {
        let result = match self {
            Self::Header { client, hash } => {
                match client.backend().header_async(permits, &hash).await {
                    Ok(Some(header)) => {
                        header_json(&header, &mut output);
                        Ok(())
                    }
                    Ok(None) => {
                        output.extend_from_slice(b"null");
                        Ok(())
                    }
                    Err(error) => Err(RpcError::Chain(chain::error::Error::Client(error))),
                }
            }
            Self::BlockHash { client, height } => {
                match client.backend().block_hash_async(permits, height).await {
                    Ok(found) => {
                        block(found.as_ref(), &mut output);
                        Ok(())
                    }
                    Err(error) => Err(RpcError::Chain(chain::error::Error::Client(error))),
                }
            }
            Self::Storage { client, hash, key } => {
                match client.backend().storage_async(permits, &hash, None, key.0).await {
                    Ok(value) => write_storage_value(value.as_deref(), limit, &mut output),
                    Err(error) => Err(crate::rpc::state_error(Error::Client(error))),
                }
            }
            Self::RuntimeVersion { client, hash } => {
                match client.backend().state_code_async(permits, &hash).await {
                    Ok(code) => write_runtime_version(&code.version.0, &mut output),
                    Err(error) => Err(crate::rpc::client_error(*error)),
                }
            }
            Self::List(work) => {
                return blocking(permits, move || {
                    let result = work(&mut output);
                    (output, result)
                })
                .await;
            }
        };
        (output, result)
    }
}

// Match the SDK's chain backend before it calls the client.
fn block_number_error(value: &NumberOrHex) -> RpcError {
    RpcError::Chain(chain::error::Error::Other(format!(
        "`{value:?}` > u32::MAX, the max block number is u32."
    )))
}

async fn blocking<F: FnOnce() -> (Vec<u8>, Result<(), RpcError>) + Send + 'static>(
    permits: Permits,
    work: F,
) -> (Vec<u8>, Result<(), RpcError>) {
    // reason: the SDK returns an internal error if a blocking callback panics.
    match tokio::task::spawn_blocking(move || {
        let _permits_guard = permits;
        work()
    })
    .await
    {
        Ok(answer) => answer,
        Err(_) => (
            Vec::new(),
            Err(RpcError::Refuse(Box::new(jsonrpsee::types::ErrorObjectOwned::from(
                jsonrpsee::types::ErrorCode::InternalError,
            )))),
        ),
    }
}

fn write_runtime_version(
    version: &sp_version::RuntimeVersion,
    output: &mut Vec<u8>,
) -> Result<(), RpcError> {
    serde_json::to_writer(output, version).map_err(|error| {
        crate::rpc::client_error(sp_blockchain::Error::Backend(shukuzo_core::error::report(&error)))
    })
}

/// Checks the exact encoded response size before allocating or hex-encoding `value`.
fn write_storage_value(
    value: Option<&[u8]>,
    limit: usize,
    output: &mut Vec<u8>,
) -> Result<(), RpcError> {
    match value {
        Some(value) => {
            // `"0x"` (3) + 2 hex digits per byte + closing `"` (1) + envelope `}` (1) = 2 * len + 5.
            let Some(needed) = value.len().checked_mul(2).and_then(|hex| hex.checked_add(5)) else {
                return Err(RpcError::Exceeded { maximum: limit });
            };
            if output.len().saturating_add(needed) > limit {
                return Err(RpcError::Exceeded { maximum: limit });
            }
            output.reserve_exact(needed);
            bytes(value, output);
        }
        None => output.extend_from_slice(b"null"),
    }
    Ok(())
}

/// The optional block hash a call names, as its only param.
fn hash(params: &Params<'_>) -> Result<Option<H256>, RpcError> {
    let named = crate::rpc::parameters(params, |sequence| {
        Ok(HashParams { hash: sequence.optional_next().map_err(Box::new)? })
    })?;
    Ok(named.hash)
}

#[derive(Deserialize)]
struct BlockHashParams {
    hash: Option<ListOrValue<NumberOrHex>>,
}

#[derive(Deserialize)]
struct StorageParams {
    key: StorageKey,
    hash: Option<H256>,
}

fn parse_block_hash_params(
    params: &Params<'_>,
) -> Result<Option<ListOrValue<NumberOrHex>>, RpcError> {
    Ok(crate::rpc::parameters(params, |sequence| {
        Ok(BlockHashParams { hash: sequence.optional_next().map_err(Box::new)? })
    })?
    .hash)
}

fn parse_storage_params(params: &Params<'_>) -> Result<StorageParams, RpcError> {
    Ok(crate::rpc::parameters(params, |sequence| {
        Ok(StorageParams {
            key: sequence.next().map_err(Box::new)?,
            hash: sequence.optional_next().map_err(Box::new)?,
        })
    })?)
}

/// Block hashes as a JSON array, stopping once `output` reaches `limit`.
fn block_list(
    client: &RemoteClient,
    list: Vec<NumberOrHex>,
    limit: usize,
    output: &mut Vec<u8>,
) -> Result<(), RpcError> {
    output.push(b'[');
    for (index, value) in list.into_iter().enumerate() {
        if output.len() >= limit {
            return Ok(());
        }
        let height = u32::try_from(value).map_err(|_error| block_number_error(&value))?;
        let hash = client.hash(height).map_err(crate::rpc::read_block)?;
        if index > 0 {
            output.push(b',');
        }
        block(hash.as_ref(), output);
    }
    output.push(b']');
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
            assert_eq!(
                String::from_utf8(written).unwrap(),
                serde_json::to_string(&header).unwrap(),
                "{header:?}"
            );
        }
    }

    #[test]
    fn oversized_storage_value_is_rejected_before_hex_encoding() {
        let oversized = vec![0xAB; 2 << 20];
        let limit = 4096;
        let mut output = Vec::from(br#"{"jsonrpc":"2.0","id":1,"result":"#);
        let initial_cap = output.capacity();
        let error = write_storage_value(Some(&oversized), limit, &mut output).unwrap_err();
        assert!(matches!(error, RpcError::Exceeded { maximum } if maximum == limit));
        assert_eq!(
            output.capacity(),
            initial_cap,
            "oversized storage value must not allocate hex buffer before rejecting"
        );
    }
}
