//! The point entries: `chain_getHeader`, `chain_getBlockHash`/`chain_getHead`,
//! `state_getStorage`/`state_getStorageAt` and `state_getRuntimeVersion`/`chain_getRuntimeVersion`,
//! the one implementation of each, answered below jsonrpsee's method wrapper. Each parses its
//! params as the SDK's generated code does (`jsonrpsee-proc-macros` 0.24.11
//! `render_server.rs:374-395`), positional or named, reads through the SDK's own chain
//! implementation or, for storage, the store's value read, and writes its JSON result in place, as
//! the SDK's serde prints it.

use std::io::Write as _;
use std::sync::Arc;

use jsonrpsee::types::Params;
use parity_scale_codec::{Encode as _, Output};
use sc_client_api::{CallExecutor as _, ExecutorProvider as _};
use sc_rpc_api::chain::ChainApiServer;
use sc_rpc_api::state::Error;
use serde::Deserialize;
use shukuzo_core::block::{Block, Header};
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use sp_core::storage::StorageKey;
use sp_rpc::list::ListOrValue;
use sp_rpc::number::NumberOrHex;
use sp_runtime::generic::DigestItem;

use crate::boundary::BoundaryError;
use crate::boundary::wire::StateGetRequest;
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::server::{Entries, Entry, Point};
use crate::rpc::{HashParams, RpcError};

/// The entries over the SDK's chain implementation and `RemoteClient` over the boundary.
pub(crate) fn entries(
    chain: Arc<sc_rpc::chain::Chain<Block, RemoteClient>>,
    client: Arc<RemoteClient>,
) -> Entries {
    let block_hash = block_hash(Arc::clone(&chain));
    let storage = storage(Arc::clone(&client));
    let runtime_version = runtime_version(client);
    vec![
        ("chain_getHeader", Entry::Point(header(chain))),
        ("chain_getBlockHash", Entry::Point(Arc::clone(&block_hash))),
        ("chain_getHead", Entry::Point(block_hash)),
        ("state_getStorage", Entry::Point(Arc::clone(&storage))),
        ("state_getStorageAt", Entry::Point(storage)),
        ("state_getRuntimeVersion", Entry::Point(Arc::clone(&runtime_version))),
        ("chain_getRuntimeVersion", Entry::Point(runtime_version)),
    ]
}

/// The version of the code selected as in the SDK's code provider (`code_provider.rs:96-133`).
fn runtime_version(client: Arc<RemoteClient>) -> Point {
    Arc::new(move |params, output, _| {
        let hash = match hash(&params)? {
            Some(hash) => hash,
            None => client.info().best_hash,
        };
        let version = client.executor().runtime_version(hash).map_err(crate::rpc::client_error)?;
        serde_json::to_writer(output, &version).map_err(|error| {
            crate::rpc::client_error(sp_blockchain::Error::Backend(shukuzo_core::error::report(
                &error,
            )))
        })
    })
}

/// `chain_getHeader` over `chain`.
fn header(chain: Arc<sc_rpc::chain::Chain<Block, RemoteClient>>) -> Point {
    Arc::new(move |params, output, _| {
        match ChainApiServer::header(&*chain, hash(&params)?)? {
            Some(found) => header_json(&found, output),
            None => output.extend_from_slice(b"null"),
        }
        Ok(())
    })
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

/// `chain_getBlockHash` over `chain`. A list of numbers is one lookup per element, bounded only
/// by the request size, so the server runs such a call on the blocking pool
/// (`server::call::listed`), as the SDK's blocking registration runs every call.
fn block_hash(chain: Arc<sc_rpc::chain::Chain<Block, RemoteClient>>) -> Point {
    Arc::new(move |params, output, limit| {
        let number = crate::rpc::parameters(&params, |sequence| {
            Ok(BlockHashParams { hash: sequence.optional_next().map_err(Box::new)? })
        })?
        .hash;
        match ChainApiServer::block_hash(&*chain, number)? {
            ListOrValue::Value(hash) => block(hash.as_ref(), output),
            ListOrValue::List(hashes) => block_list(hashes, limit, output),
        }
        Ok(())
    })
}

/// Block hashes as a JSON array, stopping once `output` reaches `limit`.
fn block_list(hashes: Vec<Option<H256>>, limit: usize, output: &mut Vec<u8>) {
    output.push(b'[');
    for (index, hash) in hashes.into_iter().enumerate() {
        if output.len() >= limit {
            return;
        }
        if index > 0 {
            output.push(b',');
        }
        block(hash.as_ref(), output);
    }
    output.push(b']');
}

/// `state_getStorage` as sc-rpc's `FullState::storage` answers it (`state_full.rs:246-254`):
/// the value at the block named, or at `client`'s best, read over the boundary.
fn storage(client: Arc<RemoteClient>) -> Point {
    Arc::new(move |params, output, limit| {
        let StorageParams { key, hash } = crate::rpc::parameters(&params, |sequence| {
            Ok(StorageParams {
                key: sequence.next().map_err(Box::new)?,
                hash: sequence.optional_next().map_err(Box::new)?,
            })
        })?;
        let hash = match hash {
            Some(hash) => hash,
            None => client.info().best_hash,
        };
        let value = client
            .backend()
            .boundary()
            .call(StateGetRequest { block: hash, child: None, key: key.0 })
            .map_err(|error| {
                crate::rpc::state_error(Error::Client(Box::new(
                    BoundaryError::into_blockchain_error(error),
                )))
            })?;
        match value {
            Some(value) => {
                // reason: reserve the exact hex string and closing brace so pushing them never
                // doubles a multi-megabyte storage answer's buffer before it is charged.
                if let Some(needed) = value.len().checked_mul(2).and_then(|hex| hex.checked_add(5))
                    && output.len().saturating_add(needed) <= limit
                {
                    output.reserve_exact(needed);
                }
                bytes(&value, output);
            }
            None => output.extend_from_slice(b"null"),
        }
        Ok(())
    })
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
fn header_json(header: &Header, output: &mut Vec<u8>) {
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
}
