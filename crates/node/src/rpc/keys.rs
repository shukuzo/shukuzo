//! The SDK's key-enumeration methods, `state_getKeys`, `state_getPairs`, `state_getKeysPaged`,
//! `childstate_getKeys` and `childstate_getKeysPaged`, and `state_getStorageSize`, which adds up the
//! values under a prefix, with the methods that answer a list of keys, `state_getReadProof`,
//! `state_getChildReadProof` and `childstate_getStorageEntries`, declared as the SDK declares them
//! (`substrate/client/rpc-api/src/state/mod.rs:41-68`, `child_state/mod.rs:29-51`) with its
//! safety checks and page bound (`substrate/client/rpc/src/state/mod.rs:45`, `:220-240`), and
//! answered over the state's own iterator. A read that fails ends the call with its error: the
//! SDK's `KeysIter` and `PairsIter` end the iteration at it instead
//! (`substrate/client/api/src/backend.rs:369`, `:391-394`), so its handlers answer the keys read
//! before the failure as the complete list.

use core::time::Duration;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::Extensions;
use jsonrpsee::types::Params;
use sc_client_api::backend::TrieCacheContext;
use sc_client_api::{Backend as _, HeaderBackend as _, StorageProvider as _};
use sc_rpc_api::state::Error;
use serde::Deserialize;
use sp_core::H256;
use sp_core::storage::StorageKey;
use sp_state_machine::{Backend as _, IterArgs};
use sp_storage::{ChildInfo, ChildType, PrefixedStorageKey};

use crate::boundary::wire::{StateProofRequest, StateSizeRequest};
use crate::rpc::RpcError;
use crate::rpc::answer::{Allocation, Producer, Response, Writer};
use crate::rpc::remote::backend::{self, RemoteTrie};
use crate::rpc::remote::client::{self, RemoteClient};
use crate::rpc::server::{Entries, Entry};

/// The SDK's `STORAGE_KEYS_PAGED_MAX_COUNT` (`substrate/client/rpc/src/state/mod.rs:45`).
pub(crate) const PAGE: u32 = 1000;

/// The SDK's `MAXIMUM_SAFE_RPC_CALL_TIMEOUT` (`substrate/client/rpc/src/state/state_full.rs:56`).
const SAFE_CALL: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
pub(crate) enum Method {
    Keys,
    Pairs,
    KeysPaged,
    ChildKeys,
    ChildKeysPaged,
}

/// The key-enumeration methods over `client`'s states.
pub(crate) struct Keys {
    client: Arc<RemoteClient>,
    clock: fn() -> Instant,
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct KeysParams {
    prefix: StorageKey,
    hash: Option<H256>,
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct PagedParams {
    prefix: Option<StorageKey>,
    count: u32,
    #[serde(alias = "startKey")]
    start_key: Option<StorageKey>,
    hash: Option<H256>,
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct ChildKeysParams {
    #[serde(alias = "childStorageKey")]
    child_storage_key: PrefixedStorageKey,
    prefix: StorageKey,
    hash: Option<H256>,
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct ChildPagedParams {
    #[serde(alias = "childStorageKey")]
    child_storage_key: PrefixedStorageKey,
    prefix: Option<StorageKey>,
    count: u32,
    #[serde(alias = "startKey")]
    start_key: Option<StorageKey>,
    hash: Option<H256>,
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct SizeParams {
    key: StorageKey,
    hash: Option<H256>,
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct ProofParams {
    keys: Vec<StorageKey>,
    hash: Option<H256>,
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct ChildListParams {
    #[serde(alias = "childStorageKey")]
    child_storage_key: PrefixedStorageKey,
    keys: Vec<StorageKey>,
    hash: Option<H256>,
}

impl ChildListParams {
    fn parse(params: &Params<'_>) -> Result<Self, RpcError> {
        let params = crate::rpc::parameters(params, |sequence| {
            Ok(Self {
                child_storage_key: sequence.next().map_err(Box::new)?,
                keys: sequence.next().map_err(Box::new)?,
                hash: sequence.optional_next().map_err(Box::new)?,
            })
        })?;
        Ok(params)
    }
}

/// The most one listed key takes beside its own bytes: its place in the old and the new list, and
/// the allocator's header and rounding.
const KEY_BYTES: usize = 3 * size_of::<StorageKey>() + 2 * size_of::<usize>();

/// The most that the keys listed in `params` can take: each opens the list or follows a comma, and
/// has a byte for two digits.
pub(crate) fn listed_bytes(params: &str) -> usize {
    let keys = 1 + params.bytes().filter(|byte| *byte == b',').count();
    keys * KEY_BYTES + params.len() / 2
}

/// Charges the most that the keys listed in `params` can take.
pub(crate) fn charge_listed(
    params: &Params<'_>,
    extensions: &Extensions,
) -> Result<Allocation, RpcError> {
    Allocation::listed(extensions, listed_bytes(params.as_str().unwrap_or("")))
}

/// What a node of a proof takes beside its bytes: its place in the ordered set, and the
/// allocator's header and rounding.
const NODE_BYTES: usize = 2 * size_of::<Vec<u8>>() + 2 * size_of::<usize>();

struct Listing {
    child: Option<ChildInfo>,
    prefix: Option<StorageKey>,
    start: Option<StorageKey>,
    count: Option<u32>,
    hash: Option<H256>,
}

impl Listing {
    fn parse(method: Method, params: &Params<'_>) -> Result<Self, RpcError> {
        match method {
            Method::Keys | Method::Pairs => {
                let params = crate::rpc::parameters(params, |sequence| {
                    Ok(KeysParams {
                        prefix: sequence.next().map_err(Box::new)?,
                        hash: sequence.optional_next().map_err(Box::new)?,
                    })
                })?;
                Ok(Self {
                    child: None,
                    prefix: Some(params.prefix),
                    start: None,
                    count: None,
                    hash: params.hash,
                })
            }
            Method::KeysPaged => {
                let params = crate::rpc::parameters(params, |sequence| {
                    Ok(PagedParams {
                        prefix: sequence.optional_next().map_err(Box::new)?,
                        count: sequence.next().map_err(Box::new)?,
                        start_key: sequence.optional_next().map_err(Box::new)?,
                        hash: sequence.optional_next().map_err(Box::new)?,
                    })
                })?;
                let count = paged(params.count)?;
                Ok(Self {
                    child: None,
                    prefix: params.prefix,
                    start: params.start_key,
                    count: Some(count),
                    hash: params.hash,
                })
            }
            Method::ChildKeys => {
                let params = crate::rpc::parameters(params, |sequence| {
                    Ok(ChildKeysParams {
                        child_storage_key: sequence.next().map_err(Box::new)?,
                        prefix: sequence.next().map_err(Box::new)?,
                        hash: sequence.optional_next().map_err(Box::new)?,
                    })
                })?;
                Ok(Self {
                    child: Some(child(&params.child_storage_key)?),
                    prefix: Some(params.prefix),
                    start: None,
                    count: None,
                    hash: params.hash,
                })
            }
            Method::ChildKeysPaged => {
                let params = crate::rpc::parameters(params, |sequence| {
                    Ok(ChildPagedParams {
                        child_storage_key: sequence.next().map_err(Box::new)?,
                        prefix: sequence.optional_next().map_err(Box::new)?,
                        count: sequence.next().map_err(Box::new)?,
                        start_key: sequence.optional_next().map_err(Box::new)?,
                        hash: sequence.optional_next().map_err(Box::new)?,
                    })
                })?;
                Ok(Self {
                    child: Some(child(&params.child_storage_key)?),
                    prefix: params.prefix,
                    start: params.start_key,
                    count: Some(params.count),
                    hash: params.hash,
                })
            }
        }
    }
}

fn client_error(error: sp_blockchain::Error) -> RpcError {
    crate::rpc::state_error(Error::Client(Box::new(error)))
}

/// The SDK child state's child of `key` (`substrate/client/rpc/src/state/state_full.rs:518-524`).
fn child(key: &PrefixedStorageKey) -> Result<ChildInfo, RpcError> {
    match ChildType::from_prefixed_key(key) {
        Some((ChildType::ParentKeyId, key)) => Ok(ChildInfo::new_default(key)),
        None => Err(client_error(sp_blockchain::Error::InvalidChildStorageKey)),
    }
}

fn paged(count: u32) -> Result<u32, RpcError> {
    if count > PAGE {
        return Err(crate::rpc::state_error(Error::InvalidCount { value: count, max: PAGE }));
    }
    Ok(count)
}

impl Keys {
    pub(crate) const fn new(client: Arc<RemoteClient>, clock: fn() -> Instant) -> Self {
        Self { client, clock }
    }

    pub(crate) fn write(
        &self,
        method: Method,
        params: &Params<'_>,
        extensions: &Extensions,
        writer: &mut Writer<&[Extensions]>,
    ) -> Result<(), RpcError> {
        let listing = Listing::parse(method, params)?;
        if matches!(method, Method::Pairs) {
            sc_rpc_api::check_if_safe(extensions)
                .map_err(|error| crate::rpc::state_error(Error::from(error)))?;
        }
        let state = self.state(listing.hash.as_ref())?;
        let mut args = IterArgs::default();
        args.child_info = listing.child;
        args.prefix = listing.prefix.as_ref().map(|prefix| prefix.0.as_slice());
        args.start_at = listing.start.as_ref().map(|start| start.0.as_slice());
        args.start_at_exclusive = true;
        writer.append(b"[")?;
        match method {
            Method::Pairs => {
                for (index, pair) in state.pairs(args).map_err(client_error)?.enumerate() {
                    let (key, value) = pair.map_err(client_error)?;
                    if index > 0 {
                        writer.append(b",")?;
                    }
                    writer.append(b"[")?;
                    writer.bytes(&key)?;
                    writer.append(b",")?;
                    writer.bytes(&value)?;
                    writer.append(b"]")?;
                }
            }
            Method::Keys | Method::KeysPaged | Method::ChildKeys | Method::ChildKeysPaged => {
                let count = match listing.count {
                    Some(count) => crate::cast::widen_u32_to_usize(count),
                    None => usize::MAX,
                };
                for (index, key) in state.keys(args).map_err(client_error)?.take(count).enumerate()
                {
                    let key = key.map_err(client_error)?;
                    if index > 0 {
                        writer.append(b",")?;
                    }
                    writer.bytes(&key)?;
                }
            }
        }
        writer.append(b"]")
    }

    /// The key methods, each alias under its own name.
    pub(crate) fn entries(self) -> Entries {
        let keys = Arc::new(self);
        let mut entries = Vec::new();
        for (names, method) in [
            (&["state_getKeys"][..], Method::Keys),
            (&["state_getPairs"], Method::Pairs),
            (&["state_getKeysPaged", "state_getKeysPagedAt"], Method::KeysPaged),
            (&["childstate_getKeys"], Method::ChildKeys),
            (&["childstate_getKeysPaged", "childstate_getKeysPagedAt"], Method::ChildKeysPaged),
        ] {
            let keys = Arc::clone(&keys);
            let producer: Arc<Producer> = Arc::new(move |params, extensions, writer| {
                keys.write(method, &params, extensions, writer)
            });
            entries.extend(names.iter().map(|name| (*name, Entry::Native(Arc::clone(&producer)))));
        }
        let sizes = Arc::clone(&keys);
        let size: Arc<Producer> =
            Arc::new(move |params, extensions, writer| sizes.size(&params, extensions, writer));
        for name in ["state_getStorageSize", "state_getStorageSizeAt"] {
            entries.push((name, Entry::Native(Arc::clone(&size))));
        }
        let state = Arc::clone(&keys);
        let proof: Arc<Producer> = Arc::new(move |params, extensions, writer| {
            let listed_guard = charge_listed(&params, extensions)?;
            let ProofParams { keys: listed, hash } = crate::rpc::parameters(&params, |sequence| {
                Ok(ProofParams {
                    keys: sequence.next().map_err(Box::new)?,
                    hash: sequence.optional_next().map_err(Box::new)?,
                })
            })?;
            state.prove(None, listed, listed_guard, hash.as_ref(), extensions, writer)
        });
        let children = Arc::clone(&keys);
        let child_proof: Arc<Producer> = Arc::new(move |params, extensions, writer| {
            let listed_guard = charge_listed(&params, extensions)?;
            let ChildListParams { child_storage_key, keys: listed, hash } =
                ChildListParams::parse(&params)?;
            let child = child(&child_storage_key)?;
            children.prove(Some(&child), listed, listed_guard, hash.as_ref(), extensions, writer)
        });
        let values: Arc<Producer> = Arc::new(move |params, extensions, writer| {
            let listed_guard = charge_listed(&params, extensions)?;
            keys.child_values(ChildListParams::parse(&params)?, listed_guard, writer)
        });
        entries.extend([
            ("state_getReadProof", Entry::Native(proof)),
            ("state_getChildReadProof", Entry::Native(child_proof)),
            ("childstate_getStorageEntries", Entry::Native(values)),
        ]);
        entries
    }

    /// The nodes that prove `listed`, each once and in the order of their bytes, as the SDK's
    /// `StorageProof` keeps them.
    fn prove(
        &self,
        child: Option<&ChildInfo>,
        mut listed: Vec<StorageKey>,
        listed_guard: Allocation,
        hash: Option<&H256>,
        extensions: &Extensions,
        writer: &mut Writer<&[Extensions]>,
    ) -> Result<(), RpcError> {
        let block = self.block(hash);
        let limit = Response::of(extensions).limit();
        listed.sort_unstable();
        listed.dedup();
        let mut nodes = BTreeSet::new();
        let mut held = Allocation::held(extensions, 0)?;
        let mut length = br#"{"at":"0x","proof":[]}"#.len() + 2 * H256::len_bytes();
        backend::batches(
            &listed,
            |key| key.0.as_slice(),
            |keys| {
                if !writer.is_awaited() {
                    return Ok(Err(RpcError::Busy));
                }
                let read = self.client.backend().boundary().call(StateProofRequest {
                    block,
                    child: child.map(|child| Vec::from(child.storage_key())),
                    keys: keys.iter().map(|key| key.0.clone()).collect(),
                })?;
                let mut bytes = 0;
                for node in read {
                    let size = node.len();
                    if nodes.insert(node) {
                        length += usize::from(nodes.len() > 1) + r#""0x""#.len() + 2 * size;
                        bytes += size + NODE_BYTES;
                    }
                }
                if !limit.fits(length) {
                    return Ok(Err(RpcError::Exceeded { maximum: limit.maximum() }));
                }
                Ok(held.hold(extensions, bytes))
            },
        )
        .map_err(|error| crate::rpc::boundary_state_error(&error))??;
        drop((listed, listed_guard));
        // The brace that ends the response follows the result.
        writer.make_room(length + 1)?;
        writer.append(br#"{"at":"#)?;
        writer.bytes(block.as_bytes())?;
        writer.append(br#","proof":"#)?;
        writer.list(nodes, |writer, node| writer.bytes(&node))?;
        writer.append(b"}")
    }

    /// The value of each listed key of a child, in the order of the list.
    fn child_values(
        &self,
        params: ChildListParams,
        listed_guard: Allocation,
        writer: &mut Writer<&[Extensions]>,
    ) -> Result<(), RpcError> {
        let child = child(&params.child_storage_key)?;
        let block = self.block(params.hash.as_ref());
        writer.append(b"[")?;
        let (full, rest) = params.keys.as_chunks::<{ client::STORAGE_BATCH_CHUNK }>();
        for (batch, keys) in full.iter().map(<[_; _]>::as_slice).chain([rest]).enumerate() {
            let values = self
                .client
                .backend()
                .storage_batch_sync(&block, Some(child.storage_key()), keys, &|| {
                    !writer.is_awaited()
                })
                .map_err(|error| crate::rpc::boundary_state_error(&error))?
                .ok_or(RpcError::Busy)?;
            for (index, value) in values.iter().enumerate() {
                if batch + index > 0 {
                    writer.append(b",")?;
                }
                match value {
                    Some(value) => writer.bytes(value)?,
                    None => writer.append(b"null")?,
                }
            }
        }
        drop((params, listed_guard));
        writer.append(b"]")
    }

    /// The length of the value at the key, or of all values under it as a prefix.
    fn size(
        &self,
        params: &Params<'_>,
        extensions: &Extensions,
        writer: &mut Writer<&[Extensions]>,
    ) -> Result<(), RpcError> {
        let SizeParams { key, hash } = crate::rpc::parameters(params, |sequence| {
            Ok(SizeParams {
                key: sequence.next().map_err(Box::new)?,
                hash: sequence.optional_next().map_err(Box::new)?,
            })
        })?;
        let started = (self.clock)();
        let safe = sc_rpc_api::check_if_safe(extensions).is_err();
        let block = self.block(hash.as_ref());
        if let Some(value) = self.client.storage(block, &key).map_err(client_error)? {
            return writer.value(&value.0.len());
        }
        let mut total: u64 = 0;
        let mut start = Some(Vec::new());
        // Bound: one step per page of the rows under the prefix.
        while let Some(key_at) = start {
            if !writer.is_awaited() {
                return Err(RpcError::Busy);
            }
            let step = StateSizeRequest { block, prefix: key.0.clone(), start: key_at };
            let step = self
                .client
                .backend()
                .boundary()
                .call(step)
                .map_err(|error| client_error(error.into_blockchain_error()))?;
            total += step.bytes;
            start = step.next;
            if safe && (self.clock)().saturating_duration_since(started) > SAFE_CALL {
                return Err(crate::rpc::state_error(Error::Client(Box::from(
                    "task has been running too long",
                ))));
            }
        }
        let answer = if total > 0 { Some(total) } else { None };
        writer.value(&answer)
    }

    fn state(&self, hash: Option<&H256>) -> Result<RemoteTrie, RpcError> {
        let block = self.block(hash);
        self.client.backend().state_at(block, TrieCacheContext::Untrusted).map_err(client_error)
    }

    fn block(&self, hash: Option<&H256>) -> H256 {
        match hash {
            Some(hash) => *hash,
            None => self.client.info().best_hash,
        }
    }
}
