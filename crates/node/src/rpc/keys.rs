//! The SDK's key-enumeration methods, `state_getKeys`, `state_getPairs`, `state_getKeysPaged`,
//! `childstate_getKeys` and `childstate_getKeysPaged`, declared as the SDK declares them
//! (`substrate/client/rpc-api/src/state/mod.rs:41-68`, `child_state/mod.rs:29-51`) with its
//! safety checks and page bound (`substrate/client/rpc/src/state/mod.rs:45`, `:220-240`), and
//! answered over the state's own iterator. A read that fails ends the call with its error: the
//! SDK's `KeysIter` and `PairsIter` end the iteration at it instead
//! (`substrate/client/api/src/backend.rs:369`, `:391-394`), so its handlers answer the keys read
//! before the failure as the complete list.

use crate::rpc::answer::{Blocking, Writer};
use crate::rpc::{RpcError, state_error};
use crate::service::Client;
use jsonrpsee::core::RpcResult;
use jsonrpsee::types::{ErrorObjectOwned, Params};
use jsonrpsee::{Extensions, RpcModule};
use sc_client_api::HeaderBackend as _;
use sc_rpc_api::state::Error;
use serde::Deserialize;
use shukuzo_store::{BlockTrie, FlatStorage};
use sp_core::H256;
use sp_core::storage::StorageKey;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend, IterArgs};
use sp_storage::{ChildInfo, ChildType, PrefixedStorageKey};
use std::sync::Arc;

/// The SDK's `STORAGE_KEYS_PAGED_MAX_COUNT` (`substrate/client/rpc/src/state/mod.rs:45`).
const PAGE: u32 = 1000;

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
    client: Arc<Client>,
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct KeysParams {
    prefix: StorageKey,
    hash: Option<H256>,
}

impl TryFrom<Params<'_>> for KeysParams {
    type Error = ErrorObjectOwned;

    fn try_from(params: Params<'_>) -> RpcResult<Self> {
        if params.is_object() {
            return params.parse();
        }
        let mut sequence = params.sequence();
        Ok(Self { prefix: sequence.next()?, hash: sequence.optional_next()? })
    }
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

impl TryFrom<Params<'_>> for PagedParams {
    type Error = ErrorObjectOwned;

    fn try_from(params: Params<'_>) -> RpcResult<Self> {
        if params.is_object() {
            return params.parse();
        }
        let mut sequence = params.sequence();
        Ok(Self {
            prefix: sequence.optional_next()?,
            count: sequence.next()?,
            start_key: sequence.optional_next()?,
            hash: sequence.optional_next()?,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct ChildKeysParams {
    #[serde(alias = "childStorageKey")]
    child_storage_key: PrefixedStorageKey,
    prefix: StorageKey,
    hash: Option<H256>,
}

impl TryFrom<Params<'_>> for ChildKeysParams {
    type Error = ErrorObjectOwned;

    fn try_from(params: Params<'_>) -> RpcResult<Self> {
        if params.is_object() {
            return params.parse();
        }
        let mut sequence = params.sequence();
        Ok(Self {
            child_storage_key: sequence.next()?,
            prefix: sequence.next()?,
            hash: sequence.optional_next()?,
        })
    }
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

impl TryFrom<Params<'_>> for ChildPagedParams {
    type Error = ErrorObjectOwned;

    fn try_from(params: Params<'_>) -> RpcResult<Self> {
        if params.is_object() {
            return params.parse();
        }
        let mut sequence = params.sequence();
        Ok(Self {
            child_storage_key: sequence.next()?,
            prefix: sequence.optional_next()?,
            count: sequence.next()?,
            start_key: sequence.optional_next()?,
            hash: sequence.optional_next()?,
        })
    }
}

struct Listing {
    child: Option<ChildInfo>,
    prefix: Option<StorageKey>,
    start: Option<StorageKey>,
    count: Option<u32>,
    hash: Option<H256>,
}

impl TryFrom<(Method, Params<'_>)> for Listing {
    type Error = ErrorObjectOwned;

    fn try_from(input: (Method, Params<'_>)) -> RpcResult<Self> {
        let (method, params) = input;
        match method {
            Method::Keys | Method::Pairs => {
                let params = KeysParams::try_from(params)?;
                Ok(Self {
                    child: None,
                    prefix: Some(params.prefix),
                    start: None,
                    count: None,
                    hash: params.hash,
                })
            }
            Method::KeysPaged => {
                let params = PagedParams::try_from(params)?;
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
                let params = ChildKeysParams::try_from(params)?;
                Ok(Self {
                    child: Some(child(&params.child_storage_key)?),
                    prefix: Some(params.prefix),
                    start: None,
                    count: None,
                    hash: params.hash,
                })
            }
            Method::ChildKeysPaged => {
                let params = ChildPagedParams::try_from(params)?;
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
    state_error(Error::Client(Box::new(error)))
}

fn backend_error(error: <BlockTrie<FlatStorage> as Backend<BlakeTwo256>>::Error) -> RpcError {
    client_error(sp_blockchain::Error::from_state(Box::new(error)))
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
        return Err(state_error(Error::InvalidCount { value: count, max: PAGE }));
    }
    Ok(count)
}

impl Keys {
    pub(crate) const fn new(client: Arc<Client>) -> Self {
        Self { client }
    }

    pub(crate) fn into_rpc(self) -> RpcModule<()> {
        let keys = Arc::new(self);
        let mut module = RpcModule::new(());
        for (name, alias, method) in [
            ("state_getKeys", None, Method::Keys),
            ("state_getPairs", None, Method::Pairs),
            ("state_getKeysPaged", Some("state_getKeysPagedAt"), Method::KeysPaged),
            ("childstate_getKeys", None, Method::ChildKeys),
            ("childstate_getKeysPaged", Some("childstate_getKeysPagedAt"), Method::ChildKeysPaged),
        ] {
            let keys = Arc::clone(&keys);
            let mut registered = RpcModule::try_from(Blocking {
                name,
                producer: Arc::new(move |params, extensions, writer| {
                    keys.write(method, params, extensions, writer)
                }),
            })
            .expect("the key method names are distinct");
            if let Some(alias) = alias {
                registered
                    .register_alias(alias, name)
                    .expect("the key method aliases are distinct");
            }
            crate::rpc::replace(&mut module, registered)
                .expect("the key method names are distinct");
        }
        module
    }

    fn state(&self, hash: Option<&H256>) -> Result<BlockTrie<FlatStorage>, RpcError> {
        let block = match hash {
            Some(hash) => *hash,
            None => self.client.info().best_hash,
        };
        self.client.state_at(block).map_err(client_error)
    }

    pub(crate) fn write(
        &self,
        method: Method,
        params: Params<'_>,
        extensions: &Extensions,
        writer: &mut Writer<&[Extensions]>,
    ) -> Result<(), RpcError> {
        let listing = Listing::try_from((method, params)).map_err(Box::new)?;
        if matches!(method, Method::Pairs) {
            sc_rpc_api::check_if_safe(extensions)
                .map_err(|error| state_error(Error::from(error)))?;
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
                for (index, pair) in state.pairs(args).map_err(backend_error)?.enumerate() {
                    let (key, value) = pair.map_err(backend_error)?;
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
                    Some(count) => usize::try_from(count).unwrap_or(usize::MAX),
                    None => usize::MAX,
                };
                for (index, key) in state.keys(args).map_err(backend_error)?.take(count).enumerate()
                {
                    let key = key.map_err(backend_error)?;
                    if index > 0 {
                        writer.append(b",")?;
                    }
                    writer.bytes(&key)?;
                }
            }
        }
        writer.append(b"]")
    }
}
