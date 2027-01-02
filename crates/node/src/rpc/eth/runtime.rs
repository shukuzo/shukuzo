use core::fmt::Display;
use std::sync::Arc;

use frame_metadata::RuntimeMetadataPrefixed;
use jsonrpsee::types::ErrorObjectOwned;
use parity_scale_codec::DecodeAll;
use sc_client_api::ExecutorProvider as _;
use shukuzo_core::memory::Charge;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, Ext, OverlayedChanges};

use crate::rpc::answer::Response;
use crate::rpc::remote::backend::RemoteTrie;
use crate::rpc::remote::executor::ResolvedCode;
use crate::rpc::{RpcError, RuntimeCalls};

pub(crate) fn error<Message: Display>(message: Message) -> RpcError {
    RpcError::Refuse(Box::new(ErrorObjectOwned::owned(-32603, format!("{message}"), None::<()>)))
}

/// Every operation of the request reads the same state, including the writes made by pending
/// extrinsics. The database is never a destination for this overlay.
pub(crate) struct Execution<'calls> {
    calls: &'calls RuntimeCalls,
    block: H256,
    state: RemoteTrie,
    resolved: ResolvedCode,
    changes: OverlayedChanges<BlakeTwo256>,
    response: Option<Response>,
    // Keep the charge through the drop of the overlay that owns the allocation.
    override_input: Charge,
}

impl<'calls> Execution<'calls> {
    pub(crate) fn try_new(
        calls: &'calls RuntimeCalls,
        block: &H256,
        response: Option<Response>,
    ) -> Result<Self, RpcError> {
        let resolved =
            calls.client.executor().resolve_code(block).map_err(|source| error(*source))?;
        let state = calls.client.backend().trie(block, &resolved.code.root);
        Ok(Self {
            calls,
            block: *block,
            state,
            resolved,
            changes: OverlayedChanges::default(),
            response,
            override_input: Charge::default(),
        })
    }

    pub(crate) fn is_awaited(&self) -> bool {
        !shukuzo_executor::is_stopped() && self.response.as_ref().is_none_or(Response::is_awaited)
    }

    pub(crate) fn check_awaited(&self) -> Result<(), RpcError> {
        if self.is_awaited() { Ok(()) } else { Err(RpcError::Busy) }
    }

    pub(crate) const fn block(&self) -> H256 {
        self.block
    }

    pub(crate) const fn base_state(&self) -> &RemoteTrie {
        &self.state
    }

    pub(crate) fn api(&self, id: sp_version::ApiId) -> Option<u32> {
        self.resolved.code.version.0.api_version(&id)
    }

    pub(crate) fn metadata(&self) -> Result<Arc<RuntimeMetadataPrefixed>, RpcError> {
        self.calls
            .client
            .executor()
            .decoded_metadata(&self.block, &self.resolved)
            .map_err(|source| error(*source))
    }

    /// Whether the selected module exports `method`, read from the linked form.
    pub(crate) fn exports(&self, method: &str) -> bool {
        self.resolved.linked.exports(method)
    }

    pub(crate) fn changes(&mut self) -> &mut OverlayedChanges<BlakeTwo256> {
        &mut self.changes
    }

    pub(crate) fn retain_override_input(&mut self, charge: Charge) {
        self.override_input = charge;
    }

    /// Borrows the parent for iteration while writing to the overlay.
    pub(crate) fn override_state(
        &mut self,
    ) -> (&RemoteTrie, &mut OverlayedChanges<BlakeTwo256>, Option<&Response>) {
        (&self.state, &mut self.changes, self.response.as_ref())
    }

    pub(crate) fn execute<T: DecodeAll>(
        &mut self,
        method: &str,
        input: &[u8],
    ) -> Result<T, RpcError> {
        let Some(result) = self.if_present(method, input)? else {
            return Err(error(format!("runtime does not export {method}")));
        };
        Ok(result)
    }

    /// The executor distinguishes a missing historical export from a trap or a storage failure.
    pub(crate) fn if_present<T: DecodeAll>(
        &mut self,
        method: &str,
        input: &[u8],
    ) -> Result<Option<T>, RpcError> {
        self.check_awaited()?;
        if !self.resolved.linked.exports(method) {
            return Ok(None);
        }
        let mut extensions = self
            .calls
            .client
            .executor()
            .extensions_for(&self.block)
            .map_err(|source| error(*source))?;
        self.changes.enter_runtime().expect("one host entry into the runtime");
        let result = self.calls.client.executor().worker().call(
            &self.resolved.linked,
            // Frontier's client records a proof here only so the EVM runner can charge PoV gas,
            // proof size times GasLimitPovSizeRatio. Subtensor's runtimes set that ratio to 0,
            // so no result depends on a recorder.
            &mut Ext::new(&mut self.changes, &self.state, Some(&mut extensions)),
            method,
            input,
        );
        self.changes.exit_runtime().expect("the host exits the runtime it entered");
        let bytes = match result {
            Ok(bytes) => bytes,
            Err(failure) => {
                if let Some(blockchain_error) = self.state.take_blockchain_error() {
                    return Err(error(blockchain_error));
                }
                return Err(error(failure.sdk()));
            }
        };
        T::decode_all(&mut bytes.as_slice()).map(Some).map_err(error)
    }

    /// `key`'s value as the request's runtime calls read it: the overlay's write, else the state's.
    pub(crate) fn storage(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, RpcError> {
        match self.changes.storage(key) {
            Some(value) => Ok(value.map(Vec::from)),
            None => self.state.storage(key).map_err(error),
        }
    }

    /// An estimate probes several gas limits, each from the same unmodified initial state.
    pub(crate) fn discard<T, F: FnOnce(&mut Self) -> Result<T, RpcError>>(
        &mut self,
        action: F,
    ) -> Result<T, RpcError> {
        self.changes.start_transaction();
        let result = action(self);
        self.changes.rollback_transaction().expect("the simulation opened this transaction");
        result
    }
}
