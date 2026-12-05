use crate::rpc::{Captured, RpcError, RuntimeCalls};
use parity_scale_codec::DecodeAll;
use sc_client_api::ExecutorProvider as _;
use shukuzo_core::memory::Charge;
use shukuzo_store::code::Selection;
use sp_core::storage::well_known_keys::HEAP_PAGES;
use sp_core::traits::{CallContext, RuntimeCode, WrappedRuntimeCode};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, Ext, OverlayedChanges, TrieBackendBuilder};
use sp_trie::proof_size_extension::ProofSizeExt;
use std::borrow::Cow;

use core::fmt::Display;
use jsonrpsee::types::ErrorObjectOwned;

pub(crate) fn error(message: impl Display) -> RpcError {
    RpcError::Refuse(Box::new(ErrorObjectOwned::owned(-32603, format!("{message}"), None::<()>)))
}

/// Every operation of the request reads the same state, including trie proof recording and writes
/// made by pending extrinsics. The database is never a destination for this overlay.
pub(crate) struct Execution<'calls> {
    calls: &'calls RuntimeCalls,
    captured: Captured,
    changes: OverlayedChanges<BlakeTwo256>,
    // Keep the charge through the drop of the overlay that owns the allocation.
    override_input: Option<Charge>,
    selection: Selection,
    heap_pages: Option<u64>,
}

impl<'calls> Execution<'calls> {
    pub(crate) fn new(
        calls: &'calls RuntimeCalls,
        captured: Captured,
        context: CallContext,
    ) -> Result<Self, RpcError> {
        let state = &captured.state;
        let selection = state.execution_code(context).map_err(error)?;
        let heap_pages = state
            .storage(HEAP_PAGES)
            .map_err(error)?
            .map(|bytes| u64::decode_all(&mut bytes.as_slice()))
            .transpose()
            .map_err(error)?;
        Ok(Self {
            calls,
            captured,
            changes: OverlayedChanges::default(),
            override_input: None,
            selection,
            heap_pages,
        })
    }

    pub(crate) fn captured(&self) -> &Captured {
        &self.captured
    }

    pub(crate) fn changes(&mut self) -> &mut OverlayedChanges<BlakeTwo256> {
        &mut self.changes
    }

    pub(crate) fn selection(&self) -> &Selection {
        &self.selection
    }

    pub(crate) fn retain_override_input(&mut self, charge: Charge) {
        self.override_input = Some(charge);
    }

    pub(crate) fn override_input(&mut self) -> &mut Charge {
        self.override_input.as_mut().expect("overrides own their input reservation")
    }

    /// Borrows the parent for iteration while charging and writing to the overlay.
    pub(crate) fn override_state(
        &mut self,
    ) -> (&Captured, &mut OverlayedChanges<BlakeTwo256>, &mut Charge) {
        let charge = self.override_input.as_mut().expect("overrides own their input reservation");
        (&self.captured, &mut self.changes, charge)
    }

    pub(crate) fn api(&self, name: &[u8]) -> Option<u32> {
        let id = sp_core::hashing::blake2_64(name);
        self.selection.code().version().api_version(&id)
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
        let state = self.captured.state.as_trie_backend();
        let recorder = sp_trie::recorder::Recorder::<BlakeTwo256>::default();
        let backend = TrieBackendBuilder::wrap(state).with_recorder(recorder.clone()).build();
        let block = self.captured.block;
        let mut extensions =
            self.calls.client.execution_extensions().extensions(block, self.selection.at().0);
        extensions.register(ProofSizeExt::new(recorder));
        let code = self.selection.code();
        let runtime = RuntimeCode {
            code_fetcher: &WrappedRuntimeCode(Cow::Borrowed(code.blob())),
            hash: Vec::from(code.hash()),
            heap_pages: self.heap_pages,
        };
        self.changes.enter_runtime().expect("one host entry into the runtime");
        let result = self.calls.store.chain().executor().call_if_present(
            &mut Ext::new(&mut self.changes, &backend, Some(&mut extensions)),
            &runtime,
            method,
            input,
            self.selection.context(),
        );
        self.changes.exit_runtime().expect("the host exits the runtime it entered");
        result
            .map_err(error)?
            .map(|bytes| T::decode_all(&mut bytes.as_slice()).map_err(error))
            .transpose()
    }

    /// `key`'s value as the request's runtime calls read it: the overlay's write, else the state's.
    pub(crate) fn storage(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, RpcError> {
        match self.changes.storage(key) {
            Some(value) => Ok(value.map(Vec::from)),
            None => self.captured.state.storage(key).map_err(error),
        }
    }

    /// Whether the selected module exports `method`, read from the compiled module.
    pub(crate) fn exports(&mut self, method: &str) -> Result<bool, RpcError> {
        let code = self.selection.code();
        let runtime = RuntimeCode {
            code_fetcher: &WrappedRuntimeCode(Cow::Borrowed(code.blob())),
            hash: Vec::from(code.hash()),
            heap_pages: self.heap_pages,
        };
        let state = self.captured.state.as_trie_backend();
        self.calls
            .store
            .chain()
            .executor()
            .exports(
                &mut Ext::new(&mut self.changes, state, None),
                &runtime,
                method,
                self.selection.context(),
            )
            .map_err(error)
    }

    /// An estimate probes several gas limits, each from the same unmodified initial state.
    pub(crate) fn discard<T>(
        &mut self,
        action: impl FnOnce(&mut Self) -> Result<T, RpcError>,
    ) -> Result<T, RpcError> {
        self.changes.start_transaction();
        let result = action(self);
        self.changes.rollback_transaction().expect("the simulation opened this transaction");
        result
    }
}
