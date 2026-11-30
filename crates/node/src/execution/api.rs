mod bound;

use std::sync::Arc;

use sc_client_api::backend::AuxStore;
use shukuzo_core::block::{Block, Header};
use sp_api::{ApiError, ApiExt, ApiRef, ProvideRuntimeApi, RuntimeApiInfo};
use sp_blockchain::{BlockStatus, CachedHeaderMetadata, HeaderBackend, HeaderMetadata, Info};
use sp_consensus_aura::AuraApi as _;
use sp_core::H256;

use crate::execution::api::bound::Bound;
use crate::execution::executor::Executor;
use crate::execution::{ExecutionError, Import};

type Source = crate::service::ClientOf<shukuzo_store::execution::Backend, Executor>;
type Runtime = <Source as ProvideRuntimeApi<Block>>::Api;

/// The verifier shares the original client, its caches and its typed failure slot.
pub(crate) struct Client(Import);

impl Client {
    /// Records `error` as the execution's failure unless one is recorded, and returns the error
    /// the SDK caller receives in its place.
    fn capture(&self, error: sp_blockchain::Error) -> sp_blockchain::Error {
        let error = Arc::new(error);
        let _ = self.0.failure().lock().get_or_insert_with(|| {
            ExecutionError::Blockchain(Box::new(sp_blockchain::Error::Application(Box::new(
                Arc::clone(&error),
            ))))
        });
        sp_blockchain::Error::Application(Box::new(error))
    }
}

pub(crate) struct Api {
    inner: yoke::Yoke<Bound<'static>, Arc<Source>>,
    failure: crate::execution::Failure,
}

impl Api {
    /// Records `error` as the execution's failure unless one is recorded, and returns the error
    /// the SDK caller receives in its place.
    fn capture(&self, error: ApiError) -> ApiError {
        let error = Arc::new(error);
        let _ = self.failure.lock().get_or_insert_with(|| ExecutionError::Api(Arc::clone(&error)));
        ApiError::Application(Box::new(error))
    }
}

impl ProvideRuntimeApi<Block> for Client {
    type Api = Api;
    fn runtime_api(&self) -> ApiRef<'_, Self::Api> {
        ApiRef::from(Api {
            inner: yoke::Yoke::attach_to_cart(Arc::clone(&self.0.client), |source| {
                Bound::new(source.runtime_api())
            }),
            failure: Arc::clone(self.0.failure()),
        })
    }
}

impl ApiExt<Block> for Api {
    fn execute_in_transaction<F: FnOnce(&Self) -> sp_api::TransactionOutcome<R>, R>(
        &self,
        call: F,
    ) -> R {
        self.inner.get().runtime().execute_in_transaction(|_| call(self))
    }
    fn has_api<A: RuntimeApiInfo + ?Sized>(&self, at_hash: H256) -> Result<bool, ApiError> {
        self.inner.get().runtime().has_api::<A>(at_hash).map_err(|error| self.capture(error))
    }
    fn has_api_with<A: RuntimeApiInfo + ?Sized, P: Fn(u32) -> bool>(
        &self,
        at_hash: H256,
        pred: P,
    ) -> Result<bool, ApiError> {
        self.inner
            .get()
            .runtime()
            .has_api_with::<A, P>(at_hash, pred)
            .map_err(|error| self.capture(error))
    }
    fn api_version<A: RuntimeApiInfo + ?Sized>(
        &self,
        at_hash: H256,
    ) -> Result<Option<u32>, ApiError> {
        self.inner.get().runtime().api_version::<A>(at_hash).map_err(|error| self.capture(error))
    }
    fn record_proof(&mut self) {
        self.inner.with_mut(|bound| bound.runtime_mut().record_proof());
    }
    fn extract_proof(&mut self) -> Option<sp_trie::StorageProof> {
        let proof = Arc::new(parking_lot::Mutex::new(None));
        let output = Arc::clone(&proof);
        self.inner.with_mut(move |bound| *output.lock() = bound.runtime_mut().extract_proof());
        // The scoped mutation has dropped its only clone.
        Arc::into_inner(proof).expect("one proof result owner").into_inner()
    }
    fn proof_recorder(&self) -> Option<sp_api::ProofRecorder<Block>> {
        self.inner.get().runtime().proof_recorder()
    }
    fn into_storage_changes<B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>>(
        &self,
        backend: &B,
        parent_hash: H256,
        // claim(erased-error): the signature is fixed by the `ApiExt` trait
    ) -> Result<sp_api::StorageChanges<Block>, String> {
        self.inner.get().runtime().into_storage_changes(backend, parent_hash)
    }
    // claim(accessor-prefix): the name is fixed by the `ApiExt` trait
    fn set_call_context(&mut self, call_context: sp_core::traits::CallContext) {
        self.inner.with_mut(move |bound| bound.runtime_mut().set_call_context(call_context));
    }
    fn register_extension<E: sp_externalities::Extension>(&mut self, extension: E) {
        self.inner.with_mut(move |bound| bound.runtime_mut().register_extension(extension));
    }
}

impl sp_api::Core<Block> for Api {
    fn __runtime_api_internal_call_api_at(
        &self,
        at: H256,
        params: Vec<u8>,
        fn_name: &dyn Fn(sp_version::RuntimeVersion) -> &'static str,
    ) -> Result<Vec<u8>, ApiError> {
        <Runtime as sp_api::Core<Block>>::__runtime_api_internal_call_api_at(
            self.inner.get().runtime(),
            at,
            params,
            fn_name,
        )
        .map_err(|error| self.capture(error))
    }
}

impl sp_consensus_aura::AuraApi<Block, sp_consensus_aura::sr25519::AuthorityId> for Api {
    fn __runtime_api_internal_call_api_at(
        &self,
        at: H256,
        params: Vec<u8>,
        fn_name: &dyn Fn(sp_version::RuntimeVersion) -> &'static str,
    ) -> Result<Vec<u8>, ApiError> {
        <Runtime as sp_consensus_aura::AuraApi<
            Block,
            sp_consensus_aura::sr25519::AuthorityId,
        >>::__runtime_api_internal_call_api_at(
            self.inner.get().runtime(), at, params, fn_name
        ).map_err(|error| self.capture(error))
    }
    fn authorities(
        &self,
        at: H256,
    ) -> Result<Vec<sp_consensus_aura::sr25519::AuthorityId>, ApiError> {
        sp_consensus_aura::AuraApi::authorities(self.inner.get().runtime(), at)
            .map_err(|error| self.capture(error))
    }
    fn slot_duration(&self, at: H256) -> Result<sp_consensus_aura::SlotDuration, ApiError> {
        sp_consensus_aura::AuraApi::slot_duration(self.inner.get().runtime(), at)
            .map_err(|error| self.capture(error))
    }
}

impl sp_block_builder::BlockBuilder<Block> for Api {
    fn __runtime_api_internal_call_api_at(
        &self,
        at: H256,
        params: Vec<u8>,
        fn_name: &dyn Fn(sp_version::RuntimeVersion) -> &'static str,
    ) -> Result<Vec<u8>, ApiError> {
        <Runtime as sp_block_builder::BlockBuilder<Block>>::__runtime_api_internal_call_api_at(
            self.inner.get().runtime(),
            at,
            params,
            fn_name,
        )
        .map_err(|error| self.capture(error))
    }
    fn check_inherents(
        &self,
        at: H256,
        block: Block,
        data: sp_inherents::InherentData,
    ) -> Result<sp_inherents::CheckInherentsResult, ApiError> {
        sp_block_builder::BlockBuilder::check_inherents(self.inner.get().runtime(), at, block, data)
            .map_err(|error| self.capture(error))
    }
}

impl sp_consensus_babe::BabeApi<Block> for Api {
    fn __runtime_api_internal_call_api_at(
        &self,
        at: H256,
        params: Vec<u8>,
        fn_name: &dyn Fn(sp_version::RuntimeVersion) -> &'static str,
    ) -> Result<Vec<u8>, ApiError> {
        <Runtime as sp_consensus_babe::BabeApi<Block>>::__runtime_api_internal_call_api_at(
            self.inner.get().runtime(),
            at,
            params,
            fn_name,
        )
        .map_err(|error| self.capture(error))
    }
    fn generate_key_ownership_proof(
        &self,
        at: H256,
        slot: sp_consensus_babe::Slot,
        authority_id: sp_consensus_babe::AuthorityId,
    ) -> Result<Option<sp_consensus_babe::OpaqueKeyOwnershipProof>, ApiError> {
        sp_consensus_babe::BabeApi::generate_key_ownership_proof(
            self.inner.get().runtime(),
            at,
            slot,
            authority_id,
        )
        .map_err(|error| self.capture(error))
    }
    fn submit_report_equivocation_unsigned_extrinsic(
        &self,
        at: H256,
        equivocation_proof: sp_consensus_babe::EquivocationProof<Header>,
        key_owner_proof: sp_consensus_babe::OpaqueKeyOwnershipProof,
    ) -> Result<Option<()>, ApiError> {
        sp_consensus_babe::BabeApi::submit_report_equivocation_unsigned_extrinsic(
            self.inner.get().runtime(),
            at,
            equivocation_proof,
            key_owner_proof,
        )
        .map_err(|error| self.capture(error))
    }
}

impl HeaderBackend<Block> for Client {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<Header>> {
        self.0.client.header(hash).map_err(|error| self.capture(error))
    }
    fn info(&self) -> Info<Block> {
        self.0.client.info()
    }
    fn status(&self, hash: H256) -> sp_blockchain::Result<BlockStatus> {
        self.0.client.status(hash).map_err(|error| self.capture(error))
    }
    fn number(&self, hash: H256) -> sp_blockchain::Result<Option<u32>> {
        self.0.client.number(hash).map_err(|error| self.capture(error))
    }
    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        self.0.client.hash(number).map_err(|error| self.capture(error))
    }
}

impl HeaderMetadata<Block> for Client {
    type Error = sp_blockchain::Error;
    fn header_metadata(&self, hash: H256) -> Result<CachedHeaderMetadata<Block>, Self::Error> {
        self.0.client.header_metadata(hash).map_err(|error| self.capture(error))
    }
    fn insert_header_metadata(&self, hash: H256, header_metadata: CachedHeaderMetadata<Block>) {
        self.0.client.insert_header_metadata(hash, header_metadata);
    }
    fn remove_header_metadata(&self, hash: H256) {
        self.0.client.remove_header_metadata(hash);
    }
}

impl AuxStore for Client {
    fn insert_aux<
        'items,
        'deleted: 'items,
        'inserted: 'items,
        I: IntoIterator<Item = &'items (&'inserted [u8], &'inserted [u8])>,
        D: IntoIterator<Item = &'items &'deleted [u8]>,
    >(
        &self,
        insert: I,
        delete: D,
    ) -> sp_blockchain::Result<()> {
        self.0.backend.insert_aux(insert, delete).map_err(|error| self.capture(error))
    }
    // claim(accessor-prefix): the name is fixed by the `AuxStore` trait
    fn get_aux(&self, key: &[u8]) -> sp_blockchain::Result<Option<Vec<u8>>> {
        self.0.backend.get_aux(key).map_err(|error| self.capture(error))
    }
}

pub(crate) fn aura(recording: Import) -> Arc<dyn sc_consensus::Verifier<Block>> {
    let client = Arc::new(Client(recording));
    let verifier =
        sc_consensus_aura::build_verifier::<sp_consensus_aura::sr25519::AuthorityPair, _, _, _>(
            sc_consensus_aura::BuildVerifierParams {
                client: Arc::clone(&client),
                create_inherent_data_providers: move |parent, ()| {
                    let duration = client.runtime_api().slot_duration(parent);
                    async move { crate::service::engines::inherent_data(duration?) }
                },
                check_for_equivocation: sc_consensus_aura::CheckForEquivocation::No,
                telemetry: None,
                compatibility_mode: sc_consensus_aura::CompatibilityMode::None,
            },
        );
    Arc::new(verifier)
}

pub(crate) fn babe(
    recording: &Import,
    link: &sc_consensus_babe::BabeLink<Block>,
    offchain: sc_transaction_pool_api::OffchainTransactionPoolFactory<Block>,
) -> Box<dyn sc_consensus::Verifier<Block>> {
    let duration = link.config().slot_duration();
    let verifier = sc_consensus_babe::BabeVerifier::new(
        Arc::new(Client(recording.clone())),
        sc_consensus::LongestChain::new(Arc::clone(&recording.backend)),
        move |_, ()| core::future::ready(crate::service::engines::inherent_data(duration)),
        link.config().clone(),
        link.epoch_changes().clone(),
        None,
        offchain,
    );
    Box::new(verifier)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use clap::CommandFactory as _;
    use sc_cli::SubstrateCli as _;
    use sp_blockchain::HeaderMetadata as _;

    /// The SDK may format a lookup error after the executor has returned successfully.
    #[tokio::test]
    async fn verifier_lookup_error_is_not_a_refusal() {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = shukuzo_test_support::generated::document(&[(
            shukuzo_test_support::generated::genesis().hash(),
            0,
        )]);
        let chain_spec = shukuzo_test_utils::directory::scratch();
        let path = chain_spec.path().join("chain.json");
        std::fs::write(&path, &document).unwrap();
        let matches = crate::cli::Cli::setup_command(crate::cli::Cli::command())
            .try_get_matches_from([
                "shukuzo",
                "--chain",
                path.to_str().unwrap(),
                "--base-path",
                directory.path().to_str().unwrap(),
                "--no-prometheus",
                "--blocks-per-file=32",
            ])
            .unwrap();
        let (cli, _) = crate::cli::parse(&matches).unwrap();
        let config = crate::cli::configuration(&cli, tokio::runtime::Handle::current()).unwrap();
        let (chain, storage) =
            crate::service::chain(&config, &document, None, core::num::NonZeroU32::new(32))
                .unwrap();
        let store = shukuzo_store::Store::open(
            directory.path(),
            chain,
            Vec::new(),
            None,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: crate::tests::pools(),
                budgets: shukuzo_store::Budgets {
                    cache_bytes: crate::service::CACHE_BYTES,
                    open_files: crate::service::OPEN_FILES,
                },
            },
            None,
            &crate::tests::RANDOMNESS,
        )
        .unwrap();
        let finalized = store
            .authority_set()
            .advance(core::slice::from_ref(store.chain().genesis()), None)
            .unwrap()
            .unwrap();
        let _ = store
            .bootstrap(
                shukuzo_store::genesis::rows(storage.clone(), sp_storage::StateVersion::V1).map(Ok),
                &finalized,
                None,
            )
            .unwrap();
        let backend =
            shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let client = crate::service::execution(
            &crate::service::client_config(&config, store.chain()),
            config.prometheus_registry(),
            &store,
            Arc::clone(&backend),
            Box::new(tasks.spawn_handle()),
        )
        .unwrap();
        let recording = crate::execution::Import::new(client, backend, Arc::clone(store.chain()));
        let verifier = crate::execution::api::Client(recording.clone());
        core::assert_matches!(
            verifier.header_metadata(sp_core::H256::repeat_byte(0xFF)),
            Err(sp_blockchain::Error::Application(_))
        );
        assert!(
            matches!(
                *recording.failure().lock(),
                Some(crate::execution::ExecutionError::Blockchain(_))
            ),
            "the verifier must receive the typed local lookup error before it formats it"
        );
    }
}
