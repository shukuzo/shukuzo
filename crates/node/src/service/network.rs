//! The client the network's own handlers read from.

use std::sync::Arc;

use sc_client_api::{
    BlockBackend, BlockchainEvents, CompactProof, FinalityNotifications, ImportNotifications,
    KeyValueStates, ProofProvider, StorageEventStream, StorageProof,
};
use shukuzo_core::block::{Block, Header};
use sp_api::{ApiRef, ProvideRuntimeApi};
use sp_blockchain::{BlockStatus, CachedHeaderMetadata, HeaderBackend, HeaderMetadata, Info};
use sp_core::H256;
use sp_runtime::generic::{BlockId, SignedBlock};
use sp_runtime::traits::{BlakeTwo256, BlockIdTo};
use sp_runtime::{Justifications, OpaqueExtrinsic};
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, KeyValueStorageLevel, TrieBackendBuilder};
use sp_storage::{ChildInfo, StorageKey};
use sp_trie::recorder::Recorder;

use crate::cast;
use crate::service::Client;

/// The node's client, whose proofs a light client response can carry. The handler of those
/// requests builds them on an async thread, which other tasks leave while one is built.
pub(crate) struct NetworkClient(Arc<Client>);

impl NetworkClient {
    pub(crate) const fn new(client: Arc<Client>) -> Self {
        Self(client)
    }

    #[expect(clippy::result_large_err, reason = "the trait it serves uses the SDK error type")]
    fn prove(
        &self,
        block: &H256,
        child: Option<&ChildInfo>,
        keys: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<StorageProof> {
        tokio::task::block_in_place(|| {
            let state = self.0.state_at(*block)?;
            let recorder = Recorder::<BlakeTwo256>::default();
            let proving = TrieBackendBuilder::wrap(state.as_trie_backend())
                .with_recorder(recorder.clone())
                .build();
            for key in keys {
                let _ = match child {
                    Some(child) => proving.child_storage(child, key),
                    None => proving.storage(key),
                }
                .map_err(|error| sp_blockchain::Error::from_state(Box::new(error)))?;
                let size = cast::widen_usize_to_u64(recorder.estimate_encoded_size());
                if size > sc_network::MAX_RESPONSE_SIZE {
                    return Err(sp_blockchain::Error::Backend(format!(
                        "the proof is larger than a response of {} bytes",
                        sc_network::MAX_RESPONSE_SIZE
                    )));
                }
            }
            Ok(recorder.drain_storage_proof())
        })
    }
}

impl ProofProvider<Block> for NetworkClient {
    fn read_proof(
        &self,
        hash: H256,
        keys: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<StorageProof> {
        self.prove(&hash, None, keys)
    }

    fn read_child_proof(
        &self,
        hash: H256,
        child_info: &ChildInfo,
        keys: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<StorageProof> {
        self.prove(&hash, Some(child_info), keys)
    }

    #[expect(clippy::result_large_err, reason = "the trait uses the SDK error type")]
    fn execution_proof(
        &self,
        hash: H256,
        method: &str,
        call_data: &[u8],
    ) -> sp_blockchain::Result<(Vec<u8>, StorageProof)> {
        tokio::task::block_in_place(|| self.0.execution_proof(hash, method, call_data))
    }

    fn read_proof_collection(
        &self,
        hash: H256,
        start_keys: &[Vec<u8>],
        size_limit: usize,
    ) -> sp_blockchain::Result<(CompactProof, u32)> {
        self.0.read_proof_collection(hash, start_keys, size_limit)
    }

    fn storage_collection(
        &self,
        hash: H256,
        start_key: &[Vec<u8>],
        size_limit: usize,
    ) -> sp_blockchain::Result<Vec<(KeyValueStorageLevel, bool)>> {
        self.0.storage_collection(hash, start_key, size_limit)
    }

    fn verify_range_proof(
        &self,
        root: H256,
        proof: CompactProof,
        start_keys: &[Vec<u8>],
    ) -> sp_blockchain::Result<(KeyValueStates, usize)> {
        self.0.verify_range_proof(root, proof, start_keys)
    }
}

impl ProvideRuntimeApi<Block> for NetworkClient {
    type Api = <Client as ProvideRuntimeApi<Block>>::Api;

    fn runtime_api(&self) -> ApiRef<'_, Self::Api> {
        self.0.runtime_api()
    }
}

impl HeaderBackend<Block> for NetworkClient {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<Header>> {
        self.0.header(hash)
    }

    fn info(&self) -> Info<Block> {
        self.0.info()
    }

    fn status(&self, hash: H256) -> sp_blockchain::Result<BlockStatus> {
        self.0.status(hash)
    }

    fn number(&self, hash: H256) -> sp_blockchain::Result<Option<u32>> {
        self.0.number(hash)
    }

    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        self.0.hash(number)
    }
}

impl HeaderMetadata<Block> for NetworkClient {
    type Error = sp_blockchain::Error;

    fn header_metadata(&self, hash: H256) -> sp_blockchain::Result<CachedHeaderMetadata<Block>> {
        self.0.header_metadata(hash)
    }

    fn insert_header_metadata(&self, hash: H256, header_metadata: CachedHeaderMetadata<Block>) {
        self.0.insert_header_metadata(hash, header_metadata);
    }

    fn remove_header_metadata(&self, hash: H256) {
        self.0.remove_header_metadata(hash);
    }
}

impl BlockIdTo<Block> for NetworkClient {
    type Error = sp_blockchain::Error;

    fn to_hash(&self, block_id: &BlockId<Block>) -> sp_blockchain::Result<Option<H256>> {
        self.0.to_hash(block_id)
    }

    fn to_number(&self, block_id: &BlockId<Block>) -> sp_blockchain::Result<Option<u32>> {
        self.0.to_number(block_id)
    }
}

impl sp_consensus::block_validation::Chain<Block> for NetworkClient {
    fn block_status(
        &self,
        hash: H256,
        // plainstyle-allow(erased-error): `Chain` declares the boxed error.
    ) -> Result<sp_consensus::BlockStatus, Box<dyn core::error::Error + Send>> {
        sp_consensus::block_validation::Chain::block_status(&*self.0, hash)
    }
}

impl BlockBackend<Block> for NetworkClient {
    fn block_body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<OpaqueExtrinsic>>> {
        self.0.block_body(hash)
    }

    fn block_indexed_body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<Vec<u8>>>> {
        self.0.block_indexed_body(hash)
    }

    fn block(&self, hash: H256) -> sp_blockchain::Result<Option<SignedBlock<Block>>> {
        self.0.block(hash)
    }

    fn block_status(&self, hash: H256) -> sp_blockchain::Result<sp_consensus::BlockStatus> {
        BlockBackend::block_status(&*self.0, hash)
    }

    fn justifications(&self, hash: H256) -> sp_blockchain::Result<Option<Justifications>> {
        self.0.justifications(hash)
    }

    fn block_hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        self.0.block_hash(number)
    }

    fn indexed_transaction(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<u8>>> {
        self.0.indexed_transaction(hash)
    }

    fn requires_full_sync(&self) -> bool {
        self.0.requires_full_sync()
    }
}

impl BlockchainEvents<Block> for NetworkClient {
    fn import_notification_stream(&self) -> ImportNotifications<Block> {
        self.0.import_notification_stream()
    }

    fn every_import_notification_stream(&self) -> ImportNotifications<Block> {
        self.0.every_import_notification_stream()
    }

    fn finality_notification_stream(&self) -> FinalityNotifications<Block> {
        self.0.finality_notification_stream()
    }

    fn storage_changes_notification_stream(
        &self,
        filter_keys: Option<&[StorageKey]>,
        child_filter_keys: Option<&[(StorageKey, Option<Vec<StorageKey>>)]>,
    ) -> sp_blockchain::Result<StorageEventStream<H256>> {
        self.0.storage_changes_notification_stream(filter_keys, child_filter_keys)
    }
}

#[cfg(test)]
mod tests;
