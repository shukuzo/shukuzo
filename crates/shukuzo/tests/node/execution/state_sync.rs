//! The execution backend received at a block through one SDK `StateSync`, as the node's state
//! reception seeds it.
use parity_scale_codec::Encode as _;
use shukuzo_core::block::Block;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use std::sync::Arc;

/// The SDK client's range-proof check, keeping each checked proof's nodes for positioning.
#[derive(Default)]
struct Proofs(parking_lot::Mutex<sp_trie::MemoryDB<BlakeTwo256>>);

impl sc_client_api::ProofProvider<Block> for Proofs {
    fn verify_range_proof(
        &self,
        root: H256,
        proof: sc_client_api::CompactProof,
        start_keys: &[Vec<u8>],
    ) -> sp_blockchain::Result<(sc_client_api::KeyValueStates, usize)> {
        let mut nodes = sp_trie::MemoryDB::<BlakeTwo256>::new(&[]);
        let _ = sp_trie::decode_compact::<sp_trie::LayoutV0<BlakeTwo256>, _, _>(
            &mut nodes,
            proof.iter_compact_encoded_nodes(),
            Some(&root),
        )
        .map_err(|error| sp_blockchain::Error::from_state(Box::new(error)))?;
        let backend = sp_state_machine::TrieBackendBuilder::new(nodes, root).build();
        let values = sp_state_machine::read_range_proof_check_with_child_on_proving_backend(
            &backend, start_keys,
        )?;
        self.0.lock().consolidate(backend.into_storage());
        Ok(values)
    }
    fn read_proof(
        &self,
        _: H256,
        _: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<sp_trie::StorageProof> {
        Err(sp_blockchain::Error::Backend("state sync verifies only".into()))
    }
    fn read_child_proof(
        &self,
        _: H256,
        _: &sp_storage::ChildInfo,
        _: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<sp_trie::StorageProof> {
        Err(sp_blockchain::Error::Backend("state sync verifies only".into()))
    }
    fn execution_proof(
        &self,
        _: H256,
        _: &str,
        _: &[u8],
    ) -> sp_blockchain::Result<(Vec<u8>, sp_trie::StorageProof)> {
        Err(sp_blockchain::Error::Backend("state sync verifies only".into()))
    }
    fn read_proof_collection(
        &self,
        _: H256,
        _: &[Vec<u8>],
        _: usize,
    ) -> sp_blockchain::Result<(sc_client_api::CompactProof, u32)> {
        Err(sp_blockchain::Error::Backend("state sync verifies only".into()))
    }
    fn storage_collection(
        &self,
        _: H256,
        _: &[Vec<u8>],
        _: usize,
    ) -> sp_blockchain::Result<Vec<(sp_state_machine::KeyValueStorageLevel, bool)>> {
        Err(sp_blockchain::Error::Backend("state sync verifies only".into()))
    }
}

/// The execution backend received at `number`, seeded through one SDK `StateSync` whose responses
/// `proof` answers for each request's start keys, positioned on the nodes the checked proofs hold.
pub(crate) fn seed(
    store: Arc<shukuzo_store::Store>,
    number: u32,
    proof: impl Fn(&[Vec<u8>]) -> sc_client_api::CompactProof,
) -> Arc<shukuzo_store::execution::Backend> {
    use sc_network_sync::strategy::state_sync::{ImportResult, StateSync, StateSyncProvider as _};
    let boundary = shukuzo_store::execution::Backend::received(store, number)
        .unwrap()
        .expect("a block inside the window");
    let proofs = Arc::new(Proofs::default());
    let mut sync = StateSync::<Block, _>::new(
        Arc::clone(&proofs),
        boundary.header().clone(),
        None,
        None,
        false,
    );
    loop {
        let request = sync.next_request();
        let proof = proof(&request.start);
        let response =
            sc_network_sync::StateResponse { entries: Vec::new(), proof: proof.encode() };
        match sync.import(response) {
            ImportResult::Continue => {}
            ImportResult::Import(..) => break,
            ImportResult::BadResponse => panic!("honest range proof"),
        }
    }
    drop(sync);
    let nodes = Arc::into_inner(proofs).expect("one proof owner").0.into_inner();
    boundary.position_nodes(&nodes).unwrap()
}
