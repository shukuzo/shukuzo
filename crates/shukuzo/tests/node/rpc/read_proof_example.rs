use std::collections::HashMap;

use sc_rpc_api::state::ReadProof;
use shukuzo_core::block::Header;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{StorageKey, StorageValue};
use sp_trie::StorageProof;

pub(crate) fn verify(
    trusted_header: &Header,
    proof: ReadProof<H256>,
    keys: &[StorageKey],
) -> Result<HashMap<StorageKey, Option<StorageValue>>, Box<dyn sp_state_machine::Error>> {
    if proof.at != trusted_header.hash() {
        return Err(Box::new("proof names another block"));
    }
    let proof = StorageProof::new(proof.proof.into_iter().map(|node| node.0));
    sp_state_machine::read_proof_check::<BlakeTwo256, _>(trusted_header.state_root, proof, keys)
}
