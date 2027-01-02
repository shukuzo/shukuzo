use core::time::Duration;
use std::sync::{Arc, mpsc};

use sc_client_api::{Backend as _, BlockImportOperation as _, NewBlockState, ProofProvider as _};
use sp_core::H256;
use sp_state_machine::Backend as _;
use sp_storage::{ChildInfo, StateVersion};

use crate::service::Client;
use crate::service::network::NetworkClient;

const VALUE: usize = 1 << 20;

/// A client at a block whose main and child tries hold twenty values of 1 MiB each.
fn client() -> (shukuzo_test_utils::directory::Scratch, Arc<Client>, H256, ChildInfo) {
    let (directory, store, client, _) = crate::rpc::tests::runtime_client_at_fork();
    let child = ChildInfo::new_default(b"values");
    let entries: Vec<_> = (0..20_u8).map(|key| (vec![key], Some(vec![key; VALUE]))).collect();
    let borrowed = || entries.iter().map(|(key, value)| (key.as_slice(), value.as_deref()));
    let parent = store.chain().genesis();
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, parent.hash()).unwrap();
    let (root, transaction) = operation.state().unwrap().unwrap().full_storage_root(
        borrowed(),
        core::iter::once((&child, borrowed())),
        StateVersion::V1,
    );
    let header = shukuzo_test_support::history::child(parent, root);
    let hash = header.hash();
    operation.update_db_storage(transaction).unwrap();
    operation
        .update_storage(entries.clone(), vec![(child.storage_key().to_vec(), entries)])
        .unwrap();
    operation.set_block_data(header, Some(Vec::new()), None, None, NewBlockState::Best).unwrap();
    store.commit_operation(operation).unwrap();
    (directory, client, hash, child)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_proof_ends_at_the_size_of_a_response() {
    let (_directory, client, hash, child) = client();
    let network = NetworkClient::new(Arc::clone(&client));
    let keys: Vec<_> = (0..20_u8).map(|key| [key]).collect();
    let first = |count| keys.iter().take(count).map(<[u8; 1]>::as_slice);
    assert_eq!(
        network.read_proof(hash, &mut first(15)).unwrap(),
        client.read_proof(hash, &mut first(15)).unwrap()
    );
    assert_eq!(
        network.read_child_proof(hash, &child, &mut first(15)).unwrap(),
        client.read_child_proof(hash, &child, &mut first(15)).unwrap()
    );
    let mut keys = first(20);
    drop(network.read_proof(hash, &mut keys).unwrap_err());
    assert_eq!(keys.len(), 4, "the sixteenth value fills the response");
    drop(network.read_child_proof(hash, &child, &mut first(20)).unwrap_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn other_tasks_run_while_a_proof_is_built() {
    let (_directory, client, hash, _) = client();
    let network = NetworkClient::new(client);
    let (sender, receiver) = mpsc::channel();
    let proof = tokio::spawn(async move {
        drop(tokio::spawn(async move { sender.send(()) }));
        let mut keys = core::iter::once_with(|| {
            receiver.recv_timeout(Duration::from_secs(10)).expect("the other task runs");
            [0].as_slice()
        });
        network.read_proof(hash, &mut keys)
    });
    drop(proof.await.unwrap().unwrap());
}
