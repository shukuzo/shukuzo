//! The state root after a block's writes, from the parent's merkle values and the changed ones,
//! beside the SDK's state machine over the same writes: for the recorded Finney slice's first
//! block, and for generated states by size and kind of change.

use std::collections::{BTreeMap, BTreeSet};

use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, MerkleValues};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, InMemoryBackend, IterArgs};
use sp_storage::StateVersion;

use crate::finney;

type Backend = InMemoryBackend<BlakeTwo256>;
type Trie = BTreeMap<Vec<u8>, Vec<u8>>;
type Changes = Vec<(Vec<u8>, Option<Vec<u8>>)>;

const CALLS: u32 = 16;

pub(crate) fn run() {
    let (first, _): (Header, Vec<u8>) = finney::slice("first");
    let mut tries: BTreeMap<Option<Vec<u8>>, Trie> = finney::slice("state");
    let mut changes: Vec<BTreeMap<Option<Vec<u8>>, Changes>> = finney::slice("changes");
    let blocks: Vec<finney::Block> = finney::slice("blocks");
    let state = Backend::from((tries.remove(&None).unwrap(), StateVersion::V1));
    assert_eq!(*state.root(), first.state_root);
    let root = measure("the recorded block", &state, changes[0].remove(&None).unwrap());
    assert_eq!(root, blocks[0].0.state_root);

    for held in [16, 256, 16_384] {
        let trie: Trie = (0..held).map(|index| (key(index), vec![1; 8])).collect();
        let state = Backend::from((trie, StateVersion::V1));
        for (operation, changed, value) in [
            ("1 replacement", 0..1, Some(vec![2; 8])),
            ("16 replacements", 0..16, Some(vec![2; 8])),
            ("replacing half", 0..held / 2, Some(vec![2; 8])),
            ("1 insertion", held..held + 1, Some(vec![2; 8])),
            ("16 insertions", held..held + 16, Some(vec![2; 8])),
            ("1 removal", 0..1, None),
            ("16 removals", 0..16, None),
        ] {
            let changes = changed.map(|index| (key(index), value.clone())).collect();
            let _ = measure(operation, &state, changes);
        }
    }
}

/// The generated state's `index`th key: its own 32-byte prefix, then 16 bytes.
pub(crate) fn key(index: usize) -> Vec<u8> {
    let mut key = sp_crypto_hashing::blake2_256(&index.to_le_bytes()).to_vec();
    key.extend_from_slice(&[index as u8; 16]);
    key
}

fn measure(operation: &str, state: &Backend, changes: Changes) -> H256 {
    let parent = values(state);
    let next = values(&state.update([(None, changes.clone())], StateVersion::V1));
    let update = parent.changes(&next).unwrap();
    let name = format!("{operation} among {} held entries", parent.elements().len());
    // One update per call: the assertion's, the warming call's and each iteration's.
    let mut updates = vec![update; CALLS as usize + 2];
    let mut applied = updates.clone();
    let apply = |update| parent.apply(update, |key, _| key.len() * 2).unwrap();
    let mut root = || apply(updates.pop().unwrap()).root();
    let sdk = || {
        let delta = changes.iter().map(|(key, value)| (&key[..], value.as_deref()));
        state.storage_root(delta, StateVersion::V1).0
    };
    let expected = root();
    assert_eq!(sdk(), expected, "{name}");
    shukuzo_test_utils::bench::bench(&format!("root after {name}"), CALLS, root);
    shukuzo_test_utils::bench::bench(&format!("root after {name} with the SDK"), CALLS, sdk);
    shukuzo_test_utils::bench::bench(&format!("apply {name}"), CALLS, || {
        apply(applied.pop().unwrap())
    });
    expected
}

fn values(state: &Backend) -> MerkleValues {
    let entries: BTreeSet<_> = state
        .keys(IterArgs::default())
        .unwrap()
        .map(|key| Entry::of(&key.unwrap()).bytes().to_vec())
        .collect();
    MerkleValues::from_trie(state.backend_storage(), state.root(), entries)
}
