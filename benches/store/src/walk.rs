//! Walks one page of 100 keys of a generated store's state at the head, whose blocks are the
//! store's open rows, and at a block of a closed file range, as `state_getKeysPaged` reads a page:
//! a new state at the block and an iterator from the page's first key.

use sc_client_api::backend::{Backend, TrieCacheContext};
use shukuzo_store::Store;
use sp_core::H256;
use sp_state_machine::{Backend as _, IterArgs, StorageIterator as _};

use crate::generated;

/// The keys of the page from `first` in the state after block `hash`.
fn page(store: &Store, hash: H256, first: &[u8]) -> Vec<Vec<u8>> {
    let state = Backend::state_at(store, hash, TrieCacheContext::Untrusted).unwrap();
    let mut args = IterArgs::default();
    args.start_at = Some(first);
    let mut iterator = state.raw_iter(args).unwrap();
    (0..100).map_while(|_| iterator.next_key(&state)).map(Result::unwrap).collect()
}

pub(crate) fn run() {
    let (_directory, store, headers) = generated::store(100);
    let hash = |number: u32| {
        let header = headers.iter().find(|header| header.number == number);
        header.unwrap().hash()
    };
    // Blocks 64..=95 are a closed file range; 96..=100 are open.
    let (head, closed) = (hash(100), hash(80));
    let first = generated::key(1000);
    shukuzo_test_utils::bench::bench("walk at the head", 2_000, || page(&store, head, &first));
    shukuzo_test_utils::bench::bench("walk at a closed block", 2_000, || {
        page(&store, closed, &first)
    });
}
