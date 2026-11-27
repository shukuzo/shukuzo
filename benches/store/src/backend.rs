//! The state the SDK client reads at a block, `Backend::state_at` as `Client::storage` and the
//! state RPC methods open it, at each place of the store `places` builds: opened and dropped, and
//! read for the keys the `value` subject reads there, so a line's difference from that subject's
//! line at the same place is the state's own share. Each key is read once at its block, after a
//! state at the block beside it read it; then a state opened for one read of a key it read, as
//! `Client::storage` reads. At the head and in the newest closed range also hashes, the runtime's
//! code, the same key again, 16 and 256 reads per call and a child trie's reads; at those and in
//! the open range a page of 100 keys under a storage prefix, as `state_getKeysPaged` reads it.

use crate::places;
use crate::places::Place;
use core::hint::black_box;
use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_store::{BlockTrie, FlatStorage, Store};
use shukuzo_test_utils::bench::bench;
use sp_core::H256;
use sp_state_machine::{Backend as _, IterArgs, StorageIterator as _};
use sp_storage::ChildInfo;
use sp_storage::well_known_keys::CODE;

/// The keys a line reads one per call at its block.
const KEYS: usize = 400;

fn state(store: &Store, hash: H256) -> BlockTrie<FlatStorage> {
    store.state_at(hash, TrieCacheContext::Untrusted).unwrap()
}

/// Calls `read` on a state at `place` for `keys`, `per_call` keys a call, each once, after a
/// state at the block beside it read them.
fn reads<T>(
    store: &Store,
    line: &str,
    place: &Place,
    keys: &[&[u8]],
    per_call: usize,
    read: impl Fn(&BlockTrie<FlatStorage>, &[u8]) -> T,
) {
    let beside = state(store, place.beside);
    for key in keys {
        let _ = black_box(read(&beside, key));
    }
    drop(beside);
    let at = state(store, place.hash);
    let mut calls = keys.chunks_exact(per_call);
    let iterations = u32::try_from(keys.len() / per_call - 1).unwrap();
    bench(&format!("{line} {}", place.name), iterations, || {
        for key in calls.next().unwrap() {
            let _ = black_box(read(&at, key));
        }
    });
}

/// The 100 keys under `prefix` after `after`, or from the prefix's first, in the state after
/// block `hash`, read as `state_getKeysPaged` reads a page: a new state at the block and an
/// iterator from the page's start.
fn page(store: &Store, hash: H256, prefix: &[u8], after: Option<&[u8]>) -> Vec<Vec<u8>> {
    let state = state(store, hash);
    let mut args = IterArgs::default();
    args.prefix = Some(prefix);
    args.start_at = after;
    args.start_at_exclusive = true;
    let mut iterator = state.raw_iter(args).unwrap();
    (0..100).map_while(|_| iterator.next_key(&state)).map(Result::unwrap).collect()
}

pub(crate) fn run() {
    let places = places::places();
    let store = &places.slice.store;
    let written = places.written();
    let unwritten = places.unwritten();
    let (child, children) = places.child();
    let child = ChildInfo::new_default(child);
    let storage = |state: &BlockTrie<FlatStorage>, key: &[u8]| state.storage(key).unwrap();
    for place in &places.places {
        bench(&format!("open and drop a state {}", place.name), 2_000, || state(store, place.hash));
        let line = "read written keys through a state";
        reads(store, line, place, &written[..KEYS], 1, storage);
        let line = "read unwritten keys through a state";
        reads(store, line, place, &unwritten[..KEYS], 1, storage);
        // As `Client::storage` reads a value: a state for the one read.
        bench(&format!("open a state and read one key {}", place.name), 2_000, || {
            state(store, place.hash).storage(written[0]).unwrap()
        });
        let line = "next key after written keys";
        reads(store, line, place, &written[KEYS..2 * KEYS], 1, |state, key| {
            state.next_storage_key(key).unwrap()
        });
    }
    let (sixteen, many) = written[3 * KEYS..].split_at(16 * 25);
    for place in ["at the head", "in the newest closed range"].map(|name| places.place(name)) {
        let line = "hash of written keys through a state";
        reads(store, line, place, &written[2 * KEYS..3 * KEYS], 1, |state, key| {
            state.storage_hash(key).unwrap()
        });
        let at = state(store, place.hash);
        bench(&format!("hash of the code through a state {}", place.name), 2_000, || {
            at.storage_hash(CODE).unwrap()
        });
        bench(&format!("read the code through a state {}", place.name), 200, || {
            at.storage(CODE).unwrap()
        });
        bench(&format!("read one key again through a state {}", place.name), 20_000, || {
            at.storage(written[0]).unwrap()
        });
        let line = "read 16 written keys through a state";
        reads(store, line, place, sixteen, 16, storage);
        let line = "read 256 written keys through a state";
        reads(store, line, place, &many[..256 * 6], 256, storage);
        let line = "read child keys through a state";
        reads(store, line, place, &children[..KEYS], 1, |state, key| {
            state.child_storage(&child, key).unwrap()
        });
        let line = "next child key after child keys";
        reads(store, line, place, &children[KEYS..2 * KEYS], 1, |state, key| {
            state.next_child_storage_key(&child, key).unwrap()
        });
    }
    // System.Account, which the deeper state fills with 4,096 keys.
    let prefix =
        [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(b"Account")].concat();
    let later = places.deep.state[&None].range(prefix.clone()..).nth(1_000).unwrap().0.clone();
    for name in ["at the head", "in the open range", "in the newest closed range"] {
        let place = places.place(name);
        bench(&format!("first page of keys under a prefix {name}"), 500, || {
            page(store, place.hash, &prefix, None)
        });
        bench(&format!("later page of keys under a prefix {name}"), 500, || {
            page(store, place.hash, &prefix, Some(&later))
        });
    }
}
