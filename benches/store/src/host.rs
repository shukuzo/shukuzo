//! The runtime's storage host functions, `sp_io::storage::get` and `next_key` as the executor
//! calls them, over the SDK's externalities on a state of the store `places` builds with nothing
//! written in the call's overlay: at the head and in the newest closed range, for the keys the
//! `backend` subject reads through a state there, so a line's difference from that subject's line
//! at the same place is the host function's own share. Each key is read once at its block, after
//! a state at the block beside it read it.

use sc_client_api::backend::{Backend as _, TrieCacheContext};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, Ext, OverlayedChanges};

use crate::places;

/// The keys a line reads one per call at its block.
const KEYS: usize = 400;

pub(crate) fn run() {
    let places = places::places();
    let store = &places.slice.store;
    let written = places.written();
    let reads = &written[..KEYS];
    let steps = &written[KEYS..2 * KEYS];
    let calls = u32::try_from(KEYS - 1).unwrap();
    for place in ["at the head", "in the newest closed range"].map(|name| places.place(name)) {
        let beside = store.state_at(place.beside.1, TrieCacheContext::Untrusted).unwrap();
        for key in reads {
            let _ = core::hint::black_box(beside.storage(key).unwrap());
        }
        for key in steps {
            let _ = core::hint::black_box(beside.next_storage_key(key).unwrap());
        }
        drop(beside);
        let state = store.state_at(place.hash, TrieCacheContext::Untrusted).unwrap();
        let mut overlay = OverlayedChanges::<BlakeTwo256>::default();
        let mut externalities = Ext::new(&mut overlay, &state, None);
        sp_externalities::set_and_run_with_externalities(&mut externalities, || {
            let mut keys = reads.iter();
            let line = format!("read written keys through the host function {}", place.name);
            shukuzo_test_utils::bench::bench(&line, calls, || {
                sp_io::storage::get(keys.next().unwrap())
            });
            let mut keys = steps.iter();
            let line =
                format!("next key after written keys through the host function {}", place.name);
            shukuzo_test_utils::bench::bench(&line, calls, || {
                sp_io::storage::next_key(keys.next().unwrap())
            });
        });
    }
}
