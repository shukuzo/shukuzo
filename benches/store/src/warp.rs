//! Verifying a warp proof: the SDK encoding of the committed Finney slice's hard fork and last
//! block, each with the justification of the slice's declared authority, decoded and followed
//! through the store's authority set as the node verifies a peer's proof.

use crate::generated;
use core::num::NonZeroU32;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use shukuzo_core::block::Header;
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_test_support::slice;
use shukuzo_test_utils::bench::bench;
use sp_consensus_grandpa::GrandpaJustification;
use std::sync::Arc;

type Fragment = (Header, GrandpaJustification<Header>);

pub(crate) fn run() {
    // The store's reads run on the calling thread; closing has its own thread.
    let pool = Arc::new(
        rayon::ThreadPoolBuilder::new().num_threads(1).use_current_thread().build().unwrap(),
    );
    let closing = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    let directory = shukuzo_test_utils::directory::scratch();
    let executor = shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let (chain, _) = Request::new(&slice::document(), &executor, NonZeroU32::new(32)).unwrap();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools { state: pool, closing, sync: shukuzo_store::sync::issue },
            budgets: shukuzo_store::Budgets {
                cache_bytes: generated::CACHE_BYTES,
                open_files: NonZeroU32::new(64).unwrap(),
            },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let slice = slice::slice();
    let last = slice.blocks.last().unwrap();
    let fragments = [
        (&slice.first.0, slice.first.1.as_slice()),
        (&last.header, last.justification.as_deref().unwrap()),
    ]
    .map(|(header, mut justification)| -> Fragment {
        (header.clone(), GrandpaJustification::decode_all(&mut justification).unwrap())
    });
    let proof = (fragments.to_vec(), true).encode();
    let authorities = store.authority_set();

    bench("verify a warp proof", 2_000, || {
        let (fragments, _) = <(Vec<Fragment>, bool)>::decode_all(&mut proof.as_slice()).unwrap();
        let mut authorities = authorities.clone();
        for (header, justification) in &fragments {
            let justification = justification.encode();
            let _ = authorities
                .advance(core::slice::from_ref(header), Some(&justification))
                .unwrap()
                .unwrap();
        }
        authorities
    });
}
