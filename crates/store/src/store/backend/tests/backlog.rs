//! A held import waits while the finalized blocks the drain has not applied and the held blocks
//! reach `BACKLOG_BLOCKS` with a generation frozen, and resumes when the drain lowers them.

use crate::store::BACKLOG_BLOCKS;
use crate::store::backend::tests::{Signed, finalize, import};
use crate::unfinalized::UNFINALIZED_BLOCKS;
use crate::{Store, StoreError};
use sc_client_api::backend::NewBlockState;
use shukuzo_core::block::Header;

/// The finalized blocks the drain has not applied plus the held blocks.
fn backlog(store: &Store) -> usize {
    store.overlay.read().undrained().0 + store.tree.read().len()
}

/// The headers of `range`, as a finalizing route.
fn route(headers: &[Header], range: core::ops::RangeInclusive<usize>) -> Vec<&Header> {
    headers[range].iter().collect()
}

/// Imports the child of the last of `headers` and records it, checking the backlog the import
/// leaves.
fn next(chain: &Signed, store: &Store, headers: &mut Vec<Header>) -> Result<(), StoreError> {
    let parent = headers.last().unwrap();
    let (header, changes) =
        chain.child(store, parent, (b"backlog", Vec::from(parent.number.to_le_bytes())), &[]);
    import(store, &header, changes, Vec::new(), NewBlockState::Best)?;
    headers.push(header);
    assert!(backlog(store) <= BACKLOG_BLOCKS);
    Ok(())
}

/// With nothing frozen, an import past the held limit commits the rest of the segment above the
/// committed head, which GRANDPA's head does not follow; with a generation frozen and the backlog
/// at `BACKLOG_BLOCKS`, the import waits, and the drain resumes it.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the waiting import it releases by draining"
)]
fn held_import_waits_for_the_drain() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let blocks_per_file = usize::try_from(store.chain().blocks_per_file()).unwrap();
    assert!(blocks_per_file > BACKLOG_BLOCKS + 64);
    let mut headers = vec![chain.headers[0].clone()];
    for _ in 0..UNFINALIZED_BLOCKS {
        next(&chain, &store, &mut headers).unwrap();
    }
    next(&chain, &store, &mut headers).unwrap();
    let segment = crate::store::SEGMENT_BLOCKS;
    let first = usize::try_from(segment - 1 - headers[0].number % segment).unwrap();
    assert_eq!(store.head(), Some((headers[first].number, headers[first].hash())));
    assert_eq!(store.finalized_head(), Some((headers[0].number, headers[0].hash())));
    assert_eq!(store.tree.read().len(), UNFINALIZED_BLOCKS + 1 - first);
    assert_eq!(store.core.import_waits.get(), 0);

    // The first batch finalizes the committed segment, which drains; the second spans two whole
    // segments, which freeze, and five blocks of the next.
    finalize(&store, &route(&headers, 1..=first), chain.justify(&headers[first]), Vec::new())
        .unwrap();
    crate::store::tests::drain(&store);
    let last = first + 69;
    let batch = route(&headers, first + 1..=last);
    finalize(&store, &batch, chain.justify(&headers[last]), Vec::new()).unwrap();
    assert_eq!(store.overlay.read().undrained(), (69, true));
    while backlog(&store) < BACKLOG_BLOCKS {
        next(&chain, &store, &mut headers).unwrap();
    }
    assert!(store.tree.read().len() < UNFINALIZED_BLOCKS);
    assert_eq!(store.core.import_waits.get(), 0);
    let mut resumed = headers.clone();
    headers = std::thread::scope(|scope| {
        let waiting = scope.spawn(|| next(&chain, &store, &mut resumed).map(|()| resumed));
        while store.core.import_waits.get() == 0 {
            assert!(!waiting.is_finished(), "the import did not wait");
            std::thread::yield_now();
        }
        assert!(!waiting.is_finished());
        assert_eq!(backlog(&store), BACKLOG_BLOCKS);
        crate::store::tests::drain(&store);
        waiting.join().unwrap().unwrap()
    });
    assert_eq!(store.overlay.read().undrained(), (37, true));
    assert_eq!(
        sp_blockchain::HeaderBackend::info(&*store).best_hash,
        headers.last().unwrap().hash()
    );
    assert!(backlog(&store) < BACKLOG_BLOCKS);
}
