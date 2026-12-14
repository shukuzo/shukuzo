use std::path::Path;
use std::sync::Arc;

use shukuzo_store::verify::Proven;
use shukuzo_store::{Store, StoreError};

pub(crate) fn open(path: &Path, document: &[u8]) -> Arc<Store> {
    crate::code::open(path, document, Some(shukuzo_store::pruning::Pruning::default()))
}

/// Opens a store receiving written files.
pub(crate) fn receiver(path: &Path, document: &[u8]) -> Arc<Store> {
    crate::code::open(path, document, None)
}

/// Publishes the provided fixture through the closing recorder.
pub(crate) fn record(
    source: &Arc<Store>,
    target: &Arc<Store>,
    bytes: &[u8],
    proven: &Proven,
) -> Result<Option<shukuzo_store::import::Changes>, StoreError> {
    let shukuzo_store::file::ReadFile { kind, range, rows: _, charge } =
        crate::code::read_file(source, bytes);
    drop(charge);
    let from = match range {
        shukuzo_store::file::Range::Snapshot(from) => from,
        shukuzo_store::file::Range::Changes(blocks)
        | shukuzo_store::file::Range::Segment(blocks) => *blocks.start(),
    };
    shukuzo_store::close::testing::record_test(
        target,
        &kind,
        from,
        &mut &*bytes,
        proven.budget().unwrap(),
    )
}

pub(crate) fn storage(
    source: &Arc<Store>,
    store: &Arc<Store>,
    bytes: &[u8],
    proven: &Proven,
) -> Result<shukuzo_store::import::Changes, StoreError> {
    record(source, store, bytes, proven).map(|changes| changes.unwrap())
}

/// The changes `store` holds for its own encoded file `bytes`.
pub(crate) fn held(store: &Arc<Store>, bytes: &[u8]) -> shukuzo_store::import::Changes {
    let shukuzo_store::file::ReadFile { kind, range, rows: _, charge } =
        crate::code::read_file(store, bytes);
    drop(charge);
    let from = match range {
        shukuzo_store::file::Range::Snapshot(from) => from,
        shukuzo_store::file::Range::Changes(blocks)
        | shukuzo_store::file::Range::Segment(blocks) => *blocks.start(),
    };
    store.changes(&kind, from).unwrap()
}
