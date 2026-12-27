//! Fixtures and observations shared by store and node tests.
//!
//! Test-only access to store snapshots, readers and fixtures.

use core::ops::RangeInclusive;
use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::{Compact, Encode};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::Entry;
use sp_state_machine::{ChildStorageCollection, StorageCollection};

use crate::chain::Chain;
use crate::file::packed::directory::Format;
use crate::file::packed::{self, Region, RegionKey, RegionRole};
use crate::file::raw::paged::{Counts, Descriptor, Maxima};
use crate::file::{Domain, Range, raw};
use crate::finality::Finalized;
use crate::pruning::Pruning;
use crate::{Row, Store, StoreError};

pub mod persisted;

pub use crate::store::gap::testing::finality_validated;
pub use crate::store::testing::{
    KeptFile, Reader, RecordEntry, Snapshot, SnapshotRecords, archive_history_complete,
    close_gap_blocks, record_ancestry,
};

/// The caller-drawn values of every store a test creates.
pub const RANDOMNESS: crate::Randomness = crate::Randomness { identity: [1; 32] };

/// The caller-drawn values of a second, independent store beside one opened with [`RANDOMNESS`].
pub const OTHER_RANDOMNESS: crate::Randomness = crate::Randomness { identity: [2; 32] };

/// Opens a new store at `path` with the fixed hasher, a 64 MiB cache and [`RANDOMNESS`].
pub fn open(
    path: &Path,
    chain: crate::chain::Request,
    pruning: Option<Pruning>,
    effects: crate::sync::Effects,
) -> Arc<Store> {
    let budgets = crate::Budgets { cache_bytes: 64 << 20 };
    let resources =
        crate::Resources { hasher: crate::SeedableRandomState::fixed(), effects, budgets };
    Store::open(path, chain, pruning, resources, None, &RANDOMNESS).expect("the test store opens")
}

/// Bootstraps `store` at `finalized` from `rows`, without a body, holding the import lock.
pub fn bootstrap(store: &Store, rows: impl IntoIterator<Item = Row>, finalized: &Finalized) {
    if finalized.header().number > 0
        && let Some(proof) = finalized.justification()
    {
        let justification = sc_consensus_grandpa::GrandpaJustification::<shukuzo_core::block::Block>::decode_with_legacy(proof)
            .expect("the test justification decodes").justification;
        store
            .warp(&[crate::finality::WarpSyncFragment {
                header: finalized.header().clone(),
                justification,
            }])
            .expect("the test warp verifies");
    }
    let _import = store.import_lock().write();
    let rows = rows.into_iter().map(Ok);
    let _ = store.bootstrap(rows, finalized.header(), None).expect("the test store bootstraps");
}

/// Commits `header` with `main` and `children` as received and `body`, holding the import lock.
pub fn commit(
    store: &Store,
    header: Header,
    main: StorageCollection,
    children: ChildStorageCollection,
    body: Vec<u8>,
    finalized: &Finalized,
) -> Result<(), StoreError> {
    let _import = store.import_lock().write();
    let block = crate::Materialized::received(&store.state()?, header, main, children)?;
    store.commit(block, body, finalized.justification())
}

/// Commits `finalized`'s header with no changes and an empty body, as [`commit`] does.
pub fn commit_empty(store: &Store, finalized: &Finalized) -> Result<(), StoreError> {
    let (header, body) = (finalized.header().clone(), Compact(0_u32).encode());
    commit(store, header, Vec::new(), Vec::new(), body, finalized)
}

/// Waits for the store to end and reports the cause to the test.
pub async fn failed(store: &Store) -> String {
    loop {
        // reason: registered before the end is read, so an end between them wakes it.
        let changed = store.changed();
        match store.ended() {
            Some(crate::End::Failed(error)) => {
                return format!("a task failed: {}", shukuzo_core::error::report(error.as_ref()));
            }
            Some(crate::End::Stopping(cause)) => {
                return format!("the node is stopping: {cause}");
            }
            Some(crate::End::Crossed { set, block }) => {
                return format!("crossed to set {set} at block {block}");
            }
            None => {}
        }
        if let Ok(changed) = changed {
            // reason: a commit or the end wakes it; the end is read next.
            let _woken = changed.await;
        }
    }
}

/// `chain`'s Changes file of `blocks` as a provider could send it, whose one region declares a
/// row header past the bytes a received file's readers hold together.
pub fn oversized(chain: &Chain, blocks: RangeInclusive<u32>) -> Vec<u8> {
    let range = Range::Changes(blocks.clone());
    let binding =
        packed::Binding { chain: chain.genesis_hash(), kind: packed::Kind::Changes, range };
    let header = u64::try_from(crate::replay::REPLAY_BYTES).expect("the budget fits in u64") + 1;
    region_file(&binding, chain.blocks_per_file(), declared(&blocks, Some(header)))
}

/// A file of `bytes` bytes that reads as `chain`'s Changes file of `blocks` up to its one region's
/// pages, which hold no frame.
pub fn changes_file(chain: &Chain, blocks: RangeInclusive<u32>, bytes: usize) -> Vec<u8> {
    let range = Range::Changes(blocks.clone());
    let binding =
        packed::Binding { chain: chain.genesis_hash(), kind: packed::Kind::Changes, range };
    let sized = |pages: usize| {
        let mut descriptor = declared(&blocks, Some(4));
        descriptor.sections[raw::paged::PAGES].0 =
            u64::try_from(pages).expect("a length fits in u64");
        region_file(&binding, chain.blocks_per_file(), descriptor)
    };
    sized(bytes + 1 - sized(1).len())
}

/// A region over `blocks`: empty, or of one row with a row header of at most `header` bytes,
/// whose page and index sections take 64 bytes each.
pub(crate) fn declared(blocks: &RangeInclusive<u32>, header: Option<u64>) -> Descriptor {
    let empty = Descriptor {
        kind: packed::Kind::Changes.payload(),
        domain: Domain { first: *blocks.start(), last: *blocks.end() },
        counts: Counts::default(),
        maxima: Maxima::default(),
        dictionary: (0, 0),
        sections: [(0, 0); 4],
    };
    match header {
        None => empty,
        Some(header) => Descriptor {
            counts: Counts { rows: 1, runs: 1, pages: 1, arrays: 0, array_pages: 0 },
            maxima: Maxima { key: 3, value: 4, header },
            sections: [(64, 0), (64, 0), (0, 0), (0, 0)],
            ..empty
        },
    }
}

/// The bytes of a file bound by `binding` whose one region, of main storage, `descriptor`
/// declares over bytes no page holds.
pub(crate) fn region_file(
    binding: &packed::Binding,
    blocks_per_file: u32,
    descriptor: Descriptor,
) -> Vec<u8> {
    let bound = binding.bytes(blocks_per_file);
    let domain = descriptor.domain;
    let length: u64 = descriptor.sections.iter().map(|(length, _)| length).sum();
    let region = Region {
        key: RegionKey {
            entry: Some(Entry::Main(Entry::of(b"key").into_owned())),
            role: RegionRole::Changes,
            from: domain.first,
        },
        first: Vec::new(),
        base: u64::try_from(bound.len()).expect("a length fits in u64"),
        length,
        format: Format::Paged { descriptor },
    };
    let mut record = Vec::new();
    region.encode_to(&mut record);
    let payload = vec![0xA5; usize::try_from(length).expect("a test region fits in memory")];
    leaf_file(&bound, &payload, domain, &[record])
}

/// A packed file over `domain` of `binding`, then `payload`, then a directory of one leaf of
/// `records`.
pub(crate) fn leaf_file(
    binding: &[u8],
    payload: &[u8],
    domain: Domain,
    records: &[Vec<u8>],
) -> Vec<u8> {
    let narrow = |bytes: usize| u32::try_from(bytes).expect("a test file's lengths fit in u32");
    let wide = |bytes: usize| u64::try_from(bytes).expect("a length fits in u64");
    let mut leaf = vec![0_u8];
    leaf.extend(narrow(records.len()).to_le_bytes());
    for record in records {
        leaf.extend(narrow(record.len()).to_le_bytes());
        leaf.extend(record);
    }
    let largest = narrow(records.iter().map(Vec::len).max().expect("a leaf holds a record"));
    let mut bytes = binding.to_vec();
    bytes.extend(payload);
    bytes.extend(&leaf);
    bytes.extend(footer((
        (domain, (wide(binding.len()), raw::checksum(binding))),
        (wide(payload.len()), wide(leaf.len()), wide(records.len()), largest),
        (0_u64, narrow(leaf.len()), raw::checksum(&leaf), 1_u8),
    )));
    bytes
}

/// A packed footer of `fields` in their SCALE order, written field by field rather than by the
/// writer: magic, the fields, zeros, then its CRC32C.
pub(crate) fn footer<Fields: Encode>(fields: Fields) -> Vec<u8> {
    let mut footer = crate::format::FILE.to_vec();
    fields.encode_to(&mut footer);
    footer.resize(packed::directory::PACKED_FOOTER - 4, 0);
    let crc = raw::checksum(&footer);
    footer.extend(crc.to_le_bytes());
    footer
}

/// Reads the logical occurrences from one native row of a captured Index region.
pub fn occurrences(
    view: &crate::ReadView,
    logical: &Entry,
    family: crate::import::Occurrence,
    blocks: RangeInclusive<u32>,
    row: crate::file::Row,
) -> Result<Vec<crate::file::Row>, StoreError> {
    let mut rows = Vec::new();
    let mut names = None;
    let mut charge = shukuzo_core::memory::Charge::default();
    let mut cursor = crate::import::index::items::Cursor::try_new(
        row,
        blocks,
        family,
        crate::generation::Direction::Forward,
        &mut charge,
    )?;
    let head = view.head().ok_or(StoreError::MissingHead)?.0;
    while cursor.step()?.is_some() {
        rows.push(cursor.row(view.committed(), head, logical, &mut names, &mut charge)?);
    }
    Ok(rows)
}
