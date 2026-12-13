mod admission;
mod block_times;
mod catalogue;
mod read_view;
pub(crate) mod unsupported;
pub use admission::Admission;
pub(crate) use admission::Roots;
pub use block_times::Clock;
pub(crate) use catalogue::Catalogue;
pub use read_view::ReadView;
pub use unsupported::Unsupported;
pub(crate) use unsupported::lacking;
pub(crate) mod counts;
pub(crate) mod drain;
pub(crate) mod view;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::{fmt, iter, slice};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, OpenOptions, TryLockError};
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};

use arc_swap::ArcSwap;
use event_listener::Event;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use parking_lot::{Mutex, MutexGuard, RwLock};
use redb::{
    Database, MultimapTableHandle as _, ReadOnlyTable, ReadTransaction, ReadableDatabase as _,
    ReadableTable, ReadableTableMetadata as _, Table, TableDefinition, TableHandle as _,
    WriteTransaction,
};
use rustix::fs::OFlags;
use schnellru::{ByLength, LruMap};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, MerkleValues, StorageBytes};
use sp_blockchain::HeaderMetadataCache;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_state_machine::{StorageKey, StorageValue};
use sp_storage::{ChildInfo, StateVersion};
use substrate_prometheus_endpoint::prometheus::HistogramTimer;
use substrate_prometheus_endpoint::{Counter, Gauge, Histogram, Registry, U64, register};

use crate::chain::Chain;
use crate::code::history::{Family as _, HeapPages};
use crate::file::{Kind, Record};
use crate::finality::{AuthoritySet, Finalized};
#[cfg(any(test, feature = "testing"))]
use crate::import::Changes;
use crate::metrics::Metrics;
use crate::nodes::SharedCache;
use crate::pruning::Pruning;
use crate::state::BlockTrie;
use crate::state::held::{Branch, HeldBlocks};
use crate::unfinalized::{Finality, FinalityDisposition, Imported, Materialized, Tree};
use crate::verify::Proven;
use crate::{
    StoreError, availability, close, code, file, finality, import, pin, prune, pruning, runtime,
    schema,
};

pub(crate) const METADATA: TableDefinition<'_, u8, u32> = TableDefinition::new("metadata");
const STORE_ID_BYTES: usize = 32;
const STORE_ID: TableDefinition<'_, (), [u8; STORE_ID_BYTES]> =
    TableDefinition::new("store_identity");

/// The finalized headers the store keeps decoded, as many as `sc-client-db` keeps.
const CACHE_HEADERS: u32 = 8;

/// The authority set folded through verified warp proofs, with the fragments it finalized, which
/// the state import of their target keeps as authenticated blocks, the set changes they enacted.
pub(crate) struct Warped {
    /// The set the fold reached.
    pub authorities: AuthoritySet,
    /// The blocks and set changes the fold's fragments finalized and enacted.
    pub history: WarpHistory,
}
/// The blocks a state import keeps below its target, each finalized with its justification, and
/// the set changes its own verification enacted.
#[derive(Debug, Default)]
pub(crate) struct WarpHistory {
    /// The blocks kept below the target.
    pub blocks: Vec<Finalized>,
    /// Each set id and the last block that set finalizes.
    pub changes: Vec<(u64, u32)>,
}
/// `metadata` key of the files generation, which every write transaction changing the files table
/// advances, so each snapshot names the closed history it reads.
const GENERATION: u8 = 1;
/// `metadata` key of the first file range whose open-row tables readers see. The transaction
/// recording a closing advances it past the closed file range.
pub(crate) const OPEN: u8 = 2;
/// `metadata` key of the first history point, set by bootstrap or state import.
pub(crate) const FIRST: u8 = 3;
/// `metadata` key of the first block whose state the store keeps in full: genesis or the block
/// whose state it imported, written in the transaction importing that state, and lowered when
/// backfill has closed the warp target's file range to the first block from which the held files
/// hold every entry the merkle values name through the target. Range publication alone supplies
/// no committed starting state.
pub(crate) const COMPLETE: u8 = 4;
/// Contiguous authenticated ancestry below the warp target; only ancestry admission lowers it.
pub(crate) const LOWEST: u8 = 5;
/// Lowest block whose justification backfill has settled through the warp target.
pub(crate) const JUSTIFIED: u8 = 6;
/// The next local bootstrap snapshot point; only its recording transaction advances it.
pub(crate) const SNAPSHOT: u8 = 7;
/// `metadata` key of the store's import head: the finalized head its own import set last, the
/// block whose state it imported or the last block its own commit finalized. SDK finality moves
/// the finalized head past it without moving it.
pub(crate) const IMPORT_HEAD: u8 = 8;
/// Lowest block whose justification backfill can settle from the authenticated warp fold.
pub(crate) const JUSTIFICATION_FLOOR: u8 = 9;
/// Starting state of the live head. Historical executions cannot make higher independent
/// ranges visible until their executed prefix joins from the history start.
pub(crate) const HISTORY_HEAD: u8 = 10;
pub(crate) const VALIDATED: u8 = 11;
/// `metadata` key of the count of commits that appended proofs to finalized blocks. Each such
/// proof records the count its commit advanced to, and a capture selects the proofs at or below the
/// count it captured; drains and closings never advance it, so a proof's record depends on the
/// proofs appended before it and on nothing else.
pub(crate) const APPENDED: u8 = 13;
/// `metadata` key of the version of the flat rows' fields kept files derive: each row's `block`
/// and `ranges`, and the deleted rows. A store holding another version, or none, derives them
/// again from its kept files at open.
pub(crate) const FLAT_ROWS: u8 = 14;
/// `metadata` key recording the lower bound of kept states, [`Published::first_kept`]:
/// `initialize` writes 0; pruning raises it before forgetting flat-row ranges, or with file
/// reference removal where no rows need forgetting. An open changing the window records
/// its first kept block in the same transaction as the new block count.
pub(crate) const FIRST_KEPT: u8 = 15;
/// `metadata` key of the first block whose index files the fill after an upgrade has not reached,
/// as [`crate::format::STORE_UPGRADED`] describes it.
pub(crate) const UNFILLED: u8 = 27;
const PRUNING: TableDefinition<'_, u8, &[u8]> = TableDefinition::new("pruning");
/// The canonical configured genesis and interpretation inputs, including future hard forks.
pub(crate) const CHAIN: TableDefinition<'_, u8, &[u8]> = TableDefinition::new("chain");
pub(crate) const FILES: TableDefinition<'_, (Kind, u32), Record> = TableDefinition::new("files");
/// Retired catalogue identities, held for the private predecessor or awaiting catalogue deletion.
pub(crate) const REPLAY_FILES: TableDefinition<'_, (Kind, u32), [u8; HASH_LEN]> =
    TableDefinition::new("replay_files");
/// An execution's records below the warp target whose last block is above the validated prefix:
/// their history is not yet continuous with the store's, so no publication names them. The transaction that advances
/// the validated prefix through a record's last block moves it to [`FILES`].
pub(crate) const PENDING: TableDefinition<'_, (Kind, u32), Record> =
    TableDefinition::new("pending");
/// The store's two heads by [`COMMITTED`] and [`FINALIZED`], each a number and hash: the
/// finalized head is at or below the committed one, and absent while GRANDPA's fold stands at its
/// first hard fork.
pub(crate) const RESUME: TableDefinition<'_, u8, (u32, [u8; 32])> = TableDefinition::new("resume");
/// The [`RESUME`] row of the last block whose data the store committed.
pub(crate) const COMMITTED: u8 = 0;
/// The [`RESUME`] row of the head GRANDPA finalized, where the authority fold stands.
pub(crate) const FINALIZED: u8 = 1;
/// The SDK's key-lookup index: every kept finalized header's hash to its number.
pub(crate) const KEY_LOOKUP: TableDefinition<'_, [u8; 32], u32> =
    TableDefinition::new("key_lookup");
/// The block numbers one publication keeps from its `KEY_LOOKUP` reads: a point read names a block
/// by hash on every call, and a redb lookup costs it about 3.5k instructions.
const NUMBERS: usize = 1024;

use crate::store::blockchain::HASH_LEN;

pub use crate::store::backend::BlockImportOperation;

/// One storage write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    /// The child trie written, or `None` for the main trie.
    pub child: Option<ChildInfo>,
    /// The storage key.
    pub key: StorageKey,
    /// The value, flagged when it is the value's hash.
    pub value: StorageBytes<StorageValue>,
}

/// Auxiliary writes one step derives: each key with its value, or `None` to remove it.
type Writes = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// A finalized block's materialization, whose handle owns its tries, its body to write with
/// the state version of its extrinsics root, the state version of its changes row to write where
/// the store holds no state for it, and its finality.
pub(crate) struct Finalizing {
    pub held: Arc<Materialized>,
    #[expect(
        clippy::rc_buffer,
        reason = "the body is the allocation the block row already shares, handed over without a copy"
    )]
    pub body: Option<(Arc<Vec<u8>>, StateVersion)>,
    pub blob: Option<StateVersion>,
    pub finalized: Finalized,
}

const _: () = assert!(size_of::<Finalizing>() == 40, "a finalizing block is five words");

/// A block the history cursor commits, made final: the block to write, the set the fold holds
/// past it and the set change it enacted.
struct CursorBlock {
    blocks: Finalization,
    authorities: AuthoritySet,
    change: Option<(u64, u32)>,
}

/// The blocks one finality write finalizes, in order: `prefix`, then `last`.
pub(crate) struct Finalization {
    /// How finalizing `last` disposes of the tree's held block.
    pub disposition: FinalityDisposition,
    /// The last block finalized.
    pub last: Finalizing,
    /// The blocks finalized before `last`.
    pub prefix: Vec<Finalizing>,
}

impl Finalization {
    fn blocks(&self) -> impl Iterator<Item = &Finalizing> {
        self.prefix.iter().chain(iter::once(&self.last))
    }
}

/// The finality a write records: the authority set its fold reached, who verified it, and the
/// set changes the fold enacted.
pub(crate) struct AuthorityRecords<'recorded> {
    /// The authority set after the last block.
    pub authorities: AuthoritySet,
    /// Who verified the blocks.
    pub step: Step,
    /// The set changes the fold enacted, each the previous set's id and the block enacting it.
    pub recorded: &'recorded [(u64, u32)],
}

/// A finality transaction written and not yet committed.
struct Written<'writing> {
    /// The transaction.
    write: WriteTransaction,
    /// The writing guard, held through installation.
    writing: MutexGuard<'writing, ()>,
    /// The update of the held tree the transaction wrote.
    update: crate::unfinalized::TreeUpdate,
    /// The publication the commit installs.
    next: Published,
}

struct Crossing {
    authorities: AuthoritySet,
    /// The fork's block.
    at: u32,
    /// The held blocks up to the fork, the last and those before it; a committed fork has none.
    blocks: Option<(Finalizing, Vec<Finalizing>)>,
    enacted: Vec<(u64, u32)>,
}

/// Whether a commit reaches the disk before it returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Durability {
    /// The commit is synchronized to the disk.
    Flushed,
    /// The next flush includes the commit.
    Unflushed,
}

/// Who verified a finalized step the store writes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Step {
    /// The client's GRANDPA, which writes its own record; the SDK's verifiers own the live state.
    Client,
    /// The store's own commit of a block verified over its parent state, the history cursor's. It
    /// advances the import head. GRANDPA's and BABE's live state are the SDK's to write, once at
    /// the cursor's top.
    Commit,
    /// The commit of the cursor's top through the SDK client's state import, with GRANDPA's and
    /// BABE's records; it advances the import head and flushes.
    Handoff,
    /// The store's crossing of a configured hard fork declaring another set, which writes that
    /// set as GRANDPA's record, keeping the changes GRANDPA holds above the fork; BABE's state at
    /// the fork stays the one its import wrote.
    HardFork,
}

impl Step {
    pub(crate) fn recorder(self) -> Recorder {
        match self {
            Self::HardFork => Recorder::Store,
            Self::Commit | Self::Client | Self::Handoff => Recorder::Client,
        }
    }
}

/// Who writes GRANDPA's record of the set: the store (bootstrap, state import, crossing) or the
/// SDK (its finality, and the import at the cursor's top).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Recorder {
    Store,
    Client,
}

pub(crate) const CATALOGUE_REVISION: TableDefinition<'_, (), u64> =
    TableDefinition::new("catalogue_revision");
pub(crate) const DRAINED: TableDefinition<'_, (), (u32, u32)> = TableDefinition::new("drained");
/// The Merkle values at the drained block that chain database versions before 5 kept and their
/// upgrade deletes; only its name is used.
const MERKLE: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("merkle");

/// A live generation with its ordinal and the blocks it holds.
#[derive(Clone)]
pub(crate) struct LiveGeneration {
    pub ordinal: u32,
    pub blocks: RangeInclusive<u32>,
    pub generation: Arc<crate::generation::Generation>,
}

const _: () = assert!(
    size_of::<LiveGeneration>() == 24,
    "a live generation is its ordinal, its block range and a pointer"
);

/// Each live generation, oldest first.
pub(crate) type Generations = Vec<LiveGeneration>;

/// One row of the changes table as its iterator yields it.
type ChangesEntry<'guard> = Result<
    (
        redb::AccessGuard<'guard, crate::block::Key>,
        redb::AccessGuard<'guard, Option<&'static [u8]>>,
    ),
    redb::StorageError,
>;

pub(crate) type IndexedRanges = Vec<(u32, RangeInclusive<u32>, Arc<crate::state::Lineage>)>;

/// Which native rows a test reader uses.
#[cfg(any(test, feature = "testing"))]
#[derive(Clone, Copy)]
pub(crate) enum FileAccess {
    Public,
    Physical,
}

/// The catalogue and the logical retirements in the same committed publication.
pub(crate) struct FileCatalogue<'published> {
    rows: &'published Catalogue,
    /// Whether the reader sees only the public partition; a store that never pruned retired
    /// no row.
    public: bool,
    floor: u32,
}

impl<'published> FileCatalogue<'published> {
    /// The candidate rows in this publication. Check each identity with [`Self::permits`].
    pub(crate) fn candidates(&self) -> &'published Catalogue {
        self.rows
    }

    /// Whether a row's exact pin identity is visible to this reader.
    pub(crate) fn permits(&self, key: &(Kind, u32), row: &pin::Kept) -> bool {
        !self.public || !self.rows.replays(key, row)
    }

    /// Looks up the row by its kind and first block, within this reader's publication.
    pub(crate) fn row(&self, key: &(Kind, u32)) -> Result<&'published pin::Kept, StoreError> {
        if let Some(row) = self.rows.get(key) {
            let body = matches!(
                key.0,
                Kind::Storage(
                    file::Storage::Changes(Entry::Extrinsics)
                        | file::Storage::Snapshot(Entry::Extrinsics)
                )
            );
            let reaches = body || *row.record().range.blocks().end() >= self.floor;
            if reaches && self.permits(key, row) {
                return Ok(row);
            }
        }
        Err(StoreError::MissingHistory { block: key.1 })
    }

    /// A row naming the changes file of file range `range`, held whole and visible to this
    /// reader. Every changes row of one range names the same packed file, so the first is it.
    fn changes_file(
        &self,
        chain: &Chain,
        range: u32,
    ) -> Option<(&'published Kind, &'published pin::Kept)> {
        let blocks = chain.changes_range(range)?;
        let first = *blocks.start();
        let declared = file::Range::Changes(blocks);
        for kind in self.changes_kinds() {
            if let Ok(row) = self.row(&(kind.clone(), first))
                && row.record().range == declared
            {
                return Some((kind, row));
            }
        }
        None
    }

    /// The kinds whose rows are changes files.
    fn changes_kinds(&self) -> impl Iterator<Item = &'published Kind> {
        self.rows.kinds().filter(|kind| changes(kind))
    }

    /// The latest visible snapshot at or below the requested point.
    pub(crate) fn first_visible<R: core::ops::RangeBounds<u32>>(
        &self,
        kind: &Kind,
        from: R,
    ) -> Option<(&(Kind, u32), &pin::Kept)> {
        if self.public {
            self.rows.first_public(kind, from)
        } else {
            self.rows.nearest(kind, from, import::Direction::Forward)
        }
    }

    pub(crate) fn latest(
        &self,
        entry: &Entry,
        point: u32,
    ) -> Option<import::history::point::Catalogued<'published>> {
        let kind = Kind::Storage(file::Storage::Snapshot(entry.clone()));
        let latest = if self.public {
            self.rows.last_public(&kind, ..=point)
        } else {
            self.rows.nearest(&kind, ..=point, import::Direction::Reverse)
        };
        latest.map(|(key, held)| import::history::point::Catalogued { key, held })
    }
}

/// Whether `kind` is a main or child changes kind: the rows that name a range's changes file.
fn changes(kind: &Kind) -> bool {
    matches!(kind, Kind::Storage(storage) if crate::point::keyed(storage))
}

/// The finalized block's merkle values with the block and root they were checked against.
pub(crate) struct Reconstructed {
    pub number: u32,
    pub root: H256,
    pub values: MerkleValues,
}

/// GRANDPA's finalized head, from which every pruning and read window is built. The store alone
/// builds one, from its authority fold or the rows recording it, so no window can be built from
/// the committed head above it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FinalHead {
    number: u32,
    hash: H256,
}

impl FinalHead {
    const fn at(number: u32, hash: &H256) -> Self {
        Self { number, hash: *hash }
    }

    /// The header `authorities`' fold finalized, none while it stands at a hard fork.
    pub(crate) fn of(authorities: &AuthoritySet) -> Option<Self> {
        authorities.head().map(|head| Self::at(head.header().number, &head.hash()))
    }

    /// The committed head standing as the finalized one: while GRANDPA's fold stands at a hard
    /// fork with no header, and where an upgraded store's one head was both.
    const fn at_fork(committed: &CommittedHead) -> Self {
        Self::at(committed.number, &committed.hash)
    }

    pub(crate) const fn number(&self) -> u32 {
        self.number
    }

    pub(crate) const fn hash(&self) -> H256 {
        self.hash
    }
}

/// The last block whose data the store committed, at or above the [`FinalHead`]: the extent
/// closing, execution and import work over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommittedHead {
    number: u32,
    hash: H256,
}

impl CommittedHead {
    pub(crate) const fn new(number: u32, hash: &H256) -> Self {
        Self { number, hash: *hash }
    }

    pub(crate) const fn number(&self) -> u32 {
        self.number
    }

    pub(crate) const fn hash(&self) -> H256 {
        self.hash
    }
}

/// The store's two heads as its [`RESUME`] rows record them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Heads {
    /// The [`COMMITTED`] row, none before the store's first state.
    pub committed: Option<CommittedHead>,
    /// The [`FINALIZED`] row, none while GRANDPA's fold stands at its first hard fork.
    pub finalized: Option<FinalHead>,
}

impl Heads {
    /// GRANDPA's finalized head as [`Published::finalized`] reads it: the [`FINALIZED`] row, or
    /// the committed head while the fold stands at its first hard fork.
    pub(crate) fn final_head(&self) -> Option<FinalHead> {
        self.finalized.or_else(|| self.committed.as_ref().map(FinalHead::at_fork))
    }
}

#[derive(Clone)]
pub(crate) struct Published {
    pub generations: Arc<Generations>,
    pub authorities: Arc<AuthoritySet>,
    /// The committed head, [`RESUME`]'s [`COMMITTED`] row; GRANDPA's finalized head is
    /// `authorities`' and at or below it.
    pub committed: Option<CommittedHead>,
    pub merkle: MerkleValues,
    /// The Merkle values at the last drained block, which the drain advances and the open derives
    /// from the head's tries.
    pub drained_merkle: MerkleValues,
    /// The held blocks over the last drained block: the finalized blocks that have not drained and
    /// every block with state that the tree answers.
    pub held: HeldBlocks,
    pub revision: u64,
    /// The [`APPENDED`] count of this commit: the proofs this publication's reads select.
    pub appended: u32,
    pub catalogue: Catalogue,
    /// The key indexes of the file ranges whose kept segments `catalogue` holds, those after
    /// `view.applied`.
    pub indexes: crate::state::index::Indexes,
    /// The state database's snapshot after its last applied range, which only a close's record
    /// replaces.
    pub view: Arc<view::View>,
    /// The last block of the contiguous validated execution prefix.
    pub validated: Option<u32>,
    /// The blocks below the history head that validation has not reached.
    pub unvalidated: Option<RangeInclusive<u32>>,
    /// The first block whose state the store keeps in full.
    pub complete: Option<u32>,
    /// The lowest authenticated block recorded by this commit.
    pub lowest: Option<u32>,
    /// The pruning window through the committed head, before the SDK client's pins lower it.
    pub window: Option<RangeInclusive<u32>>,
    /// The first block the requested window reaches, before pins or [`Self::first_kept`] bound it.
    pub requested_first: Option<u32>,
    /// The recorded lower bound of [`Self::states`], the commit's metadata row [`FIRST_KEPT`].
    /// A removal or an open narrowing the window raises it, so reopening never restores history
    /// below it. The recorded components of [`Self::states`] decide which blocks are kept;
    /// pins and leases affect removal, without changing this publication's readable blocks.
    pub first_kept: u32,
}

/// The first block of `blocks` that none of `kept`, ascending and disjoint, holds.
pub(crate) fn unkept_in(kept: &[RangeInclusive<u32>], blocks: &RangeInclusive<u32>) -> Option<u32> {
    if blocks.is_empty()
        || kept.iter().any(|kept| kept.start() <= blocks.start() && blocks.end() <= kept.end())
    {
        return None;
    }
    Some(match kept.iter().find(|kept| kept.contains(blocks.start())) {
        Some(kept) => *kept.end() + 1,
        None => *blocks.start(),
    })
}

/// Refuses `blocks` unless one of `kept`, ascending and disjoint, holds every one of them, naming
/// the first block none holds.
pub(crate) fn require_kept(
    kept: &[RangeInclusive<u32>],
    blocks: &RangeInclusive<u32>,
) -> Result<(), StoreError> {
    match unkept_in(kept, blocks) {
        Some(block) => Err(StoreError::MissingHistory { block }),
        None => Ok(()),
    }
}

impl Published {
    fn empty(
        read: &ReadTransaction,
        chain: &Chain,
        view: Arc<view::View>,
        hasher: crate::SeedableRandomState,
    ) -> Result<Self, StoreError> {
        let revision = catalogue_revision(&read.open_table(CATALOGUE_REVISION)?)?;
        // reason: recovery restores the finalized head and its proof before `opened` reads the
        // store's facts, so it selects proofs at the durable count.
        let appended = metadata(&read.open_table(METADATA)?, APPENDED)?;
        Ok(Self {
            generations: Arc::default(),
            authorities: Arc::new(chain.authority_set().with_hasher(hasher)),
            committed: None,
            merkle: MerkleValues::new(Vec::new())?,
            drained_merkle: MerkleValues::new(Vec::new())?,
            held: HeldBlocks::new(
                &crate::block::Key { number: 0, hash: chain.genesis_hash().0 },
                None,
            ),
            revision,
            appended,
            catalogue: Catalogue::new_sync(),
            indexes: crate::state::index::Indexes::new(),
            view,
            validated: None,
            unvalidated: None,
            complete: None,
            lowest: None,
            window: None,
            requested_first: None,
            first_kept: 0,
        })
    }

    /// The number of the last drained block.
    pub(crate) fn drained(&self) -> u32 {
        self.held.base().number
    }

    /// The head every finalized reader and the pruning window take: GRANDPA's, or the committed
    /// head while its fold stands at a hard fork with no header.
    pub(crate) fn finalized(&self) -> Option<FinalHead> {
        FinalHead::of(&self.authorities).or_else(|| self.committed.as_ref().map(FinalHead::at_fork))
    }

    /// The block the held blocks extend: the committed head, or GRANDPA's before the first commit.
    pub(crate) fn base(&self) -> Option<(u32, H256)> {
        match self.committed {
            Some(head) => Some((head.number, head.hash)),
            None => self.finalized().map(|head| (head.number, head.hash)),
        }
    }

    /// The held part of the finalized state after `block`, which is empty once it has drained.
    pub(crate) fn branch_at(&self, block: u32) -> &Arc<Branch> {
        match self.committed {
            Some(head) if block > self.drained() => self
                .held
                .ancestor(&crate::block::Key { number: head.number, hash: head.hash.0 }, block),
            Some(_) | None => self.held.drained(),
        }
    }

    /// Refuses `block`, the block a client's read serves, below [`Self::first_kept`].
    pub(crate) fn kept_from(&self, block: u32) -> Result<(), StoreError> {
        if block < self.first_kept {
            return Err(StoreError::MissingHistory { block });
        }
        Ok(())
    }

    /// The complete-state interval and the validated component, bounded below by
    /// [`Self::first_kept`] and above by `head`, ascending and disjoint. Every storage entry is kept
    /// at each of them; one holding no value there is absent.
    pub(crate) fn states(&self, head: u32) -> Vec<RangeInclusive<u32>> {
        let validated = self
            .validated
            .and_then(|end| crate::state::kept::start(self, end).map(|start| start..=end));
        let complete = self.complete.map(|start| start..=head);
        let mut kept: Vec<_> = [validated, complete]
            .into_iter()
            .flatten()
            .map(|range| (*range.start()).max(self.first_kept)..=(*range.end()).min(head))
            .filter(|range| !range.is_empty())
            .collect();
        kept.sort_unstable_by_key(|range| *range.start());
        kept.dedup_by(merge_adjacent);
        kept
    }

    /// The first retained write in the connected component that serves `block`.
    pub(crate) fn first_write(&self, block: u32) -> u32 {
        let base = crate::state::kept::base(self, block)
            .or_else(|| crate::state::kept::history(&self.catalogue, block));
        let first = match base {
            Some(base) if base != 0 => base.saturating_add(1),
            Some(_) | None => 0,
        };
        self.first_kept.max(first)
    }

    /// Refuses `blocks` unless [`Self::states`] through the finalized `head` holds every one of
    /// them.
    pub(crate) fn require_states(
        &self,
        blocks: &RangeInclusive<u32>,
        head: &Finalized,
    ) -> Result<(), StoreError> {
        require_kept(&self.states(head.header().number), blocks)
    }

    /// Records `record` at `key` with its identity; the caller holds the files lock.
    pub(crate) fn insert(
        &mut self,
        core: &Arc<Core>,
        key: &(Kind, u32),
        record: &Record,
    ) -> Result<(), StoreError> {
        let kept = pin::Kept::new(core, key, record.clone())?;
        self.catalogue.insert(key.clone(), kept);
        Ok(())
    }

    /// Removes `key`'s record, and the places its range's key index names in it: the record
    /// replacing it names its own.
    pub(crate) fn remove(&mut self, key: &(Kind, u32)) {
        if let Kind::Storage(file::Storage::Changes(entry)) = &key.0 {
            crate::state::index::forget(&mut self.indexes, entry, key.1);
        }
        let _ = self.catalogue.remove_mut(key);
    }
}

/// Folds `next` into `previous` and answers true when the two touch or overlap.
pub(crate) fn merge_adjacent(
    next: &mut RangeInclusive<u32>,
    previous: &mut RangeInclusive<u32>,
) -> bool {
    if u64::from(*next.start()) <= u64::from(*previous.end()) + 1 {
        *previous = *previous.start()..=(*previous.end()).max(*next.end());
        true
    } else {
        false
    }
}

/// The authenticated identity of the code at a publication's finalized head.
#[derive(Clone, Copy)]
pub(crate) enum HeadCode {
    /// No finalized state or recorded identity.
    Unrecorded,
    /// The finalized state recorded the identity, including a deletion.
    Recorded(Option<H256>),
}

/// A publication: the catalogue and facts one commit produced, with the read transaction of
/// exactly that commit. Only `Core::commit` and `Core::opened` make one, so a catalogue never
/// pairs with another commit's tables.
#[clippy::has_significant_drop]
#[expect(
    clippy::disallowed_types,
    reason = "each table opens on the first read that needs it, and every publication counts itself in the store's live total"
)]
pub(crate) struct Committed {
    pub published: Published,
    pub sources: IndexedRanges,
    /// A history capture's canonical roots through its last selected block, above the drained base.
    pub held_roots: Option<Box<[Arc<Branch>]>>,
    pub read: Arc<ReadTransaction>,
    /// The tables block reads open from `read`, each opened by the first read that needs it.
    pub blocks: OnceLock<Arc<ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>>>,
    pub bodies: OnceLock<Arc<ReadOnlyTable<crate::block::Key, &'static [u8]>>>,
    pub key_lookup: OnceLock<ReadOnlyTable<[u8; HASH_LEN], u32>>,
    /// The finalized blocks' numbers `key_lookup` gave this snapshot's reads, at most `NUMBERS`:
    /// the snapshot never changes, so each stays its number for the publication's life.
    pub numbers: Mutex<std::collections::HashMap<[u8; HASH_LEN], u32, crate::SeedableRandomState>>,
    pub metadata: OnceLock<ReadOnlyTable<u8, u32>>,
    pub identities: OnceLock<ReadOnlyTable<u32, Option<[u8; HASH_LEN]>>>,
    /// The opening boundary derived from this publication's metadata and files.
    pub history_start: OnceLock<Option<close::HistoryStart>>,
    pub clock: OnceLock<Arc<Clock>>,
    pub code: HeadCode,
    /// Never reused: each attempted commit consumes one, as does each opened publication.
    pub commit: u64,
    /// A scoped history's file and index owners keep their admission across its cursors.
    pub source_charge: Option<Box<shukuzo_core::memory::Charge>>,
    /// The store's live publications, which count this one until it drops.
    pub publications: Arc<AtomicU64>,
    /// After `read` and its tables: redb's database drop closes the memory they use.
    pub db: Arc<Db>,
}

impl Drop for Committed {
    fn drop(&mut self) {
        // reason: the count is a statistic; no other memory is published through it.
        let _ = self.publications.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Committed {
    pub(crate) fn starting_state(&self) -> Result<u32, StoreError> {
        metadata(self.metadata()?, HISTORY_HEAD)
    }

    /// The one constructor, so every publication counts itself among `publications` until it
    /// drops.
    #[expect(
        clippy::disallowed_types,
        reason = "the constructor creates the tables' once-cells and takes the store's live total of publications"
    )]
    fn new(
        published: Published,
        read: ReadTransaction,
        commit: u64,
        db: &Arc<Db>,
        publications: &Arc<AtomicU64>,
    ) -> Result<Self, StoreError> {
        let code = match published.committed {
            Some(head) => head_code(&read.open_table(code::history::IDENTITIES)?, head.number())?,
            None => HeadCode::Unrecorded,
        };
        let sources = undrained(&published);
        Ok(Self::with_sources(published, sources, Arc::new(read), &code, commit, db, publications))
    }

    #[expect(
        clippy::disallowed_types,
        reason = "the constructor creates the tables' once-cells and takes the store's live total of publications"
    )]
    fn with_sources(
        published: Published,
        sources: IndexedRanges,
        read: Arc<ReadTransaction>,
        code: &HeadCode,
        commit: u64,
        db: &Arc<Db>,
        publications: &Arc<AtomicU64>,
    ) -> Self {
        // reason: the count is a statistic; no other memory is published through it.
        let _ = publications.fetch_add(1, Ordering::Relaxed);
        let numbers =
            Mutex::new(std::collections::HashMap::with_hasher(*published.authorities.hasher()));
        Self {
            published,
            sources,
            held_roots: None,
            read,
            blocks: OnceLock::new(),
            bodies: OnceLock::new(),
            key_lookup: OnceLock::new(),
            numbers,
            metadata: OnceLock::new(),
            identities: OnceLock::new(),
            history_start: OnceLock::new(),
            clock: OnceLock::new(),
            code: *code,
            commit,
            source_charge: None,
            publications: Arc::clone(publications),
            db: Arc::clone(db),
        }
    }

    /// Opens the public file catalogue for a reader of this publication.
    pub(crate) fn public_catalogue(&self) -> FileCatalogue<'_> {
        let floor = self.published.first_kept;
        FileCatalogue { rows: &self.published.catalogue, public: floor != 0, floor }
    }

    /// Opens the file catalogue `access` names for a test reader of this publication.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn file_catalogue(&self, access: FileAccess) -> FileCatalogue<'_> {
        match access {
            FileAccess::Public => self.public_catalogue(),
            FileAccess::Physical => {
                FileCatalogue { rows: &self.published.catalogue, public: false, floor: 0 }
            }
        }
    }

    /// Scope a history statement to the rows and native file identities its inputs can name.
    pub(crate) fn history(
        &self,
        entries: &[Entry],
        blocks: &RangeInclusive<u32>,
        blocks_per_file: u32,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Self, StoreError> {
        let mut charge = import::charge(budget, 0)?;
        let mut facts = self.published.clone();
        facts.merkle = MerkleValues::new(Vec::new())?;
        facts.catalogue = self.published.catalogue.history(entries, blocks);
        charge.grow(facts.catalogue.slice_bytes()?)?;
        let first_range = *blocks.start() / blocks_per_file * blocks_per_file;
        let range = first_range..=*blocks.end();
        facts.indexes = self
            .published
            .indexes
            .iter()
            .filter(|(first, _)| range.contains(first))
            .map(|(first, index)| (*first, index.clone()))
            .collect();
        let index_bytes = facts
            .indexes
            .len()
            .checked_mul(size_of::<(u32, crate::state::index::Index)>())
            .ok_or(StoreError::SizeOverflow)?;
        charge.grow(index_bytes)?;
        self.history_scope(facts, *blocks.end(), charge)
    }

    /// The physical replay inputs for a typed lookup, with the same upper bound as its history.
    pub(crate) fn lookup_history(
        &self,
        through: u32,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Self, StoreError> {
        self.history_scope(self.published.clone(), through, import::charge(budget, 0)?)
    }

    /// Holds the canonical roots and generation sources a history read can name.
    fn history_scope(
        &self,
        mut facts: Published,
        through: u32,
        mut charge: shukuzo_core::memory::Charge,
    ) -> Result<Self, StoreError> {
        let roots = self.history_roots(through, &mut charge)?;
        facts.held = self.published.held.only_base();
        let kept = self.sources.partition_point(|(_, range, _)| *range.start() <= through);
        let mut sources = Vec::new();
        charge.reserve(&mut sources, kept)?;
        sources.extend(self.sources.iter().take(kept).cloned());
        let clips_last = match sources.last_mut() {
            Some((_, range, lineage)) if through < *range.end() => {
                *lineage = lineage.through(through, &mut charge)?;
                *range = *range.start()..=through;
                true
            }
            Some(_) | None => false,
        };
        // reason: the publication captures one lineage for each generation. Share the list
        // whenever the capture needs every generation through its end.
        if clips_last || kept < facts.generations.len() {
            let mut generations = Vec::new();
            charge.reserve(&mut generations, kept)?;
            generations.extend(facts.generations.iter().take(kept).cloned());
            if let Some(last) = generations.last_mut() {
                last.blocks = *last.blocks.start()..=(*last.blocks.end()).min(through);
            }
            facts.generations = Arc::new(generations);
        }
        charge.grow(
            size_of::<Self>() + size_of::<shukuzo_core::memory::Charge>() + 2 * size_of::<usize>(),
        )?;
        let mut captured = Self::with_sources(
            facts,
            sources,
            Arc::clone(&self.read),
            &self.code,
            self.commit,
            &self.db,
            &self.publications,
        );
        captured.held_roots = Some(roots);
        if charge.budget().is_some() {
            captured.source_charge = Some(Box::new(charge));
        }
        Ok(captured)
    }

    /// The finalized held roots a scoped history can name, in block order.
    fn history_roots(
        &self,
        through: u32,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Box<[Arc<Branch>]>, StoreError> {
        let drained = self.published.drained();
        let mut roots = Vec::new();
        let through = match self.published.committed {
            Some(head) => through.min(head.number()),
            None => drained,
        };
        if through > drained {
            // reason: the finalized path through the requested end is held before it drains.
            let _ = self.published.branch_at(through);
            let count =
                usize::try_from(through - drained).expect("the held block count fits usize");
            charge.reserve(&mut roots, count)?;
            for block in drained + 1..=through {
                roots.push(Arc::clone(self.published.branch_at(block)));
            }
        }
        Ok(roots.into_boxed_slice())
    }

    /// The held part of a finalized block within this publication's read scope.
    pub(crate) fn branch_at(&self, block: u32) -> &Arc<Branch> {
        let Some(roots) = &self.held_roots else { return self.published.branch_at(block) };
        let drained = self.published.drained();
        if block <= drained {
            return self.published.held.drained();
        }
        let index = usize::try_from(block - drained - 1).expect("a held block offset fits usize");
        roots.get(index).expect("the requested block lies in the captured history")
    }

    /// The last held part a reader can name in this publication.
    pub(crate) fn held_tip(&self) -> &Arc<Branch> {
        if let Some(roots) = &self.held_roots {
            return match roots.last() {
                Some(root) => root,
                None => self.published.held.drained(),
            };
        }
        match self.published.committed {
            Some(head) => self.published.branch_at(head.number()),
            None => self.published.held.drained(),
        }
    }

    pub(crate) fn lineage(
        &self,
        generation: &Arc<crate::generation::Generation>,
    ) -> &Arc<crate::state::Lineage> {
        // reason: publication construction captures one lineage for each generation.
        let (_, (_, _, lineage)) = self
            .published
            .generations
            .iter()
            .zip(&self.sources)
            .find(|(live, _)| Arc::ptr_eq(&live.generation, generation))
            .expect("a selected generation belongs to the committed publication");
        lineage
    }

    pub(crate) fn holding(&self, block: u32) -> crate::state::kept::Holding<'_> {
        crate::state::kept::Holding { committed: self, block }
    }

    pub(crate) fn blocks(
        &self,
    ) -> Result<&ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>, StoreError> {
        self.block_rows().map(Arc::as_ref)
    }

    pub(crate) fn block_rows(
        &self,
    ) -> Result<&Arc<ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>>, StoreError>
    {
        opened(&self.blocks, || Ok(Arc::new(self.read.open_table(crate::block::BLOCKS)?)))
    }

    pub(crate) fn bodies(
        &self,
    ) -> Result<&ReadOnlyTable<crate::block::Key, &'static [u8]>, StoreError> {
        self.body_rows().map(Arc::as_ref)
    }

    pub(crate) fn body_rows(
        &self,
    ) -> Result<&Arc<ReadOnlyTable<crate::block::Key, &'static [u8]>>, StoreError> {
        opened(&self.bodies, || Ok(Arc::new(self.read.open_table(crate::block::BODIES)?)))
    }

    /// The closing frontier this publication's immutable metadata and files describe.
    pub(crate) fn history_start(
        &self,
        blocks_per_file: u32,
    ) -> Result<Option<close::HistoryStart>, StoreError> {
        opened(&self.history_start, || {
            close::start_at(
                &self.read,
                self.published.committed.as_ref(),
                self.metadata()?,
                blocks_per_file,
            )
        })
        .copied()
    }

    pub(crate) fn key_lookup(&self) -> Result<&ReadOnlyTable<[u8; HASH_LEN], u32>, StoreError> {
        opened(&self.key_lookup, || Ok(self.read.open_table(KEY_LOOKUP)?))
    }

    /// The number `KEY_LOOKUP` gives the finalized block `hash` in this snapshot, read once per
    /// publication for the first `NUMBERS` blocks its reads name.
    pub(crate) fn finalized_number(&self, hash: &H256) -> Result<Option<u32>, StoreError> {
        if let Some(number) = self.numbers.lock().get(&hash.0) {
            return Ok(Some(*number));
        }
        let Some(number) = self.key_lookup()?.get(hash.0)?.map(|number| number.value()) else {
            return Ok(None);
        };
        let mut numbers = self.numbers.lock();
        if numbers.len() < NUMBERS {
            let _ = numbers.insert(hash.0, number);
        }
        Ok(Some(number))
    }

    pub(crate) fn metadata(&self) -> Result<&ReadOnlyTable<u8, u32>, StoreError> {
        opened(&self.metadata, || Ok(self.read.open_table(METADATA)?))
    }

    pub(crate) fn identities(
        &self,
    ) -> Result<&ReadOnlyTable<u32, Option<[u8; HASH_LEN]>>, StoreError> {
        opened(&self.identities, || Ok(self.read.open_table(code::history::IDENTITIES)?))
    }

    /// The authenticated code identity at `block`, shared by every State of this head.
    pub(crate) fn code_hash(&self, block: u32) -> Result<Option<H256>, StoreError> {
        let code = if self.published.committed.map(|head| head.number()) == Some(block) {
            match self.code {
                HeadCode::Recorded(identity) => Some(identity),
                HeadCode::Unrecorded => None,
            }
        } else {
            code::history::at(self, block)?
        };
        let Some(code) = code else { return Err(StoreError::MissingRecord) };
        Ok(code)
    }
}

/// Each leased block's count, the blocks a removal claim excludes leases from, and the
/// acquisitions waiting for that claim.
#[derive(Default)]
pub(crate) struct Leased {
    counts: BTreeMap<u32, usize>,
    /// The first block a claim leaves leasable: every lease below it waits.
    claimed: Option<u32>,
    waiting: usize,
}

/// The lease counts under one leaf mutex, with the condition a claim's release signals.
#[derive(Default)]
pub(crate) struct Leases {
    held: Mutex<Leased>,
    released: parking_lot::Condvar,
}

impl Leases {
    fn lease(self: &Arc<Self>, number: u32) -> Lease {
        let mut held = self.held.lock();
        while held.claimed.is_some_and(|below| number < below) {
            held.waiting += 1;
            self.released.wait(&mut held);
            held.waiting -= 1;
        }
        let count = held.counts.entry(number).or_insert(0);
        *count = count.checked_add(1).expect("block leases fit addressable memory");
        Lease { number, leases: Arc::clone(self) }
    }
}

#[clippy::has_significant_drop]
pub(crate) struct Lease {
    number: u32,
    leases: Arc<Leases>,
}

impl Lease {
    pub(crate) fn number(&self) -> u32 {
        self.number
    }
}

/// What keeps a multi-call reader's blocks between its calls. Its lease names the first block
/// the reader serves; what a call reads below it are that block's prerequisites, which the
/// publication the call holds keeps by rule.
pub(crate) enum Hold {
    /// The node's own bounded work: its lease keeps the blocks' history below the window.
    Work(Lease),
    /// A client's read: each call refuses a block the publication it reads no longer holds.
    Read(Lease),
    /// A reader that has captured every source it can use.
    Captured(u32),
}

impl Hold {
    /// A hold of the same owner at `block`.
    pub(crate) fn at(&self, block: u32) -> Self {
        match self {
            Self::Work(lease) => Self::Work(lease.leases.lease(block)),
            Self::Read(lease) => Self::Read(lease.leases.lease(block)),
            Self::Captured(_) => Self::Captured(block),
        }
    }

    /// Releases a client's selection lease once it owns its committed sources.
    pub(crate) fn captured(self) -> Self {
        match self {
            Self::Read(lease) => Self::Captured(lease.number),
            Self::Work(_) | Self::Captured(_) => self,
        }
    }

    /// The first block this reader serves.
    pub(crate) fn block(&self) -> u32 {
        match self {
            Self::Work(lease) | Self::Read(lease) => lease.number,
            Self::Captured(block) => *block,
        }
    }

    /// Refuses `block`, the lowest block this reader's call reaches, where `published`, the
    /// publication the call reads files from, no longer holds the block it serves there: `block`,
    /// or the hold's own where `block` is one of its prerequisites.
    pub(crate) fn check(&self, published: &Published, block: u32) -> Result<(), StoreError> {
        match self {
            Self::Work(_) => Ok(()),
            Self::Read(lease) => published.kept_from(block.max(lease.number)),
            Self::Captured(first) => published.kept_from(block.max(*first)),
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut held = self.leases.held.lock();
        let count = held.counts.get_mut(&self.number).expect("captured block lease exists");
        *count -= 1;
        if *count == 0 {
            let _ = held.counts.remove(&self.number);
        }
    }
}

/// The exclusive right to commit one removal of reconstructible history: no lease of a block whose
/// history it removes exists while it lives, and a fresh lease of such a block waits for its drop,
/// after the removal installs or fails.
#[clippy::has_significant_drop]
pub(crate) struct Claim {
    leases: Arc<Leases>,
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.leases.held.lock().claimed = None;
        let _ = self.leases.released.notify_all();
    }
}

/// Each live kept-file identity by content hash; an identity removes its own entry as it drops.
#[expect(
    clippy::disallowed_types,
    reason = "the entry must not keep its identity alive, or the identity could never drop and remove it"
)]
pub(crate) type Pins = BTreeMap<H256, Weak<pin::Identity>>;

/// Each index entry's candidate entries and their key positions.
type Candidates = BTreeMap<Entry, BTreeMap<Entry, Vec<usize>>>;

#[expect(
    clippy::disallowed_types,
    reason = "the table opens on the first read that needs it and stays open for the publication's life"
)]
fn opened<T>(
    table: &OnceLock<T>,
    open: impl FnOnce() -> Result<T, StoreError>,
) -> Result<&T, StoreError> {
    if let Some(table) = table.get() {
        return Ok(table);
    }
    crate::probe::count(crate::probe::Site::TableOpened, 1);
    let opened = open()?;
    Ok(table.get_or_init(|| opened))
}

/// Each generation of `published` with its undrained source, as its publication holds them.
fn undrained(published: &Published) -> IndexedRanges {
    published
        .generations
        .iter()
        .map(|LiveGeneration { ordinal, blocks: range, generation }| {
            (
                *ordinal,
                range.clone(),
                // reason: publication construction precedes the drain's release of the
                // writer's undrained roots.
                generation.source().expect("a commit owns its undrained sources"),
            )
        })
        .collect()
}

/// The code identity at the finalized head `number` that `identities` records.
fn head_code(
    identities: &impl ReadableTable<u32, Option<[u8; code::history::HASH_LEN]>>,
    number: u32,
) -> Result<HeadCode, StoreError> {
    crate::probe::count(crate::probe::Site::CodeIdentityRead, 1);
    Ok(match code::history::before::<code::history::CodeHash>(identities, number)? {
        Some(identity) => HeadCode::Recorded(identity),
        None => HeadCode::Unrecorded,
    })
}

/// [`head_code`] as `write` holds it, its own writes included, for a publication made before
/// its commit.
fn written_code(write: &WriteTransaction, published: &Published) -> Result<HeadCode, StoreError> {
    let Some(head) = published.committed else { return Ok(HeadCode::Unrecorded) };
    head_code(&write.open_table(code::history::IDENTITIES)?, head.number())
}

/// One of a store's databases: the node's, which it writes, or a reader's, which the reader opened
/// read-only and so leaves as it found it.
pub(crate) enum Db {
    Writer(Database),
    Reader(redb::ReadOnlyDatabase),
}

impl redb::ReadableDatabase for Db {
    fn begin_read(&self) -> Result<ReadTransaction, redb::TransactionError> {
        match self {
            Self::Writer(db) => db.begin_read(),
            Self::Reader(db) => db.begin_read(),
        }
    }

    fn cache_stats(&self) -> redb::CacheStats {
        match self {
            Self::Writer(db) => db.cache_stats(),
            Self::Reader(db) => db.cache_stats(),
        }
    }
}

impl Db {
    /// The database a write changes, which a reader's open does not have.
    pub(crate) fn writer(&self) -> Result<&Database, StoreError> {
        match self {
            Self::Writer(db) => Ok(db),
            Self::Reader(_) => Err(StoreError::ReadOnly),
        }
    }

    pub(crate) fn begin_write(&self) -> Result<WriteTransaction, StoreError> {
        Ok(self.writer()?.begin_write()?)
    }

    /// Whether a reader opened this database.
    pub(crate) const fn reads_only(&self) -> bool {
        matches!(self, Self::Reader(_))
    }
}

/// Store and Core field comments own the lock order. Acquire a named predecessor first only
/// when both guards are needed; independent branches have no relative order. A leaf guard takes
/// no further Store/Core lock; internal resource-account locks are outside this classification.
#[clippy::has_significant_drop]
pub(crate) struct Core {
    pub slots: block_times::Slots,
    pub hasher: crate::SeedableRandomState,
    pub chain: Arc<Chain>,
    /// After files when nested. Serializes the first computation of an availability slot's
    /// timeline, which a reader waiting for it can cancel.
    pub db: Arc<Db>,
    /// The state database, whose snapshots publications hold as their views; under the closing
    /// slot, which every writer of it but the state import and open takes.
    pub state: Arc<Db>,
    /// The counts of the state database's writes, labelled by its name.
    pub state_writes: crate::metrics::Writes,
    /// The live publications, each counted from its construction to its drop.
    #[expect(
        clippy::disallowed_types,
        reason = "every publication adds itself on construction and removes itself on drop, from any thread"
    )]
    pub publications: Arc<AtomicU64>,
    /// The counts of the store's writes, which `db`'s backend shares.
    pub writes: crate::metrics::Writes,
    /// Leaf block-cache shards; their guards never span I/O or admission callbacks.
    pub cache: Arc<crate::cache::Cache>,
    /// Leaf storage-value shards, by block hash, child trie and key; their guards never span I/O
    /// or a callback.
    pub values: crate::cache::Values,
    /// The finalized block's merkle values a State last reconstructed, with the block and root
    /// they were checked against, so the next State of that block, such as each page of a
    /// paged read, takes them instead of rebuilding them. A leaf guard held only to compare and
    /// share the slot.
    pub reconstructed: Mutex<Option<Reconstructed>>,
    /// The kept and spilled files whose identity holds an open descriptor.
    pub open_files: Gauge<U64>,
    /// Checks at which a held import found the backlog full and waited for the drain.
    pub import_waits: Counter<U64>,
    /// The run files one scratch merge reads at once, from the merges' share of the descriptors.
    pub scratch_fan_in: usize,
    pub directory: PathBuf,
    /// After Store.closing and before Core.writing. Shared while capturing readers' facts and
    /// leases and while a drain mints its file's identity; exclusive while
    /// closing, pruning or execution recording record or remove files. States and per-call
    /// readers never take it: their publications own the identities they read.
    pub files: RwLock<()>,
    /// The last installed publication. A failed commit installs nothing, so reads go through the
    /// last one: errors its reads meet propagate, `PreviousIo` where a read opens a table after a
    /// failed write, which also refuses further writes, while tables it already opened may still
    /// answer from its snapshot; a poisoned transaction rolls back and leaves redb usable.
    pub published: ArcSwap<Committed>,
    /// After files and before tree and overlay; held through commit and publication installation.
    pub writing: Mutex<()>,
    /// Only writing changes this; the next flush includes preceding unflushed commits.
    #[expect(
        clippy::disallowed_types,
        reason = "the writer sets the flag under writing, and the flush and close paths read it"
    )]
    pub unflushed: AtomicBool,
    /// The last commit identifier handed out.
    #[expect(
        clippy::disallowed_types,
        reason = "every commit and opened publication takes the next identifier from any thread"
    )]
    pub commits: AtomicU64,
    /// The store's configured pruning, which bounds every publication's window.
    pub pruning: Pruning,
    /// Every held block's versions, the tree's and the generations' alike.
    pub held: Arc<crate::state::NonCanonicalOverlay>,
    /// Before retired; identity creation and unlink rechecks may nest that queue guard.
    pub pins: Arc<Mutex<Pins>>,
    /// Before GRANDPA's authority set and the SDK import lock. Held through one prepared import.
    pub preparing: Mutex<()>,
    /// Leaf; a publication guard clears this before preparing is released.
    pub prepared: Mutex<Option<(H256, crate::prepare::Handoff)>>,
    /// The points of this store's work where its tests run their faults.
    pub counts: crate::Counted,
    /// Leaf: content identities whose bytes or checksums this process admitted.
    pub checked: Arc<Mutex<pin::Checked>>,
    /// Leaf, after pins when nested. Pop releases this guard before an identity lookup or unlink.
    pub retired: Arc<Mutex<pin::Retired>>,
    /// Leaf, taken before any other guard except `preparing`: the blocks reads lease, and the
    /// removal claim a fresh lease waits out. A claim is taken under `files` written and
    /// `writing`, so a lease taken under either never waits.
    pub leases: Arc<Leases>,
    pub lock_guard: Arc<Lock>,
    /// Last, so it drops after `db` and the directory lock: its signal follows redb's close.
    pub closed: Closing,
}

/// The guards a commit admitted by `Store::admit` holds: closing and the files lock where a
/// finalized reimport prepared, and the writer.
struct WriteGuards<'store> {
    closing: Option<MutexGuard<'store, Option<CommittedHead>>>,
    files: Option<parking_lot::RwLockWriteGuard<'store, ()>>,
    writing: MutexGuard<'store, ()>,
}

/// The consistent head a closed database holds, or why it could not be read, shared by every
/// waiter.
type Head = Result<Option<(u32, H256)>, Arc<StoreError>>;

/// The store's database close, which waiters observe.
///
/// It is set once the last owner of the store's core, the `Store` or any capture of it, has
/// dropped redb, whose drop closes the database. Every transaction is begun and ended under a
/// borrow of that core, so none outlives it, and every commit is made through a `Store`, which
/// owns the core: the head read as the core drops is the last one committed.
#[derive(Clone)]
pub struct Closed {
    signal: Arc<(Mutex<Option<Head>>, parking_lot::Condvar)>,
    progress: Arc<progress::Progress>,
}

impl fmt::Debug for Closed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Closed").finish_non_exhaustive()
    }
}

impl Closed {
    /// Whether the database has closed, waiting at most `timeout` for it.
    pub fn wait(&self, timeout: core::time::Duration) -> bool {
        let mut closed = self.signal.0.lock();
        if closed.is_none() {
            let _ = self.signal.1.wait_for(&mut closed, timeout);
        }
        closed.is_some()
    }

    /// The consistent head the database closed at, once it has closed.
    pub fn head(&self) -> Option<Head> {
        self.signal.0.lock().clone()
    }

    /// The end of the store's progress, read after its database closed too: a failure of the
    /// store's own during an orderly stop is recorded until the last owner drops.
    pub fn end(&self) -> Option<End> {
        self.progress.ended()
    }
}

/// The close signal and the head the core read as it dropped, published once redb has closed.
#[clippy::has_significant_drop]
pub(crate) struct Closing {
    signal: Closed,
    head: Option<Head>,
}

impl Closing {
    /// The close of a store that has just opened: nothing has closed and no head is read.
    fn new(progress: &Arc<progress::Progress>) -> Self {
        Self {
            signal: Closed { signal: Arc::default(), progress: Arc::clone(progress) },
            head: None,
        }
    }
}

impl Drop for Core {
    fn drop(&mut self) {
        let flushed = {
            let _writing_guard = self.writing.lock();
            self.flush()
        };
        self.closed.head = Some(flushed.and_then(|()| self.head()).map_err(Arc::new));
    }
}

impl Drop for Closing {
    fn drop(&mut self) {
        // reason: `Core::drop` reads the head before any field drops.
        *self.signal.signal.0.lock() = Some(self.head.take().expect("the core read its head"));
        let _ = self.signal.signal.1.notify_all();
    }
}

impl Core {
    /// Return allocator-free blocks of the chain and state databases to the filesystem.
    fn release_unused(&self) -> Result<(), StoreError> {
        for (name, db) in [("state", &self.state), ("chain", &self.db)] {
            match db.writer()?.release_unused_space()? {
                redb::StorageRelease::Inactive | redb::StorageRelease::Released => {}
                redb::StorageRelease::Unsupported => {
                    log::warn!("{name} database filesystem cannot release unused blocks");
                }
                redb::StorageRelease::Failed(error) => {
                    log::error!("could not release unused {name} database blocks: {error}");
                }
            }
        }
        Ok(())
    }

    /// Runs the hook a test set for `site` in this store's table, for the tests that run a fault
    /// at a named point.
    pub(crate) fn reach(&self, site: crate::probe::Site<'_>) {
        cfg_select! {
            test => self.counts.reach(site),
            _ => {
                let _ = (&self.counts, site);
            }
        }
    }

    /// The failure a test armed at `site` with [`Store::inject`], after its hook ran; production
    /// arms none.
    pub(crate) fn failure(&self, site: Site) -> Option<StoreError> {
        cfg_select! {
            test => self.counts.failure(crate::probe::Site::Fault(site)),
            _ => {
                let _ = (&self.counts, site);
                None
            }
        }
    }

    /// Reports `event` of this store through the effects it was opened with.
    pub(crate) fn report(&self, event: &crate::sync::Event) {
        crate::sync::report(self.writes.effects, &self.directory, event);
    }

    /// The finalized position committed with the committed open rows.
    fn head(&self) -> Result<Option<(u32, H256)>, StoreError> {
        Ok(resume(&self.db.begin_read()?)?.committed.map(|head| (head.number, head.hash)))
    }

    /// Leases `number`, waiting out a claimed removal until it installs or fails; the caller then
    /// checks a publication loaded after this returns, which serves `number` or refuses it.
    pub(crate) fn lease(&self, number: u32) -> Lease {
        self.leases.lease(number)
    }

    pub(crate) fn leased(&self) -> Option<u32> {
        self.leases.held.lock().counts.first_key_value().map(|(&number, _)| number)
    }

    /// The claim of a removal that leaves the history of the blocks below `start` only: a lease
    /// at or above `start` reads none of what it removes, so it neither blocks the claim nor
    /// waits for it.
    /// A remover, which the closing slot serializes, takes it at its final check under `files`
    /// written and `writing` and holds it through its install; none while another exists or an
    /// acquisition waits.
    #[expect(
        clippy::disallowed_methods,
        reason = "the range's lower bound is unbounded, so it never exceeds the upper bound"
    )]
    pub(crate) fn claim_below(&self, start: u32) -> Option<Claim> {
        let mut held = self.leases.held.lock();
        if held.waiting != 0 || held.counts.range(..start).next().is_some() {
            return None;
        }
        held.claimed = Some(start);
        Some(Claim { leases: Arc::clone(&self.leases) })
    }

    /// The next commit identifier, consumed whether or not the commit it names succeeds.
    fn identifier(&self) -> Result<u64, StoreError> {
        // reason: identifiers are handed out in one total order, and no other memory depends on them.
        let last =
            self.commits.try_update(Ordering::SeqCst, Ordering::SeqCst, |last| last.checked_add(1));
        let Ok(last) = last else { return Err(StoreError::OrdinalOverflow) };
        Ok(last + 1)
    }

    /// The writer holds writing until install. A failed commit installs nothing. A poisoned
    /// transaction rolls back and leaves redb writable; any other redb error may follow an applied
    /// commit, after which redb refuses writes until reopen.
    pub(crate) fn commit(
        &self,
        write: WriteTransaction,
        next: Published,
        durability: Durability,
    ) -> Result<Committed, StoreError> {
        let next = self.next_facts(next, &write)?;
        let commit = self.identifier()?;
        // reason: everything the publication reads is read before the commit, so no failure
        // falls between a commit and its install but the read handle's, which only a failed
        // database returns.
        let code = written_code(&write, &next)?;
        let flushed = match durability {
            Durability::Flushed => {
                // reason: the writing lock orders this load with every commit of the head.
                if let Some(previous) = self.published.load().published.committed
                    && (self.unflushed.load(Ordering::SeqCst) || next.committed != Some(previous))
                {
                    self.slots.sync(&self.writes);
                }
                crate::sync::commit(write, &self.writes)?;
                true
            }
            Durability::Unflushed => {
                crate::sync::commit_unflushed(write, &self.writes)?;
                false
            }
        };
        // reason: only the holder of writing stores the flag, and the flush that reads it holds writing too.
        self.unflushed.store(!flushed, Ordering::SeqCst);
        let read = Arc::new(self.db.begin_read()?);
        let sources = undrained(&next);
        Ok(Committed::with_sources(
            next,
            sources,
            read,
            &code,
            commit,
            &self.db,
            &self.publications,
        ))
    }

    /// `error` as a write returns it to code that does not end the store, the SDK's import queue
    /// or a query: a failure of the database's storage, wherever the write met it, ends the
    /// store's progress with it, since redb refuses writes after it until the store reopens and a
    /// reopen in this process could meet the same cause again. Any other failure, a transaction
    /// a panic poisoned among them, refuses only its own write and ends nothing.
    pub(crate) fn failed(&self, error: StoreError) -> StoreError {
        if error.storage_failed() { self.closed.signal.progress.fail(error) } else { error }
    }

    /// The caller holds writing. No write transaction is opened without unflushed commits.
    fn flush(&self) -> Result<(), StoreError> {
        // reason: the caller holds writing, which orders this load after the store of the flag.
        if self.unflushed.load(Ordering::SeqCst) {
            self.publish(self.db.begin_write()?, self.facts(), Durability::Flushed)?;
        }
        Ok(())
    }

    fn restore_facts(
        &self,
        published: &mut Published,
        read: &ReadTransaction,
    ) -> Result<(), StoreError> {
        self.read_facts(published, &read.open_table(METADATA)?)
    }

    /// The writer excludes every other commit from its commit through `read`, so `read` is
    /// exactly the snapshot `published` was prepared from.
    fn publication(
        &self,
        published: Published,
        commit: u64,
        read: ReadTransaction,
    ) -> Result<Committed, StoreError> {
        Committed::new(published, read, commit, &self.db, &self.publications)
    }

    /// Commits `write`, whose final mutation the caller applied, with `next`'s facts, and
    /// installs the publication.
    pub(crate) fn publish(
        &self,
        write: WriteTransaction,
        next: Published,
        durability: Durability,
    ) -> Result<(), StoreError> {
        self.install(self.commit(write, next, durability)?);
        Ok(())
    }

    /// The installed publication's facts, for the next commit to change.
    pub(crate) fn facts(&self) -> Published {
        self.published.load().published.clone()
    }

    /// The scalar publication facts of `write`, after its final mutation.
    fn next_facts(
        &self,
        mut published: Published,
        write: &WriteTransaction,
    ) -> Result<Published, StoreError> {
        published.revision = catalogue_revision(&write.open_table(CATALOGUE_REVISION)?)?;
        published.committed = heads(&write.open_table(RESUME)?)?.committed;
        let metadata = write.open_table(METADATA)?;
        self.read_facts(&mut published, &metadata)?;
        Ok(published)
    }

    /// Derives the facts reads decide by from a commit's `metadata`, at the head `published`
    /// names, or the authority set's head before the first finalized one.
    fn read_facts(
        &self,
        published: &mut Published,
        metadata: &impl ReadableTable<u8, u32>,
    ) -> Result<(), StoreError> {
        published.appended = self::metadata(metadata, APPENDED)?;
        published.validated = metadata.get(VALIDATED)?.map(|row| row.value());
        published.unvalidated = unvalidated(metadata, published.validated)?;
        published.complete = metadata_row(metadata, COMPLETE)?;
        published.lowest = metadata.get(LOWEST)?.map(|row| row.value());
        published.requested_first =
            published.finalized().map(|head| prune::first(&head, self.pruning.states, 0));
        published.first_kept = self::metadata(metadata, FIRST_KEPT)?;
        published.window = prune::committed(published, self.pruning.states);
        Ok(())
    }

    pub(crate) fn install(&self, committed: Committed) {
        self.published.store(Arc::new(committed));
    }

    /// Installs the current publication with `held` in the place of its held blocks. The caller
    /// holds writing, or recovers the store before any other owner of it exists.
    pub(crate) fn install_held(&self, held: HeldBlocks) -> Result<(), StoreError> {
        let commit = self.identifier()?;
        let current = self.published.load_full();
        let mut published = current.published.clone();
        published.held = held;
        self.install(Committed::with_sources(
            published,
            current.sources.clone(),
            Arc::clone(&current.read),
            &current.code,
            commit,
            &self.db,
            &self.publications,
        ));
        Ok(())
    }

    /// `published` with an execution's own pending records, which only that execution reads:
    /// its index derivation reads its parent state, which those records hold, through it. It is
    /// never installed, and drops with the recording that made it. The caller holds the files
    /// lock, so a fresh read of the chain database holds `published`'s catalogue.
    pub(crate) fn executing(&self, published: Published) -> Result<Arc<Committed>, StoreError> {
        let commit = self.identifier()?;
        Ok(Arc::new(self.publication(published, commit, self.db.begin_read()?)?))
    }

    /// `published` read through `view`, a publication only the close holds until its record
    /// installs that view. The closing slot excludes every change of the catalogue, so a fresh
    /// read of the chain database holds `published`'s.
    pub(crate) fn viewing(
        &self,
        published: &Published,
        view: Arc<view::View>,
    ) -> Result<Arc<Committed>, StoreError> {
        let mut viewed = published.clone();
        viewed.view = view;
        let commit = self.identifier()?;
        Ok(Arc::new(self.publication(viewed, commit, self.db.begin_read()?)?))
    }
}

/// The history store over one directory: flat state, history files, finality and the SDK backend.
pub struct Store {
    core: Arc<Core>,
    /// Before closing. The SDK client's import lock, which serializes block imports, as `sc-client-db`'s does; no
    /// reader, closing or other writer of files takes it, so a commit holding it may wait for a
    /// closing.
    import_lock: RwLock<()>,
    /// After `import_lock` and before Core.files. One closing at a time; every other writer of
    /// files takes this slot before the files lock, because a closing reads kept files and names its own before it references
    /// them. Commit never takes it, so import continues while a file range closes.
    /// The value is the last finalized head whose drain work was probed.
    closing: Mutex<Option<CommittedHead>>,
    /// Leaf, under writing. The writer's generation builder; readers use Core.published.
    overlay: RwLock<GenerationQueue>,
    /// Leaf SDK header-metadata cache, as `sc-client-db` keeps it.
    header_metadata: HeaderMetadataCache<shukuzo_core::block::Block>,
    /// Leaf. Finalized blocks' decoded headers by hash, with the proofs their rows keep,
    /// `sc-client-db`'s `CACHE_HEADERS` of them (`substrate/client/db/src/lib.rs:104`). A header
    /// enters only once this store's `KEY_LOOKUP` names its hash, as it names every block a block
    /// file holds, and `KEY_LOOKUP` never removes a row, so an entry's header never changes; a
    /// proof appended later advances the appended count past the entry's, whose read replaces it.
    headers: Mutex<LruMap<H256, Arc<blockchain::Decoded>, ByLength, crate::SeedableRandomState>>,
    /// After writing. Blocks imported above the finalized head and the
    /// pins the SDK client counts, whose rows
    /// every change commits before it changes the tree; publication changes under this guard,
    /// only under `writing` or for pins. Finality calls the SDK's
    /// `displaced_leaves_after_finalizing` under writing before this tree mutation.
    tree: RwLock<Tree>,
    /// Each commit and the store's end. Its guard follows tree and takes no other.
    progress: Arc<progress::Progress>,
    chain: Arc<Chain>,
    /// Leaf node-cache shards; their guards never span I/O or callbacks.
    nodes: Arc<SharedCache>,
    /// Leaf runtime-cache maps, keyed by content. Their guards end before preparation or I/O.
    runtimes: Arc<runtime::Cache>,
    /// Leaf. The authority set folded through the warp proofs the
    /// SDK verified, whose head the state import of the proofs' target finalizes, with each
    /// fragment it finalized and each set change it enacted, which that import keeps.
    warp: Mutex<Option<Warped>>,
    /// Leaf: GRANDPA sets derived over the authenticated ancestry, once per extent.
    sets: arc_swap::ArcSwapOption<gap::Sets>,
    /// The store's hold on import.
    holding: Holding,
    #[expect(
        clippy::disallowed_types,
        reason = "the tree lowers the pin and the store reads it, on different threads"
    )]
    lowest_pin: Arc<AtomicU64>,
    validation: arc_swap::ArcSwapOption<crate::execution::validation::Check>,
    /// The histograms of the registry the store opened with, none without one.
    metrics: Option<Metrics>,
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Store").field("chain", &self.chain).finish_non_exhaustive()
    }
}

/// A point in store work where a test runs its fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Site {
    /// Closing's attempt to take the closing slot, before it waits for the slot.
    Slot,
    /// The start of each closing pass, under the closing slot.
    Close,
    /// Retirement, after it finds a file has no owner and before it unlinks it.
    Unlink,
    /// A file range's close, after it applies the range to the state database and before it
    /// writes the range's files.
    Applied,
    /// A closing, after it writes and synchronizes its files and before the transaction that
    /// records them.
    Written,
    /// A file range's close, after its record installs.
    Recorded,
    /// A derive of an index file closing did not write, before it reads the closed history, which
    /// an armed fault fails as a failed read.
    Derive,
}

/// The store directory's exclusive lock, released when it drops. A child process spawned while
/// the lock is held refers to its open file until the child executes, so closing alone would
/// leave the directory locked after the store drops.
#[clippy::has_significant_drop]
pub(crate) struct Lock(fs::File);

impl Drop for Lock {
    fn drop(&mut self) {
        if let Err(error) = self.0.unlock() {
            log::debug!("store directory cannot be unlocked: {error}");
        }
    }
}

/// The database file of the store at `directory`.
fn database(directory: &Path) -> PathBuf {
    directory.join("store.redb")
}

// The state database's layouts, shared by creation and validation.
macro_rules! state_tables {
    ($transaction:ident, $required:ident) => {
        $required($transaction, view::METADATA)?;
        $required($transaction, STORE_ID)?;
        $required($transaction, view::APPLIED)?;
        $required($transaction, counts::LIVE)?;
    };
}

// The chain database's layouts, shared by creation and validation.
macro_rules! chain_tables {
    ($transaction:ident, $required:ident) => {
        $required($transaction, METADATA)?;
        $required($transaction, STORE_ID)?;
        $required($transaction, PRUNING)?;
        $required($transaction, CHAIN)?;
        $required($transaction, CATALOGUE_REVISION)?;
        $required($transaction, crate::execution::EXECUTED)?;
        $required($transaction, DRAINED)?;
        $required($transaction, FILES)?;
        $required($transaction, REPLAY_FILES)?;
        $required($transaction, PENDING)?;
        $required($transaction, RESUME)?;
        $required($transaction, KEY_LOOKUP)?;
        $required($transaction, crate::ethereum::OCCURRENCES)?;
        $required($transaction, finality::SIGNALS)?;
        $required($transaction, finality::AUTHORITY_SET)?;
        $required($transaction, finality::AUTHORITY_SET_CHANGES)?;
        $required($transaction, crate::store::blockchain::AUX)?;
        $required($transaction, crate::block::BLOCKS)?;
        $required($transaction, crate::block::BODIES)?;
        $required($transaction, crate::changes::CHANGES)?;
        $required($transaction, crate::changes::ORDER)?;
        $required($transaction, crate::unfinalized::DISPLACED)?;
        $required($transaction, crate::unfinalized::BEST)?;
        $required($transaction, crate::unfinalized::LEAVES)?;
        $required($transaction, crate::code::history::IDENTITIES)?;
        $required(
            $transaction,
            <crate::code::history::HeapPages as crate::code::history::Family>::TABLE,
        )?;
        $required($transaction, crate::runtime::PREPARED)?;
        $required($transaction, crate::runtime::METADATA_IDENTITIES)?;
    };
}

/// A database being checked against its format: its read transaction, and the names of the
/// tables the format declares, gathered as each is opened.
struct Inventory<'read> {
    read: &'read ReadTransaction,
    names: BTreeSet<String>,
}

/// Opens `table` in the inventory's database and records it as declared, refusing a store that
/// lacks it.
fn open_required<K: redb::Key + 'static, V: redb::Value + 'static>(
    inventory: &mut Inventory<'_>,
    table: TableDefinition<'_, K, V>,
) -> Result<(), StoreError> {
    let _ = inventory.names.insert(String::from(table.name()));
    // reason: each database's version table was opened, typed, when its version was read.
    if table.name() == METADATA.name() || table.name() == view::METADATA.name() {
        return Ok(());
    }
    inventory.read.open_table(table).map(drop).map_err(|error| required(table.name(), error))
}

/// Opens the tables of one trie kind of the current flat layout.
fn open_trie<K: redb::Key + 'static>(
    inventory: &mut Inventory<'_>,
    tables: &crate::state::flat::Definitions<K>,
) -> Result<(), StoreError> {
    open_required(inventory, tables.head)?;
    open_required(inventory, tables.values)?;
    open_required(inventory, tables.graves)
}

/// The refusal of a database in which the table `name` its format names does not open with
/// `error`: one that lacks it, or holds a multimap at its name.
fn required(name: &str, error: redb::TableError) -> StoreError {
    if matches!(error, redb::TableError::TableDoesNotExist(_)) {
        return StoreError::MissingEntry { name: String::from(name) };
    }
    if matches!(error, redb::TableError::TableIsMultimap(_)) {
        return StoreError::MistypedEntry { name: String::from(name) };
    }
    StoreError::from(error)
}

/// The store version the version table `table` of `read` records, read before any other
/// declaration.
fn stored_version(
    read: &ReadTransaction,
    table: TableDefinition<'_, u8, u32>,
) -> Result<Option<u32>, StoreError> {
    let rows = read.open_table(table).map_err(|error| required(table.name(), error))?;
    Ok(rows.get(0)?.map(|row| row.value()))
}

/// Refuses what `read` holds beyond `declared`, the tables its format declares: any multimap,
/// and any other table, which is another version of one of `families`, the derived families of
/// this database, only where it names one with a numeric version.
fn undeclared(
    read: &ReadTransaction,
    declared: &BTreeSet<String>,
    families: &[&str],
) -> Result<(), StoreError> {
    if let Some(table) = read.list_multimap_tables()?.next() {
        return Err(StoreError::UnexpectedEntry { name: String::from(table.name()) });
    }
    for table in read.list_tables()? {
        let name = table.name();
        if declared.contains(name) {
            continue;
        }
        let versioned = name.split_once('/').is_some_and(|(stem, version)| {
            numbered(version)
                && families
                    .iter()
                    .any(|family| family.split_once('/').is_some_and(|(held, _)| held == stem))
        });
        let name = String::from(name);
        return Err(if versioned {
            StoreError::UnsupportedDerivedTable { name }
        } else {
            StoreError::UnexpectedEntry { name }
        });
    }
    Ok(())
}

/// Refuses the store's own finality where `update` keeps a block above `head`: the store writes
/// GRANDPA's and BABE's live state at `head` only where no SDK verifier holds state above it.
fn alone_above(update: &crate::unfinalized::TreeUpdate, head: &H256) -> Result<(), StoreError> {
    match update.leaves().hashes().into_iter().find(|leaf| leaf != head) {
        Some(hash) => Err(StoreError::InvalidBlock { hash }),
        None => Ok(()),
    }
}

/// Whether `version` is a family version as a writer spells it: a number without a leading zero.
fn numbered(version: &str) -> bool {
    let digits = !version.is_empty() && version.bytes().all(|byte| byte.is_ascii_digit());
    digits && (version == "0" || !version.starts_with('0'))
}

/// Creates `table` in `write`.
fn create<K: redb::Key + 'static, V: redb::Value + 'static>(
    write: &WriteTransaction,
    table: TableDefinition<'_, K, V>,
) -> Result<(), StoreError> {
    let _ = write.open_table(table)?;
    Ok(())
}

/// Validates an admitted store against the requested chain inputs and pruning.
/// Returns the chain, the pruning and, for a changed pruning window, its first-kept bound, which
/// the caller records after validating the state database. A count of states and every state
/// never become each other; the count of bodies changes freely, since a body is kept wherever a
/// source holds it.
fn open_chain(
    read: &ReadTransaction,
    request: crate::chain::Request,
    requested: pruning::Request,
    pruning: Pruning,
    identity: crate::chain::Persisted,
) -> Result<(Arc<Chain>, Pruning, Option<u32>), StoreError> {
    let (blocks_per_file, pruning, changed) = {
        let heads = resume(read)?;
        // reason: the inputs bind at GRANDPA's head, so a hard fork declared above it is
        // crossed at the next finality, as the window's first block is counted from it.
        let finalized = heads.final_head();
        #[expect(clippy::disallowed_methods, reason = "an empty store binds its inputs at genesis")]
        let at = finalized.as_ref().map_or(0, FinalHead::number);
        let (blocks_per_file, checkpoint_changed) = request.check(identity, at)?;
        // reason: KEY_LOOKUP keeps every authenticated finalized header's hash, so a changed
        // checkpoint at or below the head names the kept canonical block only when it maps its
        // hash to its number.
        if checkpoint_changed
            && let Some((hash, number)) = request.checkpoint()
            && heads.committed.is_some_and(|head| number <= head.number)
            && read.open_table(KEY_LOOKUP)?.get(hash.0)?.map(|row| row.value()) != Some(number)
        {
            return Err(StoreError::CheckpointMismatch { block: number });
        }
        let requested = requested.admit(&pruning)?;
        if requested == pruning {
            (blocks_per_file, pruning, None)
        } else {
            let first_kept = metadata(&read.open_table(METADATA)?, FIRST_KEPT)?;
            let first_kept = match &finalized {
                Some(finalized_head) => prune::first(finalized_head, requested.states, first_kept),
                None => first_kept,
            };
            (blocks_per_file, requested, Some(first_kept))
        }
    };
    Ok((Arc::new(request.with_blocks_per_file(blocks_per_file)), pruning, changed))
}

/// The version of a chain database that is a store this binary opens, refusing one with no
/// version or another than this binary's or the one its open upgrades, or one whose tables are not
/// exactly those its format declares.
fn require_tables(read: &ReadTransaction) -> Result<u32, StoreError> {
    let version = stored_version(read, METADATA)?;
    let Some(version @ crate::format::STORE_UPGRADED..=crate::format::STORE) = version else {
        return Err(StoreError::UnsupportedVersion { found: version, opens: crate::format::STORE });
    };
    let mut inventory = Inventory { read, names: BTreeSet::new() };
    let held = &mut inventory;
    chain_tables!(held, open_required);
    // reason: an earlier version's store holds the Merkle table, and one an earlier binary left
    // the staged table, until its upgrade deletes them; one before the declaration history lacks
    // it until its upgrade derives it.
    if version < crate::format::STORE {
        let _ = held.names.insert(String::from(MERKLE.name()));
        let _ = held.names.insert(String::from(crate::unfinalized::STAGED.name()));
    } else {
        open_required(held, runtime::DURATIONS)?;
    }
    if version >= crate::format::DECLARED {
        open_required(held, code::declared::DECLARATIONS)?;
    }
    undeclared(
        read,
        &inventory.names,
        &[
            code::history::IDENTITIES.name(),
            HeapPages::TABLE.name(),
            runtime::PREPARED.name(),
            runtime::DURATIONS.name(),
            runtime::METADATA_IDENTITIES.name(),
            crate::ethereum::OCCURRENCES.name(),
        ],
    )?;
    Ok(version)
}

/// Creates the state database's tables in `write`.
fn create_state_tables(write: &WriteTransaction) -> Result<(), StoreError> {
    let created = write;
    state_tables!(created, create);
    crate::state::flat::create(write)
}

/// Commits a new store's first transaction: every table, each derived family at the version this
/// binary writes, its version, `pruning` and `chain`'s initial authority state.
fn initialize(
    db: &Database,
    chain: &Chain,
    pruning: &Pruning,
    identity: &[u8; STORE_ID_BYTES],
    writes: &crate::metrics::Writes,
) -> Result<(), StoreError> {
    let write = db.begin_write()?;
    let created = &write;
    chain_tables!(created, create);
    create(created, runtime::DURATIONS)?;
    create(created, code::declared::DECLARATIONS)?;
    let _ = write.open_table(STORE_ID)?.insert((), *identity)?;
    let _ = write.open_table(CATALOGUE_REVISION)?.insert((), 0)?;
    crate::unfinalized::write_leaves(&write, &mut crate::unfinalized::Leaves::new())?;
    let _ = chain.write(&write)?;
    chain.authority_set().write(&write, Recorder::Store)?;
    let mut metadata = write.open_table(METADATA)?;
    let _ = metadata.insert(0, crate::format::STORE)?;
    let _ = metadata.insert(GENERATION, 0)?;
    let _ = metadata.insert(OPEN, 0)?;
    let _ = metadata.insert(APPENDED, 0)?;
    let _ = metadata.insert(FLAT_ROWS, crate::state::flat::VERSION)?;
    let _ = metadata.insert(FIRST_KEPT, 0)?;
    drop(metadata);
    let _ = write.open_table(PRUNING)?.insert(0, pruning.encode().as_slice())?;
    crate::sync::commit(write, writes)
}

/// redb's `FileBackend` without its file lock, which the store directory's lock replaces, and
/// whose synchronization is the owner's, `crate::sync`. It counts redb's writes and
/// synchronizations of the database.
#[derive(Debug)]
pub(crate) struct FileBackend {
    pub file: fs::File,
    pub path: PathBuf,
    pub writes: crate::metrics::Writes,
}

impl FileBackend {
    /// `error` of `operation` on the database file, naming both.
    // reason: redb's `StorageError::Io` displays its io error and exposes no source, so the path
    // reaches the operator only inside the io error's own message; its kind is kept.
    fn failed(&self, operation: &str) -> impl FnOnce(std::io::Error) -> std::io::Error {
        move |error| {
            std::io::Error::new(
                error.kind(),
                format!("{operation} {}: {error}", self.path.display()),
            )
        }
    }
}

impl redb::StorageBackend for FileBackend {
    fn len(&self) -> std::io::Result<u64> {
        Ok(self.file.metadata().map_err(self.failed("read the length of"))?.len())
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
        self.file.read_exact_at(out, offset).map_err(self.failed("read"))?;
        self.writes
            .database_reads
            .inc_by(u64::try_from(out.len()).expect("a slice length fits in 64 bits"));
        Ok(())
    }

    // claim(accessor-prefix): redb's `StorageBackend` names this method.
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.file.set_len(len).map_err(self.failed("resize"))
    }

    #[cfg(target_os = "linux")]
    fn release_unused(&self, offset: u64, len: u64) -> std::io::Result<bool> {
        match rustix::fs::fallocate(
            &self.file,
            rustix::fs::FallocateFlags::PUNCH_HOLE | rustix::fs::FallocateFlags::KEEP_SIZE,
            offset,
            len,
        ) {
            Ok(()) => Ok(true),
            Err(rustix::io::Errno::OPNOTSUPP | rustix::io::Errno::NOSYS) => Ok(false),
            Err(err) => Err(self.failed("release unused pages of")(std::io::Error::from(err))),
        }
    }

    fn sync_data(&self) -> std::io::Result<()> {
        crate::sync::data(self.writes.effects, &self.file, &self.path);
        self.writes.database_syncs.inc();
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        self.file.write_all_at(data, offset).map_err(self.failed("write"))?;
        self.writes
            .database_bytes
            .inc_by(u64::try_from(data.len()).expect("a slice length fits in 64 bits"));
        Ok(())
    }
}

/// A borrowed local encoding, decoded only after the caller admits its allocation or version.
#[derive(Debug)]
pub(crate) struct Stored<T>(core::marker::PhantomData<T>);

impl<T: redb::Value + 'static> redb::Value for Stored<T> {
    type SelfType<'bytes> = &'bytes [u8];
    type AsBytes<'bytes> = &'bytes [u8];

    fn fixed_width() -> Option<usize> {
        T::fixed_width()
    }

    fn from_bytes<'bytes>(data: &'bytes [u8]) -> &'bytes [u8]
    where
        Self: 'bytes,
    {
        data
    }

    fn as_bytes<'bytes, 'source: 'bytes>(value: &'bytes &'source [u8]) -> &'bytes [u8] {
        value
    }

    fn type_name() -> redb::TypeName {
        T::type_name()
    }
}

impl<T: redb::Key + 'static> redb::Key for Stored<T> {
    fn compare(data1: &[u8], data2: &[u8]) -> core::cmp::Ordering {
        T::compare(data1, data2)
    }
}

/// A files-table record whose logical writes stay undecoded.
type StoredRecord = file::RecordOf<Stored<file::LogicalWrites>>;

/// The catalogue tuple with its variable SCALE fields still in their stored representation.
type RawRecord = Stored<StoredRecord>;
type RawCatalogue = TableDefinition<'static, (Stored<Kind>, u32), RawRecord>;

const RAW_FILES: RawCatalogue = TableDefinition::new("files");
const RAW_PENDING: RawCatalogue = TableDefinition::new("pending");
/// [`REPLAY_FILES`] with its kinds in their stored representation.
const RAW_REPLAY_FILES: TableDefinition<'_, (Stored<Kind>, u32), [u8; HASH_LEN]> =
    TableDefinition::new("replay_files");

/// Borrows writes from the redb tuple and decodes its SCALE range without trusting a typed guard.
fn catalogue_record(mut bytes: &[u8]) -> Result<file::RecordOf<&[u8]>, StoreError> {
    use file::raw::{field, u32le};

    let Some((&length, body)) = bytes.split_first() else {
        return Err(StoreError::MalformedRecord);
    };
    // redb uses one byte for the length of a current range, which occupies at most nine bytes.
    bytes = body;
    let width = <file::File as redb::Value>::fixed_width()
        .expect("a file record holds a fixed hash and length");
    let file = <file::File as redb::Value>::from_bytes(field(&mut bytes, width)?);
    let range = file::Range::decode_all(&mut field(&mut bytes, usize::from(length))?)?;
    let crc = u32le(&mut bytes)?;
    Ok(file::RecordOf { file, range, crc, writes: bytes })
}

/// Refuses a state database that is not one this binary opens, as [`require_tables`] refuses a
/// chain database.
fn open_state_tables(read: &ReadTransaction) -> Result<(), StoreError> {
    let version = stored_version(read, view::METADATA)?;
    if version != Some(crate::format::STATE) {
        return Err(StoreError::UnsupportedVersion { found: version, opens: crate::format::STATE });
    }
    let mut inventory = Inventory { read, names: BTreeSet::new() };
    let held = &mut inventory;
    state_tables!(held, open_required);
    match view::layout(read)? {
        Some(crate::state::flat::LAYOUT) => {
            open_trie(held, &crate::state::flat::MAIN)?;
            open_trie(held, &crate::state::flat::CHILDREN)?;
        }
        Some(crate::state::flat::upgrade::BRANCHED) => {
            open_trie(held, &crate::state::flat::MAIN)?;
            open_trie(held, &crate::state::flat::CHILDREN)?;
            open_required(held, crate::state::flat::upgrade::BRANCHES)?;
        }
        Some(crate::state::flat::upgrade::FROM) => {
            open_required(held, crate::state::flat::upgrade::STATE)?;
            open_required(held, crate::state::flat::upgrade::CHILDREN)?;
            open_required(held, crate::state::flat::upgrade::BRANCHES)?;
        }
        layout => return Err(StoreError::UnsupportedFlatLayout { found: layout }),
    }
    undeclared(read, &inventory.names, &[crate::state::flat::upgrade::BRANCHES.name()])
}

/// The uncommitted transaction recording the one head of a chain database of version
/// [`crate::format::STORE_UPGRADED`], both committed and finalized, as its finalized head too.
/// The open commits it before the store loads, which restores finality from that row; a repeat
/// writes the same row.
pub(crate) fn finalized_recorded(db: &Database) -> Result<WriteTransaction, StoreError> {
    let write = db.begin_write()?;
    {
        let mut resume = write.open_table(RESUME)?;
        if let Some(head) = heads(&resume)?.committed {
            record_finalized(&mut resume, &FinalHead::at_fork(&head))?;
        }
    }
    Ok(write)
}

/// The uncommitted transaction upgrading the chain database `db`: it deletes the Merkle table and
/// the staged table, and leaves the index files of the closed history that an earlier version left
/// to a lookup to the fill from block 0. An upgrade stopped before its commit leaves the earlier
/// version, and the next open repeats it; the state database is not written.
pub(crate) fn upgraded(db: &Database) -> Result<WriteTransaction, StoreError> {
    let write = db.begin_write()?;
    let _ = write.delete_table(MERKLE)?;
    let _ = write.delete_table(crate::unfinalized::STAGED)?;
    create(&write, runtime::DURATIONS)?;
    {
        let mut metadata = write.open_table(METADATA)?;
        if self::metadata(&metadata, 0)? < crate::format::INPUTS {
            let _ = metadata.insert(UNFILLED, 0)?;
        }
        let _ = metadata.insert(0, crate::format::STORE)?;
    }
    Ok(write)
}

/// Forgets in the upgrade `write` and in `next` the records of every index file whose blocks the
/// fill derives again, each of whose regions starts on a block whose parent the store keeps, so
/// the fill writes them as closing now does: versions before 8 also wrote an index snapshot
/// wherever the changes since the last one grew large, which no read needs.
fn forget_index_files(write: &WriteTransaction, next: &mut Published) -> Result<(), StoreError> {
    let mut rederived = BTreeMap::new();
    // The index files are the only derived kinds.
    for kind in next.catalogue.kinds().filter(|kind| kind.derived().is_some()) {
        for (_, row) in next.catalogue.range(kind, ..) {
            let record = row.record();
            let parent = record.range.blocks().start().checked_sub(1);
            *rederived.entry(record.file.hash()).or_insert(true) &=
                parent.is_none_or(|parent| parent >= next.first_kept);
        }
    }
    let mut keys = Vec::new();
    for kind in next.catalogue.kinds().filter(|kind| kind.derived().is_some()) {
        for (key, row) in next.catalogue.range(kind, ..) {
            if rederived.get(&row.record().file.hash()) == Some(&true) {
                keys.push(key.clone());
            }
        }
    }
    if keys.is_empty() {
        return Ok(());
    }
    let mut metadata = write.open_table(METADATA)?;
    let (mut files, mut replay) = (write.open_table(FILES)?, write.open_table(REPLAY_FILES)?);
    for key in &keys {
        let _ = files.remove(key)?;
        let _ = replay.remove(key)?;
        next.remove(key);
    }
    files_changed(&mut metadata, &mut write.open_table(CATALOGUE_REVISION)?)
}

/// Opens the store whose database file is `store_file`, checking it against `chain` and the
/// requested `pruning`, and records a changed pruning window. `database` builds the chain
/// database and `state_cache` is the cache bytes of the state database.
fn open_database(
    directory: &Path,
    admitted: Admitted,
    database: &redb::Builder,
    state_cache: u64,
    chain: crate::chain::Request,
    pruning: pruning::Request,
    writes: &crate::metrics::Writes,
) -> Result<Opened, StoreError> {
    let staged = matches!(admitted, Admitted::Staged(_));
    let (Admitted::Published(admitted) | Admitted::Staged(admitted)) = admitted;
    // reason: the execution discards each damaged checkpoint when it starts.
    let admission::Existing {
        db: inspected,
        state: inspected_state,
        read,
        version: _,
        chain: identity,
        pruning: stored,
        files,
        damaged: _,
    } = *admitted;
    let (chain, pruning, changed) = open_chain(&read, chain, pruning, stored, identity)?;
    drop((read, inspected, inspected_state));
    let pending = directory.join("pending");
    // reason: a creation that published its state is finished only once the pair and the request
    // are known good, and its state's name is durable before the main is named beside it.
    if staged {
        block_times::create(directory)?;
        crate::sync::directory(writes.effects, directory);
        writes.directory_syncs.inc();
        let destination = self::database(directory);
        fs::hard_link(self::database(&pending), &destination)
            .map_err(crate::error::access(&destination))?;
    }
    // reason: a creation that named its main and stopped can leave the name unsynchronized beside
    // the staged proof in `pending`; the name is made durable before this open writes the pair,
    // makes the node directory or removes the proof.
    if admission::present(&pending.join(admission::CREATING))?
        || admission::present(&self::database(&pending))?
    {
        crate::sync::directory(writes.effects, directory);
        writes.directory_syncs.inc();
    }
    let db = existing(self::database(directory), database, writes.clone())?;
    if files.legacy {
        admission::retire_derived_records(&db, writes)?;
    }
    let version = stored_version(&db.begin_read()?, METADATA)?;
    let upgrading = match version {
        Some(from @ crate::format::STORE_UPGRADED..crate::format::STORE) => Some(from),
        _ => None,
    };
    if upgrading == Some(crate::format::STORE_UPGRADED) {
        crate::sync::commit(finalized_recorded(&db)?, writes)?;
    }
    let state = view::open(directory, &builder(state_cache), writes)?;
    if let Some(first_kept) = changed {
        let write = db.begin_write()?;
        let _ = write.open_table(PRUNING)?.insert(0, pruning.encode().as_slice())?;
        let _ = write.open_table(METADATA)?.insert(FIRST_KEPT, first_kept)?;
        crate::sync::commit(write, writes)?;
    }
    Ok(Opened { db: Db::Writer(db), state: Db::Writer(state), chain, pruning, upgrading, files })
}

/// The store `admitted` for an open that only reads it, over the read-only databases admission
/// opened. A store whose format the node's next open upgrades is refused, since a reader writes
/// nothing.
fn reading(
    admitted: admission::Existing,
    request: crate::chain::Request,
) -> Result<Opened, StoreError> {
    // reason: a reader runs no execution; the node's discards each damaged checkpoint.
    let admission::Existing {
        db,
        state,
        read,
        version,
        chain: identity,
        pruning: stored,
        files,
        damaged: _,
    } = admitted;
    if version < crate::format::STORE {
        return Err(StoreError::UpgradePending { found: version });
    }
    // reason: a reader requests no pruning, which keeps the stored one, so no window changes.
    let (chain, pruning, _) =
        open_chain(&read, request, pruning::Request::default(), stored, identity)?;
    let (db, state) = (Db::Reader(db), Db::Reader(state));
    Ok(Opened { db, state, chain, pruning, upgrading: None, files })
}

/// The name a refusal gives the entry at `path`, a text only shown to the operator.
pub(crate) fn named(path: &Path) -> String {
    format!("{}", path.display())
}

/// What an open builds the store's databases with: the chain database's builder, the state
/// database's cache bytes and the write counters.
struct Databases<'open> {
    builder: &'open redb::Builder,
    state_cache: u64,
    writes: &'open crate::metrics::Writes,
}

/// The databases `source` names in `directory`, with the lock the admission took: those of an
/// existing store, created ones for a creating open holding `randomness`, and for a creating open
/// those of a creation it finishes.
fn open_source(
    directory: &Path,
    source: admission::Source,
    randomness: Option<&Randomness>,
    databases: &Databases<'_>,
    request: crate::chain::Request,
    requested: pruning::Request,
) -> Result<(Lock, Opened), StoreError> {
    let &Databases { builder, state_cache, writes } = databases;
    match source {
        admission::Source::Existing { lock, admitted } => {
            let opened = match randomness {
                Some(_) => open_database(
                    directory,
                    Admitted::Published(admitted),
                    builder,
                    state_cache,
                    request,
                    requested,
                    writes,
                )?,
                None => reading(*admitted, request)?,
            };
            Ok((lock, opened))
        }
        admission::Source::Fresh(lock) => {
            let Some(randomness) = randomness else {
                return Err(StoreError::MissingStore { path: PathBuf::from(directory) });
            };
            let opened = create_database(
                directory,
                builder,
                state_cache,
                request,
                requested,
                randomness,
                writes,
            )?;
            Ok((lock, opened))
        }
        // reason: only a creating open finishes a creation; another finds no store.
        admission::Source::Unnamed { lock, admitted } if randomness.is_some() => {
            let admitted = Admitted::Staged(admitted);
            let opened = open_database(
                directory,
                admitted,
                builder,
                state_cache,
                request,
                requested,
                writes,
            )?;
            Ok((lock, opened))
        }
        admission::Source::Absent | admission::Source::Unnamed { lock: _, admitted: _ } => {
            Err(StoreError::MissingStore { path: PathBuf::from(directory) })
        }
    }
}

/// An admitted pair, with where its main database is named.
enum Admitted {
    /// The main database is named.
    Published(Box<admission::Existing>),
    /// The main database is a creation's staged one, named once the open is known to succeed.
    Staged(Box<admission::Existing>),
}

/// Creates the store in `directory`, with the pruning asked for and the identity `randomness`
/// holds. The other arguments are those of `open_database`.
fn create_database(
    directory: &Path,
    database: &redb::Builder,
    state_cache: u64,
    chain: crate::chain::Request,
    pruning: pruning::Request,
    randomness: &Randomness,
    writes: &crate::metrics::Writes,
) -> Result<Opened, StoreError> {
    // reason: a store is named only after its first transaction is synchronized, so power
    // lost while creating it leaves no store, and the next open creates it again. Admission
    // left here only an unfinished creation that published no state, whose staged databases are
    // its own and go.
    let pending = directory.join("pending");
    // reason: a staged main proves a published state for as long as it is named, so a state an
    // earlier binary unlinked without synchronizing is durably absent before the staged main goes.
    let staged_main = pending.join("store.redb");
    if staged_main.try_exists().map_err(crate::error::access(&staged_main))? {
        crate::sync::directory(writes.effects, directory);
        writes.directory_syncs.inc();
    }
    let mut staged = false;
    for name in ["store.redb", view::FILE] {
        staged |= discarded(&pending.join(name))?;
    }
    if staged {
        crate::sync::directory(writes.effects, &pending);
        writes.directory_syncs.inc();
    }
    let creating_dir = pending.join(admission::CREATING);
    fs::create_dir_all(&creating_dir).map_err(crate::error::access(&creating_dir))?;
    // reason: a staged database can only be discarded when its creation intent is durable.
    for path in [&pending, directory] {
        crate::sync::directory(writes.effects, path);
        writes.directory_syncs.inc();
    }
    let creating = pending.join("store.redb");
    let store_file = self::database(directory);
    let db = created(&creating, store_file.clone(), database, writes.clone())?;
    let chain = Arc::new(chain.create());
    // reason: a store created without a requested count keeps every block for it; the node
    // requests both counts of every store it creates.
    let pruning = pruning.over(&Pruning::default());
    initialize(&db, &chain, &pruning, &randomness.identity, writes)?;
    // reason: the staged main name must be recoverable before the companion can be published.
    crate::sync::directory(writes.effects, &pending);
    writes.directory_syncs.inc();
    block_times::create(directory)?;
    let state = view::create(directory, &builder(state_cache), &randomness.identity, writes)?;
    // reason: keep the staged name until the published name is durable. The next open can
    // identify the synchronized companion even if the published main name was interrupted.
    fs::hard_link(&creating, &store_file).map_err(crate::error::access(&store_file))?;
    crate::sync::directory(writes.effects, directory);
    writes.directory_syncs.inc();
    let (db, state) = (Db::Writer(db), Db::Writer(state));
    Ok(Opened { db, state, chain, pruning, upgrading: None, files: admission::Files::default() })
}

/// Removes the file at `path`, reporting whether there was one.
fn discarded(path: &Path) -> Result<bool, StoreError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(crate::error::access(path)(error)),
    }
}

/// The database in the existing file `path`, over a backend counting `writes`.
pub(crate) fn existing(
    path: PathBuf,
    builder: &redb::Builder,
    writes: crate::metrics::Writes,
) -> Result<Database, StoreError> {
    let Some((file, metadata)) = regular(&path, OFlags::RDWR)? else {
        return Err(StoreError::MistypedEntry { name: named(&path) });
    };
    // reason: `create_with_backend` initializes an empty file, and a named database is
    // never empty, since creation names it only after its first transaction.
    if metadata.len() == 0 {
        return Err(StoreError::StoreEmpty);
    }
    Ok(builder.create_with_backend(FileBackend { file, path, writes })?)
}

/// The regular file at the name `path` in a store directory, with its metadata, or `None` where
/// the name is anything else. The open itself refuses a link, so the name cannot become one
/// between a check and the open, and a FIFO or device at the name does not block it.
pub(crate) fn regular(
    path: &Path,
    access: OFlags,
) -> Result<Option<(fs::File, fs::Metadata)>, StoreError> {
    let Some(file) = open_leaf(path, access)? else { return Ok(None) };
    let metadata = file.metadata().map_err(crate::error::access(path))?;
    Ok(if metadata.is_file() { Some((file, metadata)) } else { None })
}

/// Opens the leaf without following a link or waiting on a pipe.
pub(crate) fn open_leaf(path: &Path, access: OFlags) -> Result<Option<fs::File>, StoreError> {
    let flags = access | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let mode = rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR;
    match rustix::fs::open(path, flags, mode) {
        Ok(descriptor) => Ok(Some(fs::File::from(descriptor))),
        Err(rustix::io::Errno::LOOP) => Ok(None),
        Err(error) => Err(crate::error::access(path)(std::io::Error::from(error))),
    }
}

/// A new database in the new file `creating`, which its creator publishes at `path` once its
/// first transaction is synchronized.
pub(crate) fn created(
    creating: &Path,
    path: PathBuf,
    builder: &redb::Builder,
    writes: crate::metrics::Writes,
) -> Result<Database, StoreError> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(creating)
        .map_err(crate::error::access(creating))?;
    Ok(builder.create_with_backend(FileBackend { file, path, writes })?)
}

/// Exclusive ownership of an existing store directory.
fn lock(path: &Path) -> Result<(PathBuf, Lock), StoreError> {
    let directory = match fs::canonicalize(path) {
        Ok(directory) => directory,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(StoreError::MissingStore { path: PathBuf::from(path) });
        }
        Err(error) => return Err(crate::error::access(path)(error)),
    };

    // reason: a directory-only open refuses any other kind of file at the open itself, which
    // for a FIFO would otherwise wait for a writer.
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    let lock = match rustix::fs::open(&directory, flags, rustix::fs::Mode::empty()) {
        Ok(descriptor) => fs::File::from(descriptor),
        Err(error) => return Err(crate::error::access(&directory)(std::io::Error::from(error))),
    };
    // reason: the lock is the directory's advisory lock, which records no holder.
    lock.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => StoreError::StoreBusy,
        TryLockError::Error(error) => crate::error::access(&directory)(error),
    })?;
    let lock = Lock(lock);
    Ok((directory, lock))
}

// reason: redb's default page cache is 1 GiB; the caller's budget bounds it.
fn builder(cache_bytes: u64) -> redb::Builder {
    let mut builder = Database::builder();
    let _ = builder.set_cache_size(usize::try_from(cache_bytes).unwrap_or(usize::MAX));
    builder
}

/// The `metadata` row `key` of `table`, which `initialize` writes.
pub(crate) fn metadata(table: &impl ReadableTable<u8, u32>, key: u8) -> Result<u32, StoreError> {
    let Some(row) = table.get(key)? else { return Err(StoreError::MissingRecord) };
    Ok(row.value())
}

/// Advances the catalogue watermarks once for the transaction's file mutations.
pub(crate) fn files_changed(
    table_metadata: &mut Table<'_, u8, u32>,
    revisions: &mut Table<'_, (), u64>,
) -> Result<(), StoreError> {
    let generation = metadata(table_metadata, GENERATION)?;
    // reason: a publication compares its files generation only for equality with its
    // predecessor's, and 2^32 files-table writes separate two equal values.
    let _ = table_metadata.insert(GENERATION, generation.wrapping_add(1))?;
    catalogue_changed(revisions)
}

pub(crate) fn catalogue_changed(revisions: &mut Table<'_, (), u64>) -> Result<(), StoreError> {
    let Some(next) = catalogue_revision(revisions)?.checked_add(1) else {
        return Err(StoreError::OrdinalOverflow);
    };
    let _ = revisions.insert((), next)?;
    Ok(())
}

/// The catalogue revision `revisions` records, which `initialize` writes.
pub(crate) fn catalogue_revision(
    revisions: &impl ReadableTable<(), u64>,
) -> Result<u64, StoreError> {
    let Some(revision) = revisions.get(())? else { return Err(StoreError::MissingRecord) };
    Ok(revision.value())
}

/// The heads `rows`, a [`RESUME`] table, records.
fn heads(rows: &impl ReadableTable<u8, (u32, [u8; HASH_LEN])>) -> Result<Heads, StoreError> {
    let committed = rows.get(COMMITTED)?.map(|row| row.value());
    let finalized = rows.get(FINALIZED)?.map(|row| row.value());
    Ok(Heads {
        committed: committed.map(|(number, hash)| CommittedHead::new(number, &H256(hash))),
        finalized: finalized.map(|(number, hash)| FinalHead::at(number, &H256(hash))),
    })
}

/// The heads `read` records.
pub(crate) fn resume(read: &ReadTransaction) -> Result<Heads, StoreError> {
    heads(&read.open_table(RESUME)?)
}

/// Records `head` as [`RESUME`]'s [`COMMITTED`] row.
fn record_committed(
    rows: &mut Table<'_, u8, (u32, [u8; HASH_LEN])>,
    head: &CommittedHead,
) -> Result<(), StoreError> {
    let _ = rows.insert(COMMITTED, (head.number, head.hash.0))?;
    Ok(())
}

/// Records `head` as [`RESUME`]'s [`FINALIZED`] row.
pub(crate) fn record_finalized(
    rows: &mut Table<'_, u8, (u32, [u8; HASH_LEN])>,
    head: &FinalHead,
) -> Result<(), StoreError> {
    let _ = rows.insert(FINALIZED, (head.number, head.hash.0))?;
    Ok(())
}

/// The `metadata` row `key` of `table`, none while it is absent.
pub(crate) fn metadata_row(
    table: &impl ReadableTable<u8, u32>,
    key: u8,
) -> Result<Option<u32>, StoreError> {
    Ok(table.get(key)?.map(|row| row.value()))
}

/// Sets the `metadata` row `key` of `table` to `value`, or removes it for none.
pub(crate) fn write_metadata(
    table: &mut Table<'_, u8, u32>,
    key: u8,
    value: Option<u32>,
) -> Result<(), StoreError> {
    let _ = match value {
        Some(value) => table.insert(key, value)?,
        None => table.remove(key)?,
    };
    Ok(())
}

/// The blocks below the history head in `table` after the validated prefix ending at `validated`.
fn unvalidated(
    table: &impl ReadableTable<u8, u32>,
    validated: Option<u32>,
) -> Result<Option<RangeInclusive<u32>>, StoreError> {
    let head = match table.get(HISTORY_HEAD)?.map(|row| row.value()) {
        Some(head) => head,
        None if table.get(COMPLETE)?.is_none() => return Ok(None),
        None => return Err(StoreError::MissingRecord),
    };
    let after = match validated {
        Some(validated) => validated.checked_add(1),
        None => Some(0),
    };
    Ok(after.filter(|after| *after < head).map(|after| after..=head - 1))
}

/// Records the history, complete-state, ancestry and justification points of a state import.
pub(crate) fn begin(
    metadata: &mut Table<'_, u8, u32>,
    number: u32,
    floor: Option<u32>,
) -> Result<(), StoreError> {
    let first = if number == 0 { 0 } else { number + 1 };
    let _ = metadata.insert(FIRST, first)?;
    let _ = metadata.insert(COMPLETE, number)?;
    let _ = metadata.insert(HISTORY_HEAD, number)?;
    let _ = metadata.insert(block_times::CRC, 0)?;
    let _ = metadata.remove(VALIDATED)?;
    let _ = metadata.insert(LOWEST, number)?;
    let _ = metadata.insert(SNAPSHOT, number)?;
    write_metadata(metadata, JUSTIFICATION_FLOOR, floor)
}

pub(crate) fn lowered(
    metadata: &mut Table<'_, u8, u32>,
    number: u32,
    floor: Option<u32>,
) -> Result<(), StoreError> {
    let _ = metadata.insert(LOWEST, number)?;
    write_metadata(metadata, JUSTIFICATION_FLOOR, floor)
}

/// The blocks of one generation and one segment, the only cut besides a file range's end.
///
/// 32 is the largest power of two dividing the product file range length whose generations on
/// recorded Finney blocks are no larger than those the former 64 MiB byte cut froze (45,191,907
/// against 67,105,873 bytes).
pub const SEGMENT_BLOCKS: u32 = 32;

/// The committed blocks the drain has not applied plus the held blocks at which a held import
/// waits for the drain: the held limit and two segments, the most finality's admission leaves
/// undrained.
#[expect(
    clippy::as_conversions,
    reason = "const fn: From is not callable in a constant, and 32 fits every usize"
)]
pub const BACKLOG_BLOCKS: usize =
    crate::unfinalized::UNFINALIZED_BLOCKS + 2 * SEGMENT_BLOCKS as usize;

pub(crate) struct GenerationQueue {
    pub generations: VecDeque<LiveGeneration>,
    pub blocks_per_file: u32,
    pub active: Option<u32>,
    pub next: u32,
    #[expect(
        clippy::disallowed_types,
        reason = "the overlay watches a drained generation's writer token without keeping it alive, so it can tell when the last reader drops"
    )]
    pub borrowed: Vec<Weak<crate::generation::WriterToken>>,
    pub released: Arc<Event>,
}

/// The active generation a preparation extended, and the candidate that replaces it once the
/// commit installs.
pub(crate) struct Replacement {
    /// The active generation, still serving readers until the install.
    pub generation: Arc<crate::generation::Generation>,
    /// Its successor holding the prepared batch.
    pub candidate: Arc<crate::generation::Generation>,
}

impl GenerationQueue {
    pub(crate) fn new(released: Arc<Event>, blocks_per_file: u32) -> Self {
        Self {
            generations: VecDeque::new(),
            blocks_per_file,
            active: None,
            next: 0,
            borrowed: Vec::new(),
            released,
        }
    }

    /// The finalized blocks the drain has not applied, and whether a generation awaits it.
    pub(crate) fn undrained(&self) -> (usize, bool) {
        let blocks = self
            .generations
            .iter()
            .map(|LiveGeneration { ordinal: _, blocks, generation: _ }| blocks.clone().count())
            .sum();
        let (_, frozen, _) = self.statuses();
        (blocks, frozen > 0)
    }

    pub(crate) fn admitted(&self, blocks: usize) -> Result<bool, StoreError> {
        let Ok(blocks) = u32::try_from(blocks) else { return Err(StoreError::TooManyBlocks) };
        let Some(_) = self.next.checked_add(blocks) else {
            return Err(StoreError::OrdinalOverflow);
        };
        let (_, frozen, borrowed) = self.statuses();
        Ok(frozen + borrowed <= 1)
    }

    /// The generations by status: the active one taking finalized blocks, the frozen ones awaiting
    /// their drain, and the drained ones a live root still borrows; commits wait on the last two.
    pub(crate) fn statuses(&self) -> (usize, usize, usize) {
        let active = usize::from(self.active.is_some());
        let borrowed = self.borrowed.iter().filter(|roots| roots.strong_count() != 0).count();
        (active, self.generations.len() - active, borrowed)
    }

    /// A copy of this overlay with room for `blocks` more generations, and for each of them to
    /// retire, so queuing and draining them allocates nothing after the commit.
    fn reserved(&self, blocks: usize) -> Result<Self, StoreError> {
        let Some(capacity) = self.generations.len().checked_add(blocks) else {
            return Err(StoreError::SizeOverflow);
        };
        // reason: each queued generation can retire once before another preparation reserves
        // its successor slot, so a drain after the commit pushes without allocating.
        let Some(borrowed_capacity) = self
            .borrowed
            .iter()
            .filter(|roots| roots.strong_count() != 0)
            .count()
            .checked_add(capacity)
        else {
            return Err(StoreError::SizeOverflow);
        };
        let mut generations = VecDeque::new();
        let Ok(()) = generations.try_reserve_exact(capacity) else {
            return Err(StoreError::OutOfMemory);
        };
        generations.extend(self.generations.iter().cloned());
        let mut borrowed = Vec::new();
        let Ok(()) = borrowed.try_reserve_exact(borrowed_capacity) else {
            return Err(StoreError::OutOfMemory);
        };
        borrowed.extend(self.borrowed.iter().filter(|roots| roots.strong_count() != 0).cloned());
        Ok(Self {
            generations,
            blocks_per_file: self.blocks_per_file,
            active: self.active,
            next: self.next,
            borrowed,
            released: Arc::clone(&self.released),
        })
    }

    /// Prepares every generation's complete batch without changing a live root, range or ordinal.
    pub(crate) fn prepare(
        &self,
        blocks: &[crate::state::BlockOverlay],
    ) -> Result<(Self, Option<Replacement>), StoreError> {
        let mut next = self.reserved(blocks.len())?;
        let mut replacement = None;
        let mut rest = blocks;
        while let Some(changes) = rest.first() {
            if let Some(LiveGeneration { ordinal, blocks: range, generation: _ }) =
                next.generations.back()
                && next.active == Some(*ordinal)
                && range.end() / self.blocks_per_file != changes.number() / self.blocks_per_file
            {
                next.active = None;
            }
            let existing = next.active.is_some();
            let generation = if existing {
                // reason: the active ordinal names the last queued generation.
                Arc::clone(
                    &next
                        .generations
                        .back()
                        .expect("the active ordinal names a queued generation")
                        .generation,
                )
            } else {
                crate::generation::Generation::new(Arc::clone(&self.released))
            };
            // reason: the second side is the first shifted by one, so each pair is two neighbours.
            let boundary =
                rest.iter().zip(rest.iter().skip(1)).position(|(previous, following)| {
                    previous.number() % SEGMENT_BLOCKS == SEGMENT_BLOCKS - 1
                        || previous.number() / self.blocks_per_file
                            != following.number() / self.blocks_per_file
                });
            let end = match boundary {
                Some(at) => at + 1,
                None => rest.len(),
            };
            let Some((batch, tail)) = rest.split_at_checked(end) else {
                unreachable!("a batch ends within the blocks")
            };
            let [.., last] = batch else { unreachable!("a batch holds a block") };
            let candidate = generation.prepare(batch);
            if existing {
                // reason: an existing active map is prepared only in the batch's first segment.
                let LiveGeneration { ordinal: _, blocks: range, generation: _ } = next
                    .generations
                    .back_mut()
                    .expect("the active ordinal names a queued generation");
                *range = *range.start()..=last.number();
                replacement = Some(Replacement { generation, candidate });
            } else {
                let ordinal = next.next;
                let Some(following) = next.next.checked_add(1) else {
                    return Err(StoreError::OrdinalOverflow);
                };
                next.next = following;
                next.generations.push_back(LiveGeneration {
                    ordinal,
                    blocks: changes.number()..=last.number(),
                    generation: candidate,
                });
                next.active = Some(ordinal);
            }
            if last.number() % SEGMENT_BLOCKS == SEGMENT_BLOCKS - 1 || !tail.is_empty() {
                next.active = None;
            }
            rest = tail;
        }
        Ok((next, replacement))
    }

    /// Only infallible owner installation remains after the transaction commits.
    pub(crate) fn install(&mut self, next: Self, replacement: Option<Replacement>) {
        if let Some(Replacement { generation, candidate }) = replacement {
            generation.install(&candidate);
        }
        *self = next;
        self.released.notify(usize::MAX);
    }

    /// Every generation before the active one, oldest first.
    pub(crate) fn frozen(&self) -> impl Iterator<Item = LiveGeneration> {
        self.generations.iter().take_while(|live| self.active != Some(live.ordinal)).cloned()
    }

    /// The caller has installed the matching current catalogue before retiring its map.
    pub(crate) fn drained(&mut self, ordinal: u32) {
        // reason: only the closing owner drains, in frozen generation order.
        let LiveGeneration { ordinal: first, blocks: _, generation } =
            self.generations.pop_front().expect("a drain follows a frozen generation");
        assert_eq!(first, ordinal, "drain order");
        // reason: the last preparation reserved a slot for each generation it queued, and each
        // drain since popped one of them, so this push allocates nothing after the commit.
        self.borrowed.push(generation.clear());
        self.released.notify(usize::MAX);
    }
}

/// Whether a map range refuses `start..end`: a start after the end, or one excluded point.
pub(crate) fn inverted(start: &Bound<&[u8]>, end: &Bound<&[u8]>) -> bool {
    match (*start, *end) {
        (Bound::Excluded(start), Bound::Excluded(end)) => start >= end,
        (
            Bound::Included(start) | Bound::Excluded(start),
            Bound::Included(end) | Bound::Excluded(end),
        ) => start > end,
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
    }
}

/// The held path to the `configured` fork, the blocks after `base` up to and ending with the fork,
/// or `None` while the fork's state is not held. A fork at or below `base` has an empty path; the
/// fold refuses it at the committed block when it names another.
fn crossing_path(
    tree: &Tree,
    base: Option<&(u32, H256)>,
    configured: &(H256, u32),
) -> Result<Option<Vec<Arc<Imported>>>, StoreError> {
    let &(hash, number) = configured;
    if let Some(&(base, _)) = base
        && number <= base
    {
        return Ok(Some(Vec::new()));
    }
    let Some(fork) = tree.unfinalized(&hash).filter(|fork| fork.state.is_some()) else {
        return Ok(None);
    };
    let root = base.map(|&(_, root)| root);
    let mut path = vec![Arc::clone(fork)];
    let mut parent = fork.header.parent_hash;
    while Some(parent) != root {
        let Some(block) = tree.unfinalized(&parent) else {
            return Err(StoreError::ParentMismatch { block: number });
        };
        parent = block.header.parent_hash;
        path.push(Arc::clone(block));
    }
    path.reverse();
    Ok(Some(path))
}

/// The finalizing steps of the held `fork` at `finalized` and of `below`, the held blocks under
/// it, each at its child's parent: the fork's step and theirs in ascending order.
fn crossing_blocks(
    fork: &Imported,
    below: &[Arc<Imported>],
    mut finalized: Finalized,
) -> Result<(Finalizing, Vec<Finalizing>), StoreError> {
    let last = finalizing(fork, finalized.clone())?;
    let mut prefix = Vec::with_capacity(below.len());
    for block in below.iter().rev() {
        finalized = finalized.parent(block.header.clone())?;
        prefix.push(finalizing(block, finalized.clone())?);
    }
    prefix.reverse();
    Ok((last, prefix))
}

/// The finalizing step of the held `block` at `finalized`, which the store keeps with its state
/// and body.
fn finalizing(block: &Imported, finalized: Finalized) -> Result<Finalizing, StoreError> {
    let (Some((held, _)), Some(_)) = (&block.state, &block.body) else {
        return Err(StoreError::InvalidBlock { hash: block.hash });
    };
    Ok(Finalizing { held: Arc::clone(held), body: None, blob: None, finalized })
}

/// The header and proof bytes of one fragment of an encoded warp proof.
fn decode_fragment<'proof>(
    fragment: Result<(&[u8], &'proof [u8]), parity_scale_codec::Error>,
) -> Result<(Header, &'proof [u8]), StoreError> {
    let (header, proof) = fragment?;
    Ok((shukuzo_core::scale::decode_all(header)?, proof))
}

/// `key`'s value in the imported main trie `trie`, as `read` takes it, or `None` for an absent
/// key.
fn imported<T>(
    trie: &crate::state::flat::Trie<'_, crate::state::flat::MainKey>,
    key: &[u8],
    read: impl FnOnce(&[u8]) -> Result<T, StoreError>,
) -> Result<Option<T>, StoreError> {
    let Some(row) = trie.head.get(key)? else { return Ok(None) };
    let value = crate::state::flat::value(&trie.values, key, &row.value())?;
    read(value.get().bytes).map(Some)
}

/// Writes `rows` into the state tables of a state import, each value as of block `imported`: the
/// main rows, the child rows and the counts of the live entries.
fn import_rows(
    rows: impl Iterator<Item = Result<Row, StoreError>>,
    imported: u32,
    flat: &mut crate::state::flat::Tables<'_>,
    live: &mut Table<'_, &'static [u8], u64>,
) -> Result<(), StoreError> {
    let mut pending = None;
    // reason: the imported state supplies each value at its own block; no kept file
    // holds an earlier version.
    for row in rows {
        let Row { child, key, value } = row?;
        // reason: LayoutV1 inlines a value below the threshold whatever its claimed form,
        // so the root cannot refuse a short value claimed hashed.
        if value.hashed && !crate::state::hashed(StateVersion::V1, value.bytes.len()) {
            return Err(StoreError::NonCanonicalValue);
        }
        let (entry, before) = match child {
            Some(child) => {
                let child_key = child.prefixed_storage_key();
                let before = crate::state::flat::import(
                    &mut flat.children,
                    &(child_key.as_slice(), key.as_slice()),
                    &value.as_slice(),
                    imported,
                )?;
                (Entry::Child(Box::from(child.storage_key())), before)
            }
            None => {
                let before = crate::state::flat::import(
                    &mut flat.main,
                    &key.as_slice(),
                    &value.as_slice(),
                    imported,
                )?;
                (Entry::Main(Entry::of(&key).into_owned()), before)
            }
        };
        let delta = i64::from(!before);
        if let Some((held, count)) = &mut pending
            && *held == entry
        {
            *count += delta;
        } else if let Some((held, count)) = pending.replace((entry, delta)) {
            counts::add(live, &held, count)?;
        }
    }
    match pending {
        Some((entry, count)) => counts::add(live, &entry, count),
        None => Ok(()),
    }
}

/// The refusal of a read at `at`, block `number`, whose header the store does not hold.
fn missing(
    at: Option<&sp_runtime::generic::BlockId<shukuzo_core::block::Block>>,
    number: u32,
) -> StoreError {
    match at {
        Some(sp_runtime::generic::BlockId::Hash(hash)) => StoreError::UnknownBlock { hash: *hash },
        Some(sp_runtime::generic::BlockId::Number(_)) | None => {
            StoreError::MissingHeader { block: number }
        }
    }
}

fn unread_row<Error>(unread: &mut Option<Error>, error: Error) -> StoreError {
    *unread = Some(error);
    StoreError::InvalidSource
}

/// The transaction's four native write tables, which a state import fills together.
struct StateTables<'tables, 'write> {
    blocks: &'tables mut Table<'write, crate::block::Key, crate::block::Row<'static>>,
    bodies: &'tables mut Table<'write, crate::block::Key, &'static [u8]>,
    resume: &'tables mut Table<'write, u8, (u32, [u8; HASH_LEN])>,
    metadata: &'tables mut Table<'write, u8, u32>,
}

/// What the finalized blocks that have not drained add to a recovered publication.
struct Undrained {
    overlay: GenerationQueue,
    drained: MerkleValues,
    merkle: MerkleValues,
    held: HeldBlocks,
}

/// The publication recovery settled on, with the read snapshot and tables it read it from.
struct Reopened {
    published: Published,
    /// DRAINED: the drained block's number and the next segment ordinal.
    drained: (u32, u32),
    read: ReadTransaction,
    block_rows: ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
    body_rows: ReadOnlyTable<crate::block::Key, &'static [u8]>,
    change_rows: ReadOnlyTable<crate::block::Key, Option<&'static [u8]>>,
}

/// A state import: the block it finalizes, the finality that verified it, and what it writes
/// beside the state.
pub(crate) struct StateImport<'import, Enacted> {
    /// The imported block, which `authorities` holds as its head.
    pub finalized: &'import Finalized,
    /// The authority set after `finalized`.
    pub authorities: AuthoritySet,
    /// Who records the set: the store, or the client's GRANDPA.
    pub recorder: Recorder,
    /// The authenticated blocks below `finalized` that its warp proof finalized.
    pub kept: &'import [Finalized],
    /// The set changes the verification of `finalized` enacted.
    pub enacted: Enacted,
    /// The auxiliary writes of the SDK client operation importing the state.
    pub aux: &'import [(Vec<u8>, Option<Vec<u8>>)],
    /// The block's body as the network encodes it.
    pub body: Option<&'import [u8]>,
}

/// The random values an open takes from its caller: the identity a store created by this open
/// records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Randomness {
    /// The identity a store created by this open records in both its databases.
    pub identity: [u8; STORE_ID_BYTES],
}

/// The synchronization of a store's files and the memory and descriptors it may hold.
#[derive(Debug, Clone)]
pub struct Resources {
    /// The caller-owned state for the store and its keyed tables.
    pub hasher: crate::SeedableRandomState,
    /// Makes the store's files durable: `sync::issue`, or a test's function that models stable
    /// storage.
    pub effects: crate::sync::Effects,
    /// The store's memory and descriptor budgets.
    pub budgets: Budgets,
}

/// The memory a store may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budgets {
    /// Bytes shared by redb, decoded nodes and native files.
    pub cache_bytes: u64,
}

/// What the catalogue rows naming one file agree on: the tag of their kind, and the file's hash,
/// range and footer checksum.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FileRole {
    tag: Option<u8>,
    hash: H256,
    range: Vec<u8>,
    crc: u32,
}

/// The catalogue rows naming one file: their keys, and the logical writes each of them records.
#[derive(Debug)]
struct FileRows {
    file: file::File,
    range: file::Range,
    keys: Vec<(Kind, u32)>,
    writes: Vec<(Entry, u64)>,
}

/// The descriptors the node holds beside one for each kept file: the databases, spilled
/// segments, scratch merges, sockets and the SDK's own.
pub(crate) const DESCRIPTORS_BESIDE_FILES: u64 = 4096;

/// The part of [`DESCRIPTORS_BESIDE_FILES`] the scratch merges share; the other half holds the
/// databases, spilled segments, sockets and the SDK's own.
pub(crate) const MERGE_DESCRIPTORS: u64 = DESCRIPTORS_BESIDE_FILES / 2;

/// The descriptors a scratch merge holds beside its fan-in: the one run more that a level reads,
/// and the run it writes.
const MERGE_HELD_BESIDE_FAN_IN: u64 = 2;

/// The runs one scratch merge reads, within the `share` of descriptors the merges have; merges
/// run one at a time under the closing slot.
pub(crate) fn scratch_fan_in(share: u64) -> usize {
    usize::try_from(share - MERGE_HELD_BESIDE_FAN_IN)
        .expect("a share of a 64-bit count fits a fan-in")
}

/// Refuses a store with more kept `files` than the process's hard open-file limit holds beside the
/// node's other descriptors, rather than failing reads once the files are open. The node raises its
/// soft limit to the hard one at start, as the SDK's command line does.
pub(crate) fn descriptor_limit(files: usize) -> Result<(), StoreError> {
    let files = u64::try_from(files).expect("a file count fits 64 bits");
    match rustix::process::getrlimit(rustix::process::Resource::Nofile).maximum {
        Some(limit) if limit < files.saturating_add(DESCRIPTORS_BESIDE_FILES) => {
            Err(StoreError::DescriptorLimit { files, limit })
        }
        Some(_) | None => Ok(()),
    }
}

/// The inputs of an open that may create a store and record an explicit pruning policy.
pub(crate) struct Creating<'caller> {
    pub pruning: pruning::Request,
    pub registry: Option<&'caller Registry>,
    pub randomness: &'caller Randomness,
}

/// A piece of the long work the open of an existing store does before the store serves, which
/// the caller states before it runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settling {
    /// Loading the store as the last run left it.
    Recovering,
    /// Finishing the closing of these blocks, which the last run began.
    Closing(RangeInclusive<u32>),
    /// Joining executed ranges to the validated prefix.
    Validating,
}

/// An admitted store whose open accepted its inputs; [`Accepted::open`] opens it once the caller
/// has made what it keeps around the store's directory.
pub struct Accepted<'open> {
    admission: Admission,
    request: crate::chain::Request,
    requested: pruning::Request,
    registry: Option<&'open Registry>,
    randomness: Option<&'open Randomness>,
    resources: Resources,
    scratch_fan_in: usize,
    writes: crate::metrics::Writes,
}

/// An open of a store: the store once it serves, or the next piece of the long work the open
/// does before it serves.
#[derive(Debug)]
pub enum Opening<'open> {
    /// The store serves.
    Ready(Arc<Store>),
    /// The next piece of work, which [`Work::run`] does.
    Work(Work<'open>),
}

/// One piece of an open's long work.
pub struct Work<'open>(Piece<'open>);

enum Piece<'open> {
    Recovering(Box<Accepted<'open>>),
    Closing { store: Arc<Store>, range: RangeInclusive<u32>, registry: Option<&'open Registry> },
    Validating { store: Arc<Store>, registry: Option<&'open Registry> },
}

impl fmt::Debug for Work<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Work").field(&self.step()).finish()
    }
}

impl<'open> Work<'open> {
    /// What this piece does.
    pub fn step(&self) -> Settling {
        match &self.0 {
            Piece::Recovering(_) => Settling::Recovering,
            Piece::Closing { store: _, range, registry: _ } => Settling::Closing(range.clone()),
            Piece::Validating { store: _, registry: _ } => Settling::Validating,
        }
    }

    /// Does this piece, then finds the next.
    ///
    /// # Errors
    ///
    /// The failures of the piece's work.
    pub fn run(self) -> Result<Opening<'open>, StoreError> {
        match self.0 {
            Piece::Recovering(accepted) => accepted.load(),
            Piece::Closing { store, range: _, registry } => {
                let _ = store.close()?;
                store.validating(registry)
            }
            Piece::Validating { store, registry } => {
                {
                    let _closing_guard = store.closing.lock();
                    while close::validate(&store, None)? {}
                }
                store.ready(registry)
            }
        }
    }
}

impl<'open> Accepted<'open> {
    /// Opens the store, taking over its admission lock until it closes; a creating open makes the
    /// store's own directory, in a parent its caller made. The open runs every piece of its long
    /// work without stating it.
    ///
    /// # Errors
    ///
    /// The refusals of the stored inputs, and the failures of creation, open and recovery.
    pub fn open(self) -> Result<Arc<Store>, StoreError> {
        let mut opening = self.opening()?;
        loop {
            opening = match opening {
                Opening::Ready(store) => return Ok(store),
                Opening::Work(work) => work.run()?,
            };
        }
    }

    /// [`Self::open`] up to its first piece of long work: an existing store's recovery, or none
    /// for a store this open creates.
    ///
    /// # Errors
    ///
    /// The refusals of the stored inputs, and the failures of creation, open and recovery.
    pub fn opening(self) -> Result<Opening<'open>, StoreError> {
        let mut created = self;
        if created.randomness.is_some() {
            created.admission = created
                .admission
                .create_directory(created.resources.budgets.cache_bytes, &created.writes)?;
        }
        if created.admission.fresh() {
            return created.load();
        }
        Ok(Opening::Work(Work(Piece::Recovering(Box::new(created)))))
    }

    fn load(self) -> Result<Opening<'open>, StoreError> {
        let Self {
            admission,
            request,
            requested,
            registry,
            randomness,
            resources: Resources { hasher, effects: _, budgets: Budgets { cache_bytes } },
            scratch_fan_in,
            writes,
        } = self;
        let (directory, source) = admission.into_parts();
        let cache = crate::cache::split(cache_bytes);
        let builder = builder(cache.redb / 2);
        let databases = Databases {
            builder: &builder,
            state_cache: cache.redb - cache.redb / 2,
            writes: &writes,
        };
        let importing = randomness.is_some();
        let (lock, opened) =
            open_source(&directory, source, randomness, &databases, request, requested)?;
        let Opened { db, state, chain, pruning, upgrading, files } = opened;
        // reason: building the head's tries admits each head row, after any upgrade of an
        // earlier flat layout.
        let resumed = resume(&db.begin_read()?)?;
        let dense = match resumed.committed {
            Some(_) => Some(crate::state::tries::dense(&state.begin_read()?)?),
            None => None,
        };
        if importing {
            remove_leftovers(&directory)?;
        }
        let store = Store::load(
            CoreParts {
                hasher,
                directory,
                lock,
                db,
                state,
                writes,
                pruning,
                cache,
                scratch_fan_in,
            },
            dense,
            files,
            chain,
            registry,
        )?;
        // reason: a reader's open writes nothing and runs no code, so only the importer finishes
        // the work the last run left.
        if !importing {
            return store.reading();
        }
        if let Some(from) = upgrading {
            store.upgrade(from)?;
        }
        store.prepare_head()?;
        store.finishing(registry)
    }
}

/// Removes from the store's `directory` what an earlier layout or a crashed process left there.
fn remove_leftovers(directory: &Path) -> Result<(), StoreError> {
    // reason: layouts 1 and 2 kept node files in the directory `nodes`, which the state
    // database's upgrade made unread; an open after that upgrade's commit removes them. Any
    // other file of that name is not the store's.
    let nodes = directory.join("nodes");
    match fs::symlink_metadata(&nodes) {
        Ok(found) if found.is_dir() => {
            fs::remove_dir_all(&nodes).map_err(crate::error::access(&nodes))?;
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(crate::error::access(&nodes)(error)),
    }
    // reason: scratch is derived data a crashed process may leave.
    let pending = directory.join("pending");
    if pending.try_exists().map_err(crate::error::access(&pending))? {
        fs::remove_dir_all(&pending).map_err(crate::error::access(&pending))?;
    }
    Ok(())
}

impl fmt::Debug for Accepted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Accepted").field("admission", &self.admission).finish_non_exhaustive()
    }
}

/// What `Store::open_core` builds the store's core from.
struct CoreParts {
    hasher: crate::SeedableRandomState,
    /// The canonical store directory.
    directory: PathBuf,
    /// The exclusive lock on `directory`.
    lock: Lock,
    /// The chain database.
    db: Db,
    /// The state database.
    state: Db,
    /// The counts of both databases' writes.
    writes: crate::metrics::Writes,
    /// The pruning the open settled on.
    pruning: Pruning,
    /// The cache budget shared by redb, nodes, files and values.
    cache: crate::cache::Shares,
    /// The run files one scratch merge reads at once.
    scratch_fan_in: usize,
}

/// What `Store::open_core` builds: the core, its node cache and its commit progress.
struct OpenedCore {
    /// The store's shared state.
    core: Arc<Core>,
    /// The node cache.
    nodes: Arc<SharedCache>,
    /// Each commit and the store's end.
    progress: Arc<progress::Progress>,
}

/// The databases and the chain and pruning an open settled on, the earlier version of the chain
/// database the open upgrades, and the file catalogue admission read.
struct Opened {
    db: Db,
    state: Db,
    chain: Arc<Chain>,
    pruning: Pruning,
    upgrading: Option<u32>,
    files: admission::Files,
}

/// What [`Store::check`] found.
#[derive(Debug)]
pub struct Checked {
    /// Whether the databases passed unchanged; false where redb repaired damage.
    pub intact: bool,
    /// The damaged execution checkpoints, each a [`StoreError::MalformedCheckpoint`], which the
    /// next start discards and recomputes.
    pub damaged: Vec<StoreError>,
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the store's methods are split by concern into the modules of the store, each with its own impl"
)]
impl Store {
    /// Check redb's page checksums offline under the store's exclusive directory lock, with a
    /// repair synchronized through `sync`, then every flat row's encoding, which reads trust.
    pub fn check(
        path: &Path,
        cache_bytes: u64,
        effects: crate::sync::Effects,
    ) -> Result<Checked, StoreError> {
        let (directory, source) =
            Admission::inspect(path, cache_bytes / 2, Roots::Verified)?.into_parts();
        let admission::Source::Existing { lock: _lock, admitted } = source else {
            return Err(StoreError::MissingStore { path: directory });
        };
        let admission::Existing {
            db: inspected_db,
            state: inspected_state,
            read: inspected,
            version: _,
            chain: _,
            pruning: _,
            files: _,
            damaged,
        } = *admitted;
        drop((inspected, inspected_db, inspected_state));
        let mut intact = true;
        for name in ["store.redb", view::FILE] {
            let mut db = existing(
                directory.join(name),
                &builder(cache_bytes),
                crate::metrics::Writes::build(effects)?,
            )?;
            intact &= db.check_integrity()?;
            if name == view::FILE {
                let read = db.begin_read()?;
                // reason: the open's upgrade checks each row of the earlier flat layout as it
                // moves it.
                if view::layout(&read)? != Some(crate::state::flat::upgrade::FROM) {
                    crate::state::flat::check_graves(&read)?;
                    drop(crate::state::tries::dense(&read)?);
                }
            }
        }
        Ok(Checked { intact, damaged })
    }

    /// Opens exclusive storage. The budgets of `resources` bound its cache and its open files.
    /// With `registry`, the store times each operation, its open phases included, and once open
    /// registers those times, its writes since it began, its drained block and its occupancy.
    pub fn open<Source: Into<crate::chain::Request>>(
        path: &Path,
        chain: Source,
        pruning: Option<Pruning>,
        resources: Resources,
        registry: Option<&Registry>,
        randomness: &Randomness,
    ) -> Result<Arc<Self>, StoreError> {
        let pruning = match pruning {
            Some(pruning) => pruning::Request::from(&pruning),
            None => pruning::Request::default(),
        };
        Self::open_at(
            path,
            chain,
            resources,
            &Creating { pruning, registry, randomness },
            MERGE_DESCRIPTORS,
        )
    }

    /// [`Self::open`] for a command that states each count of the pruning or leaves it out.
    #[cfg(any(test, feature = "testing"))]
    pub fn open_requesting(
        path: &Path,
        chain: crate::chain::Request,
        pruning: pruning::Request,
        resources: Resources,
        registry: Option<&Registry>,
        randomness: &Randomness,
    ) -> Result<Arc<Self>, StoreError> {
        Self::open_at(
            path,
            chain,
            resources,
            &Creating { pruning, registry, randomness },
            MERGE_DESCRIPTORS,
        )
    }

    /// [`Admission::open_existing`] of the store at `path`.
    #[cfg(any(test, feature = "testing"))]
    pub fn open_existing<Source: Into<crate::chain::Request>>(
        path: &Path,
        chain: Source,
        resources: Resources,
    ) -> Result<Arc<Self>, StoreError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "callers hand over a chain or its request through the public parameter bound"
        )]
        let chain = chain.into();
        Self::admit_directory(path, resources.budgets.cache_bytes)?.open_existing(chain, resources)
    }

    /// [`Self::admit_directory`] for an open that may create the store at `path`, which refuses a
    /// path naming something other than a directory as one its creation finds taken.
    ///
    /// # Errors
    ///
    /// The refusals of [`Self::admit_directory`], with that one reported as the creation's.
    pub fn admit_to_create(path: &Path, cache_bytes: u64) -> Result<Admission, StoreError> {
        Self::admit_directory(path, cache_bytes).map_err(|error| admission::creating(path, error))
    }

    /// Inspect a store without opening its databases for writing.
    ///
    /// Admission decides the format of a directory at rest under its lock: a change to the
    /// directory by anything other than the lock's holder is outside what it decides, and damage
    /// inside a supported store is diagnosed where it is read.
    pub fn admit_directory(path: &Path, cache_bytes: u64) -> Result<Admission, StoreError> {
        Admission::inspect(path, crate::cache::split(cache_bytes).redb / 2, Roots::Opening)
    }

    /// Opens the store at `path`, its scratch merges sharing `merge_descriptors` descriptors.
    pub(crate) fn open_at<Source: Into<crate::chain::Request>>(
        path: &Path,
        chain: Source,
        resources: Resources,
        creating: &Creating<'_>,
        merge_descriptors: u64,
    ) -> Result<Arc<Self>, StoreError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "callers hand over a chain or its request through the public parameter bound"
        )]
        let chain = chain.into();
        let admission = Self::admit_to_create(path, resources.budgets.cache_bytes)?;
        let creating = Some(creating);
        Self::accepted(admission, chain, resources, creating, merge_descriptors)?.open()
    }

    /// [`Self::bootstrap`] at the block whose state `completed` received, with its `body`.
    pub fn bootstrap_received(
        &self,
        completed: &crate::execution::Completed,
        body: &[u8],
    ) -> Result<Proven, StoreError> {
        self.bootstrap(completed.rows()?, completed.header(), None, Some(body))
    }

    /// Commits the history cursor's top `block` with its encoded `body` through the SDK client's
    /// state import, writing the operation's `aux` in the same transaction. The store's fold at
    /// the block must be `verified`, the set the warp proof verified there.
    pub(crate) fn commit_target(
        &self,
        block: Arc<Materialized>,
        body: Vec<u8>,
        justification: Option<&[u8]>,
        verified: &AuthoritySet,
        aux: &[(Vec<u8>, Option<Vec<u8>>)],
    ) -> Result<(), StoreError> {
        let CursorBlock { blocks, authorities, change } =
            self.committing(block, body, justification)?;
        if !authorities.same_set(verified) {
            let number = blocks.last.finalized.header().number;
            return Err(StoreError::AuthoritySetMismatch { block: number });
        }
        self.until_closable(&blocks)?;
        let records =
            AuthorityRecords { authorities, step: Step::Handoff, recorded: change.as_slice() };
        self.write_blocks(&blocks, aux, None, None, Some(records), None)
    }

    fn accepted<'open>(
        admission: Admission,
        request: crate::chain::Request,
        resources: Resources,
        creating: Option<&Creating<'open>>,
        merge_descriptors: u64,
    ) -> Result<Accepted<'open>, StoreError> {
        let (requested, registry, randomness) = match creating {
            Some(&Creating { pruning, registry, randomness }) => {
                (pruning, registry, Some(randomness))
            }
            None => (pruning::Request::default(), None, None),
        };
        let scratch_fan_in = scratch_fan_in(merge_descriptors);
        let writes = crate::metrics::Writes::build(resources.effects)?;
        Ok(Accepted {
            admission,
            request,
            requested,
            registry,
            randomness,
            resources,
            scratch_fan_in,
            writes,
        })
    }

    fn load(
        parts: CoreParts,
        dense: Option<crate::nodes::head::Head>,
        files: admission::Files,
        chain: Arc<Chain>,
        registry: Option<&Registry>,
    ) -> Result<Arc<Self>, StoreError> {
        // reason: a reader frees no pages.
        if cfg!(target_os = "linux")
            && let (Db::Writer(db), Db::Writer(state)) = (&parts.db, &parts.state)
        {
            db.track_storage_releases();
            state.track_storage_releases();
        }
        let histograms = match registry {
            Some(_) => Some(Metrics::build()?),
            None => None,
        };
        let recovery = histograms.as_ref().map(|metrics| metrics.recovery.start_timer());
        // reason: one snapshot validates, recovers and loads the store.
        let read = parts.db.begin_read()?;
        let OpenedCore { core, nodes, progress } = Self::open_core(&read, &chain, parts)?;
        let store = Self::assemble(core, nodes, progress, chain, histograms);
        let published = store.catalogued(&read, files)?;
        descriptor_limit(store.core.pins.lock().len())?;
        store.recover(published, read, dense)?;
        drop(recovery);
        Ok(store)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "the loader creates the store's counters, which threads of every role add to or read"
    )]
    fn open_core(
        read: &ReadTransaction,
        chain: &Arc<Chain>,
        parts: CoreParts,
    ) -> Result<OpenedCore, StoreError> {
        let CoreParts {
            hasher,
            directory,
            lock,
            db,
            state,
            writes,
            pruning,
            cache,
            scratch_fan_in,
        } = parts;
        let progress = progress::Progress::start();
        let nodes = Arc::new(SharedCache::new(cache.nodes, hasher));
        let held = Arc::new(crate::state::NonCanonicalOverlay::default());
        let lock = Arc::new(lock);
        let db = Arc::new(db);
        let state = Arc::new(state);
        let view = Arc::new(view::View::new(&state)?);
        let publications = Arc::new(AtomicU64::new(0));
        let opened = Committed::new(
            Published::empty(read, chain, view, hasher)?,
            db.begin_read()?,
            0,
            &db,
            &publications,
        )?;
        let core = Arc::new(Core {
            slots: block_times::Slots::open(&directory, &db, read, &writes)?,
            hasher,
            chain: Arc::clone(chain),
            db: Arc::clone(&db),
            state,
            state_writes: writes.database("state"),
            publications,
            writes,
            cache: Arc::new(crate::cache::Cache::new(cache.native)),
            values: crate::cache::Values::new(cache.values, hasher),
            reconstructed: Mutex::new(None),
            open_files: crate::metrics::open_files()?,
            import_waits: crate::metrics::import_waits()?,
            scratch_fan_in,
            directory,
            files: RwLock::new(()),
            published: ArcSwap::from_pointee(opened),
            writing: Mutex::new(()),
            unflushed: AtomicBool::new(false),
            commits: AtomicU64::new(0),
            pruning,
            held,
            pins: Arc::new(Mutex::new(BTreeMap::new())),
            preparing: Mutex::new(()),
            prepared: Mutex::new(None),
            counts: crate::Counted::default(),
            checked: Arc::new(Mutex::new(pin::Checked::default())),
            retired: Arc::new(Mutex::new(pin::Retired::default())),
            leases: Arc::default(),
            lock_guard: lock,
            closed: Closing::new(&progress),
        });
        Ok(OpenedCore { core, nodes, progress })
    }

    #[expect(
        clippy::disallowed_types,
        reason = "the runtime cache holds a weak reference to the store it lives inside"
    )]
    fn assemble(
        core: Arc<Core>,
        nodes: Arc<SharedCache>,
        progress: Arc<progress::Progress>,
        chain: Arc<Chain>,
        histograms: Option<Metrics>,
    ) -> Arc<Self> {
        let overlay =
            GenerationQueue::new(Arc::clone(progress.committed()), chain.blocks_per_file());
        let tree = Tree::new(crate::unfinalized::Leaves::new(), None, core.hasher);
        let headers = Mutex::new(LruMap::with_hasher(ByLength::new(CACHE_HEADERS), core.hasher));
        let lowest_pin = Arc::clone(tree.lowest_bound());
        Arc::new_cyclic(|this| {
            let runtimes = Arc::new(runtime::Cache::new(&chain, Weak::<Self>::clone(this)));
            Self {
                core,
                import_lock: RwLock::new(()),
                closing: Mutex::new(None),
                overlay: RwLock::new(overlay),
                header_metadata: HeaderMetadataCache::default(),
                headers,
                tree: RwLock::new(tree),
                progress,
                chain,
                nodes,
                runtimes,
                warp: Mutex::new(None),
                sets: arc_swap::ArcSwapOption::empty(),
                holding: Holding::default(),
                lowest_pin,
                validation: arc_swap::ArcSwapOption::empty(),
                metrics: histograms,
            }
        })
    }

    /// The publication of the catalogue admission read in `files`, with the facts `read` holds.
    fn catalogued(
        self: &Arc<Self>,
        read: &ReadTransaction,
        files: admission::Files,
    ) -> Result<Published, StoreError> {
        let admission::Files { kept: filed, mut replays, legacy: _ } = files;
        if metadata(&read.open_table(METADATA)?, FIRST_KEPT)? == 0 {
            replays.clear();
        }
        let mut published = self.core.facts();
        // reason: no other owner of the core exists yet, so the files lock this minting requires
        // is uncontended.
        {
            let _files_guard = self.core.files.write();
            // reason: the rows of one kind naming one file share one record, which holds every
            // row's logical writes, as the file keeps them.
            let mut shared = BTreeMap::new();
            for admission::Filed { key, tag, record } in filed {
                let file::RecordOf { file, range, crc, writes } = record;
                let role = FileRole { tag, hash: file.hash(), range: range.encode(), crc };
                let rows = shared.entry(role).or_insert(FileRows {
                    file,
                    range,
                    keys: Vec::new(),
                    writes: Vec::new(),
                });
                rows.keys.push(key);
                rows.writes.extend(writes.into_rows());
            }
            let mut rows = Vec::new();
            for (role, group) in shared {
                let FileRows { file, range, keys, mut writes } = group;
                writes.sort_unstable();
                let writes = file::LogicalWrites::new(writes)?;
                let record = Arc::new(Record { file, range, crc: role.crc, writes });
                for key in keys {
                    let kept = pin::Kept::new(&self.core, &key, Arc::clone(&record))?;
                    rows.push((key, kept));
                }
            }
            published.catalogue = Catalogue::build(rows, &replays);
        }
        Ok(published)
    }

    fn recover(
        self: &Arc<Self>,
        published: Published,
        read: ReadTransaction,
        dense: Option<crate::nodes::head::Head>,
    ) -> Result<(), StoreError> {
        // reason: the key index rebuild reads only the catalogue and the applied block; the
        // drained state's reads that need it follow the reopen, which precedes the install of the
        // first publication, and no other owner of the store exists before it returns, so no
        // reader sees a publication without the index. A failed rebuild fails the open.
        let indexes = crate::state::index::rebuild(
            &published.catalogue,
            &self.chain().genesis_hash(),
            self.chain().blocks_per_file(),
            published.view.applied,
        )?;
        let Reopened {
            published: mut recovered,
            drained: (drained, ordinal),
            read: snapshot,
            block_rows,
            body_rows,
            change_rows,
        } = self.reopen(published, read)?;
        recovered.indexes = indexes;
        let Undrained {
            overlay: derived_overlay,
            drained: drained_merkle,
            merkle: derived_merkle,
            held,
        } = self.derived(&recovered, dense, drained, ordinal, &block_rows, &change_rows)?;
        recovered.held = held;
        if let Some((number, hash)) = recovered.committed.map(|head| (head.number(), head.hash())) {
            let Some(finality::Row { header, proof: _, encoded: _ }) = finality::header(
                self,
                finality::HeaderTables { blocks: &block_rows, published: &recovered },
                number,
                Some(number),
            )?
            .filter(|row| row.header.hash() == hash) else {
                return Err(StoreError::MissingRecord);
            };
            if derived_merkle.root() != header.state_root {
                return Err(StoreError::RecordMismatch);
            }
        }
        recovered.merkle = derived_merkle;
        recovered.drained_merkle = drained_merkle;
        recovered.generations = Arc::new(derived_overlay.generations.iter().cloned().collect());
        *self.overlay.write() = derived_overlay;
        // reason: reopen settled the catalogue and metadata before deriving the held blocks and
        // key indexes. Those derived values change neither the catalogue nor its persisted facts.
        let commit = self.core.identifier()?;
        let committed = self.core.publication(recovered, commit, self.core.db.begin_read()?)?;
        self.core.install(committed);
        self.reload(&snapshot, &block_rows, &body_rows, &change_rows)?;
        let best = self.best_in(&self.tree.read(), &self.core.published.load());
        self.core.values.retarget(Some(&best.1.0));
        Ok(())
    }

    fn reopen(
        self: &Arc<Self>,
        mut published: Published,
        read: ReadTransaction,
    ) -> Result<Reopened, StoreError> {
        let block_rows = read.open_table(crate::block::BLOCKS)?;
        let body_rows = read.open_table(crate::block::BODIES)?;
        let change_rows = read.open_table(crate::changes::CHANGES)?;
        let Heads { committed, finalized } = resume(&read)?;
        if finalized
            .is_some_and(|head| committed.is_none_or(|committed| head.number > committed.number))
        {
            return Err(StoreError::RecordMismatch);
        }
        let authorities = Self::restored_authorities(
            self,
            &read,
            finality::HeaderTables { blocks: &block_rows, published: &published },
            finalized.as_ref(),
            committed.map(|head| head.number()),
        )?;
        #[expect(
            clippy::disallowed_methods,
            reason = "an absent DRAINED is an empty store's watermark (0, 0): write_state records DRAINED with the first state"
        )]
        let (drained, ordinal) =
            read.open_table(DRAINED)?.get(())?.map(|row| row.value()).unwrap_or_default();
        if (committed.is_none() && drained > 0)
            || committed.is_some_and(|head| drained > head.number())
        {
            return Err(StoreError::RecordMismatch);
        }
        published.authorities = authorities;
        published.committed = committed;
        self.core.restore_facts(&mut published, &read)?;
        Ok(Reopened {
            published,
            drained: (drained, ordinal),
            read,
            block_rows,
            body_rows,
            change_rows,
        })
    }

    /// The authority fold at `finalized`, the recorded finalized head, whose header the store
    /// keeps below `committed`; the chain's first hard fork's where none is recorded.
    fn restored_authorities(
        store: &Self,
        read: &ReadTransaction,
        source: finality::HeaderTables<'_>,
        finalized: Option<&FinalHead>,
        committed: Option<u32>,
    ) -> Result<Arc<AuthoritySet>, StoreError> {
        let head = match finalized {
            Some(&FinalHead { number, hash }) => {
                let Some(head) = finality::at(store, source, number, committed)? else {
                    return Err(StoreError::MissingHeader { block: number });
                };
                if head.hash() != hash {
                    return Err(StoreError::RecordMismatch);
                }
                Some(head)
            }
            None => None,
        };
        let authority_rows = read.open_table(finality::AUTHORITY_SET)?;
        let Some(recorded) = authority_rows.get(())? else {
            return Err(StoreError::MissingRecord);
        };
        let mut restored = store.authority_set();
        restored.restore(recorded.value(), head)?;
        Ok(Arc::new(restored))
    }

    /// The open's work after recovery, from finishing a closing the last run began.
    fn finishing<'open>(
        self: &Arc<Self>,
        registry: Option<&'open Registry>,
    ) -> Result<Opening<'open>, StoreError> {
        let unfinished = self.unfinished()?;
        match unfinished {
            Some(range) => {
                Ok(Opening::Work(Work(Piece::Closing { store: Arc::clone(self), range, registry })))
            }
            None => self.validating(registry),
        }
    }

    /// The range a close stopped inside: one the state database applied that the chain database
    /// still holds open. It finishes before the store serves, so no view a reader holds names a
    /// range still open. Recovery writes neither the range nor the applied block, so the range is
    /// known after it.
    fn unfinished(&self) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        let applied = self.core.published.load().published.view.applied;
        Ok(close::unclosed(&self.core.db.begin_read()?, self.chain().blocks_per_file())?
            .filter(|range| *range.end() <= applied))
    }

    /// The store a reader opened, serving the state the last run left: the reader refuses a close
    /// that run stopped inside, which only the node finishes, and leaves executed ranges waiting
    /// to join, since the view names only the validated prefix.
    fn reading<'open>(self: &Arc<Self>) -> Result<Opening<'open>, StoreError> {
        let unfinished = self.unfinished()?;
        match unfinished {
            Some(range) => {
                Err(StoreError::UnfinishedClose { first: *range.start(), last: *range.end() })
            }
            None => Ok(Opening::Ready(Arc::clone(self))),
        }
    }

    /// The open's work after closing, from joining executed ranges to the validated prefix.
    fn validating<'open>(
        self: &Arc<Self>,
        registry: Option<&'open Registry>,
    ) -> Result<Opening<'open>, StoreError> {
        // reason: an execution's ranges join the validated prefix one transaction each, so a
        // crash between two of them leaves records waiting whose prefix the executed ranges
        // already reach; they join before the store serves. A changed window can change the
        // validated prefix even with no records waiting. With no executed ranges or waiting
        // records there is no execution prefix to validate. A closing joins executed ranges,
        // so this is known only once it is done.
        let validating = {
            let pending_read = self.core.db.begin_read()?;
            !pending_read.open_table(PENDING)?.is_empty()?
                || !pending_read.open_table(crate::execution::EXECUTED)?.is_empty()?
        };
        if validating {
            return Ok(Opening::Work(Work(Piece::Validating {
                store: Arc::clone(self),
                registry,
            })));
        }
        self.ready(registry)
    }

    /// The store, serving once it forgets what no record holds and registers its metrics.
    fn ready<'open>(
        self: &Arc<Self>,
        registry: Option<&'open Registry>,
    ) -> Result<Opening<'open>, StoreError> {
        {
            let _pruning_guard = self.timer(|metrics| &metrics.prune);
            prune::unreferenced(self)?;
        }
        let write = self.core.db.begin_write()?;
        if self.chain().write(&write)? {
            code::declared::fold(&write, self)?;
            self.commit_flushed(write, self.core.facts())?;
        }
        // reason: an open refused before this point leaves its registry as it found it, so a
        // retry can register.
        if let Some(registry) = registry {
            if let Some(metrics) = &self.metrics {
                metrics.register(registry)?;
            }
            self.core.writes.register(registry)?;
            crate::metrics::descriptors(registry, &self.core.open_files)?;
            let _ = register(self.core.import_waits.clone(), registry)?;
            crate::metrics::occupancy(registry, self)?;
        }
        Ok(Opening::Ready(Arc::clone(self)))
    }

    /// The caller holds `import_lock().write()` while establishing the initial state at
    /// `header`, which the caller authenticated. Point n is typed by `:code` at n - 1, so above
    /// genesis history begins at the bootstrap block's successor, typed by the bootstrap state's
    /// `:code`, which its closing keeps. `body`, the block's body as the network encodes it, is
    /// kept once its header's extrinsics root authenticates it; `justification`, where one is
    /// given, once the fold verifies it. Above genesis the fold at the block is the held warp's,
    /// as [`Self::warp_encoded`] verified it, folded from the set it opened with through its
    /// fragments at or below the block, which are kept, or a configured hard fork's at the block.
    pub fn bootstrap<Stream: Iterator<Item = Result<Row, StoreError>>>(
        &self,
        rows: Stream,
        header: &Header,
        justification: Option<&[u8]>,
        body: Option<&[u8]>,
    ) -> Result<Proven, StoreError> {
        self.bootstrap_reading(rows, header, justification, body)
    }

    /// [`Self::bootstrap`] from rows whose source fails with the caller's error: the first such
    /// error stops the import and is returned in place of the store's.
    pub fn bootstrap_reading<
        Error: From<StoreError>,
        Stream: Iterator<Item = Result<Row, Error>>,
    >(
        &self,
        rows: Stream,
        header: &Header,
        justification: Option<&[u8]>,
        body: Option<&[u8]>,
    ) -> Result<Proven, Error> {
        let finalized = Finalized::retained(header, &header.hash(), justification, None)?;
        let warp = self.warp.lock();
        let fragments = match &*warp {
            Some(warped) => warped.history.blocks.as_slice(),
            None => &[],
        };
        let mut authorities = match fragments.first() {
            Some(first) => self.opening(&(first.hash(), first.header().number))?,
            None => self.authority_set(),
        };
        let kept: Vec<_> = (fragments.iter())
            .take_while(|block| block.header().number <= header.number)
            .cloned()
            .collect();
        drop(warp);
        let mut enacted = Vec::new();
        for block in &kept {
            let ((), change) = finality::enacted(&mut authorities, block.header().number, |set| {
                set.append(block)
            })?;
            enacted.extend(change);
        }
        let ((), change) =
            finality::enacted(&mut authorities, header.number, |set| set.fold(&finalized))?;
        enacted.extend(change);
        let mut unread = None;
        let rows = rows.map(|row| row.map_err(|error| unread_row(&mut unread, error)));
        let imported = self.import_state(
            rows,
            StateImport {
                finalized: &finalized,
                authorities,
                recorder: Recorder::Store,
                kept: &kept,
                enacted,
                aux: &[],
                body,
            },
        );
        match unread {
            Some(error) => Err(error),
            None => imported.map_err(Error::from),
        }
    }

    /// `bootstrap` with the auxiliary writes of the SDK client operation importing the state,
    /// displacing every unfinalized block that does not descend from the imported block, as finality
    /// displaces them; `authorities` holds `finalized` as its head. The imported block's header,
    /// supplied body and justification are kept. `kept`, the authenticated blocks below it its warp
    /// proof finalized, are kept with their justifications as backfill keeps them, and `enacted`, the
    /// set changes the store's verification of `finalized` enacted, are recorded.
    pub(crate) fn import_state(
        &self,
        rows: impl Iterator<Item = Result<Row, StoreError>>,
        import: StateImport<'_, impl IntoIterator<Item = (u64, u32)>>,
    ) -> Result<Proven, StoreError> {
        let finalized = import.finalized;
        let writing = self.core.writing.lock();
        let hash = finalized.hash();
        let body = import
            .body
            .map(|body| {
                gap::opaque_version(finalized.header(), body).map(|version| (version, body))
            })
            .transpose()?;
        let mut update = self.tree.read().update(
            None,
            Finality::Head { finalized: &[hash], header: finalized.header() },
            Some(&hash),
            None,
        )?;
        if import.recorder == Recorder::Store {
            alone_above(&update, &hash)?;
        }
        let number = finalized.header().number;
        let mut next = self.core.facts();
        let received = FinalHead::at(number, &hash);
        let floor = Some(if number == 0 { 1 } else { number }).filter(|floor| {
            prune::first(&received, self.pruning().states, next.first_kept) <= *floor
        });
        let write = self.core.db.begin_write()?;
        let ((proven, head), authorities, recorder) =
            self.write_imported(&write, &mut update, rows, import, floor, body.as_ref())?;
        // reason: write_state verifies exactly one header and keeps its merkle values.
        next.merkle = proven.values().clone();
        let at = crate::block::Key { number, hash: hash.0 };
        next.held = HeldBlocks::new(&at, None);
        next.view = Arc::new(view::View::new(&self.core.state)?);
        next.generations = Arc::default();
        let (tries, merkle) = crate::state::tries::drained(
            head,
            &next,
            &self.chain.genesis_hash(),
            finalized.header().number,
        )?;
        if *tries.main.root() != finalized.header().state_root {
            return Err(StoreError::RecordMismatch);
        }
        next.drained_merkle = merkle;
        next.held = HeldBlocks::new(&at, Some(tries));
        // reason: the state database already holds the imported state, so the block's BABE
        // epochs derive from it before the chain database records the block.
        let produced =
            self.produced(finalized.header(), || self.imported_state(&next, finalized, &proven))?;
        blockchain::aux(&write, &produced)?;
        let overlay = GenerationQueue::new(
            Arc::clone(self.progress.committed()),
            self.chain.blocks_per_file(),
        );
        let committed = self.commit_transaction(
            write,
            Some((authorities, recorder)),
            &[finalized],
            next,
            Durability::Flushed,
        )?;
        *self.overlay.write() = overlay;
        self.install_tree(update, committed, None);
        self.progress.notify();
        drop(writing);
        Ok(proven)
    }

    fn imported_state(
        &self,
        next: &Published,
        finalized: &Finalized,
        proven: &Proven,
    ) -> Result<BlockTrie, StoreError> {
        let number = finalized.header().number;
        let hash = finalized.hash();
        let mut head = next.clone();
        head.committed = Some(CommittedHead::new(number, &hash));
        BlockTrie::new(
            crate::state::FinalizedView {
                core: Arc::clone(&self.core),
                published: self.core.executing(head)?,
                hold: None,
                at: Some(crate::block::Key { number, hash: hash.0 }),
                root: finalized.header().state_root,
                merkle: Some(next.merkle.clone()),
                code: Some(proven.code_hash(number)?),
            },
            Arc::clone(&self.chain),
            Arc::clone(&self.nodes),
            Arc::clone(&self.runtimes),
            self.reads(|metrics| &metrics.head),
        )
    }

    fn write_imported(
        &self,
        write: &WriteTransaction,
        update: &mut crate::unfinalized::TreeUpdate,
        rows: impl Iterator<Item = Result<Row, StoreError>>,
        imported: StateImport<'_, impl IntoIterator<Item = (u64, u32)>>,
        floor: Option<u32>,
        body: Option<&(StateVersion, &[u8])>,
    ) -> Result<((Proven, crate::nodes::head::Head), AuthoritySet, Recorder), StoreError> {
        let StateImport { finalized, authorities, recorder, kept, enacted, aux, body: _ } =
            imported;
        let mut blocks = write.open_table(crate::block::BLOCKS)?;
        let mut bodies = write.open_table(crate::block::BODIES)?;
        let mut changes = write.open_table(crate::changes::CHANGES)?;
        let mut resume = write.open_table(RESUME)?;
        let mut metadata = write.open_table(METADATA)?;
        let written = self.write_state(
            write,
            StateTables {
                blocks: &mut blocks,
                bodies: &mut bodies,
                resume: &mut resume,
                metadata: &mut metadata,
            },
            rows,
            finalized,
            floor,
        )?;
        blockchain::aux(write, aux)?;
        update.write(write, &mut blocks, &mut bodies, &mut changes)?;
        // reason: a state import refuses a store that already holds a state, so no capture
        // holds a block it keeps.
        crate::block::insert(
            &mut blocks,
            &mut bodies,
            &finalized.hash(),
            finalized.header(),
            body,
            finalized.justification().map(|proof| (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof)),
            crate::block::FINALIZED,
        )?;
        write_metadata(&mut metadata, JUSTIFIED, Some(finalized.header().number))?;
        {
            let mut numbers = write.open_table(KEY_LOOKUP)?;
            let mut occurrences = write.open_table(crate::ethereum::OCCURRENCES)?;
            for block in kept {
                crate::ethereum::record(&mut occurrences, block.header(), None)?;
                crate::block::insert(
                    &mut blocks,
                    &mut bodies,
                    &block.hash(),
                    block.header(),
                    None,
                    block
                        .justification()
                        .map(|proof| (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof)),
                    crate::block::FINALIZED,
                )?;
                let _ = numbers.insert(block.hash().0, block.header().number)?;
            }
        }
        finality::record_changes(write, enacted)?;
        write_metadata(&mut metadata, IMPORT_HEAD, Some(finalized.header().number))?;
        Ok((written, authorities, recorder))
    }

    /// Commits `block`, the committed head's child, with its encoded `body` and the `justification`
    /// that proves it final where one came with it: the history cursor's write. The store's fold
    /// verifies a justification under the set it holds at the block and folds the block without
    /// one where its set needs none. The caller holds the import lock. A block ending a file
    /// range waits until the range before it is closed; a block ending a segment is flushed.
    pub fn commit(
        &self,
        block: Materialized,
        body: Vec<u8>,
        justification: Option<&[u8]>,
    ) -> Result<(), StoreError> {
        let _commit_guard = self.timer(|metrics| &metrics.commit);
        let CursorBlock { blocks, authorities, change } =
            self.committing(Arc::new(block), body, justification)?;
        self.until_closable(&blocks)?;
        self.write_store_finality(
            &blocks,
            AuthorityRecords { authorities, step: Step::Commit, recorded: change.as_slice() },
        )
    }

    /// The finality of `block`, the committed head's child, with its encoded `body`: its body
    /// verified against its header, and the fold advanced over it, verifying the `justification`
    /// that came with it under the set the fold holds there.
    fn committing(
        &self,
        block: Arc<Materialized>,
        body: Vec<u8>,
        justification: Option<&[u8]>,
    ) -> Result<CursorBlock, StoreError> {
        let head = self.core.published.load().published.committed.ok_or(StoreError::MissingHead)?;
        let number = block.header.number;
        if head.number().checked_add(1) != Some(number) || head.hash() != block.header.parent_hash {
            return Err(StoreError::ParentMismatch { block: number });
        }
        let finalized = Finalized::retained(&block.header, &block.hash, justification, None)?;
        let (_, runtime) = self.state()?.execution_version()?;
        let layout = crate::verify::body(&body, &finalized, runtime)?;
        let mut authorities = self.authority_set();
        let ((), change) = finality::enacted(&mut authorities, number, |set| set.fold(&finalized))?;
        let blocks = Finalization {
            disposition: FinalityDisposition::Head,
            last: Finalizing {
                held: block,
                body: Some((Arc::new(body), layout)),
                blob: Some(layout),
                finalized,
            },
            prefix: Vec::new(),
        };
        Ok(CursorBlock { blocks, authorities, change })
    }

    /// The next held hard fork: Break names the earlier enactment still awaiting finality;
    /// Continue names the set and block ready to record. Nothing is written.
    #[expect(
        clippy::type_complexity,
        reason = "A held fork yields the earlier enactment height or the ready set and block."
    )]
    pub fn crossing(&self) -> Result<Option<ControlFlow<u32, (u64, u32)>>, StoreError> {
        let _import_guard = self.import_lock.read();
        Ok(self.prepare_crossing()?.map(|crossing| {
            crossing.map_continue(|crossing| (crossing.authorities.set_id(), crossing.at))
        }))
    }

    /// Records the hard fork's finalized path and declared GRANDPA set. The caller holds
    /// the import write guard before the service's importers and voter exist. An earlier
    /// authority enactment leaves the crossing pending.
    pub fn cross(&self) -> Result<(), StoreError> {
        let Some(ControlFlow::Continue(Crossing { authorities, at: _, blocks, enacted })) =
            self.prepare_crossing()?
        else {
            return Ok(());
        };
        match blocks {
            Some((last, prefix)) => self.write_store_finality(
                &Finalization { disposition: FinalityDisposition::Held, last, prefix },
                AuthorityRecords { authorities, step: Step::HardFork, recorded: &enacted },
            ),
            None => {
                let records =
                    AuthorityRecords { authorities, step: Step::HardFork, recorded: &enacted };
                self.write_held(&[], None, Some(records), |tree, head| {
                    tree.update(None, Finality::None, None, head.as_ref().map(|(_, hash)| hash))
                })
            }
        }
    }

    /// The crossing of the next configured hard fork: the committed blocks after the finalized
    /// head where the set can change, then the held path up to the fork when it lies above the
    /// committed head. The record a committed fork's crossing writes keeps the changes GRANDPA
    /// holds above the fork.
    fn prepare_crossing(&self) -> Result<Option<ControlFlow<u32, Crossing>>, StoreError> {
        let published = self.core.published.load_full();
        let Some((hash, number)) = published.published.authorities.crossing() else {
            return Ok(None);
        };
        let mut authorities = (*published.published.authorities).clone();
        let base = published.published.base();
        let committed_to = base
            .map(|(base, _)| base.min(number))
            .filter(|end| authorities.head().is_some_and(|head| head.header().number < *end));
        let path = crossing_path(&self.tree.read(), base.as_ref(), &(hash, number))?;
        let Some(path) = path else { return Ok(None) };
        let committed = match committed_to {
            Some(end) => finality::committed_events(self, &published, &authorities, end)?,
            None => Vec::new(),
        };
        drop(published);
        let headers: Vec<_> = path.iter().map(|block| block.header.clone()).collect();
        let declared = (authorities.verifying(number), authorities.verifying_voters(number));
        let (target, change) = finality::enacted(&mut authorities, number, |authorities| {
            for header in &committed {
                if !authorities.settle(header, None)? {
                    return Ok(ControlFlow::Break(header.number));
                }
            }
            if headers.is_empty() {
                return Ok(ControlFlow::Continue(None));
            }
            Ok(authorities.advance_to(&headers, None)?.map_continue(Some))
        })?;
        let finalized = match target {
            ControlFlow::Break(at) => return Ok(Some(ControlFlow::Break(at))),
            ControlFlow::Continue(finalized) => finalized,
        };
        if declared == self.grandpa_set()? {
            return Ok(None);
        }
        let blocks = match (path.split_last(), finalized) {
            (Some((fork, below)), Some(finalized)) => {
                Some(crossing_blocks(fork, below, finalized)?)
            }
            _ => None,
        };
        Ok(Some(ControlFlow::Continue(Crossing {
            authorities,
            at: number,
            blocks,
            enacted: change.into_iter().collect(),
        })))
    }

    fn grandpa_set(
        &self,
    ) -> Result<
        (u64, finality_grandpa::voter_set::VoterSet<sp_consensus_grandpa::AuthorityId>),
        StoreError,
    > {
        let Some(bytes) = sc_client_api::backend::AuxStore::get_aux(
            self,
            finality::record::GRANDPA_AUTHORITY_SET,
        )?
        else {
            return Err(StoreError::InvalidAuthorities);
        };
        let (set_id, authorities) = finality::record::grandpa_set(&bytes)?;
        let Some(voters) = finality_grandpa::voter_set::VoterSet::new(authorities) else {
            return Err(StoreError::InvalidAuthorities);
        };
        Ok((set_id, voters))
    }

    /// Records finality from the store's own commit or a hard fork, without SDK operation writes.
    fn write_store_finality(
        &self,
        blocks: &Finalization,
        records: AuthorityRecords<'_>,
    ) -> Result<(), StoreError> {
        self.write_blocks(blocks, &[], None, None, Some(records), None)
    }

    /// Commits `blocks`, a chain extending the head that `records` folds, in one transaction with
    /// the operation's auxiliary writes, its imported block and its best block, deleting the rows
    /// of the unfinalized blocks it finalizes and keeping only the headers of those it displaces.
    /// Every finality batch flushes before installation but the store's own commit, which flushes
    /// at a segment's last block. `records` holds every set change the fold enacted; none are a
    /// bound commit's, which passes held blocks GRANDPA has not finalized and leaves the authority
    /// set and GRANDPA's head as they are. Only the store's own commit advances its import head.
    fn write_blocks(
        &self,
        blocks: &Finalization,
        aux: &[(Vec<u8>, Option<Vec<u8>>)],
        imported: Option<Imported>,
        best: Option<&H256>,
        records: Option<AuthorityRecords<'_>>,
        mut recording: Option<backend::FinalizedReimport<'_>>,
    ) -> Result<(), StoreError> {
        let last = &blocks.last;
        let step = records.as_ref().map(|records| records.step);
        let durability = match step {
            // reason: the cursor's commits flush once per segment, at its last block.
            Some(Step::Commit)
                if last.finalized.header().number % SEGMENT_BLOCKS != SEGMENT_BLOCKS - 1 =>
            {
                Durability::Unflushed
            }
            Some(Step::Commit | Step::Client | Step::Handoff | Step::HardFork) | None => {
                Durability::Flushed
            }
        };
        let hashes: Vec<_> = blocks.blocks().map(|block| block.finalized.hash()).collect();
        let WriteGuards { closing: _closing_guard, files: _files_guard, writing } =
            self.admit(blocks.prefix.len() + 1, &mut recording)?;
        let finality = match blocks.disposition {
            FinalityDisposition::Held => Finality::Held {
                finalized: &hashes,
                displaced: self.displacing(&last.finalized, step)?,
            },
            FinalityDisposition::Head => {
                Finality::Head { finalized: &hashes, header: last.finalized.header() }
            }
        };
        let head = last.finalized.hash();
        let mut update = self.tree.read().update(imported, finality, best, Some(&head))?;
        let write = self.core.db.begin_write()?;
        let mut next = self.core.facts();
        if let Some(recording) = &mut recording {
            recording.write(self, &write, &mut next)?;
        }
        self.write_finalized(
            &write,
            &mut update,
            blocks,
            records.as_ref(),
            aux.iter(),
            next.first_kept,
        )?;
        self.publish_written(
            Written { write, writing, update, next },
            blocks,
            records.map(|records| (records.authorities, records.step.recorder())),
            recording,
            durability,
        )
    }

    /// What GRANDPA's finality of `head` displaces, as `sc-client-db` removes it
    /// (`lib.rs:1901-1903`). Without a `step`, a bound commit's, the forks it cuts lose their
    /// held blocks but keep their leaves, which GRANDPA's next finality displaces and the client
    /// reports as stale heads, as `sc-client-db` keeps a leaf until finality removes it.
    pub(crate) fn displacing(
        &self,
        head: &Finalized,
        step: Option<Step>,
    ) -> Result<
        sp_blockchain::DisplacedLeavesAfterFinalization<shukuzo_core::block::Block>,
        StoreError,
    > {
        let mut displaced = sp_blockchain::Backend::displaced_leaves_after_finalizing(
            &blockchain::Read::owned(self),
            head.hash(),
            head.header().number,
        )?;
        if step.is_none() {
            displaced.displaced_leaves.clear();
        }
        Ok(displaced)
    }

    fn write_finalized<'aux>(
        &self,
        write: &WriteTransaction,
        update: &mut crate::unfinalized::TreeUpdate,
        blocks: &Finalization,
        records: Option<&AuthorityRecords<'_>>,
        aux: impl Iterator<Item = &'aux (Vec<u8>, Option<Vec<u8>>)>,
        first_kept: u32,
    ) -> Result<(), StoreError> {
        let mut rows = write.open_table(crate::block::BLOCKS)?;
        let mut bodies = write.open_table(crate::block::BODIES)?;
        let mut changes = write.open_table(crate::changes::CHANGES)?;
        let mut resume = write.open_table(RESUME)?;
        for Finalizing { held, body, blob, finalized } in blocks.blocks() {
            let changed = code::history::changed(&held.changes)?;
            if let Some(hash) = changed {
                code::history::record::<code::history::CodeHash>(
                    &mut write.open_table(code::history::IDENTITIES)?,
                    held.header.number,
                    hash,
                )?;
                code::declared::admit(write, self, held.header.number, || {
                    Ok(code::history::written_code(&held.changes))
                })?;
            }
            if let Some(heap_pages) = code::history::heap_pages_changed(&held.changes) {
                code::history::record::<HeapPages>(
                    &mut write.open_table(HeapPages::TABLE)?,
                    held.header.number,
                    heap_pages,
                )?;
            }
            let body = body.as_ref().map(|(body, version)| (*version, body.as_slice()));
            // reason: chain readers share the body, not its mutable row revision.
            crate::block::insert(
                &mut rows,
                &mut bodies,
                &finalized.hash(),
                finalized.header(),
                body.as_ref(),
                finalized
                    .justification()
                    .map(|proof| (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof)),
                crate::block::FINALIZED,
            )?;
            if let Some(version) = blob {
                let key =
                    crate::block::Key { number: held.header.number, hash: finalized.hash().0 };
                crate::changes::insert(&mut changes, &key, Some((*version, &held.changes)))?;
            }
            record_committed(
                &mut resume,
                &CommittedHead::new(held.header.number, &finalized.hash()),
            )?;
        }
        blockchain::aux(write, aux)?;
        update.write(write, &mut rows, &mut bodies, &mut changes)?;
        if let Some(records) = records {
            finality::record_changes(write, records.recorded.iter().copied())?;
        }
        let mut metadata = write.open_table(METADATA)?;
        let previous = metadata.get(JUSTIFICATION_FLOOR)?.map(|value| value.value());
        let lowest = metadata.get(LOWEST)?.map(|value| value.value());
        let anchor = match records {
            Some(records) => FinalHead::of(&records.authorities),
            None => self.core.published.load().published.finalized(),
        };
        let Some(anchor) = anchor else { return Err(StoreError::MissingRecord) };
        let start = prune::first(&anchor, self.pruning().states, first_kept);
        let start = self.pin_floor().map(|pin| start.min(pin)).unwrap_or(start);
        let floor = gap::advanced_justification_floor(self, previous, lowest, start, anchor.number);
        write_metadata(&mut metadata, JUSTIFICATION_FLOOR, floor)?;
        if records.is_some_and(|records| matches!(records.step, Step::Commit | Step::Handoff)) {
            let last_number = blocks.last.finalized.header().number;
            write_metadata(&mut metadata, IMPORT_HEAD, Some(last_number))?;
        }
        Ok(())
    }

    fn publish_written(
        &self,
        written: Written<'_>,
        blocks: &Finalization,
        authorities: Option<(AuthoritySet, Recorder)>,
        recording: Option<backend::FinalizedReimport<'_>>,
        durability: Durability,
    ) -> Result<(), StoreError> {
        let Written { write, writing, update, mut next } = written;
        let finalized: Vec<_> = blocks.blocks().map(|block| &block.finalized).collect();
        let held: Vec<_> = blocks.blocks().map(|block| block.held.overlay.clone()).collect();
        let mut merkle = self.core.published.load().published.merkle.clone();
        // reason: each delta is the Merkle delta of the trie update whose root the block's
        // import compared with its header's state root (`Unfinalized::checked` for a client's
        // block, `Materialized::received` for a committed one) and is held in the block's changes
        // unchanged since, so the values the replay leaves are those of the last header's root
        // and no root is computed here again.
        for block in blocks.blocks() {
            merkle = crate::state::successor(&merkle, block.held.changes.merkle_delta())?;
        }
        let (overlay, replacement) = self.overlay.read().prepare(&held)?;
        next.generations = Arc::new(overlay.generations.iter().cloned().collect());
        next.merkle = merkle;
        for Finalizing { held: block, body: _, blob, finalized: _ } in blocks.blocks() {
            if blob.is_some() {
                next.held = block.committed(&next.held);
            }
        }
        if let Some(block) = update.extending_state() {
            next.held = block.committed(&next.held);
        }
        let mut committed =
            self.commit_transaction(write, authorities, &finalized, next, durability)?;
        if let Some(Replacement { generation, candidate }) = &replacement {
            // reason: the active writer's slot still holds its preceding root until install;
            // this commit reads the prepared successor, captured before that slot changes.
            let index = committed
                .published
                .generations
                .iter()
                .position(|LiveGeneration { ordinal: _, blocks: _, generation: current }| {
                    Arc::ptr_eq(current, generation)
                })
                .expect("the replaced active generation belongs to the commit");
            // reason: preparation owns the candidate until the writer installs it below.
            committed.sources.get_mut(index).expect("a source follows each generation").2 =
                candidate.source().expect("a prepared generation owns its sources");
        }
        self.overlay.write().install(overlay, replacement);
        self.install_tree(update, committed, Some(blocks));
        if let Some(recording) = recording {
            recording.retire();
        }
        self.progress.notify();
        drop(writing);
        Ok(())
    }

    /// Waits while the finalized blocks the drain has not applied and the held blocks together
    /// reach `BACKLOG_BLOCKS` with a generation frozen: the drain lowers them, and a commit
    /// notifies the listener finality's admission waits on too. With nothing frozen nothing
    /// drains, and the bound commit freezes a segment past the held limit. A held import waits here holding
    /// only the import lock, which closing never takes.
    pub(crate) fn held_admission(&self) -> Result<(), StoreError> {
        self.until_closing(|| {
            let (finalized, frozen) = self.overlay.read().undrained();
            let admitted = !frozen || finalized + self.tree.read().len() < BACKLOG_BLOCKS;
            if !admitted {
                self.core.import_waits.inc();
            }
            Ok(admitted)
        })
    }

    /// Waits until `done` holds, rechecking it after each commit, or returns the store's end: a
    /// failure at once, an orderly stop only when `done` does not hold. Every wait on what
    /// closing makes possible ends with the worker that would make it. The listener is registered before each check, so no commit or failure
    /// between the check and the wait is missed.
    pub(crate) fn until_closing(
        &self,
        mut done: impl FnMut() -> Result<bool, StoreError>,
    ) -> Result<(), StoreError> {
        loop {
            let changed = match self.progress.changed() {
                Ok(changed) => Ok(changed),
                // reason: an orderly stop refuses only work that would wait; what is admissible
                // now completes.
                Err(stopped) if stopped.kind() == crate::ErrorKind::Ended => Err(stopped),
                Err(failed) => return Err(failed),
            };
            if done()? {
                return Ok(());
            }
            changed?.wait()?;
        }
    }

    /// Waits until the overlay has room for `blocks`, then holds the guards their commit takes. A
    /// finalized reimport prepares under closing, which stays held through the commit, so the
    /// sources and the catalogue revision it prepared from are the ones that commit advances.
    fn admit<'store>(
        &'store self,
        blocks: usize,
        recording: &mut Option<backend::FinalizedReimport<'_>>,
    ) -> Result<WriteGuards<'store>, StoreError> {
        loop {
            self.until_closing(|| self.overlay.read().admitted(blocks))?;
            let closing = recording.as_ref().map(|_| self.closing.lock());
            if let Some(recording) = recording {
                recording.prepare(self)?;
            }
            let files = closing.as_ref().map(|_| self.core.files.write());
            let writing = self.core.writing.lock();
            if self.overlay.read().admitted(blocks)? {
                return Ok(WriteGuards { closing, files, writing });
            }
            // Drain needs closing, so a capacity wait releases every publication lock, and the
            // next attempt waits and prepares again.
            drop((writing, files, closing));
        }
    }

    /// Prepares catalogue facts, flushes, and installs the matching catalogue.
    pub(crate) fn commit_flushed(
        &self,
        write: WriteTransaction,
        next: Published,
    ) -> Result<(), StoreError> {
        self.core.publish(write, next, Durability::Flushed)
    }

    /// BABE's epochs and chain weight at `header`, as BABE's own state import resets them
    /// (`babe/src/lib.rs:1384-1426`), derived from its verified state, which `state` reads, to
    /// be written in the transaction that records `header` as the finalized head, with the
    /// weight of the head before it removed. Nothing at a block BABE did not author or whose
    /// post-state runtime does not declare `BabeApi`.
    fn produced(
        &self,
        header: &Header,
        state: impl FnOnce() -> Result<BlockTrie, StoreError>,
    ) -> Result<Writes, StoreError> {
        let babe = header.digest.logs().iter().any(|item| {
            matches!(item, sp_runtime::DigestItem::PreRuntime(engine, _) if *engine == finality::record::BABE_ENGINE)
        });
        if !babe {
            return Ok(Vec::new());
        }
        let previous = self.core.published.load().published.committed.map(|head| head.hash());
        let state = state()?;
        let selected = state.code(CallContext::Onchain)?;
        let code = selected.code();
        let babe_api = sp_crypto_hashing::blake2_64(b"BabeApi");
        if !code.version().apis.iter().any(|(id, _)| *id == babe_api) {
            return Ok(Vec::new());
        }
        // reason: the SDK's runtime API runs the selected code under the state's `:heappages`
        // (`state-machine/src/backend.rs:434-439`, `client/service/src/client/call_executor.rs`).
        let heap_pages = code::heap_pages(
            state
                .flat()
                .get(None, sp_storage::well_known_keys::HEAP_PAGES)?
                .as_ref()
                .map(|value| value.bytes.as_slice()),
        );
        let hash = header.hash();
        let epochs = finality::record::babe_epochs(
            &header.parent_hash,
            &hash,
            header.number,
            &self.call_babe(&state, code, heap_pages, "BabeApi_current_epoch")?,
            &self.call_babe(&state, code, heap_pages, "BabeApi_next_epoch")?,
        )?;
        let mut writes = vec![
            (
                Vec::from(finality::record::BABE_EPOCH_CHANGES_VERSION),
                Some(finality::record::BABE_EPOCH_CHANGES_CURRENT_VERSION.encode()),
            ),
            (Vec::from(finality::record::BABE_EPOCH_CHANGES), Some(epochs)),
            (finality::record::babe_block_weight_key(&hash), Some(0_u32.encode())),
        ];
        writes.extend(
            previous
                .filter(|previous| *previous != hash)
                .map(|previous| (finality::record::babe_block_weight_key(&previous), None)),
        );
        Ok(writes)
    }

    /// `method` of the runtime `code` run over `state`, under the heap `heap_pages` names.
    fn call_babe(
        &self,
        state: &BlockTrie,
        code: &runtime::Code,
        heap_pages: Option<u64>,
        method: &str,
    ) -> Result<Vec<u8>, StoreError> {
        let mut overlay = sp_state_machine::OverlayedChanges::default();
        let mut ext = sp_state_machine::Ext::new(&mut overlay, state, None);
        runtime::call(
            self.chain().executor(),
            &mut ext,
            &sp_core::traits::RuntimeCode {
                code_fetcher: &sp_core::traits::WrappedRuntimeCode(std::borrow::Cow::from(
                    code.blob(),
                )),
                hash: Vec::from(code.hash()),
                heap_pages,
            },
            method,
            &[],
            CallContext::Onchain,
        )
    }

    fn commit_transaction(
        &self,
        write: WriteTransaction,
        authorities: Option<(AuthoritySet, Recorder)>,
        finalized: &[&Finalized],
        mut next: Published,
        durability: Durability,
    ) -> Result<Committed, StoreError> {
        {
            let mut numbers = write.open_table(KEY_LOOKUP)?;
            let mut occurrences = write.open_table(crate::ethereum::OCCURRENCES)?;
            if !finalized.is_empty() && self.core.published.load().published.committed.is_some() {
                self.core.slots.append(&write, finalized, &self.core.writes)?;
            }
            for block in finalized {
                crate::ethereum::record(&mut occurrences, block.header(), None)?;
                let _ = numbers.insert(block.hash().0, block.header().number)?;
                finality::record_signals(&write, block.header())?;
            }
        }
        if let Some((authorities, recorder)) = authorities {
            authorities.write(&write, recorder)?;
            next.authorities = Arc::new(authorities);
        }
        self.core.commit(write, next, durability)
    }

    /// Captures the current native best head and registers for subsequent committed changes
    /// under the same guard. The receiver reports lag if more than 16 updates are pending.
    pub fn subscribe_best_heads(
        &self,
    ) -> ((u32, H256), tokio::sync::broadcast::Receiver<(u32, H256)>) {
        let read = self.tree.read();
        if let Some(sender) = read.best_head_sender() {
            return (self.best_in(&read, &self.core.published.load()), sender.subscribe());
        }
        drop(read);
        let mut tree = self.tree.write();
        let head = self.best_in(&tree, &self.core.published.load());
        (head, tree.subscribe_best_heads())
    }

    /// Installs a committed tree and publication together, while the caller holds writing. The
    /// publication holds no block that the tree's update did not keep.
    fn install_tree(
        &self,
        update: crate::unfinalized::TreeUpdate,
        mut committed: Committed,
        finalized: Option<&Finalization>,
    ) {
        let mut tree = self.tree.write();
        let before = self.best_in(&tree, &self.core.published.load());
        let left = tree.apply(update);
        for block in &left {
            if tree.get(&block.hash).is_none() {
                committed.published.held = committed.published.held.without(&block.key());
            }
        }
        let after = self.best_in(&tree, &committed);
        self.advance_values(&tree, &before.1, &after.1, finalized);
        self.core.install(committed);
        if before != after
            && let Some(sender) = tree.best_head_sender()
        {
            // A head with no receiver left is dropped by the send.
            let _ = sender.send(after).unwrap_or(0);
        }
        drop(tree);
        self.core.held.reach(crate::probe::Site::Displaced(crate::probe::Seen(&left)));
        drop(left);
    }

    /// Moves the value cache's head forward across single-parent unfinalized or finalized imports,
    /// and clears it on any re-organisation, revert, or non-parent jump.
    fn advance_values(
        &self,
        tree: &Tree,
        before: &H256,
        after: &H256,
        finalized: Option<&Finalization>,
    ) {
        if after == before {
            return;
        }
        if let Some(block) = tree.unfinalized(after)
            && block.header.parent_hash == *before
            && let Some(state) = &block.state
        {
            self.core.values.advance(&before.0, &after.0, &state.0.changes);
            return;
        }
        if let Some(blocks) = finalized
            && self.advance_finalized_values(before, after, blocks)
        {
            return;
        }
        self.core.values.retarget(Some(&after.0));
    }

    /// Advances the value cache through a contiguous finalizing suffix that starts at `before` and
    /// ends at `after`; returns `false` without mutating the cache if `blocks` does not link them.
    fn advance_finalized_values(&self, before: &H256, after: &H256, blocks: &Finalization) -> bool {
        let mut cursor = None;
        let mut expected = *before;
        for (index, block) in blocks.blocks().enumerate() {
            if cursor.is_none() {
                if block.held.header.parent_hash == *before {
                    cursor = Some(index);
                    expected = block.finalized.hash();
                }
            } else if block.held.header.parent_hash == expected {
                expected = block.finalized.hash();
            } else {
                return false;
            }
        }
        let Some(start) = cursor else { return false };
        if expected != *after {
            return false;
        }
        for block in blocks.blocks().skip(start) {
            self.core.values.advance(
                &block.held.header.parent_hash.0,
                &block.finalized.hash().0,
                &block.held.changes,
            );
        }
        true
    }

    /// The next commit, or the closing worker's failure once it has failed: a waiter's loop
    /// registers with this before it checks what it waits for, and returns the failure from either.
    pub fn changed(&self) -> Result<Changed, StoreError> {
        self.progress.changed()
    }

    /// The store's hold on import.
    pub const fn holding(&self) -> &Holding {
        &self.holding
    }

    /// Finishes a multi-block SDK input, including its successful prefix when a later block failed.
    /// `count` is the original input length; singleton inputs add no completion flush.
    /// The writer's existing unflushed flag makes this a no-op after finality or another flush.
    /// May block on database I/O; a failure ends store progress with that same error.
    pub fn finish_import_batch(&self, count: usize) -> Result<(), StoreError> {
        if count <= 1 {
            return Ok(());
        }
        let _writing_guard = self.core.writing.lock();
        self.core.flush().map_err(|error| self.progress.fail(error))
    }

    fn write_state(
        &self,
        write: &WriteTransaction,
        tables: StateTables<'_, '_>,
        rows: impl Iterator<Item = Result<Row, StoreError>>,
        finalized: &Finalized,
        floor: Option<u32>,
    ) -> Result<(Proven, crate::nodes::head::Head), StoreError> {
        let StateTables { blocks, bodies, resume, metadata } = tables;
        if !resume.is_empty()? {
            return Err(StoreError::UnexpectedState);
        }
        // reason: the state database is written first; a chain database holding no state names
        // none of it, so whatever it holds is an interrupted import's, which this one replaces.
        let stated = self.core.state.begin_write()?;
        crate::state::flat::delete(&stated)?;
        let _ = stated.delete_table(counts::LIVE)?;
        let result = {
            let mut flat = crate::state::flat::Tables::open(&stated)?;
            let mut live = stated.open_table(counts::LIVE)?;
            import_rows(rows, finalized.header().number, &mut flat, &mut live)?;
            let (head, merkle) = crate::state::tries::imported(&flat)?;
            let header = finalized.header();
            let _ = stated
                .open_table(view::APPLIED)?
                .insert((), (header.number, finalized.hash().0))?;
            let _ = write.open_table(DRAINED)?.insert((), (header.number, 0))?;
            let proven = Proven::new(
                merkle,
                finalized.clone(),
                shukuzo_core::memory::Charge::default(),
                1,
                shukuzo_core::memory::Charge::default(),
            )?;
            let heap_pages =
                imported(&flat.main, sp_storage::well_known_keys::HEAP_PAGES, |stored| {
                    Ok(HeapPages::identity(stored))
                })?
                .flatten();
            let identity = proven.code_hash(header.number)?;
            if let Some(identity) = &identity {
                let prepared = imported(&flat.main, sp_storage::well_known_keys::CODE, |blob| {
                    self.runtimes.prepare(identity, blob, heap_pages).map(drop)
                })?;
                // reason: the proven root binds the identity to the `:code` row imported with it.
                let Some(()) = prepared else { unreachable!("a proven code identity has its row") };
            }
            code::history::record::<code::history::CodeHash>(
                &mut write.open_table(code::history::IDENTITIES)?,
                header.number,
                identity,
            )?;
            code::declared::admit(write, self, header.number, || {
                imported(&flat.main, sp_storage::well_known_keys::CODE, |blob| Ok(Vec::from(blob)))
            })?;
            code::history::record::<HeapPages>(
                &mut write.open_table(HeapPages::TABLE)?,
                header.number,
                heap_pages,
            )?;
            crate::block::insert(
                blocks,
                bodies,
                &finalized.hash(),
                header,
                None,
                finalized
                    .justification()
                    .map(|proof| (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof)),
                crate::block::FINALIZED,
            )?;
            record_committed(resume, &CommittedHead::new(header.number, &finalized.hash()))?;
            write.open_table(crate::execution::EXECUTED)?.retain(|_, _| false)?;
            begin(metadata, header.number, floor)?;
            (proven, head)
        };
        crate::sync::commit(stated, &self.core.state_writes)?;
        Ok(result)
    }

    /// One observation of `operation`'s histogram, from now to the timer's drop, where the store
    /// opened with a registry.
    pub(crate) fn timer(&self, operation: fn(&Metrics) -> &Histogram) -> Option<HistogramTimer> {
        self.metrics.as_ref().map(|metrics| operation(metrics).start_timer())
    }

    /// The histogram a state's reads observe, where the store opened with a registry.
    pub(crate) fn reads(&self, block: fn(&Metrics) -> &Histogram) -> Option<Histogram> {
        self.metrics.as_ref().map(|metrics| block(metrics).clone())
    }

    /// The committed head of the publication readers read, so a reader can read its point. A
    /// commit is in the database before its publication installs, and the database's head would
    /// name a point no reader can read until then.
    pub fn head(&self) -> Option<(u32, H256)> {
        self.core.published.load().published.committed.map(|head| (head.number(), head.hash()))
    }

    /// The finalized head of the publication readers read, at or below [`Self::head`]: the head
    /// every finalized view reads.
    pub fn finalized_head(&self) -> Option<(u32, H256)> {
        self.core.published.load().published.finalized().map(|head| (head.number(), head.hash()))
    }

    /// The selected authenticated header, or the current committed or received head.
    pub fn finalized(
        self: &Arc<Self>,
        at: Option<&sp_runtime::generic::BlockId<shukuzo_core::block::Block>>,
    ) -> Result<Option<Finalized>, StoreError> {
        self.read_view().finalized(at)
    }

    /// The state at the current finalized head, for the node's own work.
    pub fn state(&self) -> Result<BlockTrie, StoreError> {
        let hold = Hold::Work(self.head_lease());
        self.head_state(&self.core.published.load_full(), hold)
    }

    /// A lease at the current head's block, or at genesis before the first, below every block a
    /// later head names, taken before any other guard; the caller loads the publication it reads
    /// after this returns, whichever head that publication carries.
    pub(crate) fn head_lease(&self) -> Lease {
        let committed = self.core.published.load().published.committed;
        let number = match committed {
            Some(head) => head.number(),
            None => 0,
        };
        self.core.lease(number)
    }

    /// The drained state's tries, from `dense` and the segments after the applied block, then
    /// each committed transition after DRAINED recomputed over its parent's version, its header
    /// root checked before it holds its own. Recorded Merkle rows are unused.
    fn derived(
        &self,
        published: &Published,
        dense: Option<crate::nodes::head::Head>,
        drained: u32,
        ordinal: u32,
        blocks: &ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
        changes: &ReadOnlyTable<crate::block::Key, Option<&'static [u8]>>,
    ) -> Result<Undrained, StoreError> {
        let mut overlay = GenerationQueue::new(
            Arc::clone(self.progress.committed()),
            self.chain().blocks_per_file(),
        );
        overlay.next = ordinal;
        let Some((committed, head)) = published.committed.map(|head| (head.number(), head.hash()))
        else {
            let merkle = published.merkle.clone();
            return Ok(Undrained {
                overlay,
                drained: merkle.clone(),
                merkle,
                held: published.held.clone(),
            });
        };
        // reason: the open builds the dense tries wherever a committed block exists.
        let Some(dense) = dense else { return Err(StoreError::MissingRecord) };
        let rows = changes
            .range((
                Bound::Excluded(crate::block::Key { number: drained, hash: [u8::MAX; HASH_LEN] }),
                Bound::Included(crate::block::Key { number: committed, hash: [u8::MAX; HASH_LEN] }),
            ))?
            .map(|row| self.changed_row(blocks, published, committed, row));
        let mut rows = rows.filter_map(Result::transpose);
        let first = rows.next().transpose()?;
        let base_hash = match &first {
            Some(first) => first.0.parent_hash,
            None if drained == committed => head,
            None => return Err(StoreError::RecordMismatch),
        };
        let at = crate::block::Key { number: drained, hash: base_hash.0 };
        let Some(finality::Row { header: base, proof: _, encoded: _ }) = finality::header(
            self,
            finality::HeaderTables { blocks, published },
            drained,
            Some(committed),
        )?
        .filter(|row| row.header.hash() == base_hash) else {
            return Err(StoreError::MissingRecord);
        };
        let (tries, drained_merkle) = self.drained_tries(published, dense, &base)?;
        let mut merkle = drained_merkle.clone();
        let mut held = HeldBlocks::new(&at, Some(tries));
        let Some(first) = first else {
            return Ok(Undrained { overlay, drained: drained_merkle, merkle, held });
        };
        let mut state = self.drained_state(published, &merkle, &base, &held)?;
        for row in iter::once(Ok(first)).chain(rows) {
            let (header, row_changes) = row?;
            let number = header.number;
            let block = Materialized::reloaded(&state, header, &row_changes)
                .map_err(|error| unsupported::refusal(number, error))?;
            held = block.committed(&held);
            state = state.held_above(&[&block], &held)?;
            let next = merkle.apply(block.changes.merkle_delta(), |key, _| key.len() * 2)?;
            let _ = overlay.admitted(1)?;
            let (next_overlay, replacement) = overlay.prepare(&[block.overlay])?;
            overlay.install(next_overlay, replacement);
            merkle = next;
        }
        Ok(Undrained { overlay, drained: drained_merkle, merkle, held })
    }

    /// The tries and Merkle values of the drained state, whose header is `header`, built from its
    /// rows. A root other than the header's is a damaged head, which refuses the open.
    fn drained_tries(
        &self,
        published: &Published,
        dense: crate::nodes::head::Head,
        header: &Header,
    ) -> Result<(crate::nodes::head::Head, MerkleValues), StoreError> {
        let (tries, merkle) = crate::state::tries::drained(
            dense,
            published,
            &self.chain.genesis_hash(),
            header.number,
        )?;
        if *tries.main.root() != header.state_root {
            return Err(StoreError::RebuiltRootMismatch {
                block: header.number,
                roots: Box::new((header.state_root, *tries.main.root())),
            });
        }
        Ok((tries, merkle))
    }

    /// The state of `published` at the drained block whose header is `header`, with `merkle`
    /// and with `held` above it.
    fn drained_state(
        &self,
        published: &Published,
        merkle: &MerkleValues,
        header: &Header,
        held: &HeldBlocks,
    ) -> Result<BlockTrie, StoreError> {
        let (number, hash) = (header.number, header.hash());
        let mut base = published.clone();
        base.committed = Some(CommittedHead::new(number, &hash));
        base.generations = Arc::default();
        base.held = held.clone();
        // reason: the base reads the drained state the recovered publication's facts
        // describe, so it derives none of them again.
        let base = self.core.executing(base)?;
        // reason: deriving roots runs no call, so recovery selects no code.
        BlockTrie::new(
            crate::state::FinalizedView {
                core: Arc::clone(&self.core),
                published: Arc::clone(&base),
                hold: None,
                at: Some(crate::block::Key { number, hash: hash.0 }),
                root: header.state_root,
                merkle: Some(merkle.clone()),
                code: None,
            },
            Arc::clone(&self.chain),
            Arc::clone(&self.nodes),
            Arc::clone(&self.runtimes),
            self.reads(|metrics| &metrics.head),
        )
    }

    /// The header and changes of one row of the changes table that the drain has not applied, or
    /// none for a row that keeps no changes.
    fn changed_row(
        &self,
        blocks: &ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
        published: &Published,
        committed: u32,
        row: ChangesEntry<'_>,
    ) -> Result<Option<(Header, crate::changes::Changes)>, StoreError> {
        let (key, stored) = row?;
        let key = key.value();
        let Some(bytes) = stored.value() else { return Ok(None) };
        let (_, changes) = crate::changes::Changes::read(bytes)?;
        // reason: an undrained committed header is in its row or its closed block file.
        let Some(finality::Row { header, proof: _, encoded: _ }) = finality::header(
            self,
            finality::HeaderTables { blocks, published },
            key.number,
            Some(committed),
        )?
        .filter(|found| found.header.hash().0 == key.hash) else {
            return Err(StoreError::MissingRecord);
        };
        Ok(Some((header, changes)))
    }

    /// The head state of `published`, under `hold`, which was taken before `published` loaded.
    pub(crate) fn head_state(
        &self,
        published: &Arc<Committed>,
        hold: Hold,
    ) -> Result<BlockTrie, StoreError> {
        let root = match published.published.committed {
            Some(at) => {
                let Some(header) = blockchain::Read::owned(self).finalized_header(
                    published,
                    at.number(),
                    &at.hash(),
                )?
                else {
                    return Err(StoreError::MissingRecord);
                };
                header.state_root
            }
            None => shukuzo_core::merkle::EMPTY_TRIE_ROOT,
        };
        BlockTrie::new(
            crate::state::FinalizedView {
                core: Arc::clone(&self.core),
                published: Arc::clone(published),
                hold: Some(hold),
                at: published
                    .published
                    .committed
                    .map(|head| crate::block::Key { number: head.number(), hash: head.hash().0 }),
                root,
                merkle: Some(published.published.merkle.clone()),
                code: None,
            },
            Arc::clone(&self.chain),
            Arc::clone(&self.nodes),
            Arc::clone(&self.runtimes),
            self.reads(|metrics| &metrics.head),
        )
    }

    /// Opens the state at an already captured finalized header through the same publication.
    pub(crate) fn state_with_header(
        &self,
        published: &Arc<Committed>,
        header: &Header,
        hold: Hold,
        reads: fn(&Metrics) -> &Histogram,
    ) -> Result<BlockTrie, StoreError> {
        self.state_with_hash(published, header, &header.hash(), hold, reads)
    }

    pub(crate) fn state_with_hash(
        &self,
        published: &Arc<Committed>,
        header: &Header,
        hash: &H256,
        hold: Hold,
        reads: fn(&Metrics) -> &Histogram,
    ) -> Result<BlockTrie, StoreError> {
        let merkle =
            if published.published.committed == Some(CommittedHead::new(header.number, hash)) {
                Some(published.published.merkle.clone())
            } else {
                None
            };
        BlockTrie::new(
            crate::state::FinalizedView {
                core: Arc::clone(&self.core),
                published: Arc::clone(published),
                hold: Some(hold),
                at: Some(crate::block::Key { number: header.number, hash: hash.0 }),
                root: header.state_root,
                merkle,
                code: None,
            },
            Arc::clone(&self.chain),
            Arc::clone(&self.nodes),
            Arc::clone(&self.runtimes),
            self.reads(reads),
        )
    }

    /// What `metadata` declares independent of any state, derived once per metadata identity;
    /// `None` without a portable registry.
    pub fn facts(
        &self,
        metadata: &runtime::Metadata,
    ) -> Result<Option<Arc<runtime::Facts>>, StoreError> {
        self.runtimes.facts(&metadata.identity(), || Ok(Some(metadata.clone())))
    }

    /// The extrinsic table `metadata` declares, derived once per metadata identity; `None`
    /// without portable metadata, before V14.
    pub fn extrinsic_table(
        &self,
        metadata: &runtime::Metadata,
    ) -> Result<Option<Arc<shukuzo_core::extrinsic::table::Table>>, StoreError> {
        self.runtimes.table(&metadata.identity(), || self.facts(metadata))
    }

    /// The schema `metadata` declares for `entry`, derived once per metadata identity; `None`
    /// where the entry is undeclared.
    pub fn storage(
        &self,
        metadata: &runtime::Metadata,
        entry: &Entry,
    ) -> Result<Option<Arc<schema::Storage>>, StoreError> {
        self.runtimes.storage(&metadata.identity(), entry, || self.facts(metadata))
    }

    /// The index candidates `facts` declare, restricted to `selected` when supplied. The returned
    /// charge follows the kept candidates.
    pub fn indices(
        facts: &runtime::Facts,
        selected: Option<&BTreeSet<Entry>>,
        query: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<(Candidates, shukuzo_core::memory::Charge), StoreError> {
        let mut charge = import::charge(query, 0)?;
        let candidates = pruning::candidates(facts, selected, &mut charge)?;
        Ok((candidates, charge))
    }

    /// Import callers hold the write side; commit, bootstrap and closing never take it, as the
    /// SDK Backend contract requires, and neither do readers and the other writers of files.
    pub fn import_lock(&self) -> &RwLock<()> {
        &self.import_lock
    }

    /// The configured pruning of state and history.
    pub fn pruning(&self) -> &Pruning {
        &self.core.pruning
    }

    /// The chain inputs the store was opened with.
    pub fn chain(&self) -> &Arc<Chain> {
        &self.chain
    }

    /// The state the store's readers and writers share.
    pub(crate) const fn core(&self) -> &Arc<Core> {
        &self.core
    }

    /// The closing slot, holding the last finalized head whose drain work was probed.
    pub(crate) const fn closing(&self) -> &Mutex<Option<CommittedHead>> {
        &self.closing
    }

    /// The writer's generation builder.
    pub(crate) const fn overlay(&self) -> &RwLock<GenerationQueue> {
        &self.overlay
    }

    /// The blocks imported above the finalized head and the pins the SDK client counts.
    pub(crate) const fn tree(&self) -> &RwLock<Tree> {
        &self.tree
    }

    /// Each commit and the store's end.
    pub(crate) const fn progress(&self) -> &Arc<progress::Progress> {
        &self.progress
    }

    /// The node cache.
    pub(crate) const fn nodes(&self) -> &Arc<SharedCache> {
        &self.nodes
    }

    /// The runtime cache.
    pub(crate) const fn runtimes(&self) -> &Arc<runtime::Cache> {
        &self.runtimes
    }

    /// The lowest block a pin holds.
    pub(crate) fn lowest_pin(&self) -> u64 {
        // reason: the pin floor is stored with Release when the SDK pin moves, so this load sees
        // the pin that was published with it.
        self.lowest_pin.load(Ordering::Acquire)
    }

    /// The check that validates executed ranges, where one is set.
    pub(crate) const fn validation(
        &self,
    ) -> &arc_swap::ArcSwapOption<crate::execution::validation::Check> {
        &self.validation
    }

    /// A scratch directory under the store's `pending` directory, which the process holding the
    /// store's lock empties at open, so one a killed process leaves goes with the next open.
    pub fn pending(&self) -> Result<tempfile::TempDir, StoreError> {
        let pending = self.core.directory.join("pending");
        fs::create_dir_all(&pending).map_err(crate::error::access(&pending))?;
        tempfile::tempdir_in(&pending).map_err(crate::error::access(&pending))
    }

    /// Loads the publication a query's separate source captures share.
    pub fn read_view(self: &Arc<Self>) -> ReadView {
        ReadView::new(self)
    }

    /// Captures kept block sources without reading file payloads.
    pub fn blocks(
        self: &Arc<Self>,
        head: &Finalized,
        blocks: RangeInclusive<u32>,
        query: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<import::Blocks, StoreError> {
        self.read_view().blocks(head, blocks, query)
    }

    /// Captures authenticated code-history facts without compiling code.
    pub fn code_history(
        self: &Arc<Self>,
        head: &Finalized,
        states: RangeInclusive<u32>,
        context: CallContext,
        query: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<code::Capture, StoreError> {
        code::capture(self, head, states, context, query)?.check(self)
    }

    /// Captures availability and reconstruction files for the requested inputs.
    /// The inputs keep their entries' union and dependencies; other entry reads refuse
    /// availability. Named Index inputs also keep their runtime inputs.
    pub fn history(
        self: &Arc<Self>,
        head: &Finalized,
        inputs: &[import::Requested],
        query: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<import::History, StoreError> {
        self.read_view().history(head, inputs, query)
    }

    /// The connected ranges of retained writes through the finalized block.
    pub fn write_ranges(&self, head: &Finalized) -> Vec<RangeInclusive<u32>> {
        read_view::retained_writes(&self.core.published.load(), head)
    }

    /// The proof a point read of `entry` at `block` takes, refused where the store keeps no
    /// state at `block` through `head`.
    pub fn require_point(
        &self,
        head: &Finalized,
        entry: &Entry,
        block: u32,
    ) -> Result<availability::Sources, StoreError> {
        availability::sources(self, entry, block, head)
    }

    /// The store's import head (`IMPORT_HEAD`): the finalized head its own import set last, the
    /// block whose state it imported or the last block its own commit finalized; none before
    /// either. SDK finality moves the finalized head past it.
    pub fn import_head(&self) -> Result<Option<u32>, StoreError> {
        metadata_row(self.core.published.load().metadata()?, IMPORT_HEAD)
    }

    /// Upgrades the chain database from version `from` with [`upgraded`], forgetting in its
    /// transaction every index file the fill derives again, keeping there the chain inputs in this
    /// version's encoding and deriving the declaration history of the codes the store records where
    /// the inputs changed or `from` predates it. Where an earlier binary's staged table names any
    /// block, every held block is reverted first, with the SDK's revert: that binary's node start
    /// emptied the table, so a non-empty one means its import wrote last and no node has run since,
    /// and no SDK consensus state covers a staged block; sync fetches them again. A stop in between
    /// leaves the earlier version, and the next open repeats all of it.
    fn upgrade(&self, from: u32) -> Result<(), StoreError> {
        crate::format::upgrading("chain database version", from, crate::format::STORE);
        let staged = match self.core.db.begin_read()?.open_table(crate::unfinalized::STAGED) {
            Ok(table) => !table.is_empty()?,
            Err(redb::TableError::TableDoesNotExist(_)) => false,
            Err(error) => return Err(StoreError::from(error)),
        };
        if staged {
            let _ = sc_client_api::backend::Backend::revert(self, u32::MAX, false)?;
        }
        let mut next = self.core.facts();
        let write = upgraded(self.core.db.writer()?)?;
        if from < crate::format::INPUTS {
            forget_index_files(&write, &mut next)?;
        }
        block_times::upgrade(self, &write)?;
        let _ = self.chain().write(&write)?;
        code::declared::fold(&write, self)?;
        self.commit_flushed(write, next)
    }

    /// The caller's hasher state for this open, also used by attached tables.
    pub fn hasher(&self) -> &crate::SeedableRandomState {
        &self.core.hasher
    }

    /// The GRANDPA authority set at the current finalized head.
    pub fn authority_set(&self) -> AuthoritySet {
        (*self.core.published.load().published.authorities).clone()
    }

    /// Folds the encoded fragments the SDK verified, retaining their justification bytes.
    /// `set_id` is the trusted starting set supplied to that verification. Each fragment's
    /// authenticated signing set must also be the set the store's finality fold requires.
    /// A refused proof leaves the fold of earlier proofs unchanged.
    pub fn warp_encoded(
        &self,
        fragments: finality::WarpSyncProof<'_>,
        mut set_id: u64,
    ) -> Result<(), StoreError> {
        self.warp_with(fragments.map(decode_fragment), |authorities, header, proof| {
            let hash = header.hash();
            if let Some(fork) = self
                .chain()
                .extension()
                .hard_forks()
                .iter()
                .find(|fork| fork.block == (hash, header.number))
            {
                set_id = fork.set_id;
            }
            let finalized = authorities.advance_warp(header, proof, set_id)?;
            if finality::schedules(header) {
                let Some(following) = set_id.checked_add(1) else {
                    return Err(StoreError::AuthoritySetOverflow);
                };
                set_id = following;
            }
            Ok(finalized)
        })
    }

    fn warp_with<Proof: AsRef<[u8]>>(
        &self,
        mut fragments: impl Iterator<Item = Result<(Header, Proof), StoreError>>,
        mut advance: impl FnMut(
            &mut AuthoritySet,
            &Header,
            &[u8],
        ) -> Result<Option<Finalized>, StoreError>,
    ) -> Result<(), StoreError> {
        let Some(first) = fragments.next().transpose()? else { return Ok(()) };
        let mut warp = self.warp.lock();
        let mut authorities = match &*warp {
            Some(warped) => warped.authorities.clone(),
            None => self.opening(&(first.0.hash(), first.0.number))?,
        };
        let (mut blocks, mut changes) = (Vec::new(), Vec::new());
        for fragment in iter::once(Ok(first)).chain(fragments) {
            let (header, proof) = fragment?;
            let (finalized, change) =
                finality::enacted(&mut authorities, header.number, |authorities| {
                    advance(authorities, &header, proof.as_ref())
                })?;
            // reason: genesis is the chain input's, which backfill keeps once it reaches block 1.
            blocks.extend(finalized.filter(|finalized| finalized.header().number != 0));
            changes.extend(change);
        }
        match &mut *warp {
            Some(held) => {
                held.history.blocks.append(&mut blocks);
                held.history.changes.append(&mut changes);
                held.authorities = authorities;
            }
            None => *warp = Some(Warped { authorities, history: WarpHistory { blocks, changes } }),
        }
        Ok(())
    }

    /// The set a warp proof whose first fragment is `first` opens with: the configured hard
    /// fork's at that block, or genesis's where the chain's first hard fork is genesis.
    fn opening(&self, first: &(H256, u32)) -> Result<AuthoritySet, StoreError> {
        let forks = self.chain().extension().hard_forks();
        match forks.iter().position(|fork| fork.block == *first) {
            Some(at) => {
                Ok(AuthoritySet::new(forks.get(at..).expect("a found fork lies within the forks"))?
                    .with_hasher(*self.hasher()))
            }
            None if self.chain().first_hard_fork().1 == 0 => {
                // SDK proofs without a later checkpoint begin with the first enactment, or the
                // target, rather than repeating the genesis request's root.
                let mut authorities = AuthoritySet::new(forks)?.with_hasher(*self.hasher());
                let _ = authorities.advance(slice::from_ref(self.chain().genesis()), None)?;
                Ok(authorities)
            }
            None => Err(StoreError::InvalidProof),
        }
    }

    /// Ends this store's progress: `End::Failed` when a worker the node cannot run without
    /// stopped with its error (closing, which this store's commits wait on, and each task whose
    /// end stops the node, the informant and Flight SQL among them), `End::Stopping` before an
    /// orderly stop cancels them. Every wait on this store then returns the end, and the node's
    /// stop names the same value. Returns the end in effect: `End`'s transitions keep a first
    /// failure, and keep an orderly stop against another worker's failure, which is its fallout.
    pub fn end(&self, end: End) -> End {
        self.progress.end(end)
    }

    /// The end `end` set, once set.
    pub fn ended(&self) -> Option<End> {
        self.progress.ended()
    }

    /// Closes bootstrap snapshots before draining, then drains through the end of the complete
    /// history range awaiting closing and records it. Runs on its caller, under the closing slot.
    pub fn close(&self) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        self.core.reach(crate::probe::Site::Fault(Site::Slot));
        let mut closing = self.closing.lock();
        // reason: commits wait on closing, so its failure is the store's own end, also during an
        // orderly stop.
        let closed = self.close_held(&mut closing).map_err(|error| self.progress.fail(error))?;
        drop(closing);
        if closed.is_some() {
            self.progress.notify();
        }
        Ok(closed.map(|range| range.blocks()))
    }

    /// One pass of `close` under the closing slot that `closing` holds.
    fn close_held(
        &self,
        closing: &mut MutexGuard<'_, Option<CommittedHead>>,
    ) -> Result<Option<file::Range>, StoreError> {
        self.core.reach(crate::probe::Site::Fault(Site::Close));
        let head = self.core.published.load().published.committed;
        let bootstrap = matches!(
            close::boundary(&self.core.db.begin_read()?, self.chain.blocks_per_file())?,
            Some(file::Range::Snapshot(_))
        );
        if !bootstrap && **closing != head {
            // reason: a state below the drained state reconstructs each item from a snapshot,
            // which an item first written within the range awaiting closing has only once its
            // closing writes it from the range's last block; generations end at file range
            // ends, so the drain stops there until that range closes.
            let end = close::unclosed(&self.core.db.begin_read()?, self.chain.blocks_per_file())?
                .map(|range| *range.end())
                .or_else(|| head.map(|head| head.number()));
            while self.drain(closing, end)? {}
            **closing = head;
        }
        let closed = close::close(self)?;
        if closed.is_some() && self.overlay.read().frozen().next().is_some() {
            **closing = None;
        }
        if let Some(file::Range::Changes(blocks)) = &closed {
            let end = *blocks.end();
            let first = self
                .window()
                .floor()
                .max(end / self.chain.blocks_per_file() * self.chain.blocks_per_file());
            if first <= end && close::gap::blocks(self, first..=end)? {
                close::gap::bodies(self, first..=end)?;
            }
        }
        if closed.is_some() {
            self.core.release_unused()?;
        }
        let files = self.core.files.write();
        prune::retired(self, &files)?;
        Ok(closed)
    }

    /// The first block whose state the store keeps in full, where it keeps one.
    pub fn first_complete_block(&self) -> Option<u32> {
        self.core.published.load().published.complete
    }

    /// The close of this store's database, after its last owner, this store or a capture of it,
    /// drops.
    pub fn closed(&self) -> Closed {
        self.core.closed.signal.clone()
    }

    /// The complete file range awaiting closing; the commit of the block ending the next file
    /// range waits for it to close.
    pub fn unclosed(&self) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        close::unclosed(&self.core.db.begin_read()?, self.chain.blocks_per_file())
    }

    /// The length of the head's state database, which a historical execution's seed copies.
    pub fn state_bytes(&self) -> Result<u64, StoreError> {
        let path = self.core.directory.join(view::FILE);
        Ok(fs::metadata(&path).map_err(crate::error::access(&path))?.len())
    }

    /// Bytes held by the database and its referenced immutable files.
    pub fn bytes(&self) -> Result<u64, StoreError> {
        let published = self.core.published.load_full();
        let mut counted = BTreeSet::new();
        let path = self.core.directory.join("store.redb");
        let mut bytes = fs::metadata(&path).map_err(crate::error::access(&path))?.len();
        for (_, record) in &published.published.catalogue {
            if !counted.insert(record.record().file.hash()) {
                continue;
            }
            let Some(total) = bytes.checked_add(record.record().file.bytes()) else {
                return Err(StoreError::SizeOverflow);
            };
            bytes = total;
        }
        Ok(bytes)
    }

    /// The current publication's catalogue revision, which every change to the files or the
    /// history they record advances; a non-blocking load.
    pub fn revision(&self) -> u64 {
        self.core.published.load().published.revision
    }

    /// The first history point recorded by bootstrap or state import.
    /// No code this store keeps types an earlier post-state.
    pub fn first_history_point(&self) -> Result<u32, StoreError> {
        let published = self.core.published.load();
        metadata_row(published.metadata()?, FIRST)?.ok_or(StoreError::MissingHead)
    }

    /// The changes file this store holds whole for file range `range`, as peers are served it.
    pub fn history_file(&self, range: u32) -> Option<pin::Pin<'static>> {
        let published = self.core.published.load();
        let catalogue = published.public_catalogue();
        let (kind, row) = catalogue.changes_file(self.chain(), range)?;
        Some(row.held(&self.chain().genesis_hash(), kind).owned())
    }

    /// The first and last file ranges for which [`Self::history_file`] holds a file.
    pub fn history_files(&self) -> Option<RangeInclusive<u32>> {
        let published = self.core.published.load();
        let catalogue = published.public_catalogue();
        let rows = catalogue.candidates();
        let blocks_per_file = self.chain().blocks_per_file();
        let low = catalogue
            .changes_kinds()
            .filter_map(|kind| rows.first_public(kind, ..))
            .map(|((_, first), _)| first / blocks_per_file)
            .min()?;
        let high = catalogue
            .changes_kinds()
            .filter_map(|kind| rows.last_public(kind, ..))
            .map(|((_, first), _)| first / blocks_per_file)
            .max()?;
        let first =
            (low..=high).find(|range| catalogue.changes_file(self.chain(), *range).is_some())?;
        let last =
            (first..=high).rfind(|range| catalogue.changes_file(self.chain(), *range).is_some())?;
        Some(first..=last)
    }

    /// Recovers a pinned changes proof from the imported files.
    #[cfg(any(test, feature = "testing"))]
    pub fn changes(self: &Arc<Self>, kind: &Kind, from: u32) -> Result<Changes, StoreError> {
        let held = {
            let _files_guard = self.core.files.read();
            import::held(self, kind, from)?
        };
        Changes::open(held)
    }

    /// Prepares and pins complete coverage of one kind of typed occurrence. Rows of blocks no
    /// closing has filed yet are kept only under `prefixes`, the only ones the lookup reads.
    #[expect(
        clippy::too_many_arguments,
        reason = "one lookup's capture, entry, occurrence, blocks and prefixes, with its budget and cancellation"
    )]
    pub fn prepare_lookup(
        self: &Arc<Self>,
        history: Arc<import::History>,
        entry: Entry,
        occurrence: import::Occurrence,
        blocks: RangeInclusive<u32>,
        prefixes: &[&[u8]],
        budget: &Arc<shukuzo_core::memory::Budget>,
        active: &dyn Fn() -> bool,
    ) -> Result<import::Index, StoreError> {
        let occurrences = &[occurrence];
        import::index::prepare::prepare(
            self,
            history,
            entry,
            occurrences,
            blocks,
            prefixes,
            budget,
            active,
        )
    }

    /// Removes unpinned files outside pruning, committing each reference before unlinking, and
    /// returns the pruning window's first block. A catalogue changing during both selections
    /// returns `None`, pruning nothing and releasing closing; the next closing prunes again.
    pub fn prune(&self) -> Result<Option<u32>, StoreError> {
        let _closing_guard = self.closing.lock();
        let Some(start) = prune::prune(self)? else { return Ok(None) };
        close::gap::prune(self, start).map(|()| Some(start))
    }

    /// Closes every committed snapshot and complete file range awaiting closing, pruning after
    /// each. Closing takes no import lock, so commits and readers can continue through its file
    /// I/O.
    pub fn close_all(&self) -> Result<(), StoreError> {
        while self.close()?.is_some() {
            let _ = self.prune()?;
        }
        Ok(())
    }

    /// Derives the index files of the next unit, genesis or the rest of a file range as closing
    /// writes them, that an earlier version left to a lookup or the upgrade forgot, in ascending
    /// order after an upgrade, and returns the closed blocks the fill has yet to reach, or `None`
    /// once it has reached them all, while closing has work, or while its next unit waits for the
    /// finalized head.
    pub fn fill(self: &Arc<Self>) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        let closing = self.closing.lock();
        let published = self.core.published.load_full();
        // reason: closing goes first, so closing, and a commit waiting on it for overlay room,
        // waits on a fill for at most the one range a step holds the slot for; the closing worker
        // closes and steps again after the commit that brought the work.
        if *closing != published.published.committed || close::awaiting(self, &published)?.is_some()
        {
            return Ok(None);
        }
        import::index::fill::step(self, &published)
    }
}

pub(crate) mod backend;
pub(crate) mod blockchain;
pub(crate) mod gap;
mod hold;
mod progress;
pub use hold::{BelowCommitted, Holding, ImportHold};
pub use progress::{Cause, Changed, End};

#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing;
#[cfg(test)]
pub(crate) mod tests;
