//! The points of the store that its tests observe. Production code reaches them through
//! [`count`], [`reach`] and [`held`], and through the `reach` method of a value with a [`Counted`]
//! field; outside the tests their bodies are empty and the field holds nothing.

use core::fmt;

/// A point of this crate that the tests observe. A variant carries what a test tells its points
/// apart by, or what the hook at that point inspects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Site<'at> {
    /// A point read answered absent.
    AbsentAnswer,
    /// A read that acquired the publication of a commit, before it reads through it.
    Acquired(u64),
    /// A node file reader about to allocate its buffer of this many bytes.
    Allocating(usize),
    /// A point read answered by a file of this kind.
    Answered(crate::import::history::point::Answering),
    /// An `ArrayIndex` parsed.
    ArrayIndexParsed,
    /// A page a reader took from the store's cache instead of decompressing it.
    CacheHit(Seen<'at, crate::file::raw::paged::Pages<'at>>),
    /// A cache miss, before it takes its shard's preparation slot.
    CacheMissed(Seen<'at, parking_lot::Mutex<()>>),
    /// A closing's read of the catalogue.
    CatalogueRead,
    /// A walk of the catalogue by a diff.
    CatalogueWalked,
    /// A chain input encoded.
    ChainInputEncoded,
    /// A chain input hashed for its identity.
    ChainInputHashed,
    /// A chain input inserted.
    ChainInputWritten,
    /// A changes file's batch decoded by a close.
    ChangesDecoded,
    /// A file row looked up while a reimport drops its files.
    CleanupLookup,
    /// Bytes of runtime code hashed, counted in bytes.
    CodeHashedBytes,
    /// A read of the code history.
    CodeIdentityRead,
    /// A read of the runtime code's value.
    CodeValueRead,
    /// A validation transaction between reading its floor and committing.
    Committing,
    /// A trie update that continued the held update of an earlier request.
    ContinuedUpdate,
    /// A derivation's source cursor that finished, with the reads it made.
    CursorFinished(Seen<'at, crate::import::cursor::Rows>),
    /// A point read that selected its source, after it released the publication and before it reads the file.
    Detached(Option<Seen<'at, crate::import::history::point::Selected<'at, 'at>>>),
    /// A reader that missed the store's dictionary cache.
    DictionaryMissed,
    /// A keys dictionary prepared for decoding.
    DictionaryPrepared,
    /// Transition keys that checked their transitions, before they are returned.
    DiffChecked,
    /// An entry a diff opened.
    DiffEntryOpened,
    /// A file a diff opened.
    DiffFileOpened,
    /// A diff's step through one file, alive while it runs.
    DiffFileStep,
    /// A read of transition keys that loaded its publication, before it reads it.
    DiffLoaded,
    /// The blocks a tree update displaced, after the writer published it.
    Displaced(Seen<'at, Vec<std::sync::Arc<crate::unfinalized::Imported>>>),
    /// The blocks a drain prepared, counted in blocks.
    DrainBlocks,
    /// The journals a drain loaded, counted in journals.
    DrainLoaded,
    /// The outputs a drain prepared, counted in outputs.
    DrainOutputs,
    /// A drain that prepared its blocks and outputs, before it synchronizes them.
    DrainPreparing,
    /// The generations a drain selected, counted in generations.
    DrainSelected,
    /// An exact flat get of a node read.
    ExactFlatGet,
    /// An old value read by a runtime call.
    ExecutionOldValueRead,
    /// A point of store work where a test runs its fault.
    Fault(crate::store::Site),
    /// A changes file a point read's fence excluded.
    FenceExclusion,
    /// A changes file a point read examined.
    FileCandidate,
    /// The reads of a point read from one file.
    FileRead(Seen<'at, crate::file::raw::Reads>),
    /// The reads of a point read from one file that no caller collects.
    FileReads(Seen<'at, crate::file::raw::Reads>),
    /// A block file opened by a finality header reader.
    FinalityFileOpened,
    /// A header decoded by a finality header reader.
    FinalityHeaderDecoded,
    /// A point read by a finality lookup or a span walk.
    FinalityPointRead,
    /// A finalized header decoded by a blockchain read.
    FinalizedHeaderDecoded,
    /// A point read answered by a flat row.
    FlatAnswer,
    /// A flat table a point read probed.
    FlatProbe,
    /// A flat row got by a point read or a version walk.
    FlatRowGot,
    /// A point read answered by a held block.
    HeldAnswer,
    /// A point read that probed the held blocks.
    HeldProbe,
    /// A seek of a held cursor.
    HeldSeek,
    /// A step of a held cursor.
    HeldStep,
    /// Another owner of a file identity, for a holder that outlives its publication.
    IdentityShared,
    /// A `PageIndex` checked, once per region read from its file.
    IndexChecked,
    /// A step down the key indexes of a merge.
    IndexStepped,
    /// A close joining a file's keys to their flat rows, alive while it joins.
    Joining,
    /// A journal cursor, alive while it reads.
    JournalCursor,
    /// A spilled journal a test read whole, alive while the test holds it, counted in bytes.
    #[cfg(test)]
    JournalLoaded,
    /// A journal record, alive while it is held, counted in bytes.
    JournalRecord,
    /// A key-order run decoded.
    KeyRunDecoded,
    /// A version a key-order reader walked.
    KeyVersionWalked,
    /// A length check of an open.
    LengthChecked,
    /// A logical-count walk of a reader.
    LogicalWalked(Seen<'at, crate::file::raw::paged::Pages<'at>>),
    /// A long run's header a reader checked.
    LongHeaderChecked(Seen<'at, crate::file::raw::paged::Pages<'at>>),
    /// A child trie whose root a removal took, walked to retire its nodes.
    LostChild,
    /// A source merge of a derivation, with the units it decoded and the pages it took from the cache.
    MergeDecoded(Seen<'at, crate::close::merge::Merge<'at>>),
    /// A row a merge source yielded.
    MergeRowExamined,
    /// A value a merge read.
    MergeValueRead,
    /// Rows a merge batch returned, counted in rows.
    MergedRows,
    /// A merkle parent row a close holds, alive while it is held.
    MerkleRow,
    /// A merkle view computed.
    MerkleViewed,
    /// The reads of a batch of range reads from files.
    NativeReads(Seen<'at, crate::import::history::point::Reads>),
    /// A node file encoded, counted in bytes.
    NodeFileEncoded,
    /// Payload bytes a node file read materialized, counted in bytes.
    NodePayloadBytes,
    /// A node read.
    NodeRead,
    /// A pause point of the held blocks' index.
    Overlay(crate::state::OverlayEvent),
    /// A page a reader decompressed, with the part it holds.
    PageDecoded {
        /// The reader that decompressed it.
        pages: Seen<'at, crate::file::raw::paged::Pages<'at>>,
        /// The part the page holds; `None` for an array page.
        part: Option<crate::file::raw::paged::Part>,
    },
    /// A region reader opened through the store's cache.
    PagesOpened(Seen<'at, crate::file::raw::paged::Pages<'at>>),
    /// A page inspected while passing runs.
    PassPageInspected,
    /// A pin that holds its lease and has not yet taken writing.
    PinLeased,
    /// A pin's `writing` acquisition.
    PinWriting,
    /// A changes file a point read positioned directly, and so examined.
    PositionedCandidate,
    /// Key bytes of a processed index group, counted in bytes.
    ProcessedKeyBytes,
    /// A finality proof verified.
    ProofVerified,
    /// A file the prune selection visits.
    PruneCandidate,
    /// A prune about to publish.
    PrunePublishing,
    /// A prune between its selection and its transaction.
    PruneSelected(Seen<'at, crate::Store>),
    /// A prune selection of the catalogue.
    PruneSelection,
    /// A calculation of the prune window.
    PruneWindowCalculated,
    /// A flat range read of a node read.
    RangeFlatRead,
    /// A range of files a point read probed.
    RangeProbe,
    /// A row a range read examined.
    RangeRowVisited,
    /// A read transaction begun by a runtime lookup.
    ReadBegun,
    /// A node file reader's buffer, alive while the reader reads, counted in bytes.
    ReaderBuffer,
    /// A reader a point read opened.
    ReaderOpen,
    /// A reconstruction of a value from its history.
    Reconstruction,
    /// A closing about to record, before it takes its first lock.
    Recording(Option<Seen<'at, crate::execution::Run>>),
    /// Bytes a row moved within its own buffer after a read filled it, counted in bytes.
    RowBytesMoved,
    /// A row of a derivation's merge, by the role of its input.
    RowReplayed(crate::close::merge::Role),
    /// A row a derivation took from a source, by the role of that source.
    RowTaken(crate::close::merge::Role),
    /// A run loaded into an entry.
    RunLoaded,
    /// A selection a read made.
    Selection,
    /// A catalogue lookup of a holding selection.
    SnapshotLookup,
    /// An old value read by a state backend.
    StateOldValueRead,
    /// Bytes of storage values hashed, counted in bytes.
    StorageHashedBytes,
    /// A table opened by a read.
    TableOpened,
    /// A point read that captured its publication's tables, before it reads them.
    TablesCaptured,
    /// Bytes of a term written by an index merge, counted in bytes.
    TermBytesWritten,
    /// A storage row a generation cursor visits.
    TransitionRowVisited,
    /// A trie update computed over a delta.
    TrieUpdated,
    /// An executed range joined into the validated prefix.
    ValidatedRangeJoined,
    /// A refresh that validates.
    ValidationStarted,
    /// A value read as it begins.
    ValueEntered,
    /// A value read.
    ValueRead,
    /// A walk of a file's keys region that joins its keys to their flat rows.
    Walked(Seen<'at, crate::file::raw::paged::Pages<'at>>),
    /// A diff's workspace moved between files.
    WorkspaceMoved,
    /// A node file writer's buffer, alive while the writer writes, counted in bytes.
    WriterBuffer,
}

/// A value a hook at a site inspects. A site renders it as `Seen` whatever it holds, so the tests
/// count every value a site sees under one key, and two sites are equal when they see the same
/// value.
pub(crate) struct Seen<'at, T>(pub &'at T);

impl<T> Clone for Seen<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Seen<'_, T> {}

impl<T> fmt::Debug for Seen<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Seen")
    }
}

impl<T> PartialEq for Seen<'_, T> {
    fn eq(&self, other: &Self) -> bool {
        core::ptr::eq(self.0, other.0)
    }
}

impl<T> Eq for Seen<'_, T> {}

/// Adds `amount` to the count of `site`, and runs the hooks a test set, for the tests that prove
/// a cost.
pub(crate) fn count(site: Site<'_>, amount: usize) {
    cfg_select! {
        test => tests::count(site, amount),
        _ => {
            let _ = (site, amount);
        }
    }
}

/// Runs the hooks a test set for `site`, for the tests that run another thread at a named point.
pub(crate) fn reach(site: Site<'_>) {
    cfg_select! {
        test => tests::reach(site),
        _ => {
            let _ = site;
        }
    }
}

/// Counts `amount` of `site` alive until the returned guard drops, for the tests that bound what
/// lives at once.
pub(crate) fn held(site: Site<'_>, amount: usize) -> impl Sized {
    cfg_select! {
        test => tests::held(site, amount),
        _ => {
            let _ = (site, amount);
        }
    }
}

/// Counts `amount` of `site` alive while the value that holds the returned guard lives, for the
/// tests that bound what lives at once.
pub(crate) fn holding(site: Site<'_>, amount: usize) -> crate::Held {
    cfg_select! {
        test => tests::held(site, amount),
        _ => {
            let _ = (site, amount);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
