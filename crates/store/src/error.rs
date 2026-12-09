use core::{error, fmt};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use shukuzo_core::decode::DecodeError;
use shukuzo_core::encode::EncodeError;
use shukuzo_core::extrinsic::ExtrinsicError;
use shukuzo_core::memory::MemoryError;
use shukuzo_core::merkle::MerkleError;
use shukuzo_core::scale::ScaleError;
use shukuzo_core::schema::SchemaError;
use shukuzo_core::storage::StorageError;
use sp_core::H256;

use crate::file::File;

/// The classes callers act on differently, each with one transport status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// The store keeps no history at the requested block: pruned, not yet imported or not
    /// covered by authenticated headers. Flight `NotFound`.
    Unavailable,
    /// The request is malformed, names an operation this node does not serve, or conflicts with
    /// the store's state. Flight `InvalidArgument`.
    Request,
    /// Input violates its format, its commitment or an immutable record. Flight `InvalidArgument`.
    Source,
    /// A bound or capacity refused the request. Flight `ResourceExhausted`.
    Exhausted,
    /// The store's own storage failed or holds a record other than the one it wrote, as
    /// `sp_blockchain::Error::Backend` reports a database failure; the request was not at fault.
    /// Flight `Internal`.
    Backend,
    /// The store's progress ended in an orderly stop: the node is stopping. Flight `Unavailable`.
    Ended,
}

/// A persisted format with a version independent of the main store.
#[derive(Debug)]
pub enum VersionedArtifact {
    /// An accepted historical execution checkpoint.
    ExecutionCheckpoint,
    /// The ledger of reserved state, block and warp requests.
    RequestLedger,
    /// GRANDPA's SDK auxiliary records.
    GrandpaAux,
    /// BABE's SDK auxiliary records.
    BabeAux,
    /// The kind of an index file a catalogue records.
    IndexKind,
}

impl fmt::Display for VersionedArtifact {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ExecutionCheckpoint => "execution checkpoint",
            Self::RequestLedger => "request ledger",
            Self::GrandpaAux => "GRANDPA aux record",
            Self::BabeAux => "BABE aux record",
            Self::IndexKind => "index file kind",
        })
    }
}

/// The position of an input in a block's derived index.
#[derive(Debug)]
pub enum IndexInput {
    /// The block's event vector or the event at its zero-based position.
    Event(Option<u32>),
    /// The signer of the extrinsic at its zero-based position.
    Signer(u32),
    /// A full storage key, including its entry prefix.
    Key(Box<[u8]>),
}

impl fmt::Display for IndexInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Event(None) => f.write_str("event record"),
            Self::Event(Some(position)) => write!(f, "event {position}"),
            Self::Signer(position) => write!(f, "signer of extrinsic {position}"),
            Self::Key(key) => {
                f.write_str("storage key 0x")?;
                for byte in key {
                    write!(f, "{byte:02x}")?;
                }
                Ok(())
            }
        }
    }
}

/// Reasons a store operation fails. Every module of the store returns it: the modules call each
/// other in cycles, so the crate is one module with one enum.
#[derive(Debug)]
pub enum StoreError {
    /// The database refused an operation outside a table.
    AccessDatabase(Box<redb::Error>),
    /// The database refused a read or a write of a table.
    AccessTable(redb::StorageError),
    /// The authenticated ancestry changed while it was recorded.
    AncestryMismatch,
    /// The live importers stopped before the store recorded the configured hard fork at `block`
    /// under set `set`; the next start continues under the declared set.
    AuthoritySetExpired {
        /// The fork's block number.
        block: u32,
        /// The set recorded at the fork.
        set: u64,
    },
    /// The authority set finalized at `block` differs from the one the configuration or the
    /// proof declares there.
    AuthoritySetMismatch {
        /// The block whose authority set differs.
        block: u32,
    },
    /// An authority set id does not fit 64 bits.
    AuthoritySetOverflow,
    /// The database refused to begin a transaction.
    BeginTransaction(redb::TransactionError),
    /// A kept file's declaration differs from its catalogue record or from its context.
    BindingMismatch,
    /// A block's parent is a committed block below the committed head.
    BranchBelowCommitted(crate::BelowCommitted),
    /// The block at `block` has hash `found`, another than the configuration names.
    BlockHashMismatch {
        /// The block number.
        block: u32,
        /// The hash the block has.
        found: H256,
    },
    /// A block number does not fit 32 bits.
    BlockNumberOverflow,
    /// The store keeps files of `stored` blocks, another length than the one requested.
    BlocksPerFileMismatch {
        /// Blocks per file the store keeps.
        stored: u32,
    },
    /// Arrow refused to build or read a batch.
    BuildBatch(arrow::error::ArrowError),
    /// A blockchain call of the SDK failed.
    CallClient(Box<sp_blockchain::Error>),
    /// The runtime refused a call.
    CallRuntime(Box<sc_executor::error::Error>),
    /// The catalogue or the availability the operation captured changed before it wrote.
    CatalogueMismatch,
    /// The store holds the chain with genesis `genesis`, another than the chain spec's.
    ChainMismatch {
        /// The genesis hash the store holds.
        genesis: H256,
    },
    /// The chain spec changes inputs the store has used through `block`.
    ChainSpecMismatch {
        /// The last block that used the inputs.
        block: u32,
    },
    /// A block's storage changes differ from those its root was checked or finalized with.
    ChangesMismatch,
    /// A block's encoded changes exceed 32-bit offsets.
    ChangesTooLarge,
    /// The checkpoint of the chain spec contradicts the stored canonical chain.
    CheckpointMismatch,
    /// A region of a kept file does not match its checksum.
    ChecksumMismatch,
    /// A child trie rebuilds to another root than the main state names.
    ChildRootMismatch,
    /// A binary column exceeds 32-bit offsets.
    ColumnTooLarge,
    /// The database refused to commit a transaction.
    Commit(redb::CommitError),
    /// zstd refused to compress a frame; its error code is attached.
    Compress(zstd::zstd_safe::ErrorCode),
    /// A count does not fit its type.
    CountOverflow,
    /// The operating system refused to create a file or a directory.
    Create(io::Error),
    /// The runtime's code does not compile to an executor.
    CreateRuntime(sc_executor::error::WasmError),
    /// An execution database file is empty.
    DatabaseEmpty,
    /// SCALE bytes do not decode.
    Decode(parity_scale_codec::Error),
    /// The runtime's code does not decompress.
    Decompress(sp_maybe_compressed_blob::Error),
    /// The process's hard open-file `limit` cannot hold a descriptor for each of the store's kept
    /// `files` beside the others the node holds.
    DescriptorLimit {
        /// The store's kept files.
        files: u64,
        /// The hard open-file limit the process runs under.
        limit: u64,
    },
    /// The store's closing and state `threads`, merging at once, cannot each hold the `each`
    /// descriptors of a merge of two runs within the `share` the scratch merges have.
    MergeDescriptorLimit {
        /// The closing and state pools' threads.
        threads: u64,
        /// The descriptors one merge of two runs holds.
        each: u64,
        /// The descriptors the scratch merges share.
        share: u64,
    },
    /// The chain spec states its checkpoint again among its hard forks.
    DuplicateCheckpoint,
    /// More than one code substitute starts at `block`.
    DuplicateCodeSubstitute {
        /// The block both substitutes start at.
        block: u32,
    },
    /// The state and closing thread pools are one pool.
    DuplicatePool,
    /// Two execution scratch directories save the same end `block`.
    DuplicateScratch {
        /// The shared end block.
        block: u32,
    },
    /// More than one runtime is given for spec version `version`.
    DuplicateSpecVersion {
        /// The repeated spec version.
        version: u32,
    },
    /// An execution entry could not be admitted. Its source gives the reason.
    ExecutionEntry {
        /// The entry being inspected.
        path: PathBuf,
        /// The failed check.
        cause: Arc<Self>,
    },
    /// The executing runtime does not declare a unique block event record.
    MissingEventDeclaration,
    /// The body of `block` has the extrinsics root `found`, another than its header's.
    ExtrinsicsRootMismatch {
        /// The block number.
        block: u32,
        /// The root the body has.
        found: H256,
    },
    /// The kept file `file` has another length than its catalogue record.
    FileLengthMismatch {
        /// The kept file.
        file: File,
    },
    /// A file exceeds 32-bit offsets.
    FileTooLarge,
    /// The genesis is `found`, another than the chain's.
    GenesisMismatch {
        /// The genesis hash found.
        found: H256,
    },
    /// The operating system refused to read a file's metadata, a directory or a path.
    Inspect(io::Error),
    /// A memory budget refused the request.
    InsufficientMemory,
    /// The chain bindings' index aliases name fewer than two complete type paths.
    InvalidAliases,
    /// Arrow values do not encode as SCALE; the inner error says why.
    InvalidArrays(EncodeError),
    /// An authority list is empty, has zero weight or overflows its total, or is absent.
    InvalidAuthorities,
    /// Authority set changes overlap.
    InvalidAuthorityChanges,
    /// The block conflicts with the store's chain: it is finalized, replaced, not held, or
    /// lacks the state or justification the operation needs.
    InvalidBlock {
        /// The block's hash.
        hash: H256,
    },
    /// Blocks per file is not a multiple of the segment length.
    InvalidBlocksPerFile,
    /// The chain spec's GRANDPA warp sync checkpoint is invalid.
    InvalidCheckpoint,
    /// A child root value is not a 32-byte hash.
    InvalidChildRoot,
    /// A code substitute's block number is invalid.
    InvalidCodeSubstitute,
    /// A batch's columns are not the ones its decoder declares.
    InvalidColumns,
    /// A cursor is read before its direction or prefix is selected, or after it started.
    InvalidCursor,
    /// An offset, a length or an extent of a kept file lies outside its bounds.
    InvalidExtent,
    /// An extrinsic does not decode; the inner error says why.
    InvalidExtrinsic(ExtrinsicError),
    /// The declarations of one index type do not share a key domain.
    InvalidIndexDomain(Arc<shukuzo_core::schema::alignment::AlignmentError>),
    /// The configured hard forks are empty, unordered, or do not start at genesis.
    InvalidHardForks,
    /// A header path is not contiguous, does not fill its range or does not end where required.
    InvalidHeaderPath,
    /// A limit or a budget is zero.
    InvalidLimit,
    /// Merkle values do not verify; the inner error says why.
    InvalidMerkle(MerkleError),
    /// Keys, rows or points are not in their required order.
    InvalidOrder,
    /// A key or a prefix lies outside the selected storage entry.
    InvalidPrefix,
    /// A proof does not verify.
    InvalidProof,
    /// A range is empty, reversed or outside what the operation covers.
    InvalidRange,
    /// A SCALE value does not decode; the inner error says why.
    InvalidScale(ScaleError),
    /// A portable schema is invalid; the inner error says why.
    InvalidSchema(SchemaError),
    /// The source does not serve the read: another kind, entry or store.
    InvalidSource,
    /// The chain's SS58 format is not a non-reserved 14-bit integer.
    InvalidSs58Format,
    /// A storage key does not encode; the inner error says why.
    InvalidStorageKey(StorageError),
    /// A tag of a kept row or file names no kind this release reads.
    InvalidTag,
    /// A SCALE value does not decode into Arrow; the inner error says why.
    InvalidValue(DecodeError),
    /// A key exceeds the length its encoding holds.
    KeyTooLong,
    /// The input of a derived index cannot be read.
    InvalidIndexInput {
        /// The block of the failed derivation.
        block: u32,
        /// The source within the block.
        input: IndexInput,
        /// The original source failure.
        cause: Arc<Self>,
    },
    /// The operating system refused to lock a file.
    Lock(io::Error),
    /// A block body does not decode.
    MalformedBody,
    /// The kept file `file` holds bytes other than the store wrote.
    MalformedFile {
        /// The kept file.
        file: File,
    },
    /// A zstd frame header is refused.
    MalformedFrame,
    /// A page or a row of a kept file does not decode.
    MalformedPage,
    /// A database record does not decode or contradicts itself.
    MalformedRecord,
    /// Execution checkpoint records are missing, malformed or inconsistent.
    MalformedScratch,
    /// A trie holds a value at an incomplete key, or its depth precedes its node.
    MalformedTrie,
    /// The caller's memory pool refused a reservation; the source gives its reason.
    MemoryAdmission(Box<dyn error::Error + Send + Sync>),
    /// A read needs a memory admission it was not given.
    MissingAdmission,
    /// The store keeps no authenticated ancestry for the range.
    MissingAncestry,
    /// The store keeps no authority set below the warp target.
    MissingAuthoritySet,
    /// The store keeps no body at `block`.
    MissingBody {
        /// The block number.
        block: u32,
    },
    /// The main state names no root for a child trie.
    MissingChildRoot,
    /// The store keeps no runtime code at `block`.
    MissingCode {
        /// The block number.
        block: u32,
    },
    /// The state at `block` holds no `:code` value.
    MissingCodeEntry {
        /// The block number.
        block: u32,
    },
    /// Genesis carries no BABE epoch.
    MissingEpoch,
    /// The kept file `file` is absent.
    MissingFile {
        /// The kept file.
        file: File,
    },
    /// The path passes the configured hard fork or forced change at `block`, which is not
    /// adopted.
    MissingHardFork {
        /// The block of the hard fork.
        block: u32,
    },
    /// The store holds no head: no block, no finalized block or no history point.
    MissingHead,
    /// The store keeps no header at `block`.
    MissingHeader {
        /// The block number.
        block: u32,
    },
    /// The store keeps no history at `block`.
    MissingHistory {
        /// The block number.
        block: u32,
    },
    /// `block` has no justification, which the proof or the checkpoint requires.
    MissingJustification {
        /// The unjustified block.
        block: u32,
    },
    /// The store keeps no storage metadata at `block`.
    MissingMetadata {
        /// The block number.
        block: u32,
    },
    /// The trie node `hash` is absent.
    MissingNode {
        /// The node's hash.
        hash: H256,
    },
    /// The store keeps no state of the parent of `block`.
    MissingParentState {
        /// The block number.
        block: u32,
    },
    /// The database lacks a record another of its records requires.
    MissingRecord,
    /// A kept file lacks the region its catalogue names.
    MissingRegion,
    /// A key index names the segment at `block`, which the catalogue does not hold.
    MissingSegment {
        /// The segment's first block.
        block: u32,
    },
    /// No store is at the path.
    MissingStore,
    /// A key index place selects no version at or before `block`.
    MissingVersion {
        /// The block the place was read for.
        block: u32,
    },
    /// No warp target is set.
    MissingWarpTarget,
    /// A worker the node cannot run without failed.
    MissingWorker,
    /// A proof's SCALE encoding is not canonical.
    NonCanonicalProof,
    /// A value is stored hashed below the size that the SDK hashes.
    NonCanonicalValue,
    /// The store lacks a table this release requires: an older Shukuzo wrote it.
    ObsoleteLayout,
    /// The operating system refused to open a file or a directory.
    Open(io::Error),
    /// The database refused to open.
    OpenDatabase(redb::DatabaseError),
    /// The database refused to open a table.
    OpenTable(Box<redb::TableError>),
    /// A revision or an ordinal does not fit its type.
    OrdinalOverflow,
    /// The allocator refused a request.
    OutOfMemory,
    /// `block` does not extend the block or the head it must follow.
    ParentMismatch {
        /// The block number.
        block: u32,
    },
    /// The chain spec is not valid JSON of its schema.
    ParseChainSpec(serde_json::Error),
    /// The store's progress ended with its own failure, the inner error, which every wait on the
    /// store returns.
    ProgressClosed(Arc<Self>),
    /// A proof does not cover its block range.
    ProofRangeMismatch,
    /// The store keeps another pruning mode than the one requested: `stored` states, every one
    /// where `None`.
    PruningMismatch {
        /// The count of states the store keeps.
        stored: Option<core::num::NonZeroU32>,
    },
    /// The query was cancelled.
    QueryClosed,
    /// The operating system refused a read.
    Read(io::Error),
    /// The runtime metadata does not describe its storage.
    ReadMetadata(Box<frame_decode::storage::StorageInfoError<'static>>),
    /// The SDK's state backend refused a read; it renders its cause as text, which is not kept.
    ReadState,
    /// The tries rebuilt at open from the head state's rows at `block` have another root than
    /// the one its records name: the rows or those records are damaged.
    RebuiltRootMismatch {
        /// The block number.
        block: u32,
        /// The root the records name, then the root the rows build.
        roots: Box<(H256, H256)>,
    },
    /// Two records of the database disagree.
    RecordMismatch,
    /// The metrics registry refused a metric.
    RegisterMetrics(substrate_prometheus_endpoint::PrometheusError),
    /// The operating system refused to remove a file or a directory.
    Remove(io::Error),
    /// The operating system refused to rename a file or a directory.
    Rename(io::Error),
    /// The storage schema at `block` differs from the one the request declares.
    SchemaMismatch {
        /// The block number.
        block: u32,
    },
    /// A size does not fit `usize`.
    SizeOverflow,
    /// A BABE epoch's end slot does not fit 64 bits.
    SlotOverflow,
    /// The state root of `block` is `found`, another than its header's.
    StateRootMismatch {
        /// The block number.
        block: u32,
        /// The root computed.
        found: H256,
    },
    /// Another process holds the store open.
    StoreBusy,
    /// The node is stopping, by `cause`.
    StoreClosed {
        /// What began the stop.
        cause: crate::Cause,
    },
    /// The store's database file is empty.
    StoreEmpty,
    /// A finalization covers more blocks than a 32-bit ordinal counts.
    TooManyBlocks,
    /// A body holds more extrinsics than the store records.
    TooManyExtrinsics,
    /// A query exceeds its row limit.
    TooManyRows,
    /// A block with state at `number` would be the 33rd held there, past the siblings
    /// `sc-state-db` holds at one height (`noncanonical.rs:32, 298-305`).
    TooManySiblingBlocks {
        /// The height.
        number: u32,
    },
    /// The blocks held without state before the store's first state would exceed their bound.
    TooManyUnfinalizedBlocks,
    /// zstd refused to train a dictionary.
    TrainDictionary(io::Error),
    /// A trie of the state holds a key below more branches than an update's walk enters.
    TrieTooDeep,
    /// Bytes follow a value that must end its record.
    UnexpectedBytes,
    /// A record ends inside a value.
    UnexpectedEnd,
    /// The store lacks a database or a table its format names beside what it holds.
    MissingEntry {
        /// The database's path or the table's name.
        name: String,
    },
    /// The store holds an entry at a name its format declares, of another type than declared.
    MistypedEntry {
        /// The entry's name or path.
        name: String,
    },
    /// The store holds a table or a file its format does not declare.
    UnexpectedEntry {
        /// The table's or the file's name.
        name: String,
    },
    /// A row's key lies outside its entry or prefix.
    UnexpectedKey,
    /// The store already holds a state, or the import supplies one it must not.
    UnexpectedState,
    /// The store holds no block with hash `hash`.
    UnknownBlock {
        /// The block's hash.
        hash: H256,
    },
    /// The store keeps no runtime code with hash `hash`.
    UnknownCode {
        /// The code's hash.
        hash: H256,
    },
    /// The storage entry is not declared at `block`.
    UnknownEntry {
        /// The block number.
        block: u32,
    },
    /// The index is not a candidate at `block`.
    UnknownIndex {
        /// The block number.
        block: u32,
    },
    /// The store keeps no justification of `block`.
    UnknownJustification {
        /// The block number.
        block: u32,
    },
    /// The metadata identity is not recorded with portable types.
    UnknownMetadata,
    /// The metadata names type `id`, which its registry does not hold.
    UnknownType {
        /// The type id.
        id: u32,
    },
    /// The availability fold stopped at a source file it could not read; the inner error, shared
    /// by every reader until the file's record changes, says why.
    UnreadSource(Arc<Self>),
    /// This binary cannot prepare the runtime code a call needs.
    Unpreparable(Arc<shukuzo_executor::Unpreparable>),
    /// This binary cannot prepare the code a state the store holds runs.
    Unsupported(crate::store::Unsupported),
    /// The SDK's trie cannot write a change.
    UnsupportedChange,
    /// The entry is read through another commitment route.
    UnsupportedEntry,
    /// The genesis holds storage other than raw storage.
    UnsupportedGenesis,
    /// A hard fork declares a last finalized block.
    UnsupportedHardFork,
    /// A justification is of another engine than GRANDPA.
    UnsupportedJustification,
    /// The runtime supplies no metadata version or type this release reads.
    UnsupportedMetadata,
    /// A persisted format has a version this binary cannot open.
    UnsupportedArtifactVersion {
        /// The format with its own identity.
        artifact: VersionedArtifact,
        /// The version read, if one was recorded.
        found: Option<u32>,
        /// The version this binary opens.
        expected: u32,
    },
    /// The state database uses another flat-row encoding.
    UnsupportedFlatLayout {
        /// The recorded flat-row encoding, if present.
        found: Option<u32>,
    },
    /// The chain database uses another revision of the derived flat-row fields.
    UnsupportedFlatRevision {
        /// The recorded revision of the derived fields, if present.
        found: Option<u32>,
    },
    /// A derived table has an unrecognized identity.
    UnsupportedDerivedTable {
        /// The persisted table name.
        name: String,
    },
    /// The proof's version `version` is not 1.
    UnsupportedProofVersion {
        /// The proof's version.
        version: u32,
    },
    /// The store records its pruning as an earlier development layout did, one window with a
    /// selection of items, which this release does not open.
    UnsupportedPruning,
    /// The event's outer variant does not wrap one pallet event.
    UnsupportedEventShape,
    /// The store serves no such request.
    UnsupportedRequest,
    /// The database records version `found`, or none, and not `opens`, the version this release
    /// keeps in it.
    UnsupportedVersion {
        /// The recorded version.
        found: Option<u32>,
        /// The version this release keeps in that database.
        opens: u32,
    },
    /// The operating system refused a write.
    Write(io::Error),
}

impl StoreError {
    /// Returns the caller's original reservation refusal when a decoder carried it through
    /// the value, storage-key or extrinsic error that gives a malformed input its context.
    pub fn reservation(self) -> Self {
        if let Self::InvalidValue(DecodeError::Memory(source))
        | Self::InvalidStorageKey(StorageError::InvalidKey(DecodeError::Memory(source)))
        | Self::InvalidExtrinsic(ExtrinsicError::InvalidComponent(DecodeError::Memory(
            source,
        ))) = self
        {
            Self::from(source)
        } else {
            self
        }
    }

    /// The class a caller acts on.
    #[expect(clippy::too_many_lines, reason = "one arm per variant of StoreError")]
    // claim(recursion-budget): the `kind()` calls below are those of the wrapped errors, other types' methods, and the loop in `innermost` ends at a failure that wraps none.
    pub fn kind(&self) -> ErrorKind {
        match self.innermost() {
            Self::AccessDatabase(_)
            | Self::AccessTable(_)
            | Self::BeginTransaction(_)
            | Self::CatalogueMismatch
            | Self::Commit(_)
            | Self::Create(_)
            | Self::DatabaseEmpty
            | Self::DuplicateScratch { block: _ }
            | Self::FileLengthMismatch { file: _ }
            | Self::Inspect(_)
            | Self::Lock(_)
            | Self::MalformedFile { file: _ }
            | Self::MalformedRecord
            | Self::MalformedScratch
            | Self::MissingFile { file: _ }
            | Self::MissingNode { hash: _ }
            | Self::MissingRecord
            | Self::MissingSegment { block: _ }
            | Self::MissingVersion { block: _ }
            | Self::MissingWorker
            | Self::Open(_)
            | Self::OpenDatabase(_)
            | Self::OpenTable(_)
            | Self::Read(_)
            | Self::ReadState
            | Self::RebuiltRootMismatch { block: _, roots: _ }
            | Self::RecordMismatch
            | Self::Remove(_)
            | Self::Rename(_)
            | Self::Write(_) => ErrorKind::Backend,
            Self::AuthoritySetExpired { block: _, set: _ } | Self::StoreClosed { cause: _ } => {
                ErrorKind::Ended
            }
            Self::ChangesTooLarge
            | Self::ColumnTooLarge
            | Self::CountOverflow
            | Self::FileTooLarge
            | Self::InsufficientMemory
            | Self::MemoryAdmission(_)
            | Self::KeyTooLong
            | Self::OrdinalOverflow
            | Self::OutOfMemory
            | Self::SizeOverflow
            | Self::TooManyBlocks
            | Self::TooManyExtrinsics
            | Self::TooManyRows
            | Self::TooManySiblingBlocks { number: _ }
            | Self::TooManyUnfinalizedBlocks
            | Self::TrieTooDeep
            | Self::DescriptorLimit { files: _, limit: _ }
            | Self::MergeDescriptorLimit { threads: _, each: _, share: _ } => ErrorKind::Exhausted,
            Self::AncestryMismatch
            | Self::BlocksPerFileMismatch { stored: _ }
            | Self::ChainMismatch { genesis: _ }
            | Self::ChainSpecMismatch { block: _ }
            | Self::CheckpointMismatch
            | Self::DuplicatePool
            | Self::InvalidBlock { hash: _ }
            | Self::InvalidBlocksPerFile
            | Self::InvalidCursor
            | Self::InvalidLimit
            | Self::InvalidPrefix
            | Self::InvalidRange
            | Self::InvalidSource
            | Self::MissingAdmission
            | Self::MissingStore
            | Self::MissingWarpTarget
            | Self::ObsoleteLayout
            | Self::PruningMismatch { stored: _ }
            | Self::QueryClosed
            | Self::RegisterMetrics(_)
            | Self::SchemaMismatch { block: _ }
            | Self::StoreBusy
            | Self::StoreEmpty
            | Self::UnexpectedState
            | Self::UnknownEntry { block: _ }
            | Self::UnknownIndex { block: _ }
            | Self::UnknownMetadata
            | Self::UnsupportedEntry
            | Self::UnsupportedJustification
            | Self::UnsupportedPruning
            | Self::UnsupportedRequest
            | Self::UnsupportedArtifactVersion { artifact: _, found: _, expected: _ }
            | Self::MissingEntry { name: _ }
            | Self::UnexpectedEntry { name: _ }
            | Self::MistypedEntry { name: _ }
            | Self::UnsupportedDerivedTable { name: _ }
            | Self::UnsupportedFlatLayout { found: _ }
            | Self::UnsupportedFlatRevision { found: _ }
            | Self::Unpreparable(_)
            | Self::Unsupported(_)
            | Self::UnsupportedVersion { found: _, opens: _ } => ErrorKind::Request,
            Self::AuthoritySetMismatch { block: _ }
            | Self::AuthoritySetOverflow
            | Self::BindingMismatch
            | Self::BlockHashMismatch { block: _, found: _ }
            | Self::BranchBelowCommitted(_)
            | Self::BlockNumberOverflow
            | Self::CallRuntime(_)
            | Self::ChangesMismatch
            | Self::ChecksumMismatch
            | Self::ChildRootMismatch
            | Self::Compress(_)
            | Self::CreateRuntime(_)
            | Self::Decode(_)
            | Self::Decompress(_)
            | Self::DuplicateCheckpoint
            | Self::DuplicateCodeSubstitute { block: _ }
            | Self::DuplicateSpecVersion { version: _ }
            | Self::MissingEventDeclaration
            | Self::ExtrinsicsRootMismatch { block: _, found: _ }
            | Self::GenesisMismatch { found: _ }
            | Self::InvalidAliases
            | Self::InvalidAuthorities
            | Self::InvalidAuthorityChanges
            | Self::InvalidCheckpoint
            | Self::InvalidChildRoot
            | Self::InvalidCodeSubstitute
            | Self::InvalidColumns
            | Self::InvalidExtent
            | Self::InvalidHardForks
            | Self::InvalidHeaderPath
            | Self::InvalidIndexDomain(_)
            | Self::InvalidOrder
            | Self::InvalidProof
            | Self::InvalidSs58Format
            | Self::InvalidTag
            | Self::MalformedBody
            | Self::MalformedFrame
            | Self::MalformedPage
            | Self::MalformedTrie
            | Self::MissingChildRoot
            | Self::MissingCodeEntry { block: _ }
            | Self::MissingEpoch
            | Self::MissingHardFork { block: _ }
            | Self::MissingJustification { block: _ }
            | Self::MissingRegion
            | Self::NonCanonicalProof
            | Self::NonCanonicalValue
            | Self::ParentMismatch { block: _ }
            | Self::ParseChainSpec(_)
            | Self::ProofRangeMismatch
            | Self::ReadMetadata(_)
            | Self::SlotOverflow
            | Self::StateRootMismatch { block: _, found: _ }
            | Self::TrainDictionary(_)
            | Self::UnexpectedBytes
            | Self::UnexpectedEnd
            | Self::UnexpectedKey
            | Self::UnknownType { id: _ }
            | Self::UnsupportedChange
            | Self::UnsupportedGenesis
            | Self::UnsupportedHardFork
            | Self::UnsupportedMetadata
            | Self::UnsupportedEventShape
            | Self::UnsupportedProofVersion { version: _ } => ErrorKind::Source,
            Self::MissingAncestry
            | Self::MissingAuthoritySet
            | Self::MissingBody { block: _ }
            | Self::MissingCode { block: _ }
            | Self::MissingHead
            | Self::MissingHeader { block: _ }
            | Self::MissingHistory { block: _ }
            | Self::MissingMetadata { block: _ }
            | Self::MissingParentState { block: _ }
            | Self::UnknownBlock { hash: _ }
            | Self::UnknownCode { hash: _ }
            | Self::UnknownJustification { block: _ } => ErrorKind::Unavailable,
            Self::BuildBatch(source) => {
                if matches!(
                    source,
                    arrow::error::ArrowError::MemoryError(_)
                        | arrow::error::ArrowError::OffsetOverflowError(_)
                ) {
                    ErrorKind::Exhausted
                } else {
                    ErrorKind::Source
                }
            }
            Self::CallClient(source) => {
                if matches!(
                    **source,
                    sp_blockchain::Error::Backend(_)
                        | sp_blockchain::Error::DatabaseError(_)
                        | sp_blockchain::Error::StateDatabase(_)
                ) {
                    ErrorKind::Backend
                } else {
                    ErrorKind::Source
                }
            }
            Self::InvalidArrays(source) => kind(source.kind()),
            Self::InvalidExtrinsic(source) => kind(source.kind()),
            Self::InvalidMerkle(source) => kind(source.kind()),
            Self::InvalidScale(source) => kind(source.kind()),
            Self::InvalidSchema(source) => kind(source.kind()),
            Self::InvalidStorageKey(source) => kind(source.kind()),
            Self::InvalidValue(source) => kind(source.kind()),
            Self::ExecutionEntry { path: _, cause: _ }
            | Self::InvalidIndexInput { block: _, input: _, cause: _ }
            | Self::ProgressClosed(_)
            | Self::UnreadSource(_) => {
                unreachable!("innermost() returns a failure that wraps no other")
            }
        }
    }

    /// Whether the database's storage failed beneath a read or a write: its file failed, now or
    /// earlier, its bytes are corrupt, or a lock of its own is poisoned. redb refuses writes
    /// after each until the database reopens, if at all.
    pub(crate) fn storage_failed(&self) -> bool {
        matches!(
            self,
            Self::AccessTable(error)
                | Self::BeginTransaction(redb::TransactionError::Storage(error))
                | Self::Commit(redb::CommitError::Storage(error))
                if failed_storage(error)
        ) || matches!(self, Self::OpenTable(error) if matches!(
            error.as_ref(),
            redb::TableError::Storage(error) if failed_storage(error)
        )) || matches!(self, Self::AccessDatabase(error) if matches!(
            error.as_ref(),
            redb::Error::Io(_)
                | redb::Error::PreviousIo
                | redb::Error::Corrupted(_)
                | redb::Error::LockPoisoned(_)
        ))
    }

    /// The failure inside a contextual error, or this failure if it wraps no other.
    pub(crate) fn innermost(&self) -> &Self {
        let mut error = self;
        while let Self::ExecutionEntry { path: _, cause: inner }
        | Self::InvalidIndexInput { block: _, input: _, cause: inner }
        | Self::ProgressClosed(inner)
        | Self::UnreadSource(inner) = error
        {
            error = inner;
        }
        error
    }

    /// The kept file the failure was found in, when there is one.
    #[expect(clippy::too_many_lines, reason = "one arm per variant of StoreError")]
    pub fn file(&self) -> Option<File> {
        match self.innermost() {
            Self::ExecutionEntry { path: _, cause: _ }
            | Self::InvalidIndexInput { block: _, input: _, cause: _ }
            | Self::ProgressClosed(_)
            | Self::UnreadSource(_) => {
                unreachable!("innermost() returns a failure that wraps no other")
            }
            Self::FileLengthMismatch { file }
            | Self::MalformedFile { file }
            | Self::MissingFile { file } => Some(*file),
            Self::AccessDatabase(_)
            | Self::AccessTable(_)
            | Self::AncestryMismatch
            | Self::AuthoritySetExpired { block: _, set: _ }
            | Self::AuthoritySetMismatch { block: _ }
            | Self::AuthoritySetOverflow
            | Self::BeginTransaction(_)
            | Self::BindingMismatch
            | Self::BlockHashMismatch { block: _, found: _ }
            | Self::BlockNumberOverflow
            | Self::BlocksPerFileMismatch { stored: _ }
            | Self::BranchBelowCommitted(_)
            | Self::BuildBatch(_)
            | Self::CallClient(_)
            | Self::CallRuntime(_)
            | Self::Unpreparable(_)
            | Self::Unsupported(_)
            | Self::CatalogueMismatch
            | Self::ChainMismatch { genesis: _ }
            | Self::ChainSpecMismatch { block: _ }
            | Self::ChangesMismatch
            | Self::ChangesTooLarge
            | Self::CheckpointMismatch
            | Self::ChecksumMismatch
            | Self::ChildRootMismatch
            | Self::ColumnTooLarge
            | Self::Commit(_)
            | Self::Compress(_)
            | Self::CountOverflow
            | Self::Create(_)
            | Self::CreateRuntime(_)
            | Self::DatabaseEmpty
            | Self::Decode(_)
            | Self::Decompress(_)
            | Self::DescriptorLimit { files: _, limit: _ }
            | Self::MergeDescriptorLimit { threads: _, each: _, share: _ }
            | Self::DuplicateCheckpoint
            | Self::DuplicateCodeSubstitute { block: _ }
            | Self::DuplicatePool
            | Self::DuplicateScratch { block: _ }
            | Self::DuplicateSpecVersion { version: _ }
            | Self::MissingEventDeclaration
            | Self::ExtrinsicsRootMismatch { block: _, found: _ }
            | Self::FileTooLarge
            | Self::GenesisMismatch { found: _ }
            | Self::Inspect(_)
            | Self::InsufficientMemory
            | Self::MemoryAdmission(_)
            | Self::InvalidAliases
            | Self::InvalidArrays(_)
            | Self::InvalidAuthorities
            | Self::InvalidAuthorityChanges
            | Self::InvalidBlock { hash: _ }
            | Self::InvalidBlocksPerFile
            | Self::InvalidCheckpoint
            | Self::InvalidChildRoot
            | Self::InvalidCodeSubstitute
            | Self::InvalidColumns
            | Self::InvalidCursor
            | Self::InvalidExtent
            | Self::InvalidExtrinsic(_)
            | Self::InvalidIndexDomain(_)
            | Self::InvalidHardForks
            | Self::InvalidHeaderPath
            | Self::InvalidLimit
            | Self::InvalidMerkle(_)
            | Self::InvalidOrder
            | Self::InvalidPrefix
            | Self::InvalidProof
            | Self::InvalidRange
            | Self::InvalidScale(_)
            | Self::InvalidSchema(_)
            | Self::InvalidSource
            | Self::InvalidSs58Format
            | Self::InvalidStorageKey(_)
            | Self::InvalidTag
            | Self::InvalidValue(_)
            | Self::KeyTooLong
            | Self::Lock(_)
            | Self::MalformedBody
            | Self::MalformedFrame
            | Self::MalformedPage
            | Self::MalformedRecord
            | Self::MalformedScratch
            | Self::MalformedTrie
            | Self::MissingAdmission
            | Self::MissingAncestry
            | Self::MissingAuthoritySet
            | Self::MissingBody { block: _ }
            | Self::MissingChildRoot
            | Self::MissingCode { block: _ }
            | Self::MissingCodeEntry { block: _ }
            | Self::MissingEpoch
            | Self::MissingHardFork { block: _ }
            | Self::MissingHead
            | Self::MissingHeader { block: _ }
            | Self::MissingHistory { block: _ }
            | Self::MissingJustification { block: _ }
            | Self::MissingMetadata { block: _ }
            | Self::MissingNode { hash: _ }
            | Self::MissingParentState { block: _ }
            | Self::MissingRecord
            | Self::MissingRegion
            | Self::MissingSegment { block: _ }
            | Self::MissingStore
            | Self::MissingVersion { block: _ }
            | Self::MissingWarpTarget
            | Self::MissingWorker
            | Self::NonCanonicalProof
            | Self::NonCanonicalValue
            | Self::ObsoleteLayout
            | Self::Open(_)
            | Self::OpenDatabase(_)
            | Self::OpenTable(_)
            | Self::OrdinalOverflow
            | Self::OutOfMemory
            | Self::ParentMismatch { block: _ }
            | Self::ParseChainSpec(_)
            | Self::ProofRangeMismatch
            | Self::PruningMismatch { stored: _ }
            | Self::QueryClosed
            | Self::Read(_)
            | Self::ReadMetadata(_)
            | Self::ReadState
            | Self::RebuiltRootMismatch { block: _, roots: _ }
            | Self::RecordMismatch
            | Self::RegisterMetrics(_)
            | Self::Remove(_)
            | Self::Rename(_)
            | Self::SchemaMismatch { block: _ }
            | Self::SizeOverflow
            | Self::SlotOverflow
            | Self::StateRootMismatch { block: _, found: _ }
            | Self::StoreBusy
            | Self::StoreClosed { cause: _ }
            | Self::StoreEmpty
            | Self::TooManyBlocks
            | Self::TooManyExtrinsics
            | Self::TooManyRows
            | Self::TooManySiblingBlocks { number: _ }
            | Self::TooManyUnfinalizedBlocks
            | Self::TrainDictionary(_)
            | Self::TrieTooDeep
            | Self::UnexpectedBytes
            | Self::UnexpectedEnd
            | Self::UnexpectedKey
            | Self::UnexpectedState
            | Self::UnknownBlock { hash: _ }
            | Self::UnknownCode { hash: _ }
            | Self::UnknownEntry { block: _ }
            | Self::UnknownIndex { block: _ }
            | Self::UnknownJustification { block: _ }
            | Self::UnknownMetadata
            | Self::UnknownType { id: _ }
            | Self::UnsupportedChange
            | Self::UnsupportedEntry
            | Self::UnsupportedGenesis
            | Self::UnsupportedHardFork
            | Self::UnsupportedJustification
            | Self::UnsupportedMetadata
            | Self::UnsupportedEventShape
            | Self::UnsupportedProofVersion { version: _ }
            | Self::UnsupportedPruning
            | Self::UnsupportedRequest
            | Self::UnsupportedArtifactVersion { artifact: _, found: _, expected: _ }
            | Self::MissingEntry { name: _ }
            | Self::UnexpectedEntry { name: _ }
            | Self::MistypedEntry { name: _ }
            | Self::UnsupportedDerivedTable { name: _ }
            | Self::UnsupportedFlatLayout { found: _ }
            | Self::UnsupportedFlatRevision { found: _ }
            | Self::UnsupportedVersion { found: _, opens: _ }
            | Self::Write(_) => None,
        }
    }
}

impl fmt::Display for StoreError {
    #[expect(clippy::too_many_lines, reason = "one arm per variant of StoreError")]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccessDatabase(_) => f.write_str("database operation failed"),
            Self::AccessTable(_) => f.write_str("database table read or write failed"),
            Self::AncestryMismatch => {
                f.write_str("authenticated ancestry changed while it was recorded")
            }
            Self::AuthoritySetExpired { block, set } => {
                write!(f, "crossed to set {set} at block {block}; the next start continues")
            }
            Self::AuthoritySetMismatch { block } => {
                write!(f, "authority set at block {block} differs from the one declared")
            }
            Self::AuthoritySetOverflow => f.write_str("authority set id overflows"),
            Self::BeginTransaction(_) => f.write_str("database transaction does not begin"),
            Self::BindingMismatch => f.write_str(
                "kept file declaration differs from its catalogue record; keep it and sync into a new base path",
            ),
            Self::BlockHashMismatch { block, found } => {
                write!(
                    f,
                    "block {block} has hash {found:#x}, not the one the configured hard fork names; correct the hard fork, or sync this chain into a new base path"
                )
            }
            Self::BranchBelowCommitted(branch) => fmt::Display::fmt(branch, f),
            Self::BlockNumberOverflow => f.write_str("block number overflows"),
            Self::BlocksPerFileMismatch { stored } => {
                write!(
                    f,
                    "store keeps files of {stored} blocks; declare blocksPerFile {stored} in the chain spec's shukuzo section, or omit it"
                )
            }
            Self::BuildBatch(_) => f.write_str("Arrow batch does not build"),
            Self::CallClient(_) => f.write_str("blockchain call failed"),
            Self::CallRuntime(_) => f.write_str("runtime call failed"),
            Self::CatalogueMismatch => f.write_str("captured catalogue changed before the write"),
            Self::ChainMismatch { genesis } => write!(
                f,
                "store holds the chain with genesis {genesis:#x}; use the chain spec it was created with, or another store directory"
            ),
            Self::ChainSpecMismatch { block } => write!(
                f,
                "chain spec changes inputs the store has used through block {block}; restore them, or sync the chain into another store directory"
            ),
            Self::ChangesMismatch => {
                f.write_str("storage changes differ from those their root was checked with")
            }
            Self::ChangesTooLarge => f.write_str("encoded changes exceed 32-bit offsets"),
            Self::CheckpointMismatch => {
                f.write_str("warp sync checkpoint contradicts the stored canonical chain")
            }
            Self::ChecksumMismatch => f.write_str(
                "kept file region does not match its checksum; keep it and sync into a new base path",
            ),
            Self::ChildRootMismatch => {
                f.write_str("child trie rebuilds to another root than the main state names")
            }
            Self::ColumnTooLarge => f.write_str("binary column exceeds 32-bit offsets"),
            Self::Commit(_) => f.write_str("database transaction does not commit"),
            Self::Compress(_) => f.write_str("zstd frame does not compress"),
            Self::CountOverflow => f.write_str("count overflows"),
            Self::Create(_) => f.write_str("file or directory is not created"),
            Self::CreateRuntime(_) => f.write_str("runtime code does not compile"),
            Self::DatabaseEmpty => f.write_str("database file is empty"),
            Self::Decode(_) => f.write_str("SCALE bytes do not decode"),
            Self::Decompress(_) => f.write_str("runtime code does not decompress"),
            Self::DescriptorLimit { files, limit } => {
                let beside = crate::store::DESCRIPTORS_BESIDE_FILES;
                let needed = files.saturating_add(beside);
                write!(
                    f,
                    "the store's {files} history files and {beside} other descriptors need \
                     {needed} open files, above the hard open-file limit of {limit}; the hard \
                     limit must be raised to at least {needed}"
                )
            }
            Self::MergeDescriptorLimit { threads, each, share } => write!(
                f,
                "the store's {threads} closing and state threads need {} descriptors to merge two \
                 runs each at once, above the {share} the node keeps for merges; the node must run \
                 on at most {} threads",
                threads.saturating_mul(*each),
                share / each
            ),
            Self::DuplicateCheckpoint => {
                f.write_str("hard forks restate the warp sync checkpoint's block")
            }
            Self::DuplicateCodeSubstitute { block } => {
                write!(f, "more than one code substitute starts at block {block}")
            }
            Self::DuplicatePool => f.write_str("state and closing pools are one pool"),
            Self::DuplicateScratch { block } => write!(
                f,
                "two execution checkpoints record end block {block}"
            ),
            Self::DuplicateSpecVersion { version } => {
                write!(f, "more than one runtime has spec_version {version}")
            }
            Self::MissingEventDeclaration => f.write_str("the runtime does not declare a unique event record"),
            Self::ExecutionEntry { path, cause: _ } => {
                write!(f, "execution entry {} is refused", path.display())
            }
            Self::ExtrinsicsRootMismatch { block, found } => {
                write!(f, "extrinsics root at block {block} is {found:#x}, another than its header's")
            }
            Self::FileLengthMismatch { file } => {
                write!(
                    f,
                    "kept file {} has another length than catalogued; keep it and sync into a new base path",
                    file.name()
                )
            }
            Self::FileTooLarge => f.write_str("file exceeds 32-bit offsets"),
            Self::GenesisMismatch { found } => {
                write!(f, "genesis {found:#x} differs from the chain's")
            }
            Self::Inspect(_) => f.write_str("file metadata or directory is not read"),
            Self::InsufficientMemory => f.write_str("memory budget refused the request"),
            Self::MemoryAdmission(_) => f.write_str("caller refused a memory reservation"),
            Self::InvalidAliases => {
                f.write_str("index aliases name fewer than two complete type paths")
            }
            Self::InvalidArrays(_) => f.write_str("Arrow values do not encode as SCALE"),
            Self::InvalidAuthorities => f.write_str("authority list is absent, empty or invalid"),
            Self::InvalidAuthorityChanges => f.write_str("authority set changes overlap"),
            Self::InvalidBlock { hash } => {
                write!(f, "block {hash:#x} conflicts with the store's chain")
            }
            Self::InvalidBlocksPerFile => {
                f.write_str("blocks per file is not a multiple of the segment length")
            }
            Self::InvalidCheckpoint => f.write_str("warp sync checkpoint is invalid"),
            Self::InvalidChildRoot => f.write_str("child root is not a 32-byte hash"),
            Self::InvalidCodeSubstitute => f.write_str("code substitute block number is invalid"),
            Self::InvalidColumns => f.write_str("batch columns differ from the decoder's"),
            Self::InvalidCursor => f.write_str("cursor is read out of order"),
            Self::InvalidExtent => f.write_str("kept file extent lies outside its bounds"),
            Self::InvalidExtrinsic(_) => f.write_str("extrinsic does not decode"),
            Self::InvalidIndexDomain(cause) => cause.fmt(f),
            Self::InvalidHardForks => f.write_str("configured hard forks are invalid"),
            Self::InvalidHeaderPath => f.write_str("header path is not contiguous"),
            Self::InvalidLimit => f.write_str("limit is zero"),
            Self::InvalidMerkle(_) => f.write_str("merkle values do not verify"),
            Self::InvalidOrder => f.write_str("keys or rows are out of order"),
            Self::InvalidPrefix => f.write_str("key or prefix lies outside its storage entry"),
            Self::InvalidProof => f.write_str("proof does not verify"),
            Self::InvalidRange => f.write_str("range is empty or outside the operation"),
            Self::InvalidScale(_) => f.write_str("SCALE value does not decode"),
            Self::InvalidSchema(_) => f.write_str("portable schema is invalid"),
            Self::InvalidSource => f.write_str("source does not serve the read"),
            Self::InvalidSs58Format => {
                f.write_str("SS58 format is not a non-reserved 14-bit integer")
            }
            Self::InvalidStorageKey(_) => f.write_str("storage key does not encode"),
            Self::InvalidTag => f.write_str("tag names no kind this release reads"),
            Self::InvalidValue(_) => f.write_str("SCALE value does not decode into Arrow"),
            Self::InvalidIndexInput { block, input, cause } => {
                write!(f, "{input} at block {block} cannot be indexed because {cause}")?;
                let mut source = error::Error::source(cause.as_ref());
                while let Some(inner) = source {
                    write!(f, " ({inner})")?;
                    source = inner.source();
                }
                Ok(())
            }
            Self::KeyTooLong => f.write_str("key exceeds its encoded length"),
            Self::Lock(_) => f.write_str("file is not locked"),
            Self::MalformedBody => f.write_str("block body does not decode"),
            Self::MalformedFile { file } => {
                write!(
                    f,
                    "kept file {} holds bytes other than the store wrote; keep it and sync into a new base path",
                    file.name()
                )
            }
            Self::MalformedFrame => f.write_str("zstd frame header is refused"),
            Self::MalformedPage => f.write_str("kept page or row does not decode"),
            Self::MalformedRecord => f.write_str("database record does not decode"),
            Self::MalformedScratch => f.write_str(
                "execution checkpoint records are missing, malformed or inconsistent",
            ),
            Self::MalformedTrie => f.write_str("trie holds a value at an incomplete key"),
            Self::MissingAdmission => f.write_str("read lacks its memory admission"),
            Self::MissingAncestry => f.write_str("no authenticated ancestry is kept"),
            Self::MissingAuthoritySet => {
                f.write_str("no authority set is kept below the warp target")
            }
            Self::MissingBody { block } => write!(f, "no body is kept at block {block}"),
            Self::MissingChildRoot => f.write_str("child trie has no root in the main state"),
            Self::MissingCode { block } => write!(f, "no runtime code is kept at block {block}"),
            Self::MissingCodeEntry { block } => {
                write!(f, "state at block {block} has no :code value")
            }
            Self::MissingEpoch => f.write_str("genesis carries no BABE epoch"),
            Self::MissingFile { file } => write!(
                f,
                "kept file {} is absent; keep it and sync into a new base path",
                file.name()
            ),
            Self::MissingHardFork { block } => write!(
                f,
                "#{} forces a GRANDPA authority change, which this Shukuzo lacks; a newer Shukuzo declares it",
                crate::store::unsupported::grouped(*block)
            ),
            Self::MissingHead => f.write_str("store holds no head"),
            Self::MissingHeader { block } => write!(f, "no header is kept at block {block}"),
            Self::MissingHistory { block } => write!(f, "no history is kept at block {block}"),
            Self::MissingJustification { block } => {
                write!(f, "block {block} has no justification")
            }
            Self::MissingMetadata { block } => {
                write!(f, "no storage metadata is kept at block {block}")
            }
            Self::MissingNode { hash } => write!(f, "trie node {hash:#x} is absent"),
            Self::MissingParentState { block } => {
                write!(f, "no state of block {block}'s parent is kept")
            }
            Self::MissingRecord => {
                f.write_str("database lacks a record; keep it and sync into a new base path")
            }
            Self::MissingRegion => f.write_str(
                "kept file lacks its catalogued region; keep it and sync into a new base path",
            ),
            Self::MissingSegment { block } => {
                write!(f, "key index names the segment at {block}, which is not held")
            }
            Self::MissingStore => f.write_str("no store is at the path"),
            Self::MissingVersion { block } => {
                write!(f, "key index place holds no version at or before block {block}")
            }
            Self::MissingWarpTarget => f.write_str("no warp target is set"),
            Self::MissingWorker => f.write_str("a worker the node cannot run without failed"),
            Self::NonCanonicalProof => f.write_str("proof SCALE encoding is not canonical"),
            Self::NonCanonicalValue => {
                f.write_str("value is stored hashed below the SDK's threshold")
            }
            Self::ObsoleteLayout => f.write_str(
                "store was written by an older Shukuzo; keep it and sync into a new base path",
            ),
            Self::UnsupportedPruning => f.write_str(
                "the store's pruning record is not one this binary reads; keep it and sync into a new base path",
            ),
            Self::Open(_) => f.write_str("file or directory does not open"),
            Self::OpenDatabase(_) => f.write_str("database does not open"),
            Self::OpenTable(source) => {
                if matches!(
                    **source,
                    redb::TableError::TableTypeMismatch { table: _, key: _, value: _ }
                        | redb::TableError::TypeDefinitionChanged { name: _, alignment: _, width: _ }
                ) {
                    f.write_str("database table has another store layout; keep it and sync into a new base path")
                } else {
                    f.write_str("database table does not open")
                }
            }
            Self::OrdinalOverflow => f.write_str("revision or ordinal overflows"),
            Self::OutOfMemory => f.write_str("allocator refused the request"),
            Self::ParentMismatch { block } => {
                write!(f, "block {block} does not extend the block it must follow")
            }
            Self::ParseChainSpec(_) => f.write_str("chain spec does not parse"),
            Self::ProgressClosed(_) => f.write_str("the store's progress ended by its own failure"),
            Self::ProofRangeMismatch => f.write_str("proof does not cover its block range"),
            Self::PruningMismatch { stored: None } => f.write_str(
                "store keeps every state; omit --state-pruning or give --state-pruning archive-canonical",
            ),
            Self::PruningMismatch { stored: Some(stored) } => write!(
                f,
                "store keeps the states of the last {stored} blocks; omit --state-pruning or give it a number of blocks"
            ),
            Self::QueryClosed => f.write_str("query was cancelled"),
            Self::Read(_) => f.write_str("file read failed"),
            Self::ReadMetadata(_) => f.write_str("runtime metadata does not describe its storage"),
            Self::ReadState => f.write_str("state read failed"),
            Self::RebuiltRootMismatch { block, roots } => write!(
                f,
                "the head state at block {block} disagrees with its records: its rows build the root \
                 {:#x}, its records name {:#x}; the history files are intact; restore the store \
                 from a backup or sync into a new base path",
                roots.1, roots.0
            ),
            Self::RecordMismatch => {
                f.write_str("database records disagree; keep it and sync into a new base path")
            }
            Self::RegisterMetrics(_) => f.write_str("metric is not registered"),
            Self::Remove(_) => f.write_str("file or directory is not removed"),
            Self::Rename(_) => f.write_str("file or directory is not renamed"),
            Self::SchemaMismatch { block } => {
                write!(f, "storage schema at block {block} differs from the declared one")
            }
            Self::SizeOverflow => f.write_str("size overflows"),
            Self::SlotOverflow => f.write_str("epoch end slot overflows"),
            Self::StateRootMismatch { block, found } => {
                write!(f, "state root at block {block} is {found:#x}, another than its header's")
            }
            Self::StoreBusy => f.write_str("another Shukuzo process has this store open"),
            Self::StoreClosed { cause } => write!(f, "the node is stopping: {cause}"),
            Self::StoreEmpty => {
                f.write_str("store database is empty; keep it and sync into a new base path")
            }
            Self::TooManyBlocks => f.write_str("too many finalized blocks"),
            Self::TooManyExtrinsics => f.write_str("too many extrinsics"),
            Self::TooManyRows => f.write_str("row limit exhausted"),
            Self::TooManySiblingBlocks { number } => {
                write!(f, "too many sibling blocks at #{number}")
            }
            Self::TooManyUnfinalizedBlocks => {
                f.write_str("too many blocks held before the store's first state")
            }
            Self::TrainDictionary(_) => f.write_str("zstd dictionary does not train"),
            Self::TrieTooDeep => write!(
                f,
                "a trie of the state holds a key below more than {} branches",
                crate::nodes::head::MAX_LEVELS
            ),
            Self::UnexpectedBytes => f.write_str("bytes follow the value"),
            Self::UnexpectedEnd => f.write_str("record ends inside a value"),
            Self::MissingEntry { name } => {
                write!(
                f,
                "the store lacks {name}, which its format names; keep it and sync into a new base path"
            )
            }
            Self::MistypedEntry { name } => {
                write!(f, "the store holds {name} with another type than its format declares; keep it and sync into a new base path")
            }
            Self::UnexpectedEntry { name } => {
                write!(f, "the store holds {name}, which its format does not declare; keep it and sync into a new base path")
            }
            Self::UnexpectedKey => f.write_str("key lies outside its entry"),
            Self::UnexpectedState => f.write_str("state is unexpected"),
            Self::UnknownBlock { hash } => write!(f, "block {hash:#x} is unknown"),
            Self::UnknownCode { hash } => write!(f, "runtime code {hash:#x} is not kept"),
            Self::UnknownEntry { block } => {
                write!(f, "storage entry is not declared at block {block}")
            }
            Self::UnknownIndex { block } => write!(f, "index is not a candidate at block {block}"),
            Self::UnknownJustification { block } => {
                write!(f, "no justification of block {block} is kept")
            }
            Self::UnknownMetadata => f.write_str("metadata is not recorded with portable types"),
            Self::UnknownType { id } => write!(f, "metadata type {id} does not exist"),
            Self::UnreadSource(_) => f.write_str("availability fold stopped at an unread source file"),
            Self::Unpreparable(code) => crate::store::lacking(f, code),
            Self::Unsupported(unsupported) => fmt::Display::fmt(unsupported, f),
            Self::UnsupportedChange => f.write_str("the SDK's trie cannot write the change"),
            Self::UnsupportedEntry => f.write_str("entry requires another commitment route"),
            Self::UnsupportedGenesis => f.write_str("genesis holds storage other than raw"),
            Self::UnsupportedHardFork => f.write_str("hard forks with last_finalized are unsupported"),
            Self::UnsupportedJustification => f.write_str("only GRANDPA justifications are kept"),
            Self::UnsupportedMetadata => {
                f.write_str("runtime supplies no supported metadata version")
            }
            Self::UnsupportedArtifactVersion { artifact, found, expected } => match found {
                None => write!(f, "{artifact} records no readable version, expected {expected}; keep it and sync into a new base path"),
                Some(version) if version < expected => write!(
                    f,
                    "{artifact} version {version} is older than version {expected}, the oldest this binary opens; keep it and sync into a new base path"
                ),
                Some(version) => write!(
                    f,
                    "{artifact} version {version} is newer than version {expected}, the newest this binary opens; keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it"
                ),
            },
            Self::UnsupportedDerivedTable { name } => write!(
                f,
                "derived table {name} is another version than the one this binary keeps; keep it and sync into a new base path"
            ),
            Self::UnsupportedFlatLayout { found: None } => f.write_str(
                "the state database records no flat row format version; keep it and sync into a new base path",
            ),
            Self::UnsupportedFlatLayout { found: Some(version) } => {
                write!(f, "flat row format version {version} is unsupported; keep it and sync into a new base path")
            }
            Self::UnsupportedFlatRevision { found: None } => f.write_str(
                "the chain database records no flat row derivation version; keep it and sync into a new base path",
            ),
            Self::UnsupportedFlatRevision { found: Some(version) } => {
                write!(f, "flat row derivation version {version} is unsupported; keep it and sync into a new base path")
            }
            Self::UnsupportedProofVersion { version } => {
                write!(f, "proof version {version} is unsupported, expected {}", crate::proof::VERSION)
            }
            Self::UnsupportedEventShape => f.write_str("the outer variant does not wrap one pallet event"),
            Self::UnsupportedRequest => f.write_str("the store serves no such request"),
            Self::UnsupportedVersion { found: None, opens: _ } => {
                f.write_str("the database records no store version; keep it and sync into a new base path")
            }
            Self::UnsupportedVersion { found: Some(version), opens } if version < opens => write!(
                f,
                "store version {version} is older than any this binary opens; keep it and sync into a new base path"
            ),
            Self::UnsupportedVersion { found: Some(version), opens } => write!(
                f,
                "store version {version} is newer than version {opens}, the newest this binary opens; keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it"
            ),
            Self::Write(_) => f.write_str("file write failed"),
        }
    }
}

impl error::Error for StoreError {
    #[expect(clippy::too_many_lines, reason = "one arm per variant of StoreError")]
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::AccessDatabase(source) => Some(source),
            Self::AccessTable(source) => Some(source),
            Self::BeginTransaction(source) => Some(source),
            Self::BuildBatch(source) => Some(source),
            Self::CallClient(source) => Some(source),
            Self::CallRuntime(source) => Some(source),
            Self::Commit(source) => Some(source),
            Self::Create(source)
            | Self::Inspect(source)
            | Self::Lock(source)
            | Self::Open(source)
            | Self::Read(source)
            | Self::Remove(source)
            | Self::Rename(source)
            | Self::TrainDictionary(source)
            | Self::Write(source) => Some(source),
            Self::CreateRuntime(source) => Some(source),
            Self::Decode(source) => Some(source),
            Self::Decompress(source) => Some(source),
            Self::InvalidArrays(source) => Some(source),
            Self::InvalidExtrinsic(source) => Some(source),
            Self::InvalidIndexDomain(source) => Some(source.as_ref()),
            Self::InvalidMerkle(source) => Some(source),
            Self::InvalidScale(source) => Some(source),
            Self::InvalidSchema(source) => Some(source),
            Self::InvalidStorageKey(source) => Some(source),
            Self::InvalidValue(source) => Some(source),
            Self::OpenDatabase(source) => Some(source),
            Self::OpenTable(source) => Some(source),
            Self::ParseChainSpec(source) => Some(source),
            Self::MemoryAdmission(source) => Some(source.as_ref()),
            Self::ExecutionEntry { path: _, cause: source }
            | Self::InvalidIndexInput { block: _, input: _, cause: source }
            | Self::ProgressClosed(source)
            | Self::UnreadSource(source) => Some(source.as_ref()),
            Self::ReadMetadata(source) => Some(source),
            Self::RegisterMetrics(source) => Some(source),
            Self::StoreClosed { cause } => Some(cause),
            Self::AncestryMismatch
            | Self::Unpreparable(_)
            | Self::Unsupported(_)
            | Self::AuthoritySetExpired { block: _, set: _ }
            | Self::AuthoritySetMismatch { block: _ }
            | Self::AuthoritySetOverflow
            | Self::BindingMismatch
            | Self::BlockHashMismatch { block: _, found: _ }
            | Self::BlockNumberOverflow
            | Self::BlocksPerFileMismatch { stored: _ }
            | Self::BranchBelowCommitted(_)
            | Self::CatalogueMismatch
            | Self::ChainMismatch { genesis: _ }
            | Self::ChainSpecMismatch { block: _ }
            | Self::ChangesMismatch
            | Self::ChangesTooLarge
            | Self::CheckpointMismatch
            | Self::ChecksumMismatch
            | Self::ChildRootMismatch
            | Self::ColumnTooLarge
            | Self::Compress(_)
            | Self::CountOverflow
            | Self::DatabaseEmpty
            | Self::DescriptorLimit { files: _, limit: _ }
            | Self::MergeDescriptorLimit { threads: _, each: _, share: _ }
            | Self::DuplicateCheckpoint
            | Self::DuplicateCodeSubstitute { block: _ }
            | Self::DuplicatePool
            | Self::DuplicateScratch { block: _ }
            | Self::DuplicateSpecVersion { version: _ }
            | Self::MissingEventDeclaration
            | Self::ExtrinsicsRootMismatch { block: _, found: _ }
            | Self::FileLengthMismatch { file: _ }
            | Self::FileTooLarge
            | Self::GenesisMismatch { found: _ }
            | Self::InsufficientMemory
            | Self::InvalidAliases
            | Self::InvalidAuthorities
            | Self::InvalidAuthorityChanges
            | Self::InvalidBlock { hash: _ }
            | Self::InvalidBlocksPerFile
            | Self::InvalidCheckpoint
            | Self::InvalidChildRoot
            | Self::InvalidCodeSubstitute
            | Self::InvalidColumns
            | Self::InvalidCursor
            | Self::InvalidExtent
            | Self::InvalidHardForks
            | Self::InvalidHeaderPath
            | Self::InvalidLimit
            | Self::InvalidOrder
            | Self::InvalidPrefix
            | Self::InvalidProof
            | Self::InvalidRange
            | Self::InvalidSource
            | Self::InvalidSs58Format
            | Self::InvalidTag
            | Self::KeyTooLong
            | Self::MalformedBody
            | Self::MalformedFile { file: _ }
            | Self::MalformedFrame
            | Self::MalformedPage
            | Self::MalformedRecord
            | Self::MalformedScratch
            | Self::MalformedTrie
            | Self::MissingAdmission
            | Self::MissingAncestry
            | Self::MissingAuthoritySet
            | Self::MissingBody { block: _ }
            | Self::MissingChildRoot
            | Self::MissingCode { block: _ }
            | Self::MissingCodeEntry { block: _ }
            | Self::MissingEpoch
            | Self::MissingFile { file: _ }
            | Self::MissingHardFork { block: _ }
            | Self::MissingHead
            | Self::MissingHeader { block: _ }
            | Self::MissingHistory { block: _ }
            | Self::MissingJustification { block: _ }
            | Self::MissingMetadata { block: _ }
            | Self::MissingNode { hash: _ }
            | Self::MissingParentState { block: _ }
            | Self::MissingRecord
            | Self::MissingRegion
            | Self::MissingSegment { block: _ }
            | Self::MissingStore
            | Self::MissingVersion { block: _ }
            | Self::MissingWarpTarget
            | Self::MissingWorker
            | Self::NonCanonicalProof
            | Self::NonCanonicalValue
            | Self::ObsoleteLayout
            | Self::OrdinalOverflow
            | Self::OutOfMemory
            | Self::ParentMismatch { block: _ }
            | Self::ProofRangeMismatch
            | Self::PruningMismatch { stored: _ }
            | Self::QueryClosed
            | Self::ReadState
            | Self::RebuiltRootMismatch { block: _, roots: _ }
            | Self::RecordMismatch
            | Self::SchemaMismatch { block: _ }
            | Self::SizeOverflow
            | Self::SlotOverflow
            | Self::StateRootMismatch { block: _, found: _ }
            | Self::StoreBusy
            | Self::StoreEmpty
            | Self::TooManyBlocks
            | Self::TooManyExtrinsics
            | Self::TooManyRows
            | Self::TooManySiblingBlocks { number: _ }
            | Self::TooManyUnfinalizedBlocks
            | Self::TrieTooDeep
            | Self::UnexpectedBytes
            | Self::UnexpectedEnd
            | Self::UnexpectedKey
            | Self::UnexpectedState
            | Self::UnknownBlock { hash: _ }
            | Self::UnknownCode { hash: _ }
            | Self::UnknownEntry { block: _ }
            | Self::UnknownIndex { block: _ }
            | Self::UnknownJustification { block: _ }
            | Self::UnknownMetadata
            | Self::UnknownType { id: _ }
            | Self::UnsupportedChange
            | Self::UnsupportedEntry
            | Self::UnsupportedGenesis
            | Self::UnsupportedHardFork
            | Self::UnsupportedJustification
            | Self::UnsupportedMetadata
            | Self::UnsupportedEventShape
            | Self::UnsupportedProofVersion { version: _ }
            | Self::UnsupportedPruning
            | Self::UnsupportedRequest
            | Self::UnsupportedArtifactVersion { artifact: _, found: _, expected: _ }
            | Self::MissingEntry { name: _ }
            | Self::UnexpectedEntry { name: _ }
            | Self::MistypedEntry { name: _ }
            | Self::UnsupportedDerivedTable { name: _ }
            | Self::UnsupportedFlatLayout { found: _ }
            | Self::UnsupportedFlatRevision { found: _ }
            | Self::UnsupportedVersion { found: _, opens: _ } => None,
        }
    }
}

impl From<DecodeError> for StoreError {
    fn from(source: DecodeError) -> Self {
        Self::InvalidValue(source)
    }
}

impl From<EncodeError> for StoreError {
    fn from(source: EncodeError) -> Self {
        Self::InvalidArrays(source)
    }
}

impl From<ExtrinsicError> for StoreError {
    fn from(source: ExtrinsicError) -> Self {
        Self::InvalidExtrinsic(source)
    }
}

// claim(error-from): each core reason retains its existing public store error and transport class.
impl From<MemoryError> for StoreError {
    fn from(source: MemoryError) -> Self {
        match source {
            MemoryError::InvalidLimit => Self::InvalidLimit,
            MemoryError::Exhausted => Self::InsufficientMemory,
            MemoryError::Reservation(source) => Self::MemoryAdmission(source),
            MemoryError::Overflow => Self::SizeOverflow,
            MemoryError::Allocation => Self::OutOfMemory,
            MemoryError::CannotWait => Self::MissingAdmission,
        }
    }
}

impl From<MerkleError> for StoreError {
    fn from(source: MerkleError) -> Self {
        Self::InvalidMerkle(source)
    }
}

impl From<SchemaError> for StoreError {
    fn from(source: SchemaError) -> Self {
        Self::InvalidSchema(source)
    }
}

impl From<StorageError> for StoreError {
    fn from(source: StorageError) -> Self {
        Self::InvalidStorageKey(source)
    }
}

impl From<ScaleError> for StoreError {
    fn from(source: ScaleError) -> Self {
        Self::InvalidScale(source)
    }
}

pub(crate) fn scale(error: ScaleError) -> StoreError {
    let source = match error {
        ScaleError::Decode(source) => source,
        ScaleError::UnexpectedBytes { count: _ } => {
            parity_scale_codec::Error::from("trailing SCALE bytes")
        }
    };
    StoreError::Decode(source)
}

impl From<parity_scale_codec::Error> for StoreError {
    fn from(source: parity_scale_codec::Error) -> Self {
        Self::Decode(source)
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(source: serde_json::Error) -> Self {
        Self::ParseChainSpec(source)
    }
}

impl From<redb::Error> for StoreError {
    fn from(source: redb::Error) -> Self {
        Self::AccessDatabase(Box::new(source))
    }
}

impl From<redb::StorageError> for StoreError {
    fn from(source: redb::StorageError) -> Self {
        Self::AccessTable(source)
    }
}

impl From<redb::TableError> for StoreError {
    fn from(source: redb::TableError) -> Self {
        Self::OpenTable(Box::new(source))
    }
}

impl From<redb::TransactionError> for StoreError {
    fn from(source: redb::TransactionError) -> Self {
        Self::BeginTransaction(source)
    }
}

impl From<redb::CommitError> for StoreError {
    fn from(source: redb::CommitError) -> Self {
        Self::Commit(source)
    }
}

impl From<redb::DatabaseError> for StoreError {
    fn from(source: redb::DatabaseError) -> Self {
        Self::OpenDatabase(source)
    }
}

impl From<arrow::error::ArrowError> for StoreError {
    fn from(source: arrow::error::ArrowError) -> Self {
        Self::BuildBatch(source)
    }
}

impl From<frame_decode::storage::StorageInfoError<'static>> for StoreError {
    fn from(source: frame_decode::storage::StorageInfoError<'static>) -> Self {
        Self::ReadMetadata(Box::new(source))
    }
}

impl From<sp_maybe_compressed_blob::Error> for StoreError {
    fn from(source: sp_maybe_compressed_blob::Error) -> Self {
        Self::Decompress(source)
    }
}

impl From<sc_executor::error::WasmError> for StoreError {
    fn from(source: sc_executor::error::WasmError) -> Self {
        Self::CreateRuntime(source)
    }
}

/// Whether `error` is a failure of the database's storage, as [`StoreError::storage_failed`]
/// counts one.
const fn failed_storage(error: &redb::StorageError) -> bool {
    matches!(
        error,
        redb::StorageError::Io(_)
            | redb::StorageError::PreviousIo
            | redb::StorageError::Corrupted(_)
            | redb::StorageError::LockPoisoned(_)
    )
}

impl From<sc_executor::error::Error> for StoreError {
    fn from(source: sc_executor::error::Error) -> Self {
        Self::CallRuntime(Box::new(source))
    }
}

impl From<substrate_prometheus_endpoint::PrometheusError> for StoreError {
    fn from(source: substrate_prometheus_endpoint::PrometheusError) -> Self {
        Self::RegisterMetrics(source)
    }
}

impl From<sp_blockchain::Error> for StoreError {
    fn from(source: sp_blockchain::Error) -> Self {
        Self::CallClient(Box::new(source))
    }
}

/// The SDK's blockchain traits carry a store failure as a backend error with its whole cause
/// chain, as `sc-client-db` reports its database errors (`utils.rs:547,573`); the SDK logs only an
/// error's display. A blockchain error the store holds returns as it was raised, so the SDK and
/// the node match its variant and its text.
// claim(error-from): the SDK's error holds the store failure as its rendered cause chain, which the conversion builds
impl From<StoreError> for sp_blockchain::Error {
    fn from(error: StoreError) -> Self {
        if let StoreError::CallClient(source) = error {
            *source
        } else {
            Self::Backend(shukuzo_core::error::report(&error))
        }
    }
}

/// The store's class of a core failure.
const fn kind(kind: shukuzo_core::error::ErrorKind) -> ErrorKind {
    match kind {
        shukuzo_core::error::ErrorKind::Source => ErrorKind::Source,
        shukuzo_core::error::ErrorKind::Exhausted => ErrorKind::Exhausted,
    }
}

#[cfg(test)]
mod tests;
