use core::{error, fmt};
use std::io;
use std::path::{Path, PathBuf};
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
use crate::state::flat;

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
    /// The store holds files, records or a format this binary cannot use. Flight `Internal`.
    Damaged,
    /// A newer Shukuzo wrote the store. Flight `Internal`.
    Newer,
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

/// A chain-spec input a store binds from its first block on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainInput {
    /// The GRANDPA hard fork at `block`.
    HardFork {
        /// The block the hard fork applies at.
        block: u32,
    },
    /// The code substitute for `spec_version` from block `from`.
    CodeSubstitute {
        /// The spec version of the code the substitute replaces.
        spec_version: u32,
        /// The first block whose state selects the substitute.
        from: u32,
    },
}

impl ChainInput {
    /// The first block that uses the input.
    pub(crate) const fn start(self) -> u32 {
        match self {
            Self::HardFork { block } | Self::CodeSubstitute { spec_version: _, from: block } => {
                block
            }
        }
    }
}

impl fmt::Display for ChainInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HardFork { block } => write!(f, "the hard fork at block {block}"),
            Self::CodeSubstitute { spec_version, from } => {
                write!(f, "the code substitute for spec_version {spec_version} from block {from}")
            }
        }
    }
}

/// The position of an input in a block's derived index.
#[derive(Debug, Clone)]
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
    /// The database refused an operation.
    AccessDatabase(Box<redb::Error>),
    /// The file system refused an operation on a store path.
    AccessPath {
        /// The store path the operating system refused.
        path: PathBuf,
        /// What the operating system returned.
        source: io::Error,
    },
    /// The authenticated ancestry changed while it was recorded.
    AncestryMismatch,
    /// Import reached the configured hard fork at `block`, which declares set `set`; the next
    /// start records it and continues under the declared set.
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
    /// The rows a received `block` changes pass the `bound` a replay holds them within.
    BlockTooLarge {
        /// The block.
        block: u32,
        /// The bound, in bytes.
        bound: usize,
    },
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
    /// The chain spec changes `input`, which the store has used through block `used`.
    ChainSpecMismatch {
        /// The first changed input.
        input: ChainInput,
        /// The last block that used it.
        used: u32,
    },
    /// A block's storage changes differ from those its root was checked or finalized with.
    ChangesMismatch,
    /// A block's encoded changes exceed 32-bit offsets.
    ChangesTooLarge,
    /// The checkpoint of the chain spec at `block` contradicts the stored canonical chain.
    CheckpointMismatch {
        /// The checkpoint's block number.
        block: u32,
    },
    /// A region of a kept file does not match its checksum.
    ChecksumMismatch,
    /// A child trie rebuilds to another root than the main state names.
    ChildRootMismatch,
    /// A binary column exceeds 32-bit offsets.
    ColumnTooLarge,
    /// zstd refused to compress a frame; its error code is attached.
    Compress(zstd::zstd_safe::ErrorCode),
    /// A count does not fit its type.
    CountOverflow,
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
    /// The chain spec states its checkpoint again among its hard forks.
    DuplicateCheckpoint,
    /// More than one code substitute starts at `block`.
    DuplicateCodeSubstitute {
        /// The block both substitutes start at.
        block: u32,
    },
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
    /// A reader's lookup reads `block`, at or above `mark`, the first block the node's fill of
    /// index files after an upgrade has not reached.
    FillingIndex {
        /// The first block the fill has not reached.
        mark: u32,
        /// The block the lookup reads.
        block: u32,
    },
    /// The genesis is `found`, another than the chain's.
    GenesisMismatch {
        /// The genesis hash found.
        found: H256,
    },
    /// The SDK client's state for the import of target `block` holds another `:code` than the
    /// target's state.
    ImportedCode {
        /// The target's number.
        block: u32,
    },
    /// The SDK client's state for the import of target `block` holds keys besides `:code`.
    ImportedKeys {
        /// The target's number.
        block: u32,
    },
    /// The rows received for `block` are not its state difference: canonicalizing them rewrites
    /// a row.
    InexactBlock {
        /// The block number.
        block: u32,
    },
    /// A memory budget refused the request.
    InsufficientMemory,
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
    /// A block body does not decode.
    MalformedBody,
    /// An execution checkpoint failed a check; the next start discards and recomputes it.
    MalformedCheckpoint {
        /// The checkpoint file being inspected.
        path: PathBuf,
        /// The failed check.
        cause: Arc<Self>,
    },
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
    /// The executing code declares no unique slot duration.
    MissingDuration {
        /// The first requested block executed by this code.
        block: u32,
        /// The executing code's hash.
        hash: H256,
        /// The differing Aura and BABE durations, or neither declared one.
        conflict: Option<Box<(u64, u64)>>,
    },
    /// A run has no executing code to declare its duration.
    MissingTimeCode {
        /// First requested block in the run.
        first: u32,
        /// Last requested block in the run.
        last: u32,
    },
    /// A forward header has no consensus slot.
    MissingSlot {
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
    /// No store is at `path`.
    MissingStore {
        /// The store path that holds no store.
        path: PathBuf,
    },
    /// A key index place selects no version at or before `block`.
    MissingVersion {
        /// The block the place was read for.
        block: u32,
    },
    /// No warp target is set.
    MissingWarpTarget,
    /// A worker the node cannot run without failed.
    MissingWorker,
    /// A value is stored hashed below the size that the SDK hashes.
    NonCanonicalValue,
    /// A new store's path already exists and is not an empty directory.
    OccupiedPath {
        /// The path that is already taken.
        path: PathBuf,
    },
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
    /// A read needs a record the store lacks, which only the node writes: a reader opened the
    /// store read-only.
    ReadOnly,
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
    /// A size does not fit `usize`.
    SizeOverflow,
    /// A BABE epoch's end slot does not fit 64 bits.
    SlotOverflow,
    /// The first slot start after a duration decrease precedes its predecessor.
    TimeInversion {
        /// The first block at the shorter duration.
        block: u32,
    },
    /// The slot start exceeds the timestamp type.
    TimeOverflow,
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
    /// An interval proof ends past `last`, the last block the closed files hold.
    UnclosedHistory {
        /// The furthest end an interval proof can take.
        last: u32,
    },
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
    /// The node stopped inside the close of blocks `first` to `last`, which only the node
    /// finishes.
    UnfinishedClose {
        /// The first block of the range.
        first: u32,
        /// The last block of the range.
        last: u32,
    },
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
    /// The store's format predates this binary's, and only the node's open upgrades it.
    UpgradePending {
        /// The store's version, below this binary's, which only the node's open upgrades.
        found: u32,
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
            Self::AccessDatabase(source) => {
                if layout(source) {
                    ErrorKind::Damaged
                } else {
                    ErrorKind::Backend
                }
            }
            Self::UnsupportedArtifactVersion { artifact: _, found, expected: newest }
            | Self::UnsupportedVersion { found, opens: newest }
                if *found > Some(*newest) =>
            {
                ErrorKind::Newer
            }
            Self::UnsupportedFlatLayout { found } if *found > Some(flat::LAYOUT) => {
                ErrorKind::Newer
            }
            Self::UnsupportedFlatRevision { found } if *found > Some(flat::VERSION) => {
                ErrorKind::Newer
            }
            Self::AccessPath { path: _, source: _ }
            | Self::CatalogueMismatch
            | Self::DatabaseEmpty
            | Self::DuplicateScratch { block: _ }
            | Self::MalformedCheckpoint { path: _, cause: _ }
            | Self::MalformedRecord
            | Self::MalformedScratch
            | Self::MissingNode { hash: _ }
            | Self::MissingSegment { block: _ }
            | Self::MissingVersion { block: _ }
            | Self::MissingWorker
            | Self::Read(_)
            | Self::ReadState
            | Self::RebuiltRootMismatch { block: _, roots: _ }
            | Self::Write(_) => ErrorKind::Backend,
            Self::AuthoritySetExpired { block: _, set: _ } | Self::StoreClosed { cause: _ } => {
                ErrorKind::Ended
            }
            Self::BlockTooLarge { block: _, bound: _ }
            | Self::ChangesTooLarge
            | Self::ColumnTooLarge
            | Self::CountOverflow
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
            | Self::DescriptorLimit { files: _, limit: _ } => ErrorKind::Exhausted,
            Self::AncestryMismatch
            | Self::BlocksPerFileMismatch { stored: _ }
            | Self::ChainMismatch { genesis: _ }
            | Self::ChainSpecMismatch { input: _, used: _ }
            | Self::CheckpointMismatch { block: _ }
            | Self::ImportedCode { block: _ }
            | Self::ImportedKeys { block: _ }
            | Self::InvalidBlock { hash: _ }
            | Self::InvalidBlocksPerFile
            | Self::InvalidCursor
            | Self::InvalidLimit
            | Self::InvalidPrefix
            | Self::InvalidRange
            | Self::InvalidSource
            | Self::MissingAdmission
            | Self::MissingStore { path: _ }
            | Self::MissingWarpTarget
            | Self::OccupiedPath { path: _ }
            | Self::PruningMismatch { stored: _ }
            | Self::QueryClosed
            | Self::RegisterMetrics(_)
            | Self::StoreBusy
            | Self::UnexpectedState
            | Self::UnknownEntry { block: _ }
            | Self::UnknownIndex { block: _ }
            | Self::UnknownMetadata
            | Self::UnsupportedEntry
            | Self::UnsupportedJustification
            | Self::UnsupportedRequest
            | Self::Unpreparable(_)
            | Self::Unsupported(_)
            | Self::UnfinishedClose { first: _, last: _ }
            | Self::UpgradePending { found: _ } => ErrorKind::Request,
            Self::FileLengthMismatch { file: _ }
            | Self::MalformedFile { file: _ }
            | Self::MissingEntry { name: _ }
            | Self::MissingFile { file: _ }
            | Self::MissingRecord
            | Self::MistypedEntry { name: _ }
            | Self::RecordMismatch
            | Self::StoreEmpty
            | Self::UnexpectedEntry { name: _ }
            | Self::UnsupportedArtifactVersion { artifact: _, found: _, expected: _ }
            | Self::UnsupportedDerivedTable { name: _ }
            | Self::UnsupportedFlatLayout { found: _ }
            | Self::UnsupportedFlatRevision { found: _ }
            | Self::UnsupportedPruning
            | Self::UnsupportedVersion { found: _, opens: _ }
            | Self::ReadOnly => ErrorKind::Damaged,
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
            | Self::InexactBlock { block: _ }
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
            | Self::NonCanonicalValue
            | Self::ParentMismatch { block: _ }
            | Self::ParseChainSpec(_)
            | Self::ProofRangeMismatch
            | Self::ReadMetadata(_)
            | Self::TimeOverflow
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
            | Self::MissingTimeCode { first: _, last: _ }
            | Self::TimeInversion { block: _ }
            | Self::MissingSlot { block: _ }
            | Self::MissingDuration { block: _, hash: _, conflict: _ }
            | Self::MissingHistory { block: _ }
            | Self::MissingMetadata { block: _ }
            | Self::MissingParentState { block: _ }
            | Self::UnclosedHistory { last: _ }
            | Self::UnknownBlock { hash: _ }
            | Self::UnknownCode { hash: _ }
            | Self::UnknownJustification { block: _ }
            | Self::FillingIndex { mark: _, block: _ } => ErrorKind::Unavailable,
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
            | Self::ProgressClosed(_) => {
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
            Self::AccessDatabase(error)
                if matches!(
                    error.as_ref(),
                    redb::Error::Io(_)
                        | redb::Error::PreviousIo
                        | redb::Error::Corrupted(_)
                        | redb::Error::LockPoisoned(_)
                )
        )
    }

    /// The failure inside a contextual error, or this failure if it wraps no other.
    pub(crate) fn innermost(&self) -> &Self {
        let mut error = self;
        while let Self::ExecutionEntry { path: _, cause: inner }
        | Self::InvalidIndexInput { block: _, input: _, cause: inner }
        | Self::ProgressClosed(inner) = error
        {
            error = inner;
        }
        error
    }

    /// Writes the failure's fact without the store-wide remedy `Display` appends for irreparable
    /// damage or a newer format.
    #[expect(clippy::too_many_lines, reason = "one arm per variant of StoreError")]
    pub fn fmt_fact(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccessDatabase(source) => out.write_str(if layout(source) {
                "database table has another store layout"
            } else {
                "the database refused the operation"
            }),
            Self::AccessPath { path, source: _ } => {
                write!(out, "the file system refused {}", path.display())
            }
            Self::AncestryMismatch => {
                out.write_str("authenticated ancestry changed while it was recorded")
            }
            Self::AuthoritySetExpired { block, set } => {
                write!(out, "crossed to set {set} at block {block}; the next start continues")
            }
            Self::AuthoritySetMismatch { block } => {
                write!(out, "authority set at block {block} differs from the one declared")
            }
            Self::AuthoritySetOverflow => out.write_str("authority set id overflows"),
            Self::BindingMismatch => out.write_str("kept file declaration differs from its catalogue record"),
            Self::BlockHashMismatch { block, found } => {
                write!(
                    out,
                    "block {block} has hash {found:#x}, not the one the configured hard fork names; correct the hard fork, or sync this chain into a new base path"
                )
            }
            Self::BranchBelowCommitted(branch) => fmt::Display::fmt(branch, out),
            Self::BlockNumberOverflow => out.write_str("block number overflows"),
            Self::BlockTooLarge { block, bound } => {
                write!(out, "the rows received for block {block} pass the replay bound of {bound} bytes")
            }
            Self::BlocksPerFileMismatch { stored } => {
                write!(
                    out,
                    "store keeps files of {stored} blocks; declare blocksPerFile {stored} in the chain spec's shukuzo section, or omit it"
                )
            }
            Self::BuildBatch(_) => out.write_str("Arrow batch does not build"),
            Self::CallClient(_) => out.write_str("blockchain call failed"),
            Self::CallRuntime(_) => out.write_str("runtime call failed"),
            Self::CatalogueMismatch => out.write_str("captured catalogue changed before the write"),
            Self::ChainMismatch { genesis } => write!(
                out,
                "store holds the chain with genesis {genesis:#x}; use the chain spec it was created with, or another store directory"
            ),
            Self::ChainSpecMismatch { input, used } => write!(
                out,
                "chain spec changes {input}, which this store has used through block {used}; restore it, or sync the chain into another store directory"
            ),
            Self::ChangesMismatch => {
                out.write_str("storage changes differ from those their root was checked with")
            }
            Self::ChangesTooLarge => out.write_str("encoded changes exceed 32-bit offsets"),
            Self::CheckpointMismatch { block } => write!(
                out,
                "the warp sync checkpoint at block {block} contradicts the stored canonical chain; pass the checkpoint this store was synced with, or sync into a new base path"
            ),
            Self::ChecksumMismatch => out.write_str("kept file region does not match its checksum"),
            Self::ChildRootMismatch => {
                out.write_str("child trie rebuilds to another root than the main state names")
            }
            Self::ColumnTooLarge => out.write_str("binary column exceeds 32-bit offsets"),
            Self::Compress(_) => out.write_str("zstd frame does not compress"),
            Self::CountOverflow => out.write_str("count overflows"),
            Self::CreateRuntime(_) => out.write_str("runtime code does not compile"),
            Self::DatabaseEmpty => out.write_str("database file is empty"),
            Self::Decode(_) => out.write_str("SCALE bytes do not decode"),
            Self::Decompress(_) => out.write_str("runtime code does not decompress"),
            Self::DescriptorLimit { files, limit } => {
                let beside = crate::store::DESCRIPTORS_BESIDE_FILES;
                let needed = files.saturating_add(beside);
                write!(
                    out,
                    "the store's {files} history files and {beside} other descriptors need \
                     {needed} open files, above the hard open-file limit of {limit}; the hard \
                     limit must be raised to at least {needed}"
                )
            }
            Self::DuplicateCheckpoint => {
                out.write_str("hard forks restate the warp sync checkpoint's block")
            }
            Self::DuplicateCodeSubstitute { block } => {
                write!(out, "more than one code substitute starts at block {block}")
            }
            Self::DuplicateScratch { block } => write!(
                out,
                "two execution checkpoints record end block {block}"
            ),
            Self::DuplicateSpecVersion { version } => {
                write!(out, "more than one runtime has spec_version {version}")
            }
            Self::MissingEventDeclaration => out.write_str("the runtime does not declare a unique event record"),
            Self::ExecutionEntry { path, cause: _ } => {
                write!(out, "execution entry {} is refused", path.display())
            }
            Self::ExtrinsicsRootMismatch { block, found } => {
                write!(out, "extrinsics root at block {block} is {found:#x}, another than its header's")
            }
            Self::FileLengthMismatch { file } => write!(out, "kept file {} has another length than catalogued", file.name()),
            Self::FillingIndex { mark, block } => write!(
                out,
                "the node is still filling index files from block {mark} and this lookup reads block {block}; run the node until its fill passes that block, then read again"
            ),
            Self::GenesisMismatch { found } => {
                write!(out, "genesis {found:#x} differs from the chain's")
            }
            Self::ImportedCode { block } => {
                write!(out, "the state import of block {block} holds another :code than its state")
            }
            Self::ImportedKeys { block } => {
                write!(out, "the state import of block {block} holds keys besides :code")
            }
            Self::InexactBlock { block } => {
                write!(out, "block {block}'s received rows are not its state difference")
            }
            Self::InsufficientMemory => out.write_str("memory budget refused the request"),
            Self::MemoryAdmission(_) => out.write_str("caller refused a memory reservation"),
            Self::InvalidArrays(_) => out.write_str("Arrow values do not encode as SCALE"),
            Self::InvalidAuthorities => out.write_str("authority list is absent, empty or invalid"),
            Self::InvalidAuthorityChanges => out.write_str("authority set changes overlap"),
            Self::InvalidBlock { hash } => {
                write!(out, "block {hash:#x} conflicts with the store's chain")
            }
            Self::InvalidBlocksPerFile => {
                out.write_str("blocks per file is not a multiple of the segment length")
            }
            Self::InvalidCheckpoint => out.write_str("warp sync checkpoint is invalid"),
            Self::InvalidChildRoot => out.write_str("child root is not a 32-byte hash"),
            Self::InvalidCodeSubstitute => out.write_str("code substitute block number is invalid"),
            Self::InvalidColumns => out.write_str("batch columns differ from the decoder's"),
            Self::InvalidCursor => out.write_str("cursor is read out of order"),
            Self::InvalidExtent => out.write_str("kept file extent lies outside its bounds"),
            Self::InvalidExtrinsic(_) => out.write_str("extrinsic does not decode"),
            Self::InvalidIndexDomain(cause) => fmt::Display::fmt(cause, out),
            Self::InvalidHardForks => out.write_str("configured hard forks are invalid"),
            Self::InvalidHeaderPath => out.write_str("header path is not contiguous"),
            Self::InvalidLimit => out.write_str("limit is zero"),
            Self::InvalidMerkle(_) => out.write_str("merkle values do not verify"),
            Self::InvalidOrder => out.write_str("keys or rows are out of order"),
            Self::InvalidPrefix => out.write_str("key or prefix lies outside its storage entry"),
            Self::InvalidProof => out.write_str("proof does not verify"),
            Self::InvalidRange => out.write_str("range is empty or outside the operation"),
            Self::InvalidScale(_) => out.write_str("SCALE value does not decode"),
            Self::InvalidSchema(_) => out.write_str("portable schema is invalid"),
            Self::InvalidSource => out.write_str("source does not serve the read"),
            Self::InvalidSs58Format => {
                out.write_str("SS58 format is not a non-reserved 14-bit integer")
            }
            Self::InvalidStorageKey(_) => out.write_str("storage key does not encode"),
            Self::InvalidTag => out.write_str("tag names no kind this release reads"),
            Self::InvalidValue(_) => out.write_str("SCALE value does not decode into Arrow"),
            Self::InvalidIndexInput { block, input, cause } => {
                write!(out, "{input} at block {block} cannot be indexed because {cause}")?;
                let mut source = error::Error::source(cause.as_ref());
                while let Some(inner) = source {
                    write!(out, " ({inner})")?;
                    source = inner.source();
                }
                Ok(())
            }
            Self::KeyTooLong => out.write_str("key exceeds its encoded length"),
            Self::MalformedBody => out.write_str("block body does not decode"),
            Self::MalformedCheckpoint { path, cause } => {
                write!(out, "execution checkpoint {} is damaged: ", path.display())?;
                cause.fmt_fact(out)?;
                out.write_str("; the next start discards and recomputes it")
            }
            Self::MalformedFile { file } => write!(out, "kept file {} holds bytes other than the store wrote", file.name()),
            Self::MalformedFrame => out.write_str("zstd frame header is refused"),
            Self::MalformedPage => out.write_str("kept page or row does not decode"),
            Self::MalformedRecord => out.write_str("database record does not decode"),
            Self::MalformedScratch => out.write_str(
                "execution checkpoint records are missing, malformed or inconsistent",
            ),
            Self::MalformedTrie => out.write_str("trie holds a value at an incomplete key"),
            Self::MissingAdmission => out.write_str("read lacks its memory admission"),
            Self::MissingAncestry => out.write_str("no authenticated ancestry is kept"),
            Self::MissingAuthoritySet => {
                out.write_str("no authority set is kept below the warp target")
            }
            Self::MissingBody { block } => write!(out, "no body is kept at block {block}"),
            Self::MissingChildRoot => out.write_str("child trie has no root in the main state"),
            Self::MissingCode { block } => write!(out, "no runtime code is kept at block {block}"),
            Self::MissingCodeEntry { block } => {
                write!(out, "state at block {block} has no :code value")
            }
            Self::MissingEpoch => out.write_str("genesis carries no BABE epoch"),
            Self::MissingFile { file } => write!(out, "kept file {} is absent", file.name()),
            Self::MissingHardFork { block } => write!(
                out,
                "#{} forces a GRANDPA authority change, which this Shukuzo lacks; a newer Shukuzo declares it",
                crate::store::unsupported::grouped(*block)
            ),
            Self::MissingHead => out.write_str("store holds no head"),
            Self::MissingDuration { block, hash, conflict } => {
                write!(out, "at block {block} code {hash:#x} ")?;
                match conflict.as_deref() {
                    Some((aura, babe)) => write!(out, "declared slot durations {aura} (Aura) and {babe} (BABE)"),
                    None => out.write_str("has no usable slot duration (none)"),
                }
            }
            Self::MissingTimeCode { first, last } => write!(out, "no runtime code for blocks {first}..={last}"),
            Self::TimeInversion { block } => write!(out, "slot start at block {block} precedes block {}", block - 1),
            Self::MissingSlot { block } => write!(out, "no consensus slot at block {block}"),
            Self::MissingHeader { block } => write!(out, "no header is kept at block {block}"),
            Self::MissingHistory { block } => write!(
                out,
                "no history is kept at block {block}; `shukuzo status` names the history this store keeps"
            ),
            Self::MissingJustification { block } => {
                write!(out, "block {block} has no justification")
            }
            Self::MissingMetadata { block } => {
                write!(out, "no storage metadata is kept at block {block}")
            }
            Self::MissingNode { hash } => write!(out, "trie node {hash:#x} is absent"),
            Self::MissingParentState { block } => {
                write!(out, "no state of block {block}'s parent is kept")
            }
            Self::MissingRecord => out.write_str("database lacks a record"),
            Self::MissingRegion => out.write_str("kept file lacks its catalogued region"),
            Self::MissingSegment { block } => {
                write!(out, "key index names the segment at {block}, which is not held")
            }
            Self::MissingStore { path } => write!(
                out,
                "no store at {}; pass the --base-path and --chain the node runs with",
                path.display()
            ),
            Self::MissingVersion { block } => {
                write!(out, "key index place holds no version at or before block {block}")
            }
            Self::MissingWarpTarget => out.write_str("no warp target is set"),
            Self::MissingWorker => out.write_str("a worker the node cannot run without failed"),
            Self::NonCanonicalValue => {
                out.write_str("value is stored hashed below the SDK's threshold")
            }
            Self::UnsupportedPruning => out.write_str("the store's pruning record is not one this binary reads"),
            Self::OccupiedPath { path } => write!(
                out,
                "{} is taken; a new store needs an absent path or an empty directory",
                path.display()
            ),
            Self::OrdinalOverflow => out.write_str("revision or ordinal overflows"),
            Self::OutOfMemory => out.write_str("allocator refused the request"),
            Self::ParentMismatch { block } => {
                write!(out, "block {block} does not extend the block it must follow")
            }
            Self::ParseChainSpec(_) => out.write_str("chain spec does not parse"),
            Self::ProgressClosed(_) => out.write_str("the store's progress ended by its own failure"),
            Self::ProofRangeMismatch => out.write_str("proof does not cover its block range"),
            Self::PruningMismatch { stored: None } => out.write_str(
                "store keeps every state; omit --state-pruning or give --state-pruning archive-canonical",
            ),
            Self::PruningMismatch { stored: Some(stored) } => write!(
                out,
                "store keeps the states of the last {stored} blocks; omit --state-pruning or give it a number of blocks"
            ),
            Self::QueryClosed => out.write_str("query was cancelled"),
            Self::Read(_) => out.write_str("file read failed"),
            Self::ReadMetadata(_) => out.write_str("runtime metadata does not describe its storage"),
            Self::ReadOnly => out.write_str("the store lacks a record this read needs, which only the node writes"),
            Self::ReadState => out.write_str("state read failed"),
            Self::RebuiltRootMismatch { block, roots } => write!(
                out,
                "the head state at block {block} disagrees with its records: its rows build the root \
                 {:#x}, its records name {:#x}; the history files are intact; restore the store \
                 from a backup or sync into a new base path",
                roots.1, roots.0
            ),
            Self::RecordMismatch => out.write_str("database records disagree"),
            Self::RegisterMetrics(_) => out.write_str("metric is not registered"),
            Self::SizeOverflow => out.write_str("size overflows"),
            Self::TimeOverflow => out.write_str("the slot start exceeds the timestamp range"),
            Self::SlotOverflow => out.write_str("epoch end slot overflows"),
            Self::StateRootMismatch { block, found } => {
                write!(out, "state root at block {block} is {found:#x}, another than its header's")
            }
            Self::StoreBusy => out.write_str(
                "another Shukuzo process has this store open; stop it, or query it through its Flight SQL URI",
            ),
            Self::StoreClosed { cause } => write!(out, "the node is stopping: {cause}"),
            Self::StoreEmpty => out.write_str("store database is empty"),
            Self::TooManyBlocks => out.write_str("too many finalized blocks"),
            Self::TooManyExtrinsics => out.write_str("too many extrinsics"),
            Self::TooManyRows => out.write_str("row limit exhausted"),
            Self::TooManySiblingBlocks { number } => {
                write!(out, "too many sibling blocks at #{number}")
            }
            Self::TooManyUnfinalizedBlocks => {
                out.write_str("too many blocks held before the store's first state")
            }
            Self::TrainDictionary(_) => out.write_str("zstd dictionary does not train"),
            Self::TrieTooDeep => write!(
                out,
                "a trie of the state holds a key below more than {} branches",
                crate::nodes::head::MAX_LEVELS
            ),
            Self::UnclosedHistory { last } => write!(
                out,
                "an interval proof can end at block {last} at the latest: later blocks are in the file range still open, and become provable once the store writes it"
            ),
            Self::UnexpectedBytes => out.write_str("bytes follow the value"),
            Self::UnexpectedEnd => out.write_str("record ends inside a value"),
            Self::MissingEntry { name } => {
                write!(out, "the store lacks {name}, which its format names")
            }
            Self::MistypedEntry { name } => {
                write!(out, "the store holds {name} with another type than its format declares")
            }
            Self::UnexpectedEntry { name } => {
                write!(out, "the store holds {name}, which its format does not declare")
            }
            Self::UnexpectedKey => out.write_str("key lies outside its entry"),
            Self::UnexpectedState => out.write_str("state is unexpected"),
            Self::UnfinishedClose { first, last } => write!(
                out,
                "the node stopped while closing blocks {first} to {last}; start this binary's node once and it finishes the close"
            ),
            Self::UnknownBlock { hash } => write!(out, "block {hash:#x} is unknown"),
            Self::UnknownCode { hash } => write!(out, "runtime code {hash:#x} is not kept"),
            Self::UnknownEntry { block } => {
                write!(out, "storage entry is not declared at block {block}")
            }
            Self::UnknownIndex { block } => write!(out, "index is not a candidate at block {block}"),
            Self::UnknownJustification { block } => {
                write!(out, "no justification of block {block} is kept")
            }
            Self::UnknownMetadata => out.write_str("metadata is not recorded with portable types"),
            Self::UnknownType { id } => write!(out, "metadata type {id} does not exist"),
            Self::Unpreparable(code) => crate::store::lacking(out, code),
            Self::Unsupported(unsupported) => fmt::Display::fmt(unsupported, out),
            Self::UnsupportedChange => out.write_str("the SDK's trie cannot write the change"),
            Self::UnsupportedEntry => out.write_str("entry requires another commitment route"),
            Self::UnsupportedGenesis => out.write_str(
                "the chain spec's genesis is not raw; pass the chain's raw spec (its node's `build-spec --raw`)",
            ),
            Self::UnsupportedHardFork => out.write_str("hard forks with last_finalized are unsupported"),
            Self::UnsupportedJustification => out.write_str("only GRANDPA justifications are kept"),
            Self::UnsupportedMetadata => {
                out.write_str("runtime supplies no supported metadata version")
            }
            Self::UnsupportedArtifactVersion { artifact, found, expected } => match found {
                None => write!(out, "{artifact} records no readable version, expected {expected}"),
                Some(version) => {
                    write!(out, "{artifact} version {version} is not version {expected}, the one this binary opens")
                }
            },
            Self::UnsupportedDerivedTable { name } => write!(
                out,
                "derived table {name} is another version than the one this binary keeps"
            ),
            Self::UnsupportedFlatLayout { found: None } => out.write_str("the state database records no flat row format version"),
            Self::UnsupportedFlatLayout { found: Some(version) } => {
                write!(out, "flat row format version {version} is unsupported")
            }
            Self::UnsupportedFlatRevision { found: None } => out.write_str("the chain database records no flat row derivation version"),
            Self::UnsupportedFlatRevision { found: Some(version) } => {
                write!(out, "flat row derivation version {version} is unsupported")
            }
            Self::UnsupportedProofVersion { version } => {
                write!(out, "proof version {version} is unsupported, expected {}", crate::proof::VERSION)
            }
            Self::UnsupportedEventShape => out.write_str("the outer variant does not wrap one pallet event"),
            Self::UnsupportedRequest => out.write_str("the store serves no such request"),
            Self::UnsupportedVersion { found: None, opens: _ } => {
                out.write_str("the database records no store version")
            }
            Self::UnsupportedVersion { found: Some(version), opens } => {
                write!(out, "store version {version} is not one this binary opens, up to version {opens}")
            }
            Self::UpgradePending { found } => write!(
                out,
                "store version {found} predates this binary's {}; start this binary's node once and it upgrades the store in place",
                crate::format::STORE
            ),
            Self::Write(_) => out.write_str("file write failed"),
        }
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_fact(f)?;
        // reason: a wrapper's text comes before its cause's, which names the action.
        if !core::ptr::eq(self.innermost(), self) {
            return Ok(());
        }
        f.write_str(match self.kind() {
            ErrorKind::Damaged => "; keep it and sync into a new base path",
            ErrorKind::Newer => {
                "; keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it"
            }
            ErrorKind::Unavailable
            | ErrorKind::Request
            | ErrorKind::Source
            | ErrorKind::Exhausted
            | ErrorKind::Backend
            | ErrorKind::Ended => "",
        })
    }
}

impl error::Error for StoreError {
    #[expect(clippy::too_many_lines, reason = "one arm per variant of StoreError")]
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::AccessDatabase(source) => Some(source.as_ref()),
            Self::AccessPath { path: _, source }
            | Self::Read(source)
            | Self::TrainDictionary(source)
            | Self::Write(source) => Some(source),
            Self::BuildBatch(source) => Some(source),
            Self::CallClient(source) => Some(source),
            Self::CallRuntime(source) => Some(source),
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
            Self::ParseChainSpec(source) => Some(source),
            Self::MemoryAdmission(source) => Some(source.as_ref()),
            Self::ExecutionEntry { path: _, cause: source }
            | Self::InvalidIndexInput { block: _, input: _, cause: source }
            | Self::ProgressClosed(source) => Some(source.as_ref()),
            Self::ReadMetadata(source) => Some(source),
            Self::RegisterMetrics(source) => Some(source),
            Self::StoreClosed { cause } => Some(cause),
            // reason: the checkpoint's text carries its cause's fact, without the cause's remedy.
            Self::MalformedCheckpoint { path: _, cause } => error::Error::source(cause.as_ref()),
            Self::AncestryMismatch
            | Self::Unpreparable(_)
            | Self::Unsupported(_)
            | Self::AuthoritySetExpired { block: _, set: _ }
            | Self::AuthoritySetMismatch { block: _ }
            | Self::AuthoritySetOverflow
            | Self::BindingMismatch
            | Self::BlockHashMismatch { block: _, found: _ }
            | Self::BlockNumberOverflow
            | Self::BlockTooLarge { block: _, bound: _ }
            | Self::BlocksPerFileMismatch { stored: _ }
            | Self::BranchBelowCommitted(_)
            | Self::CatalogueMismatch
            | Self::ChainMismatch { genesis: _ }
            | Self::ChainSpecMismatch { input: _, used: _ }
            | Self::ChangesMismatch
            | Self::ChangesTooLarge
            | Self::CheckpointMismatch { block: _ }
            | Self::ChecksumMismatch
            | Self::ChildRootMismatch
            | Self::ColumnTooLarge
            | Self::Compress(_)
            | Self::CountOverflow
            | Self::DatabaseEmpty
            | Self::DescriptorLimit { files: _, limit: _ }
            | Self::DuplicateCheckpoint
            | Self::DuplicateCodeSubstitute { block: _ }
            | Self::DuplicateScratch { block: _ }
            | Self::DuplicateSpecVersion { version: _ }
            | Self::MissingEventDeclaration
            | Self::ExtrinsicsRootMismatch { block: _, found: _ }
            | Self::FileLengthMismatch { file: _ }
            | Self::GenesisMismatch { found: _ }
            | Self::ImportedCode { block: _ }
            | Self::ImportedKeys { block: _ }
            | Self::InexactBlock { block: _ }
            | Self::InsufficientMemory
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
            | Self::MissingTimeCode { first: _, last: _ }
            | Self::TimeInversion { block: _ }
            | Self::MissingSlot { block: _ }
            | Self::MissingDuration { block: _, hash: _, conflict: _ }
            | Self::MissingHistory { block: _ }
            | Self::MissingJustification { block: _ }
            | Self::MissingMetadata { block: _ }
            | Self::MissingNode { hash: _ }
            | Self::MissingParentState { block: _ }
            | Self::MissingRecord
            | Self::MissingRegion
            | Self::MissingSegment { block: _ }
            | Self::MissingStore { path: _ }
            | Self::MissingVersion { block: _ }
            | Self::MissingWarpTarget
            | Self::MissingWorker
            | Self::NonCanonicalValue
            | Self::OccupiedPath { path: _ }
            | Self::OrdinalOverflow
            | Self::OutOfMemory
            | Self::ParentMismatch { block: _ }
            | Self::ProofRangeMismatch
            | Self::PruningMismatch { stored: _ }
            | Self::QueryClosed
            | Self::ReadState
            | Self::RebuiltRootMismatch { block: _, roots: _ }
            | Self::RecordMismatch
            | Self::SizeOverflow
            | Self::TimeOverflow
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
            | Self::UnclosedHistory { last: _ }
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
            | Self::FillingIndex { mark: _, block: _ }
            | Self::ReadOnly
            | Self::UnfinishedClose { first: _, last: _ }
            | Self::UpgradePending { found: _ } => None,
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

/// Wraps an operating-system refusal on `path`.
pub(crate) fn access(path: &Path) -> impl FnOnce(io::Error) -> StoreError {
    move |source| StoreError::AccessPath { path: PathBuf::from(path), source }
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

// plainstyle-allow(error-from): redb sub-errors widen losslessly into its single error enum.
impl From<redb::StorageError> for StoreError {
    fn from(source: redb::StorageError) -> Self {
        Self::AccessDatabase(Box::new(redb::Error::from(source)))
    }
}

// plainstyle-allow(error-from): redb sub-errors widen losslessly into its single error enum.
impl From<redb::TableError> for StoreError {
    fn from(source: redb::TableError) -> Self {
        Self::AccessDatabase(Box::new(redb::Error::from(source)))
    }
}

// plainstyle-allow(error-from): redb sub-errors widen losslessly into its single error enum.
impl From<redb::TransactionError> for StoreError {
    fn from(source: redb::TransactionError) -> Self {
        Self::AccessDatabase(Box::new(redb::Error::from(source)))
    }
}

// plainstyle-allow(error-from): redb sub-errors widen losslessly into its single error enum.
impl From<redb::CommitError> for StoreError {
    fn from(source: redb::CommitError) -> Self {
        Self::AccessDatabase(Box::new(redb::Error::from(source)))
    }
}

// plainstyle-allow(error-from): redb sub-errors widen losslessly into its single error enum.
impl From<redb::DatabaseError> for StoreError {
    fn from(source: redb::DatabaseError) -> Self {
        Self::AccessDatabase(Box::new(redb::Error::from(source)))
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

/// Whether a table refused to open because it has another layout than this binary declares.
const fn layout(source: &redb::Error) -> bool {
    matches!(
        source,
        redb::Error::TableTypeMismatch { table: _, key: _, value: _ }
            | redb::Error::TypeDefinitionChanged { name: _, alignment: _, width: _ }
    )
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
