pub(crate) mod backend;
pub(crate) mod diff;
pub(crate) mod flat;
pub(crate) mod held;
pub(crate) mod index;
pub(crate) mod kept;
pub(crate) mod tries;
pub(crate) mod versions;

use core::ops::{Bound, ControlFlow, RangeInclusive};
use std::borrow::Cow;
use std::sync::{Arc, OnceLock};

use hash_db::Prefix;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{self, Element, Entry, Key, MerkleValues, StorageBytes};
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{DefaultError, StorageKey, StorageValue, TrieBackend, TrieBackendBuilder};
use sp_storage::{ChildInfo, StateVersion};
use substrate_prometheus_endpoint::Histogram;
use substrate_prometheus_endpoint::prometheus::HistogramTimer;
use thread_local::ThreadLocal;
use trie_db::DBValue;

use crate::chain::Chain;
use crate::changes::Changes;
use crate::code::{self, Selection};
use crate::nodes::SharedCache;
use crate::nodes::head::Source as _;
use crate::state::diff::TransitionKeys;
use crate::state::held::{Branch, HeldBlocks};
use crate::store::{Core, Reconstructed};
use crate::unfinalized::{Materialized, MerkleDelta};
use crate::{StoreError, block, runtime};

/// The redb tuple codec and type stamp of stored Merkle bytes.
#[derive(Debug)]
pub(crate) struct MerkleBytes;

impl redb::Value for MerkleBytes {
    type SelfType<'bytes>
        = StorageBytes<&'bytes [u8]>
    where
        Self: 'bytes;
    type AsBytes<'datum>
        = Vec<u8>
    where
        Self: 'datum;

    fn fixed_width() -> Option<usize> {
        <(bool, &'static [u8]) as redb::Value>::fixed_width()
    }

    fn from_bytes<'bytes>(data: &'bytes [u8]) -> StorageBytes<&'bytes [u8]>
    where
        Self: 'bytes,
    {
        let (hashed, bytes) = <(bool, &'static [u8]) as redb::Value>::from_bytes(data);
        StorageBytes { hashed, bytes }
    }

    fn as_bytes<'value, 'bytes: 'value>(value: &'value StorageBytes<&'bytes [u8]>) -> Vec<u8>
    where
        Self: 'bytes,
    {
        <(bool, &'static [u8]) as redb::Value>::as_bytes(&(value.hashed, value.bytes))
    }

    fn type_name() -> redb::TypeName {
        <(bool, &'static [u8]) as redb::Value>::type_name()
    }
}

/// A finalized block's captured facts: the store with the publication they were captured from and
/// the hold of whose read the state serves, the block, its header's state root and its held merkle
/// values. A bootstrap supplies the code identity it verified before committing its transaction.
pub(crate) struct FinalizedView {
    pub core: Arc<Core>,
    pub published: Arc<crate::store::Committed>,
    pub hold: Option<crate::store::Hold>,
    pub at: Option<block::Key>,
    pub root: H256,
    pub merkle: Option<MerkleValues>,
    #[expect(
        clippy::option_option,
        reason = "the outer option says whether the bootstrap resolved the identity, which the chain may hold as deleted; it seeds the `OnceLock<Option<H256>>` of the state"
    )]
    pub code: Option<Option<H256>>,
}
/// An owned row of a trie, with its value.
pub(crate) type StoragePair = Result<(StorageKey, StorageBytes<StorageValue>), StoreError>;
/// A slot as a position in the slot list.
fn widen(slot: u32) -> usize {
    usize::try_from(slot).expect("a slot fits in a pointer width")
}

cfg_select! {
    test => {
        /// The pause stimulus set by overlay race tests.
        type OverlayPause = parking_lot::Mutex<Option<tests::Pause>>;
    }
    _ => {
        /// Nothing: production pauses nothing.
        type OverlayPause = ();
    }
}

/// The store's held blocks, as the point the tests pause their reads at.
#[derive(Default)]
pub(crate) struct NonCanonicalOverlay {
    /// The pause stimulus, which the overlay race tests set.
    pause: OverlayPause,
}

/// The points of a retirement and of the reads that race it, at which a test pauses one side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OverlayEvent {
    /// The drain took the payload after publishing the new base.
    Taken,
    /// The writer published a tree update that displaced a block with state.
    #[cfg(test)]
    Displaced,
    /// A captured State is about to look up a key or node through its selected sources.
    Classified,
}

impl NonCanonicalOverlay {
    /// Runs the pause stimulus a test set for `point`.
    pub(crate) fn pause(&self, point: OverlayEvent) {
        cfg_select! {
            test => tests::pause(&self.pause, point),
            _ => {
                let _ = (&self.pause, point);
            }
        }
    }

    /// Runs the displacement pause stimulus when any displaced block held state.
    pub(crate) fn displaced(&self, left: &[Arc<crate::unfinalized::Imported>]) {
        cfg_select! {
            test => tests::displaced(&self.pause, left),
            _ => {
                let _ = (&self.pause, left);
            }
        }
    }
}

/// A held block's payload until the drain releases it, and the tries of its state.
struct OverlayEntry {
    number: u32,
    /// Finds the payload when a previously captured source still owns it after drain.
    #[expect(
        clippy::disallowed_types,
        reason = "the block must not keep its payload alive, and an index into a `Vec` cannot tell whether the allocation is gone"
    )]
    slot: std::sync::Weak<Changes>,
    #[expect(
        clippy::disallowed_types,
        reason = "the finalized commit supplies one result to every reader of this held block"
    )]
    occurrences: OnceLock<crate::import::index::Block>,
    changes: arc_swap::ArcSwapOption<Changes>,
    /// None for a block over a state the store keeps no tries of, which no branch holds.
    head: Option<crate::nodes::head::Head>,
    rows: Arc<NonCanonicalOverlay>,
}

#[derive(Clone)]
pub(crate) struct BlockOverlay(Arc<OverlayEntry>);

/// A fixed lineage's payloads and the blocks owning their tries. Each can outlive the writer.
#[clippy::has_significant_drop]
pub(crate) struct Lineage {
    blocks: Box<[BlockOverlay]>,
    payloads: Box<[Arc<Changes>]>,
}

impl Lineage {
    pub(crate) fn new(blocks: Box<[BlockOverlay]>) -> Self {
        let mut payloads = Vec::with_capacity(blocks.len());
        for block in &blocks {
            // reason: finality and materialization own the supplied payloads; a previous
            // source owns every block carried into its successor.
            let payload = block.0.slot.upgrade().expect("selected transitions own their payloads");
            payloads.push(payload);
        }
        Self { blocks, payloads: payloads.into_boxed_slice() }
    }

    pub(crate) fn overlays(&self) -> &[BlockOverlay] {
        &self.blocks
    }

    /// Restricts the selected generation to the blocks through the capture's end.
    pub(crate) fn through(&self, end: u32, charge: &mut Charge) -> Result<Arc<Self>, StoreError> {
        let count = self.blocks.partition_point(|block| block.number() <= end);
        let mut blocks = Vec::new();
        charge.reserve(&mut blocks, count)?;
        charge
            .grow(count * size_of::<Arc<Changes>>() + size_of::<Self>() + 2 * size_of::<usize>())?;
        blocks.extend(self.blocks.iter().take(count).cloned());
        Ok(Arc::new(Self::new(blocks.into_boxed_slice())))
    }

    pub(crate) fn payloads(&self) -> Vec<Arc<Changes>> {
        Vec::from(&*self.payloads)
    }

    /// The captured payloads in block order.
    pub(crate) fn changes(&self) -> &[Arc<Changes>] {
        &self.payloads
    }
}

impl BlockOverlay {
    /// A block with its payload and the tries of its state.
    pub(crate) fn new(
        rows: Arc<NonCanonicalOverlay>,
        changes: Arc<Changes>,
        head: Option<crate::nodes::head::Head>,
    ) -> Self {
        #[expect(
            clippy::disallowed_types,
            reason = "the cell that the `occurrences` field declares"
        )]
        let occurrences = OnceLock::new();
        Self(Arc::new(OverlayEntry {
            number: changes.number(),
            slot: Arc::downgrade(&changes),
            occurrences,
            changes: arc_swap::ArcSwapOption::from(Some(changes)),
            head,
            rows,
        }))
    }

    pub(crate) fn finalize(&self, rows: crate::import::index::Block) {
        drop(self.0.occurrences.set(rows));
    }

    pub(crate) fn occurrences(&self) -> &crate::import::index::Block {
        self.0.occurrences.get().expect("only committed blocks enter a generation")
    }

    /// The tries of the block's state.
    pub(crate) fn head(&self) -> Option<&crate::nodes::head::Head> {
        self.0.head.as_ref()
    }

    pub(crate) fn number(&self) -> u32 {
        self.0.number
    }

    /// Relinquishes the writer's payload after installing the publication whose DRAINED covers
    /// it. Previously captured lineages keep their payloads.
    pub(crate) fn release(&self) {
        // reason: a block is drained once, while its generation still holds its payload.
        let _changes_guard =
            self.0.changes.swap(None).expect("a drained block keeps its payload until its release");
        self.0.rows.pause(OverlayEvent::Taken);
    }
}

/// The state at one block, served through the SDK trie backend over [`FlatStorage`].
pub struct BlockTrie {
    trie: TrieBackend<FlatStorage, BlakeTwo256>,
    /// Observes the state's lifetime as an imported block's execution, where the client asked
    /// for it to execute one.
    #[expect(dead_code, reason = "the timer records execution time when the state drops")]
    executing: Option<HistogramTimer>,
    computed: Option<Arc<crate::prepare::Results>>,
}

/// A block's captured facts and held unfinalized runs.
///
/// Every read goes through the State's publication. Its transactions, tables and file identities
/// stay alive with this value and the iterators sharing it; the finalized block's merkle values
/// are reconstructed only when a call needs every entry.
pub struct FlatStorage {
    publication: Arc<kept::Publication>,
    at: Option<block::Key>,
    root: H256,
    #[expect(
        clippy::disallowed_types,
        reason = "the first call that needs the merkle values of the base builds them for every reader"
    )]
    merkle: OnceLock<(MerkleValues, Charge)>,
    #[expect(
        clippy::disallowed_types,
        reason = "the first call that needs the code identity resolves it for every reader"
    )]
    code: OnceLock<Option<H256>>,
    /// Concurrent first uses must read the code-identity row only once.
    resolving_code: parking_lot::Mutex<()>,
    /// The held part of the finalized state after `at`.
    branch: Arc<Branch>,
    unfinalized: Option<Arc<LineageHead>>,
    chain: Arc<Chain>,
    cache: Arc<SharedCache>,
    runtimes: Arc<runtime::Cache>,
    reads: crate::metrics::ReadTiming,
    #[expect(
        clippy::disallowed_types,
        reason = "each slot belongs to one reader thread inside ThreadLocal and keeps a nested step's position"
    )]
    cursor: ThreadLocal<core::cell::Cell<Option<Box<ReadCursor>>>>,
}

/// Reusable rows of one captured state. Each iterator owns its inputs independently of this
/// source and every other pass, including across finality, drain, closing and pruning.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug)]
pub struct RowSource {
    state: FlatStorage,
}

#[cfg(any(test, feature = "testing"))]
impl RowSource {
    /// Main-trie or child rows within `bounds`, in key order, with the stored hashing fact.
    /// The returned iterator borrows neither the source nor the supplied bounds or child.
    pub fn rows(
        &self,
        child: Option<&ChildInfo>,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
    ) -> Result<Rows, StoreError> {
        self.state.owned_rows(child, bounds)
    }
}

impl core::fmt::Debug for FlatStorage {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("FlatStorage")
            .field("at", &self.at)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

struct ReadCursor {
    child: Option<ChildInfo>,
    rows: kept::HistoryRows<crate::file::raw::Row>,
    position: Option<kept::PositionedRow<StorageBytes<StorageValue>>>,
}

impl ReadCursor {
    fn at(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Option<&kept::PositionedRow<StorageBytes<StorageValue>>> {
        let row = self.position.as_ref()?;
        if self.child.as_ref() == child && self.rows.position_key(row) == key {
            Some(row)
        } else {
            None
        }
    }

    fn advance<F: FnOnce() -> Result<MerkleValues, StoreError>>(
        &mut self,
        listed: F,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        if let Some(kept::PositionedRow::Ready { key: _, value }) = self.position.take() {
            self.rows.recycle(value.bytes);
        }
        self.position = self.rows.next_position_with(listed).transpose()?;
        Ok(self.position.as_ref().map(|row| Vec::from(self.rows.position_key(row))))
    }
}

/// The fixed lineage over the captured finalized base, shared by this State and its cursors.
struct LineageHead {
    source: Arc<Lineage>,
    /// The held part of the state after `at`.
    branch: Arc<Branch>,
    at: block::Key,
    #[expect(
        clippy::disallowed_types,
        reason = "the first call that needs the merkle values of the lineage builds them for every reader"
    )]
    merkle: OnceLock<MerkleValues>,
    header_root: H256,
    /// The code identity of the top block's state, as its import kept it.
    code: Option<H256>,
}

/// The entries a read of a base lists within `bounds`: `child`'s trie, the one main entry the
/// bounds lie in, or every main entry of the base's merkle values.
pub(crate) fn entries<F: FnOnce() -> Result<MerkleValues, StoreError>>(
    child: Option<&ChildInfo>,
    bounds: &(Bound<&[u8]>, Bound<&[u8]>),
    listed: F,
) -> Result<kept::Entries, StoreError> {
    Ok(match child {
        Some(child) => kept::Entries::Child(child.clone()),
        None => match kept::within_entry(bounds) {
            Some(entry) => kept::Entries::Single(match entry {
                Key::Prefix(prefix) => Key::Prefix(prefix),
                Key::Short(short) => Key::Short(Box::<[u8]>::from(short)),
                Key::ChildRoots => Key::ChildRoots,
            }),
            None => kept::Entries::Listed(listed()?),
        },
    })
}

// reason: the SDK client's backend state is Send + Sync (`sc_client_api::Backend::State`).
const _: fn() = || {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<BlockTrie>();
};

/// The nibbles of an SDK node prefix.
fn nibbles(prefix: &Prefix<'_>) -> usize {
    prefix.0.len() * 2 + usize::from(prefix.1.is_some())
}

pub(crate) fn node_bounds(prefix: &Prefix<'_>) -> (Vec<u8>, Bound<Vec<u8>>) {
    let start = [prefix.0, prefix.1.as_slice()].concat();
    let mut end = start.clone();
    if prefix.1.is_some() {
        // reason: the partial nibble appended its byte above.
        *end.last_mut().expect("a partial nibble appends its byte") |= 0x0F;
    }
    let end = match prefix_end(&end, Vec::from) {
        Some(end) => Bound::Excluded(end),
        None => Bound::Unbounded,
    };
    (start, end)
}

/// The least key above every key with `prefix`, copied into its caller's storage.
/// Empty and all-FF prefixes have no upper bound.
pub(crate) fn prefix_end<'bytes, B: AsMut<[u8]>, F: FnOnce(&'bytes [u8]) -> B>(
    prefix: &'bytes [u8],
    copy: F,
) -> Option<B> {
    let last = prefix.iter().rposition(|byte| *byte != u8::MAX)?;
    let mut end = copy(prefix.get(..=last)?);
    *end.as_mut().last_mut()? += 1;
    Some(end)
}

/// Where a walk toward a key stands after one node: at the node, past the key's subtrie, or at a
/// child the walk goes on to.
enum Descent<'node> {
    Here,
    Absent,
    Child(trie_db::node::NodeHandle<'node>),
}

/// The step of the walk toward the nibbles `partial` left from `node`, which moves `partial` and
/// the count of nibbles walked past the node's own.
fn descend<'node>(
    node: &trie_db::node::Node<'node>,
    partial: &mut trie_db::NibbleSlice<'_>,
    key_nibbles: &mut usize,
) -> Descent<'node> {
    match node {
        trie_db::node::Node::Leaf(slice, _) => {
            if slice.starts_with(partial) {
                Descent::Here
            } else {
                Descent::Absent
            }
        }
        trie_db::node::Node::Extension(slice, next) => {
            let shorter = partial.len() < slice.len();
            if shorter && slice.starts_with(partial) {
                return Descent::Here;
            }
            if shorter || !partial.starts_with(slice) {
                return Descent::Absent;
            }
            *partial = partial.mid(slice.len());
            *key_nibbles += slice.len();
            Descent::Child(*next)
        }
        trie_db::node::Node::Branch(children, _) => {
            if partial.is_empty() {
                return Descent::Here;
            }
            let Some(Some(next)) = children.get(usize::from(partial.at(0))).copied() else {
                return Descent::Absent;
            };
            *partial = partial.mid(1);
            *key_nibbles += 1;
            Descent::Child(next)
        }
        trie_db::node::Node::NibbledBranch(slice, children, _) => {
            let shorter = partial.len() < slice.len();
            if shorter && slice.starts_with(partial) {
                return Descent::Here;
            }
            if shorter || !partial.starts_with(slice) {
                return Descent::Absent;
            }
            if partial.len() == slice.len() {
                return Descent::Here;
            }
            let Some(Some(next)) = children.get(usize::from(partial.at(slice.len()))).copied()
            else {
                return Descent::Absent;
            };
            *partial = partial.mid(slice.len() + 1);
            *key_nibbles += slice.len() + 1;
            Descent::Child(next)
        }
        trie_db::node::Node::Empty => Descent::Absent,
    }
}

pub(crate) fn successor(
    previous: &MerkleValues,
    rows: MerkleDelta,
) -> Result<MerkleValues, StoreError> {
    Ok(previous.apply(rows, |key, _| key.len() * 2)?)
}

/// Whether `version` keeps a value of `length` bytes out of its trie node, hashed, as trie-db's
/// layout of that version stores it.
pub(crate) fn hashed(version: StateVersion, length: usize) -> bool {
    version.state_value_threshold().is_some_and(|threshold| {
        length >= usize::try_from(threshold).expect("a threshold fits in a pointer width")
    })
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the backend's reads over the SDK's `Backend` are in `state/backend.rs`"
)]
impl BlockTrie {
    pub(crate) fn over(flat: FlatStorage) -> Self {
        let root = match &flat.unfinalized {
            Some(applied) => applied.header_root,
            None => flat.root,
        };
        Self { trie: TrieBackendBuilder::new(flat, root).build(), executing: None, computed: None }
    }

    /// The state after the finalized block `at`, whose header commits to `root`, under the hold
    /// the caller took before loading `published`, which each read answers to. Only a bootstrap
    /// supplies code before its transaction commits; served States resolve it on first use.
    /// A client's state exists only where `published` keeps its block.
    /// Held `merkle` values serve the head.
    pub(crate) fn try_new(
        captured: FinalizedView,
        chain: Arc<Chain>,
        cache: Arc<SharedCache>,
        runtimes: Arc<runtime::Cache>,
        reads: Option<Histogram>,
        charge: &mut Charge,
    ) -> Result<Self, StoreError> {
        let counters = 2 * size_of::<usize>();
        charge.grow(size_of::<kept::Publication>() + counters)?;
        let FinalizedView { core, published, hold, at, root, merkle, code } = captured;
        let serving = match at {
            Some(block::Key { number, hash: _ }) => number,
            None => 0,
        };
        let branch = match at {
            Some(at) if at.number < published.published.drained() => {
                charge.grow(size_of::<Branch>() + size_of::<block::Key>() + 3 * counters)?;
                Arc::new(Branch::drained(Arc::new(at), None))
            }
            Some(at) if at.number == published.published.drained() => {
                Arc::clone(published.published.held.drained())
            }
            Some(at) => Arc::clone(published.branch_at(at.number)),
            None => Arc::clone(published.published.held.drained()),
        };
        #[expect(clippy::disallowed_types, reason = "the cell that the `merkle` field declares")]
        let merkle = match merkle {
            Some(merkle) => OnceLock::from((merkle, Charge::default())),
            None => OnceLock::new(),
        };
        #[expect(clippy::disallowed_types, reason = "the cell that the `code` field declares")]
        let code = match code {
            Some(hash) => OnceLock::from(hash),
            None => OnceLock::new(),
        };
        Ok(Self::over(FlatStorage {
            publication: Arc::new(
                kept::Publication::held(
                    &core,
                    published,
                    hold.map(crate::store::Hold::captured),
                    serving,
                )?
                .charged(charge.budget()),
            ),
            at,
            root,
            merkle,
            code,
            resolving_code: parking_lot::Mutex::new(()),
            branch,
            unfinalized: None,
            chain,
            cache,
            runtimes,
            reads: crate::metrics::ReadTiming::new(reads),
            cursor: ThreadLocal::new(),
        }))
    }

    /// Borrows the requested value directly from the captured layers.
    pub fn read_value<T, F: FnMut(Option<&[u8]>) -> T>(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        mut read: F,
    ) -> Result<T, StoreError> {
        self.flat().resolve(child, key, &mut |value| {
            Ok(read(value.as_ref().map(|value| value.bytes.as_ref())))
        })
    }

    /// Visits consecutive rows from the inclusive lower bound until the prefix ends or the reader stops.
    pub fn visit_rows<F: FnMut(&[u8], &[u8]) -> ControlFlow<()>>(
        &self,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        start: &[u8],
        charge: &mut Charge,
        mut visit: F,
    ) -> Result<bool, StoreError> {
        let first = prefix.max(start);
        if !first.starts_with(prefix) {
            return Ok(true);
        }
        charge.grow(prefix.len() + child.map(|info| info.storage_key().len()).unwrap_or(0))?;
        let end = prefix_end(prefix, Vec::from);
        let bounds = (
            Bound::Included(first),
            end.as_deref().map(Bound::Excluded).unwrap_or(Bound::Unbounded),
        );
        let flat = self.flat();
        let mut rows = flat.pair_rows(child, &bounds, flat.branch())?;
        // Bound: one live row per step until the upper bound or the reader's frame fills.
        while let Some(result) = rows.with_next(|key, value| Ok(visit(key, value.bytes))) {
            if result?.is_break() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Reads a node at a trie-relative prefix, checking its owner between bounded passes.
    pub fn read_node(
        &self,
        child: Option<&ChildInfo>,
        hash: &H256,
        prefix: &Prefix<'_>,
        charge: &mut Charge,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let flat = self.flat();
        charge
            .grow(4 * prefix.0.len() + child.map(|info| info.storage_key().len()).unwrap_or(0))?;
        if let Some(head) = flat.head() {
            let trie = match child {
                Some(child) => {
                    let Some(trie) = head.children.get(child.storage_key()) else {
                        return Ok(None);
                    };
                    trie
                }
                None => &head.main,
            };
            let held = parking_lot::Mutex::new(charge.split(0));
            let rows = TrieRows { state: flat, child, held: Some(&held) };
            let node = trie.node(hash, prefix, &rows)?;
            charge.absorb(held.into_inner());
            return Ok(node);
        }
        if let Some(value) = flat.cache.read(hash, charge)? {
            return Ok(Some(value));
        }
        let mut workspace = charge.split(0);
        let mut pass = crate::import::Pass::default();
        let mut lengths = (0, 0);
        let result = flat.historical_node(child, hash, prefix, charge, &mut |key, value| {
            pass.row(&workspace, key + value + 1)?;
            if key > lengths.0 || value > lengths.1 {
                lengths = (lengths.0.max(key), lengths.1.max(value));
                workspace.resize(crate::verify::trie_workspace(
                    lengths.0,
                    lengths.1,
                    usize::MAX,
                )?)?;
            }
            Ok(())
        })?;
        // The rebuild workspace includes the returned encoded node until it is sent.
        charge.absorb(workspace);
        Ok(result)
    }

    pub(crate) fn flat(&self) -> &FlatStorage {
        self.trie.backend_storage()
    }

    /// The authenticated header root captured by this state.
    pub fn root(&self) -> &H256 {
        self.trie.root()
    }

    /// The merkle values of this state.
    pub fn merkle(&self) -> Result<&MerkleValues, StoreError> {
        self.flat().merkle()
    }

    /// The version of the selected runtime, including any chain substitute.
    pub fn runtime_version(&self) -> Result<sp_version::RuntimeVersion, StoreError> {
        let flat = self.flat();
        code::version(&flat.chain, &flat.runtimes, flat)
    }

    /// The state and extrinsics-root versions of the next block, with configured substitutes.
    pub fn execution_version(&self) -> Result<(StateVersion, StateVersion), StoreError> {
        let selected = self.code(CallContext::Onchain)?;
        let version = selected.code().version();
        Ok((version.state_version(), version.extrinsics_root_state_version()))
    }

    /// The selected runtime admitted by the SDK under this state's execution settings.
    pub fn execution_code(&self, context: CallContext) -> Result<Selection, StoreError> {
        let flat = self.flat();
        code::execution_code(&flat.chain, &flat.runtimes, flat, context)
    }

    /// The runtime code selected for this state and call context.
    pub fn code(&self, context: CallContext) -> Result<Selection, StoreError> {
        let flat = self.flat();
        code::select(&flat.chain, &flat.runtimes, flat, context)
    }

    /// Prepares the code `identity` that a child's `changes` write over this state.
    pub(crate) fn prepare_written(
        &self,
        changes: &Arc<Changes>,
        identity: &H256,
    ) -> Result<(), StoreError> {
        let flat = self.flat();
        code::prepare_written(&flat.chain, &flat.runtimes, flat, changes, identity)
    }

    /// Prepares the code this state holds, if it holds any.
    pub(crate) fn prepare_code(&self) -> Result<(), StoreError> {
        let flat = self.flat();
        code::prepare_held(&flat.chain, &flat.runtimes, flat)
    }

    /// Whether this parent state supplies a producing runtime proved to lack the Ethereum API.
    pub(crate) fn before_ethereum(&self) -> bool {
        let flat = self.flat();
        code::original(&flat.runtimes, flat).is_ok_and(|((number, _), code)| {
            code::before_ethereum(&flat.chain, &flat.runtimes, number, code)
        })
    }

    /// Ascending value-change candidates on this State's held lineage.
    /// Construction checks semantic transition coverage before yielding; `Break(block)`
    /// identifies its first unknown incoming transition. `Continue(None)` is cancellation.
    /// One interval keeps its captured history sources and logical positions between calls.
    pub fn storage_changes<'read, F: FnMut() -> bool + 'read>(
        &'read self,
        child: Option<&'read ChildInfo>,
        key: &'read [u8],
        blocks: RangeInclusive<u32>,
        cancelled: F,
    ) -> Result<ControlFlow<u32, Option<versions::Versions<'read, F>>>, StoreError> {
        versions::read(self, child.map(ChildInfo::storage_key), key, blocks, cancelled)
    }

    /// Selects transition candidates before reading keys, or reports incomplete transitions.
    /// The caller supplies the actual common ancestor's number, excluded from both paths.
    pub fn transition_keys<'states>(
        &'states self,
        previous: &'states Self,
        ancestor: u32,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<(), Option<TransitionKeys<'states>>>, StoreError> {
        TransitionKeys::try_new(self, previous, ancestor, cancelled)
    }

    pub(crate) const fn computed_mut(&mut self) -> &mut Option<Arc<crate::prepare::Results>> {
        &mut self.computed
    }

    pub(crate) fn executing(self, executing: Option<HistogramTimer>) -> Self {
        Self { trie: self.trie, executing, computed: self.computed }
    }

    /// Consumes this State into a reusable row source without acquiring another publication.
    #[cfg(any(test, feature = "testing"))]
    pub fn into_row_source(self) -> RowSource {
        let mut state = self.trie.into_storage();
        state.cursor.clear();
        RowSource { state }
    }

    /// The state after `blocks` over this state, the last of which `held` holds.
    pub(crate) fn held_above(
        self,
        blocks: &[&Materialized],
        held: &HeldBlocks,
    ) -> Result<Self, StoreError> {
        let top = self.following(blocks)?;
        // reason: a publication holds its base and every block with state that its tree answers.
        let branch = Arc::clone(held.branch(&top).expect("the last block is held"));
        Ok(self.extended(blocks, branch))
    }

    /// The last of `blocks`, or this state's block where there are none, each extending the one
    /// before it and the first extending this state's block.
    fn following(&self, blocks: &[&Materialized]) -> Result<block::Key, StoreError> {
        let mut position = self.flat().position()?;
        for block in blocks {
            let header = &block.header;
            if position.number.checked_add(1) != Some(header.number)
                || header.parent_hash != H256::from(position.hash)
            {
                return Err(StoreError::ParentMismatch { block: header.number });
            }
            position = block::Key { number: header.number, hash: block.hash.0 };
        }
        Ok(position)
    }

    /// The state after `blocks`, whose last block's held part is `branch`. Each was materialized
    /// once at its import over the block before it, so no root is computed again. Their handles
    /// own the tries of every held block this state reads.
    fn extended(self, blocks: &[&Materialized], branch: Arc<Branch>) -> Self {
        let Some(top) = blocks.last() else { return self };
        let mut flat = self.trie.into_storage();
        flat.cursor.clear();
        let prior = flat.unfinalized.take();
        let mut runs = match &prior {
            Some(applied) => Vec::from(&*applied.source.blocks),
            None => Vec::new(),
        };
        runs.extend(blocks.iter().map(|block| block.overlay.clone()));
        #[expect(clippy::disallowed_types, reason = "the cell that the `merkle` field declares")]
        let merkle = OnceLock::new();
        let applied = LineageHead {
            source: Arc::new(Lineage::new(runs.into_boxed_slice())),
            branch,
            at: block::Key { number: top.header.number, hash: top.hash.0 },
            merkle,
            header_root: top.header.state_root,
            code: top.code,
        };
        flat.unfinalized = Some(Arc::new(applied));
        Self::over(flat)
    }
}

/// A state's rows of its main trie or of one child trie, as its tries read them.
pub(crate) struct TrieRows<'state> {
    state: &'state FlatStorage,
    child: Option<&'state ChildInfo>,
    held: Option<&'state parking_lot::Mutex<Charge>>,
}

impl crate::nodes::head::Rows for TrieRows<'_> {
    fn admit(&self, bytes: usize) -> Result<(), StoreError> {
        if let Some(held) = self.held {
            held.lock().grow(bytes)?;
        }
        Ok(())
    }

    fn first(
        &self,
        path: &[u8],
        nibbles: usize,
        after: Option<&[u8]>,
    ) -> Result<Option<(Vec<u8>, crate::nodes::head::Payload)>, StoreError> {
        let (start, end) = crate::nodes::head::bounds(path, nibbles, after);
        let bounds = (start.as_ref().map(Vec::as_slice), end.as_ref().map(Vec::as_slice));
        if crate::store::inverted(&bounds.0, &bounds.1) {
            return Ok(None);
        }
        self.state
            .pair_rows(self.child, &bounds, self.state.branch())?
            .next_payload(|bytes| self.admit(bytes))
            .transpose()
    }

    fn value(&self, key: &[u8]) -> Result<Vec<u8>, StoreError> {
        self.state.with_storage(self.child, key, &mut |value| {
            let value = value.ok_or(StoreError::MissingRecord)?;
            self.admit(value.bytes.len())?;
            Ok(value.bytes.into_owned())
        })
    }

    fn payload(&self, key: &[u8]) -> Result<Option<crate::nodes::head::Payload>, StoreError> {
        self.state.with_storage(self.child, key, &mut |value| {
            Ok(value.as_ref().map(|value| crate::nodes::head::stored(&value.as_slice())))
        })
    }
}

impl crate::nodes::head::Source for FlatStorage {
    type Rows<'source> = TrieRows<'source>;

    fn rows<'source>(&'source self, child: Option<&'source ChildInfo>) -> TrieRows<'source> {
        TrieRows { state: self, child, held: None }
    }
}

impl sp_state_machine::TrieBackendStorage<BlakeTwo256> for FlatStorage {
    fn get(&self, key: &H256, prefix: Prefix<'_>) -> Result<Option<DBValue>, DefaultError> {
        self.node(None, key, &prefix).map_err(|error| shukuzo_core::error::report(&error))
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the backend's reads of the flat state are in `state/backend.rs`"
)]
impl FlatStorage {
    pub(crate) fn closest_merkle_value<
        L: sp_trie::TrieConfiguration<Hash = BlakeTwo256, Codec = sp_trie::NodeCodec<BlakeTwo256>>,
        F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync + ?Sized,
    >(
        transaction: &sp_state_machine::BackendTransaction<BlakeTwo256>,
        read: &F,
        root: &H256,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let mut hash = *root;
        let mut key_nibbles = 0;
        let mut partial = trie_db::NibbleSlice::new(key);
        let mut inline = None;
        // Bound: each branch consumes a key nibble until the path matches or diverges.
        let (encoded, depth) = loop {
            let data = match inline {
                Some(data) => data,
                None => {
                    let nibbles = trie_db::NibbleSlice::new(key);
                    let suffix = nibbles.mid(key_nibbles);
                    let prefix = suffix.left();
                    match transaction.raw(&hash, prefix).filter(|(_, count)| *count > 0_i32) {
                        Some((node, _)) => node.clone(),
                        None => match read(&hash, prefix)? {
                            Some(data) => data,
                            None => {
                                return Err(StoreError::MissingNode { hash });
                            }
                        },
                    }
                }
            };
            let node = <L::Codec as trie_db::NodeCodec>::decode(&data)
                .map_err(|error| StoreError::InvalidMerkle(merkle::MerkleError::Decode(error)))?;
            let next = match descend(&node, &mut partial, &mut key_nibbles) {
                Descent::Here => break (data, key_nibbles),
                Descent::Absent => return Ok(None),
                Descent::Child(next) => next,
            };
            match next {
                trie_db::node::NodeHandle::Hash(next) => {
                    hash = H256::from_slice(next);
                    inline = None;
                }
                trie_db::node::NodeHandle::Inline(next) => inline = Some(Vec::from(next)),
            }
        };
        let (value, _) = merkle::closest_descendant(key, depth, key.len() * 2, &encoded)?;
        Ok(Some(value))
    }

    pub(crate) fn overlay(&self) -> &Arc<NonCanonicalOverlay> {
        &self.core().held
    }

    pub(crate) fn core(&self) -> &Arc<Core> {
        self.publication.core()
    }

    pub(crate) fn position(&self) -> Result<block::Key, StoreError> {
        match &self.unfinalized {
            Some(applied) => Ok(applied.at),
            None => {
                let Some(at) = self.at else { return Err(StoreError::MissingHead) };
                Ok(at)
            }
        }
    }

    /// The held part of this state.
    pub(crate) fn branch(&self) -> &Arc<Branch> {
        match &self.unfinalized {
            Some(applied) => &applied.branch,
            None => &self.branch,
        }
    }

    pub(crate) fn merkle(&self) -> Result<&MerkleValues, StoreError> {
        match &self.unfinalized {
            Some(applied) => {
                if let Some(merkle) = applied.merkle.get() {
                    return Ok(merkle);
                }
                let mut merkle = self.held()?.clone();
                for changes in applied.source.payloads.iter() {
                    merkle = successor(&merkle, changes.merkle_delta())?;
                }
                Ok(applied.merkle.get_or_init(|| merkle))
            }
            None => self.held(),
        }
    }

    /// The captured finalized base and the selected transitions above it.
    pub(crate) fn resolved(&self) -> (Option<u32>, Vec<Arc<Changes>>) {
        let payloads = match &self.unfinalized {
            Some(applied) => applied.source.payloads(),
            None => Vec::new(),
        };
        (self.at.map(|at| at.number), payloads)
    }

    /// The merkle values held without reconstruction: an unfinalized block's or the head's.
    pub(crate) fn held_merkle(&self) -> Option<&MerkleValues> {
        match &self.unfinalized {
            Some(applied) => applied.merkle.get(),
            None => self.merkle.get().map(|(values, _)| values),
        }
    }

    /// The authenticated code identity: a held block's as its import kept it, else the finalized
    /// block's, resolved once through this State's publication.
    pub(crate) fn code_hash(&self) -> Result<Option<H256>, StoreError> {
        match &self.unfinalized {
            Some(held) => Ok(held.code),
            None => self.finalized_code(),
        }
    }

    /// The node at `hash` and `prefix` in `child`, or in the main trie if absent: from this
    /// state's tries where the store keeps them, from drained up, else rebuilt from its rows.
    pub(crate) fn node(
        &self,
        child: Option<&ChildInfo>,
        hash: &H256,
        prefix: &Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        self.overlay().pause(OverlayEvent::Classified);
        let position = match child {
            Some(child) => (
                // reason: the `KeySpacedDBMut` wrapper prepends `child.keyspace()` to each prefix.
                prefix
                    .0
                    .strip_prefix(child.keyspace())
                    .expect("child node prefixes begin with their keyspace"),
                prefix.1,
            ),
            None => *prefix,
        };
        let Some(head) = self.head() else {
            if let Some(value) = self.cache.get(hash) {
                return Ok(Some(value));
            }
            let value = self.historical_node(
                child,
                hash,
                &position,
                &mut Charge::default(),
                &mut |_, _| Ok(()),
            )?;
            return if value.is_none() && child.is_none() {
                self.keyspaced_node(hash, prefix)
            } else {
                Ok(value)
            };
        };
        if let Some(child) = child {
            let Some(trie) = head.children.get(child.storage_key()) else { return Ok(None) };
            return trie.node(hash, &position, &self.rows(Some(child)));
        }
        head.node(self, hash, prefix)
    }

    /// The tries of this state, where the store keeps them: at the drained block and above.
    pub(crate) fn head(&self) -> Option<&crate::nodes::head::Head> {
        match &self.unfinalized {
            Some(applied) => applied.source.overlays().last().and_then(BlockOverlay::head),
            None => self.branch.head(),
        }
    }

    /// The value at `key`: the unfinalized blocks' or the overlay's entry where one holds it,
    /// otherwise the flat row.
    #[expect(
        clippy::same_name_method,
        reason = "readers across the store read a value by this name; the trait's `get` reads a trie node"
    )]
    pub(crate) fn get(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<Option<StorageBytes<StorageValue>>, StoreError> {
        self.with_storage(child, key, &mut |value| {
            Ok(value.map(|value| StorageBytes {
                hashed: value.hashed,
                bytes: value.bytes.into_owned(),
            }))
        })
    }

    /// The root of `child`, `None` where the main trie holds none.
    pub(crate) fn child_root(&self, child: &ChildInfo) -> Result<Option<H256>, StoreError> {
        // reason: a stored child root is the 32-byte root the store computed for it.
        self.with_storage(None, &child.prefixed_storage_key(), &mut |value| {
            Ok(value.map(|value| H256::from_slice(value.bytes.as_ref())))
        })
    }

    /// Borrows the current row where the same reader asks for the key it reached.
    pub(crate) fn with_position<
        T,
        F: FnMut(Option<StorageBytes<Cow<'_, [u8]>>>) -> Result<T, StoreError>,
    >(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: &mut F,
    ) -> Option<Result<T, StoreError>> {
        let slot = self.cursor.get()?;
        let cursor = slot.take()?;
        let answer = Self::positioned(&cursor, child, key, receive);
        if let Some(newer) = slot.replace(Some(cursor)) {
            slot.set(Some(newer));
        }
        answer
    }

    /// The rows of the main trie or of `child` within `bounds`, read through this State's
    /// publication.
    pub(crate) fn owned_rows(
        &self,
        child: Option<&ChildInfo>,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
    ) -> Result<Rows, StoreError> {
        self.rows_of(child, bounds, self.branch())
    }

    /// The layers of this state, or of the finalized state beneath any held chain where `branch`
    /// is that state's, and none before the first block.
    fn layers<'state>(&self, branch: &'state Arc<Branch>) -> Option<kept::Layers<'state>> {
        self.at.map(|at| kept::Layers { block: at.number, branch })
    }

    /// The finalized block's merkle values, reconstructed on first use.
    fn held(&self) -> Result<&MerkleValues, StoreError> {
        if let Some((held, _)) = self.merkle.get() {
            return Ok(held);
        }
        // reason: these are the values of the finalized state at `at`; a held chain's top is not
        // its block.
        let Some(block::Key { number, hash: _ }) = self.at else {
            return Err(StoreError::MissingHead);
        };
        let slot = &self.core().reconstructed;
        let last = slot
            .lock()
            .as_ref()
            .filter(|held| held.number == number && held.root == self.root)
            .map(|held| (held.values.clone(), held.bytes));
        let held = match last {
            Some((values, bytes)) => {
                (values, crate::import::charge(self.publication.budget(), bytes)?)
            }
            None => {
                let held = kept::reconstructed(
                    &self.publication,
                    &self.chain.genesis_hash(),
                    number,
                    &self.root,
                )?;
                *slot.lock() = Some(Reconstructed {
                    bytes: held.1.bytes(),
                    number,
                    root: self.root,
                    values: held.0.clone(),
                });
                held
            }
        };
        Ok(&self.merkle.get_or_init(|| held).0)
    }

    fn finalized_code(&self) -> Result<Option<H256>, StoreError> {
        if let Some(code) = self.code.get() {
            return Ok(*code);
        }
        let _resolving_guard = self.resolving_code.lock();
        if let Some(code) = self.code.get() {
            return Ok(*code);
        }
        let Some(block::Key { number, hash: _ }) = self.at else {
            return Err(StoreError::MissingRecord);
        };
        let code = self.publication.code_hash(number)?;
        Ok(*self.code.get_or_init(|| code))
    }

    /// Rebuilds a node of a state the store keeps no tries of from its own authenticated inputs:
    /// its merkle values and rows.
    fn historical_node<F: FnMut(usize, usize) -> Result<(), StoreError>>(
        &self,
        child: Option<&ChildInfo>,
        hash: &H256,
        prefix: &Prefix<'_>,
        charge: &mut Charge,
        row: &mut F,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        if child.is_some() {
            return self.rebuilt(child, hash, prefix, 0, row);
        }
        let merkle = self.held()?;
        let entry = Entry::of(prefix.0);
        let element = merkle.position(entry.bytes()).and_then(|index| merkle.elements().get(index));
        // reason: trie-db reads a value node under its whole key.
        if let Some(Element::Short { key, hashed: true, value }) = element
            && value.as_ref() == hash.as_bytes()
        {
            return self.layered(self.layers(&self.branch), None, key, &mut |stored| {
                let Some(stored) = stored else { return Ok(None) };
                charge.grow(stored.bytes.len())?;
                Ok(Some(stored.bytes.into_owned()))
            });
        }
        // reason: only prefixes shorter than an entry id, outside the child prefix, name nodes
        // above the elements.
        if let Key::Short(_) = entry {
            if charge.budget().is_some() {
                let count = merkle.elements().len();
                charge.grow(
                    crate::verify::retained(merkle.elements())?
                        + crate::verify::trie_workspace(32, 0, count)?
                        + count * 2 * size_of::<(H256, Vec<u8>, i32)>(),
                )?;
            }
            let nodes = crate::nodes::materialize(merkle, *self.cache.hasher(), charge)?;
            let value = if let Some(bytes) = crate::nodes::get(&nodes, hash) {
                charge.grow(bytes.len())?;
                Some(Vec::from(bytes))
            } else {
                None
            };
            self.cache.consolidate(nodes, charge)?;
            if value.is_some() {
                return Ok(value);
            }
        }
        if let Some(
            element @ (Element::Prefix { id: _, node: _ } | Element::ChildRoots { node: _ }),
        ) = element
            && let Some(value) = self.rebuilt(None, hash, prefix, element.key().len(), row)?
        {
            return Ok(Some(value));
        }
        Ok(None)
    }

    /// The node at `hash` and `prefix` in `child`, or in the main trie if absent, rebuilt from
    /// the rows below `prefix` with their first `base` bytes, their element's key, left out.
    fn rebuilt<F: FnMut(usize, usize) -> Result<(), StoreError>>(
        &self,
        child: Option<&ChildInfo>,
        hash: &H256,
        prefix: &Prefix<'_>,
        base: usize,
        visit: &mut F,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        // reason: a miss names its node's position; only the rows below it rebuild that node.
        let (start, end) = node_bounds(prefix);
        let mut input = self.pair_rows(
            child,
            &(Bound::Included(start.as_slice()), end.as_ref().map(Vec::as_slice)),
            &self.branch,
        )?;
        let rows = core::iter::from_fn(|| input.next_stored(base, visit));
        let depth = nibbles(prefix) - 2 * base;
        Ok(crate::nodes::read::rebuild(hash, depth, rows, Some(&self.cache))?.1)
    }

    /// The node at `hash` and `prefix` in the child trie of whichever SDK keyspace begins
    /// `prefix`, among the children of the finalized state.
    fn keyspaced_node(
        &self,
        hash: &H256,
        prefix: &Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        // reason: the historical reader is forward-only. Each possible SDK keyspace is
        // resolved at this captured block, including children since deleted from the head.
        for length in 0..=prefix.0.len() {
            let Some((keyspace, relative)) = prefix.0.split_at_checked(length) else { break };
            let child = ChildInfo::new_default(keyspace);
            // reason: a stored child root is the 32-byte root the store computed for it.
            let root = self.layered(
                self.layers(&self.branch),
                None,
                &child.prefixed_storage_key(),
                &mut |value| Ok(value.is_some()),
            )?;
            if !root {
                continue;
            }
            if let Some(value) =
                self.rebuilt(Some(&child), hash, &(relative, prefix.1), 0, &mut |_, _| Ok(()))?
            {
                return Ok(Some(value));
            }
        }
        Ok(None)
    }

    fn positioned<T, F: FnMut(Option<StorageBytes<Cow<'_, [u8]>>>) -> Result<T, StoreError>>(
        cursor: &ReadCursor,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: &mut F,
    ) -> Option<Result<T, StoreError>> {
        let flat;
        let value = match cursor.at(child, key)? {
            kept::PositionedRow::Held(place) => cursor.rows.held_value(*place),
            kept::PositionedRow::Flat => match cursor.rows.flat_value() {
                Ok(value) => {
                    flat = value;
                    flat.get()
                }
                Err(error) => return Some(Err(error)),
            },
            kept::PositionedRow::File { key: _, value } => {
                // reason: this cursor reads pairs, whose positions all have values.
                value.as_ref().expect("a pair position has a value").value()
            }
            kept::PositionedRow::Ready { key: _, value } => value.as_slice(),
        };
        let StorageBytes { hashed, bytes } = value;
        Some(receive(Some(StorageBytes { hashed, bytes: Cow::Borrowed(bytes) })))
    }

    fn next_key(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let previous =
            self.cursor.get_or_default().take().filter(|cursor| cursor.at(child, key).is_some());
        if let Some(head) = self.head() {
            return match previous {
                Some(cursor) if cursor.rows.has_live_buffered() => self.advance_cursor(cursor),
                other => self.head_next_key(head, child, key, other),
            };
        }
        match previous {
            Some(cursor) => self.advance_cursor(cursor),
            None => self.open_next_key(child, &(Bound::Excluded(key), Bound::Unbounded)),
        }
    }

    fn head_next_key(
        &self,
        head: &crate::nodes::head::Head,
        child: Option<&ChildInfo>,
        key: &[u8],
        previous: Option<Box<ReadCursor>>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let trie = match child {
            None => &head.main,
            Some(child) => match head.children.get(child.storage_key()) {
                Some(trie) => trie,
                None => return Ok(None),
            },
        };
        let (unresolved, successor) = match trie.next_after(key) {
            None => return Ok(None),
            Some(crate::nodes::head::NextKey::Strict(strict)) => (None, Some(strict)),
            Some(crate::nodes::head::NextKey::UnresolvedLeaf { path, nibbles, successor }) => {
                (if previous.is_none() { Some((path, nibbles)) } else { None }, successor)
            }
        };
        if let Some((path, nibbles)) = unresolved {
            let (from, to) = crate::nodes::head::bounds(&path, nibbles, Some(key));
            let range = (from.as_ref().map(Vec::as_slice), to.as_ref().map(Vec::as_slice));
            if let Some(found) = self.open_next_key(child, &range)? {
                return Ok(Some(found));
            }
        }
        let Some(strict) = successor else { return Ok(None) };
        let lower = match strict {
            crate::nodes::head::NextStrict::Exact(found) => return Ok(Some(found)),
            crate::nodes::head::NextStrict::Leaf(lower) => lower,
        };
        if let Some(cursor) = previous {
            let ReadCursor { child: cursor_child, rows, position } = *cursor;
            let next = rows.continue_at(&lower)?;
            if let Some(continued) = next {
                return self.advance_cursor(Box::new(ReadCursor {
                    child: cursor_child,
                    rows: continued,
                    position,
                }));
            }
        }
        self.open_next_key(child, &(Bound::Included(lower.as_slice()), Bound::Unbounded))
    }

    /// Opens a cursor on `bounds`, selecting `Entries::First` when a main lower bound starts in a
    /// prefix whose upper bound extends past it, and keeps the cursor when it yields a key.
    fn open_next_key(
        &self,
        child: Option<&ChildInfo>,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let entries = match (child, kept::entry_from_bounds(bounds)) {
            (None, Some(Key::Prefix(prefix))) if kept::within_entry(bounds).is_none() => {
                kept::Entries::First(prefix)
            }
            _ => entries(child, bounds, || Ok(self.held()?.clone()))?,
        };
        let rows = self.history_rows(entries, bounds, self.branch())?;
        self.advance_cursor(Box::new(ReadCursor { child: child.cloned(), rows, position: None }))
    }

    fn advance_cursor(&self, mut cursor: Box<ReadCursor>) -> Result<Option<Vec<u8>>, StoreError> {
        let next = cursor.advance(|| Ok(self.held()?.clone()))?;
        if next.is_some() {
            self.cursor.get_or_default().set(Some(cursor));
        }
        Ok(next)
    }

    /// The rows within `bounds` of the state whose held part is `branch`: this state, or the
    /// finalized state beneath any held chain.
    fn rows_of(
        &self,
        child: Option<&ChildInfo>,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
        branch: &Arc<Branch>,
    ) -> Result<Rows, StoreError> {
        let current = self.pair_rows(child, bounds, branch)?;
        let ended = crate::store::inverted(&bounds.0, &bounds.1);
        Ok(Rows { current: Some(Current::Pairs { rows: current, next: None }), last: None, ended })
    }

    fn pair_rows(
        &self,
        child: Option<&ChildInfo>,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
        branch: &Arc<Branch>,
    ) -> Result<kept::HistoryRows<crate::file::raw::Row>, StoreError> {
        let entries = entries(child, bounds, || Ok(self.held()?.clone()))?;
        self.history_rows(entries, bounds, branch)
    }

    fn history_rows(
        &self,
        entries: kept::Entries,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
        branch: &Arc<Branch>,
    ) -> Result<kept::HistoryRows<crate::file::raw::Row>, StoreError> {
        let genesis = self.chain.genesis_hash();
        if matches!(entries, kept::Entries::Single(_) | kept::Entries::First(_))
            && self.merkle.get().is_none()
        {
            let _ = self.position()?;
        }
        let layers = self.layers(branch);
        kept::HistoryRows::of(
            &self.publication,
            &genesis,
            layers,
            entries,
            self.publication.budget(),
            bounds,
        )
    }
}

/// A state's rows, with one position shared by key and pair iteration.
pub struct Rows {
    current: Option<Current>,
    /// The last key handed out, after which a change of read mode resumes.
    last: Option<Vec<u8>>,
    ended: bool,
}

impl core::fmt::Debug for Rows {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Rows")
            .field("last", &self.last)
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

enum Current {
    /// Pairs, and the pair read ahead while a change to keys waits for the batch's last.
    Pairs {
        rows: kept::HistoryRows<crate::file::raw::Row>,
        next: Option<StoragePair>,
    },
    Keys(kept::HistoryRows<crate::file::raw::KeyRow>),
}

/// A row of a walk, owned: the key, and its value with the threshold flag or `None` for a
/// projection to keys.
struct ReadRow {
    key: Vec<u8>,
    value: Option<StorageBytes<Vec<u8>>>,
}

/// What a step hands out: keys alone, or keys with their values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    Keys,
    Pairs,
}

impl Current {
    fn next(&mut self) -> Result<Option<ReadRow>, StoreError> {
        Ok(match self {
            Self::Pairs { rows, next } => {
                let row = match next.take() {
                    row @ Some(_) => row,
                    None => rows.next(),
                };
                row.transpose()?.map(|(key, value)| ReadRow { key, value: Some(value) })
            }
            Self::Keys(rows) => {
                rows.next().transpose()?.map(|(key, ())| ReadRow { key, value: None })
            }
        })
    }
}

impl Rows {
    pub(crate) fn next_key(&mut self) -> Option<Result<Vec<u8>, StoreError>> {
        self.step(ReadMode::Keys).map(|row| row.map(|step| step.key))
    }

    /// Projects the rows to pairs for `Pairs`, or to keys once no pair is buffered.
    fn project(&mut self, projection: ReadMode) -> Result<(), StoreError> {
        let projected = match &mut self.current {
            Some(Current::Keys(_)) => projection == ReadMode::Pairs,
            Some(Current::Pairs { rows, next }) if projection == ReadMode::Keys => {
                if next.is_none() {
                    *next = rows.buffered();
                }
                next.is_none()
            }
            Some(Current::Pairs { rows: _, next: _ }) | None => false,
        };
        if projected {
            let after = self.last.as_deref();
            self.current = Some(match self.current.take().expect("a live cursor keeps its rows") {
                Current::Keys(rows) => Current::Pairs { rows: rows.project(after)?, next: None },
                Current::Pairs { rows, next: _ } => Current::Keys(rows.project(after)?),
            });
        }
        Ok(())
    }

    fn step(&mut self, projection: ReadMode) -> Option<Result<ReadRow, StoreError>> {
        if self.ended {
            return None;
        }
        let result = (|| {
            self.project(projection)?;
            let current =
                self.current.as_mut().expect("a live cursor keeps its rows until it ends");
            let next = current.next()?;
            if let Some(row) = &next {
                self.remember(&row.key);
            }
            Ok(next)
        })();
        if !matches!(result, Ok(Some(_))) {
            self.ended = true;
            self.current = None;
        }
        result.transpose()
    }

    /// Records `key` as the last key handed out.
    fn remember(&mut self, key: &[u8]) {
        match &mut self.last {
            Some(last) => {
                last.clear();
                last.extend_from_slice(key);
            }
            None => self.last = Some(Vec::from(key)),
        }
    }
}

impl Iterator for Rows {
    type Item = StoragePair;
    fn next(&mut self) -> Option<Self::Item> {
        self.step(ReadMode::Pairs).map(|row| {
            row.map(|step| (step.key, step.value.expect("a pair step projects its value")))
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
