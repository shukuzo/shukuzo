use core::hash::BuildHasherDefault;
use std::collections::{HashMap, HashSet};
use std::hash::DefaultHasher;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use redb::{ReadTransaction, Table, TableDefinition, WriteTransaction};
use sc_client_api::leaves::{FinalizationOutcome, LeafSet};
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::{Key, StorageBytes};
use sp_blockchain::DisplacedLeavesAfterFinalization;
use sp_core::H256;
use sp_database::{Change, Database, MemDb, Transaction};
use sp_runtime::Justifications;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{ChildStorageCollection, StorageCollection};
use sp_storage::StateVersion;
use tokio::sync::broadcast;

use crate::StoreError;
use crate::changes::Changes;
use crate::state::held::HeldBlocks;
use crate::state::{BlockTrie, FlatStorage};

/// The imported block and the block with new or upgraded state, as the tree holds them.
struct Admitted {
    imported: Option<Arc<Imported>>,
    changes: Option<Arc<Imported>>,
}

/// Length of a block hash in bytes.
const HASH_LEN: usize = 32;

/// Values by block hash.
type ByHash<V> = HashMap<H256, V, BuildHasherDefault<DefaultHasher>>;

/// Logical writes and their optional root materialization stay under one owner.
#[derive(Clone)]
pub struct Unfinalized {
    /// Header of the block.
    pub header: Header,
    /// Top-trie writes of the block.
    pub changes: StorageCollection,
    /// Child-trie writes of the block.
    pub children: ChildStorageCollection,
    /// State version the block's trie uses.
    pub version: StateVersion,
    /// Nodes of the parent state.
    pub parents: Parents,
}

/// Nodes of a block's parent state, each held under the hash of its bytes.
///
/// The only way in hashes the node, so a value of this type cannot hold a node under another
/// node's hash and its reads need no second check. Keys are hashes of bytes a source supplies, so
/// the table is seeded.
#[derive(Clone)]
pub struct Parents(crate::nodes::Table);

impl core::fmt::Debug for Parents {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Parents").finish_non_exhaustive()
    }
}

impl Parents {
    /// An empty table whose hasher `state` seeds.
    pub fn seeded(state: crate::SeedableRandomState) -> Self {
        Self(crate::nodes::Table::with_hasher(state))
    }

    /// Holds `node` under its hash; returns the hash and whether the node was not held before.
    pub fn insert(&mut self, node: &[u8]) -> (H256, bool) {
        let hash = <BlakeTwo256 as sp_runtime::traits::Hash>::hash(node);
        let held = self.0.raw(&hash, hash_db::EMPTY_PREFIX).is_some();
        if !held {
            hash_db::HashDB::emplace(&mut self.0, hash, hash_db::EMPTY_PREFIX, Vec::from(node));
        }
        (hash, !held)
    }

    /// Moves the node held under `hash` from `from`; returns its length and whether this value
    /// did not hold it before, or `None` where `from` does not hold it. Every node `from` holds
    /// is under the hash of its bytes, so the move keeps that without hashing it again.
    pub fn take(&mut self, from: &mut Self, hash: &H256) -> Option<(usize, bool)> {
        // reason: purging an absent key records a negative count, so only a held one is purged;
        // the null node is never removed, and an inserted node's count is one.
        let _ = from.0.raw(hash, hash_db::EMPTY_PREFIX)?;
        let node = from.0.remove_and_purge(hash, hash_db::EMPTY_PREFIX)?;
        let length = node.len();
        let held = self.0.raw(hash, hash_db::EMPTY_PREFIX).is_some();
        if !held {
            hash_db::HashDB::emplace(&mut self.0, *hash, hash_db::EMPTY_PREFIX, node);
        }
        Some((length, !held))
    }

    /// The node held under `hash`.
    pub fn get(&self, hash: &H256) -> Option<Vec<u8>> {
        crate::nodes::get(&self.0, hash)
    }

    /// Takes the held nodes by hash, with their reference counts and table.
    #[cfg(any(test, feature = "testing"))]
    pub fn drain(&mut self) -> HashMap<H256, (Vec<u8>, i32), crate::SeedableRandomState> {
        self.0.drain()
    }
}

impl core::fmt::Debug for Unfinalized {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Unfinalized").field("number", &self.header.number).finish_non_exhaustive()
    }
}

impl Unfinalized {
    /// Keeps logical writes, each key's last write in key order and each child's groups joined in
    /// order; finalization authenticates the materialized result.
    pub fn new(
        header: Header,
        changes: StorageCollection,
        children: ChildStorageCollection,
        version: StateVersion,
        parents: Parents,
    ) -> Self {
        let (changes, children) = crate::nodes::update::normalized(changes, children);
        Self { header, changes, children, version, parents }
    }

    /// The block's update over its parent's `state` and the supplied parent nodes, which it
    /// consumes, with every write it recorded. The root of each supplied child group, an empty
    /// one included, replaces or joins the block's child-root row, as the SDK's
    /// `full_storage_root` computes it. The parent's merkle values are not read, so a block held
    /// above others costs the same as one above the finalized head.
    ///
    /// The caller owns this logical input. On error it drops the block, so child-root rows added
    /// before a later refusal cannot escape their operation.
    pub(crate) fn materialize(
        &mut self,
        state: &BlockTrie<FlatStorage>,
    ) -> Result<crate::nodes::update::TrieUpdate, StoreError> {
        let parents =
            core::mem::replace(&mut self.parents, Parents::seeded(state.flat().core().hasher));
        crate::nodes::update::TrieUpdate::compute(
            state.root(),
            None,
            core::mem::take(&mut self.changes),
            core::mem::take(&mut self.children),
            self.version,
            // reason: an unchanged write keeps a node's hash, so a supplied node that were not its
            // hash's preimage could pass the root check yet write values the parent lacks;
            // `Parents` holds every node under the hash of its bytes.
            &|hash, prefix| match parents.get(hash) {
                Some(value) => Ok(Some(value)),
                None => state.flat().node(None, hash, &prefix),
            },
        )?
        .recorded(self.version, &|hash, prefix| state.flat().node(None, hash, &prefix))
    }
}

/// `rows` in key order with one row per key, `merge` folding each later row of a key into the
/// first: last write wins, as the SDK's `delta_trie_root` applies a delta. Rows already in strict
/// key order, as every SDK change set is, stay in place.
pub(crate) fn normalize<K: Ord, V>(rows: &mut Vec<(K, V)>, mut merge: impl FnMut(&mut V, &mut V)) {
    if rows.is_sorted_by(|left, right| left.0 < right.0) {
        return;
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "rows of one key keep their order, as merge folds each later row into the first"
    )]
    rows.sort_by(|left, right| left.0.cmp(&right.0));
    rows.dedup_by(|later, earlier| folded(later, earlier, &mut merge));
}

/// Whether `later` is a row of `earlier`'s key, which `merge` then folds into `earlier`.
fn folded<K: PartialEq, V>(
    later: &mut (K, V),
    earlier: &mut (K, V),
    merge: &mut impl FnMut(&mut V, &mut V),
) -> bool {
    let same = later.0 == earlier.0;
    if same {
        merge(&mut earlier.1, &mut later.1);
    }
    same
}

/// Blocks a store holds above its finalized head.
///
/// Import refuses another while it holds this many, so a stall of finality bounds their memory.
/// The refusal holds them until a peer proves a descendant final, however far beyond them, and
/// that proof finalizes them by ancestry; import goes on once finality passes them. A single
/// finality transaction may cross several file ranges.
pub const UNFINALIZED_BLOCKS: usize = 1024;

/// The change rows the held blocks can hand to one finality commit, as
/// `generation::change_count` counts them. Import refuses a block past either this count or
/// `UNFINALIZED_BLOCKS`. The bound is the power of two above twice the 3,387,423 rows of
/// 1,024 consecutive recorded Finney blocks.
pub(crate) const UNFINALIZED_INDICES: usize = 1 << 23;

/// The SCALE header of each block finality or a revert displaced, by hash, as `sc-client-db`
/// keeps the header of a displaced block.
pub(crate) const DISPLACED: TableDefinition<'_, [u8; 32], &[u8]> =
    TableDefinition::new("displaced");
/// The held blocks the store's archive import staged, which no SDK verifier imported, so no SDK
/// consensus state covers them; they leave with their rows.
pub(crate) const STAGED: TableDefinition<'_, (u32, [u8; 32]), ()> = TableDefinition::new("staged");
/// The best block, where it is held above the finalized head.
pub(crate) const BEST: TableDefinition<'_, (), [u8; 32]> = TableDefinition::new("best");
/// The SDK's leaf set, as `LeafSet::prepare_transaction` encodes it.
pub(crate) const LEAVES: TableDefinition<'_, (), &[u8]> = TableDefinition::new("leaves");

/// The leaves from the finalized head up, as `sc-client-db` keeps them.
pub(crate) type Leaves = LeafSet<H256, u32>;

/// The leaf set `read` holds, read as `sc-client-db` reads it.
pub(crate) fn leaves(read: &ReadTransaction) -> Result<Leaves, StoreError> {
    let Some(row) = read.open_table(LEAVES)?.get(())? else {
        return Err(StoreError::MissingRecord);
    };
    let db = MemDb::new();
    Database::<H256>::commit(
        &db,
        Transaction(vec![Change::Set(0, Vec::new(), Vec::from(row.value()))]),
    )
    .expect("a commit into an in-memory MemDb does not fail");
    Ok(Leaves::read_from_db(&db, 0, &[])?)
}

/// Writes `leaves` as its one row within `write`, as `sc-client-db` writes it.
pub(crate) fn write_leaves(
    write: &WriteTransaction,
    leaves: &mut Leaves,
) -> Result<(), StoreError> {
    let mut transaction = Transaction::new();
    leaves.prepare_transaction(&mut transaction, 0, &[]);
    // reason: `prepare_transaction` sets exactly one row.
    let [Change::Set(_, _, row)] = transaction.0.as_slice() else {
        unreachable!("prepare_transaction sets one row")
    };
    let _ = write.open_table(LEAVES)?.insert((), row.as_slice())?;
    Ok(())
}

/// The merkle delta: the rows `MerkleValues::apply` takes over a parent's merkle values, each
/// changed entry's key with its flagged value, `None` for an entry deleted.
pub(crate) type MerkleDelta = Vec<MerkleRow>;

/// One changed entry of a merkle delta, with its flagged value or `None` where it is deleted.
pub(crate) type MerkleRow = (Key<Box<[u8]>>, Option<StorageBytes<Vec<u8>>>);

/// A block's checked transition and native trie records, shared by states at it or above it.
#[derive(Clone)]
#[expect(
    clippy::field_scoped_visibility_modifiers,
    reason = "the held block's parts are read by other modules of the store"
)]
pub(crate) struct Materialized {
    /// Its authenticated parent runtime declared no Ethereum API and the header has no Ethereum digest.
    pub(crate) before_ethereum: bool,
    pub(crate) header: Header,
    /// The header's hash, computed once as the block is materialized.
    pub(crate) hash: H256,
    pub(crate) overlay: crate::state::BlockOverlay,
    /// The canonical transition under the block's state version, its merkle delta and its
    /// SDK transaction records, shared by every owner without copying.
    pub(crate) changes: Arc<Changes>,
    /// The code identity of the block's state: its own `:code` write, else its parent's.
    pub(crate) code: Option<H256>,
}

impl Materialized {
    /// The block of `header` and `hash` whose transition over `parent` is `update`, refused unless
    /// its root is the header's: its merkle delta, payload and journal, held above `parent`, with
    /// the code its state holds prepared where it is not `parent`'s.
    pub(crate) fn build(
        parent: &BlockTrie<FlatStorage>,
        header: Header,
        hash: &H256,
        version: StateVersion,
        mut update: crate::nodes::update::TrieUpdate,
    ) -> Result<Self, StoreError> {
        if update.root != header.state_root {
            return Err(StoreError::StateRootMismatch { block: header.number, found: update.root });
        }
        let delta =
            update.merkle(version, &|node, prefix| parent.flat().node(None, node, &prefix))?;
        let (main, children) =
            (core::mem::take(&mut update.main), core::mem::take(&mut update.children));
        let changes = Arc::new(Changes::new(header.number, version, main, children, delta)?);
        let written = crate::code::history::changed(&changes)?;
        let code = match written {
            Some(written) => written,
            None => parent.flat().code_hash()?,
        };
        if let Some(identity) = &code
            && code != parent.flat().code_hash()?
        {
            parent.prepare_written(&changes, identity)?;
        }
        let journal = crate::changes::journal(update.transaction, update.references)?;
        let overlay = crate::state::BlockOverlay::new(
            Arc::clone(parent.flat().overlay()),
            Arc::clone(&changes),
            journal,
        )?;
        let before_ethereum = !crate::ethereum::has_digest(&header) && parent.before_ethereum();
        Ok(Self { before_ethereum, header, hash: *hash, overlay, changes, code })
    }

    /// `block` materialized over its parent's `state`, refused unless its root is its header's.
    /// The root is computed over the supplied changes; they then keep only the transition: a
    /// write of the value and form the parent holds and a removal of a key it lacks change no
    /// state, so they are dropped, and the rows a block keeps are those a state diff gives,
    /// whichever client wrote them. Its handle owns the update's journal.
    pub(crate) fn new(
        state: &BlockTrie<FlatStorage>,
        mut block: Unfinalized,
    ) -> Result<Self, StoreError> {
        let update = state
            .compute_root(
                None,
                core::mem::take(&mut block.changes),
                core::mem::take(&mut block.children),
                block.version,
            )?
            .canonicalized(block.version, &|hash, prefix| state.flat().node(None, hash, &prefix))?;
        let hash = block.header.hash();
        Self::build(state, block.header, &hash, block.version, update)
    }

    /// `header` built from the update `result` prepared over `state`, canonicalized.
    pub(crate) fn from_prepared(
        state: &BlockTrie<FlatStorage>,
        header: Header,
        hash: &H256,
        version: StateVersion,
        result: crate::prepare::Prepared,
    ) -> Result<Self, StoreError> {
        let update = result
            .into_update()
            .canonicalized(version, &|node, prefix| state.flat().node(None, node, &prefix))?;
        Self::build(state, header, hash, version, update)
    }

    /// Replays the recorded storage rows of `changes` over `parent`, checks the header root and
    /// derives the merkle delta and journal from that update, as import built them from the same
    /// transition: no block's nodes are stored, and the recorded merkle rows are not read. The
    /// storage rows stay as recorded: they are the rows import wrote, which the root binds. They
    /// keep every write, as import recorded them: rows SDK import canonicalized hold no write of
    /// an unchanged value, and an archive block's unchanged writes keep their merkle delta rows.
    /// Its code is prepared as [`Self::build`] prepares it, so a binary that cannot prepare it
    /// loads no state of the block.
    pub(crate) fn reloaded(
        parent: &BlockTrie<FlatStorage>,
        header: Header,
        changes: &Changes,
    ) -> Result<Self, StoreError> {
        // reason: the payload keeps the rows the trie's change commits, as an import derives
        // them, never the recorded rows read back alone.
        let update = parent
            .compute_root(None, changes.main().to_vec(), changes.children_vec(), changes.version())?
            .recorded(changes.version(), &|hash, prefix| parent.flat().node(None, hash, &prefix))?;
        let hash = header.hash();
        // reason: the rows are the store's own record, so a root other than the header's is the
        // record's fault, not the block's.
        Self::build(parent, header, &hash, changes.version(), update).map_err(|error| {
            if matches!(error, StoreError::StateRootMismatch { block: _, found: _ }) {
                StoreError::RecordMismatch
            } else {
                error
            }
        })
    }

    /// `held` with this block, which extends the finalized head or a block with state that the
    /// tree keeps.
    pub(crate) fn committed(&self, held: &HeldBlocks) -> HeldBlocks {
        held.commit(&self.header.parent_hash, &self.hash, &self.changes)
            .expect("the finalized head and each block with state that the tree keeps are held")
    }
}

/// A block imported above the finalized head, held until finality commits or displaces it.
#[expect(
    clippy::field_scoped_visibility_modifiers,
    reason = "the imported block's parts are read by other modules of the store"
)]
pub(crate) struct Imported {
    pub(crate) header: Header,
    pub(crate) hash: H256,
    /// Its body as the network encodes it, `Vec<OpaqueExtrinsic>::encode()`.
    #[expect(
        clippy::rc_buffer,
        reason = "the encoded body is shared as the `Arc<Vec<u8>>` that the import and read paths pass"
    )]
    pub(crate) body: Option<Arc<Vec<u8>>>,
    pub(crate) justifications: Option<Justifications>,
    /// Its materialized changes with the state version of its extrinsics root; `None` for a block
    /// imported without state.
    pub(crate) state: Option<(Arc<Materialized>, StateVersion)>,
    /// Its place in import order, which keys its row and orders its parent's children.
    pub(crate) order: u64,
}

impl Imported {
    /// The block's key in the block rows and among the held blocks.
    pub(crate) fn key(&self) -> crate::block::Key {
        crate::block::Key { number: self.header.number, hash: self.hash.0 }
    }

    /// Whether the producing runtime of this no-digest block was authenticated without Ethereum.
    pub(crate) fn before_ethereum(&self) -> bool {
        self.state.as_ref().is_some_and(|(materialized, _)| materialized.before_ethereum)
    }
}

pub(crate) enum FinalityDisposition {
    Held,
    Head,
}

/// How an operation's finality displaces unfinalized blocks.
pub(crate) enum Finality<'blocks> {
    /// The operation finalizes nothing.
    None,
    /// It finalizes the unfinalized blocks `finalized`, and the SDK displaces `displaced` after
    /// the last of them.
    Held { finalized: &'blocks [H256], displaced: DisplacedLeavesAfterFinalization<Block> },
    /// It finalizes `finalized`, ending at `header`, a block the tree does not hold, as a state
    /// import or a block imported final does: every unfinalized block not descending from it is
    /// displaced.
    Head { finalized: &'blocks [H256], header: &'blocks Header },
}

/// What one operation changes among the unfinalized blocks, written to their rows and then applied to
/// the tree, so the rows and the tree change together. Only the tree builds one. A block it
/// removes, reverts or displaces keeps its journal in every handle, so a reader that captured the
/// tree before the update reads the block's nodes from its own chain.
pub(crate) struct TreeUpdate {
    /// Unfinalized blocks removed whole, pinned or not, as `sc-client-db` deletes the lookup key of a
    /// reverted or removed leaf block.
    removed: Vec<Arc<Imported>>,
    /// The imported block.
    imported: Option<Arc<Imported>>,
    /// New or upgraded state blobs; metadata revisions keep their existing blob.
    changes: Option<Arc<Imported>>,
    /// Unfinalized blocks the operation finalizes.
    finalized: Vec<Arc<Imported>>,
    /// Reverted sibling blocks kept only as headers; the tree drops their states regardless of
    /// pins.
    reverted: Vec<Arc<Imported>>,
    /// Finality-displaced blocks, kept while pinned.
    displaced: Vec<Arc<Imported>>,
    /// The best block afterwards, `None` where the finalized head is best.
    best: Option<H256>,
    /// The leaf set afterwards.
    leaves: Leaves,
    /// Whether the imported block is the store's own archive import's, whose consensus state no
    /// SDK verifier wrote.
    staged: bool,
    /// The block an SDK verifier imported, held already or not, whose staged row the update
    /// clears: its consensus state is the verifier's from then on.
    live: Option<(u32, [u8; HASH_LEN])>,
}

impl TreeUpdate {
    /// The update to `leaves` and `best` that changes no block.
    fn new(leaves: Leaves, best: Option<&H256>) -> Self {
        Self {
            removed: Vec::new(),
            imported: None,
            changes: None,
            finalized: Vec::new(),
            reverted: Vec::new(),
            displaced: Vec::new(),
            best: best.copied(),
            leaves,
            staged: false,
            live: None,
        }
    }

    /// Marks the imported block as the store's own archive import's.
    pub(crate) const fn mark_staged(&mut self) {
        self.staged = true;
    }

    /// Records the block an SDK verifier imported, whose staged row the update clears.
    pub(crate) const fn clear_staged_of(&mut self, live: &(u32, [u8; HASH_LEN])) {
        self.live = Some(*live);
    }

    /// The leaf set afterwards.
    pub(crate) fn leaves(&self) -> &Leaves {
        &self.leaves
    }

    /// The block whose state is new, where it descends from the finalized head. A block that does
    /// not is displaced by the update that imports it, and no block extends it.
    pub(crate) fn extending_state(&self) -> Option<&Materialized> {
        let block = self.changes.as_ref()?;
        if self.displaced.iter().any(|displaced| displaced.hash == block.hash) {
            return None;
        }
        block.state.as_ref().map(|(held, _)| &**held)
    }

    /// Writes the update through `write` and its open `rows` and `changes` tables.
    pub(crate) fn write(
        &mut self,
        write: &WriteTransaction,
        rows: &mut Table<'_, crate::block::Key, crate::block::Row<'static>>,
        bodies: &mut Table<'_, crate::block::Key, &'static [u8]>,
        changes: &mut Table<'_, crate::block::Key, Option<&'static [u8]>>,
    ) -> Result<(), StoreError> {
        if let Some(block) = &self.imported {
            let body = match &block.body {
                Some(body) => {
                    let version = match &block.state {
                        Some((_, version)) => *version,
                        None => crate::store::gap::opaque_version(
                            &block.header,
                            body,
                            StateVersion::V0,
                        )?,
                    };
                    Some((version, body.as_slice()))
                }
                None => None,
            };
            // reason: chain readers share the body, not its mutable row revision.
            crate::block::insert(
                rows,
                bodies,
                &block.hash,
                &block.header,
                body.as_ref(),
                block
                    .justifications
                    .iter()
                    .flat_map(Justifications::iter)
                    .map(|(engine, proof)| (*engine, proof.as_slice())),
                crate::block::FINALIZED,
            )?;
            let _ = write.open_table(crate::changes::ORDER)?.insert(
                crate::block::Key { number: block.header.number, hash: block.hash.0 },
                block.order,
            )?;
            if self.staged {
                let _ =
                    write.open_table(STAGED)?.insert((block.header.number, block.hash.0), ())?;
            }
        }
        if let Some(key) = self.live {
            let _ = write.open_table(STAGED)?.remove(key)?;
        }
        if let Some(block) = &self.changes {
            let key = crate::block::Key { number: block.header.number, hash: block.hash.0 };
            let state = block.state.as_ref().map(|(held, version)| (*version, &*held.changes));
            crate::changes::insert(changes, &key, state)?;
        }
        for block in self.removed.iter().chain(&self.reverted).chain(&self.displaced) {
            let key = crate::block::Key { number: block.header.number, hash: block.hash.0 };
            crate::block::remove(rows, bodies, &key)?;
            let _ = changes.remove(key)?;
            let _ = write.open_table(crate::changes::ORDER)?.remove(key)?;
            let _ = write.open_table(STAGED)?.remove((key.number, key.hash))?;
        }
        for block in &self.finalized {
            let key = crate::block::Key { number: block.header.number, hash: block.hash.0 };
            let _ = write.open_table(crate::changes::ORDER)?.remove(key)?;
            let _ = write.open_table(STAGED)?.remove((key.number, key.hash))?;
        }
        let mut headers = write.open_table(DISPLACED)?;
        for block in self.reverted.iter().chain(&self.displaced) {
            crate::ethereum::displace(write, block)?;
            let _ = headers.insert(block.hash.0, block.header.encode().as_slice())?;
        }
        let mut best = write.open_table(BEST)?;
        let _ = match self.best {
            Some(hash) => best.insert((), hash.0)?,
            None => best.remove(())?,
        };
        write_leaves(write, &mut self.leaves)
    }
}

/// The unfinalized blocks keyed by hash, the best block among them, the SDK's leaf set, and the
/// pins the SDK client counts on any block.
pub(crate) struct Tree {
    hasher: crate::SeedableRandomState,
    blocks: ByHash<Arc<Imported>>,
    best: Option<H256>,
    leaves: Leaves,
    /// The last import order assigned.
    imported: u64,
    /// Each pinned block's number, pin count and lease. The lease lives from the first pin to the
    /// last unpin, so no removal claims while the SDK client pins a block.
    pins: ByHash<(u32, usize, crate::store::Lease)>,
    #[expect(
        clippy::disallowed_types,
        reason = "the pin path stores the lowest pinned block while pruning threads read it"
    )]
    lowest: Arc<core::sync::atomic::AtomicU64>,
    /// Blocks displaced while pinned, answered until their last unpin.
    displaced: ByHash<Arc<Imported>>,
    /// Allocated when the first receiver registers.
    best_heads: Option<broadcast::Sender<(u32, H256)>>,
    /// Whether the SDK client wrote the chain's genesis to a store not yet bootstrapped.
    genesis: bool,
}

impl Tree {
    /// The bound of the lowest pinned block, which pruning threads read.
    #[expect(clippy::disallowed_types, reason = "the counter that the `lowest` field declares")]
    pub(crate) const fn lowest_bound(&self) -> &Arc<core::sync::atomic::AtomicU64> {
        &self.lowest
    }

    /// Shares `lowest` as the bound that this tree's pins write.
    #[expect(clippy::disallowed_types, reason = "the counter that the `lowest` field declares")]
    pub(crate) fn share_lowest(&mut self, lowest: Arc<core::sync::atomic::AtomicU64>) {
        self.lowest = lowest;
    }

    /// The blocks a store holds after opening, with the leaf set and best block it kept.
    pub(crate) fn new(
        leaves: Leaves,
        best: Option<&H256>,
        hasher: crate::SeedableRandomState,
    ) -> Self {
        #[expect(clippy::disallowed_types, reason = "the counter that the `lowest` field declares")]
        let lowest = Arc::new(core::sync::atomic::AtomicU64::new(u64::MAX));
        Self {
            hasher,
            blocks: ByHash::with_hasher(BuildHasherDefault::new()),
            best: best.copied(),
            leaves,
            imported: 0,
            pins: ByHash::with_hasher(BuildHasherDefault::new()),
            lowest,
            displaced: ByHash::with_hasher(BuildHasherDefault::new()),
            best_heads: None,
            genesis: false,
        }
    }

    pub(crate) fn best_head_sender(&self) -> Option<&broadcast::Sender<(u32, H256)>> {
        self.best_heads.as_ref()
    }

    pub(crate) fn subscribe_best_heads(&mut self) -> broadcast::Receiver<(u32, H256)> {
        self.best_heads.get_or_insert_with(|| broadcast::Sender::new(16)).subscribe()
    }

    /// The update an operation makes over the finalized `head`: `imported` held under the next
    /// import order and refused once `UNFINALIZED_BLOCKS` are held, or replacing a unfinalized block of
    /// its hash in its place, as `sc-client-db` writes a block imported again, unless only the
    /// unfinalized block has state; the blocks `finality` finalizes committed and those it displaces
    /// kept as headers, an imported block not descending from the head displaced with them; and
    /// `requested`, or the best block, best where it is held afterwards or the head.
    pub(crate) fn update(
        &self,
        imported: Option<Imported>,
        finality: Finality<'_>,
        requested: Option<&H256>,
        head: Option<&H256>,
    ) -> Result<TreeUpdate, StoreError> {
        let (requested, head) = (requested.copied(), head.copied());
        let Admitted { imported, changes } = self.admitted(imported)?;
        let mut leaves = self.leaves.clone();
        let (finalized, mut displaced, head) = match finality {
            Finality::None => (Vec::new(), Vec::new(), head),
            Finality::Held { finalized, displaced: outcome } => {
                self.held_finality(finalized, outcome, &mut leaves)
            }
            Finality::Head { finalized, header } => {
                self.head_finality(finalized, header, &mut leaves)
            }
        };
        let mut gone = HashSet::with_hasher(self.hasher);
        gone.extend(finalized.iter().chain(&displaced).map(|block| block.hash));
        let extending = imported
            .as_ref()
            .map(|block| &block.header.parent_hash)
            .is_some_and(|parent| Some(*parent) == head || self.kept(parent, &gone));
        if let Some(block) = &imported {
            if !extending {
                displaced.push(Arc::clone(block));
            } else if !self.blocks.contains_key(&block.hash) {
                let _ = leaves.import(block.hash, block.header.number, block.header.parent_hash);
            }
        }
        // reason: an operation that marks no head keeps the best block, as `sc-client-db` does.
        let best = match requested.or(self.best) {
            Some(best)
                if self.kept(&best, &gone)
                    || (extending && imported.as_ref().is_some_and(|block| block.hash == best)) =>
            {
                Some(best)
            }
            Some(best)
                if Some(best) == head
                    || (requested.is_none()
                        && finalized.iter().any(|block| block.hash == best)) =>
            {
                None
            }
            Some(best) => {
                return Err(StoreError::InvalidBlock { hash: best });
            }
            None => None,
        };
        let mut update = TreeUpdate::new(leaves, best.as_ref());
        update.imported = imported;
        update.changes = changes;
        update.finalized = finalized;
        update.displaced = displaced;
        Ok(update)
    }

    /// Admits the verified child of the finalized head while GRANDPA still owns its finalization.
    /// Every held block is on a different fork when the child itself is absent. The executed
    /// child and the displacement of those forks are written in the same transaction.
    pub(crate) fn proven_successor(
        &self,
        mut block: Imported,
        proof: &[u8],
    ) -> Result<TreeUpdate, StoreError> {
        let hash = block.hash;
        if self.blocks.contains_key(&hash)
            || !self.children(&hash).is_empty()
            || block.state.is_none()
        {
            return Err(StoreError::InvalidBlock { hash });
        }
        if indexed(&block) > UNFINALIZED_INDICES {
            return Err(StoreError::TooManyIndexNodes);
        }
        let justification = (sp_consensus_grandpa::GRANDPA_ENGINE_ID, Vec::from(proof));
        if let Some(proofs) = &mut block.justifications {
            if !proofs.append(justification)
                && proofs.get(sp_consensus_grandpa::GRANDPA_ENGINE_ID).map(Vec::as_slice)
                    != Some(proof)
            {
                return Err(StoreError::InvalidHeaderPath);
            }
        } else {
            block.justifications = Some(Justifications::from(justification));
        }
        let mut leaves = Leaves::new();
        let _ = leaves.import(hash, block.header.number, block.header.parent_hash);
        let mut update = TreeUpdate::new(leaves, Some(&hash));
        block.order = self.imported + 1;
        let child = Arc::new(block);
        update.changes = Some(Arc::clone(&child));
        update.imported = Some(child);
        update.displaced.extend(self.blocks.values().cloned());
        Ok(update)
    }

    /// The imported block and the block with new or upgraded state as the tree holds them
    /// afterwards, refused beyond the bounds on held blocks and index nodes.
    fn admitted(&self, imported: Option<Imported>) -> Result<Admitted, StoreError> {
        let (imported, changes) = match imported {
            Some(mut block) => match self.blocks.get(&block.hash) {
                Some(held) if held.state.is_some() && block.state.is_none() => (None, None),
                Some(held)
                    if held.state.is_some()
                        && held.body == block.body
                        && held.justifications == block.justifications =>
                {
                    (None, None)
                }
                Some(held) => {
                    block.order = held.order;
                    let upgraded = held.state.is_none() && block.state.is_some();
                    if held.state.is_some() {
                        block.state.clone_from(&held.state);
                    }
                    let block = Arc::new(block);
                    (Some(Arc::clone(&block)), if upgraded { Some(block) } else { None })
                }
                None if self.blocks.len() >= UNFINALIZED_BLOCKS => {
                    return Err(StoreError::TooManyUnfinalizedBlocks);
                }
                None => {
                    block.order = self.imported + 1;
                    let block = Arc::new(block);
                    (Some(Arc::clone(&block)), Some(block))
                }
            },
            None => (None, None),
        };
        if let Some(block) = &imported {
            let others = self
                .blocks
                .values()
                .filter(|held| held.hash != block.hash)
                .map(|held| indexed(held.as_ref()))
                .sum::<usize>();
            if others.saturating_add(indexed(block)) > UNFINALIZED_INDICES {
                return Err(StoreError::TooManyIndexNodes);
            }
        }
        Ok(Admitted { imported, changes })
    }

    /// The blocks a finality of held blocks finalizes and displaces, and the new head; the
    /// displaced leaves leave `leaves`.
    fn held_finality(
        &self,
        finalized: &[H256],
        outcome: DisplacedLeavesAfterFinalization<Block>,
        leaves: &mut Leaves,
    ) -> (Vec<Arc<Imported>>, Vec<Arc<Imported>>, Option<H256>) {
        leaves.remove_displaced_leaves(FinalizationOutcome::new(
            outcome.displaced_leaves.into_iter(),
        ));
        (self.held(finalized), self.held(&outcome.displaced_blocks), finalized.last().copied())
    }

    /// The blocks a finality at `header` finalizes and displaces, and the new head; `leaves`
    /// becomes the leaf set of the blocks descending from `header`.
    fn head_finality(
        &self,
        finalized: &[H256],
        header: &Header,
        leaves: &mut Leaves,
    ) -> (Vec<Arc<Imported>>, Vec<Arc<Imported>>, Option<H256>) {
        let hash = header.hash();
        let mut retained: Vec<_> =
            self.blocks.values().filter(|block| self.descends(block, &hash)).collect();
        let leaf_order = self.leaves.hashes();
        retained.sort_unstable_by_key(|block| {
            (
                block.header.number,
                leaf_order.iter().position(|leaf| *leaf == block.hash),
                block.order,
            )
        });
        *leaves = Leaves::new();
        for (leaf, leaf_header) in core::iter::once((hash, header))
            .chain(retained.into_iter().map(|block| (block.hash, &block.header)))
        {
            let _ = leaves.import(leaf, leaf_header.number, leaf_header.parent_hash);
        }
        let displaced = self
            .blocks
            .values()
            .filter(|block| !finalized.contains(&block.hash) && !self.descends(block, &hash))
            .cloned()
            .collect();
        (self.held(finalized), displaced, Some(hash))
    }

    /// The held blocks of `hashes`, in their order, leaving out those the tree does not hold.
    fn held(&self, hashes: &[H256]) -> Vec<Arc<Imported>> {
        hashes.iter().filter_map(|hash| self.blocks.get(hash).cloned()).collect()
    }

    /// Whether `block` is `ancestor` or a block above it, reached through held parents.
    fn descends(&self, block: &Arc<Imported>, ancestor: &H256) -> bool {
        core::iter::successors(Some(block), |child| self.blocks.get(&child.header.parent_hash))
            .any(|link| link.header.parent_hash == *ancestor)
    }

    /// Whether the tree holds `hash` and it is not among the `gone` blocks.
    fn kept(&self, hash: &H256, gone: &HashSet<H256, crate::SeedableRandomState>) -> bool {
        self.blocks.contains_key(hash) && !gone.contains(hash)
    }

    /// The update reverting up to `count` unfinalized blocks as `sc-client-db` counts them, with the
    /// blocks it removes: from the highest leaf down to the best block's number, then down the
    /// best chain, stopping below a block without state. The leaf set reverts to the new best
    /// block; only blocks above its new height lose their states.
    #[expect(
        clippy::iter_over_hash_type,
        reason = "the reverted blocks form a set that the update consumes without regard to order"
    )]
    pub(crate) fn revert(
        &self,
        count: u32,
        head: &(u32, H256),
    ) -> Result<(u32, TreeUpdate), StoreError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "with no held best block the best is the finalized head, as `sc-client-db`'s revert counts from it"
        )]
        let best = self.best().map_or(*head, |best| (best.header.number, best.hash));
        // reason: the leaf set of a store with a finalized head holds the head or a block above it.
        let Some(highest) = self
            .leaves
            .highest_leaf()
            .and_then(|(number, hashes)| hashes.last().map(|last| (number, *last)))
        else {
            return Err(StoreError::MissingRecord);
        };
        let mut at = highest;
        let mut removed = Vec::new();
        for _ in 0..count + (highest.0 - best.0) {
            let (Some(block), Some(number)) = (self.unfinalized(&at.1), at.0.checked_sub(1)) else {
                break;
            };
            let parent = if number == best.0 { best.1 } else { block.header.parent_hash };
            if self.unfinalized(&parent).is_some_and(|parent| parent.state.is_none()) {
                break;
            }
            removed.push(Arc::clone(block));
            at = (number, parent);
        }
        let mut leaves = self.leaves.clone();
        leaves.revert(at.1, at.0);
        let mut reverted = Vec::new();
        for block in self.blocks.values() {
            // reason: removed descends one height per entry from highest through at + 1.
            if block.header.number > at.0
                && block.header.number <= highest.0
                && removed
                    .get(
                        usize::try_from(highest.0 - block.header.number)
                            .expect("a height difference fits usize"),
                    )
                    .expect("removed holds a block at each height above at")
                    .hash
                    != block.hash
            {
                reverted.push(Arc::clone(block));
            }
        }
        let mut update = TreeUpdate::new(leaves, if at.1 != head.1 { Some(&at.1) } else { None });
        update.removed = removed;
        update.reverted = reverted;
        Ok((
            u32::try_from(update.removed.len()).expect("removed holds held blocks, at most u32"),
            update,
        ))
    }

    /// The update removing leaf `hash`, whose parent becomes a leaf again when it was its last
    /// child, as `sc-client-db` updates its leaf set; `None` where `hash` is not a held leaf.
    pub(crate) fn remove(&self, hash: &H256) -> Option<TreeUpdate> {
        let block = self.unfinalized(hash)?;
        let (number, parent) = (block.header.number, block.header.parent_hash);
        if !self.leaves.contains(number, *hash) {
            return None;
        }
        let mut leaves = self.leaves.clone();
        let _ = leaves.remove(
            *hash,
            number,
            if self.children(&parent) == [*hash] { Some(parent) } else { None },
        );
        let mut update = TreeUpdate::new(leaves, self.best.as_ref());
        update.removed = vec![Arc::clone(block)];
        Some(update)
    }

    /// The update removing leaf `hash` as [`Self::remove`] does, the best block moving to its
    /// parent, or to the finalized head, where `hash` was best.
    pub(crate) fn remove_staged(&self, hash: &H256) -> Option<TreeUpdate> {
        let parent = self.unfinalized(hash)?.header.parent_hash;
        let mut update = self.remove(hash)?;
        if self.best == Some(*hash) {
            update.best = self.unfinalized(&parent).map(|_| parent);
        }
        Some(update)
    }

    /// Applies `update`, whose rows are committed, and returns the blocks that left the tree
    /// unfinalized: removed, reverted or displaced. The caller retires them once it releases the
    /// tree's write guard; a finalized block's generation releases it at its drain instead.
    #[must_use = "the blocks that left the tree unfinalized must be retired"]
    pub(crate) fn apply(&mut self, update: TreeUpdate) -> Vec<Arc<Imported>> {
        let mut left = Vec::new();
        for block in update.removed.into_iter().chain(update.reverted) {
            let _ = self.blocks.remove(&block.hash);
            left.push(block);
        }
        if let Some(block) = update.imported {
            self.insert(block);
        }
        for block in &update.finalized {
            let _ = self.blocks.remove(&block.hash);
        }
        left.extend(update.displaced.iter().cloned());
        self.discard(update.displaced);
        self.leaves = update.leaves;
        self.best = update.best;
        left
    }

    fn discard(&mut self, mut blocks: Vec<Arc<Imported>>) {
        // reason: SDK state-db noncanonical.rs:121-167 keeps a pinned descendant's ancestors.
        blocks.sort_unstable_by_key(|block| core::cmp::Reverse(block.header.number));
        for block in blocks {
            let _ = self.blocks.remove(&block.hash);
            if self.pins.contains_key(&block.hash)
                || self.displaced.values().any(|child| child.header.parent_hash == block.hash)
            {
                let _ = self.displaced.insert(block.hash, block);
            }
        }
    }

    /// Holds `block`, as its row records it.
    pub(crate) fn insert(&mut self, block: Arc<Imported>) {
        let hash = block.hash;
        self.imported = self.imported.max(block.order);
        let _ = self.blocks.insert(hash, block);
    }

    /// Holds the chain's genesis, which the SDK client wrote, as the finalized head of a store
    /// not yet bootstrapped: a leaf unless a unfinalized block extends it.
    pub(crate) fn hold_genesis(&mut self, hash: &H256, genesis: &Header) {
        if !self.leaves.contains(0, *hash) && self.children(hash).is_empty() {
            let _ = self.leaves.import(*hash, 0, genesis.parent_hash);
        }
        self.genesis = true;
    }

    /// Whether the chain's genesis is the finalized head of a store not yet bootstrapped.
    pub(crate) fn genesis(&self) -> bool {
        self.genesis
    }

    /// The unfinalized block `hash`.
    pub(crate) fn unfinalized(&self, hash: &H256) -> Option<&Arc<Imported>> {
        self.blocks.get(hash)
    }

    /// The blocks held above the finalized head.
    pub(crate) fn len(&self) -> usize {
        self.blocks.len()
    }

    /// The unfinalized block `hash`, or a displaced one still pinned.
    pub(crate) fn get(&self, hash: &H256) -> Option<&Arc<Imported>> {
        // reason: the two maps are disjoint, so this reads their union.
        self.blocks.get(hash).or_else(|| self.displaced.get(hash))
    }

    /// The unfinalized children of `parent`, in import order.
    pub(crate) fn children(&self, parent: &H256) -> Vec<H256> {
        let mut children: Vec<_> = self
            .blocks
            .values()
            .filter(|block| block.header.parent_hash == *parent)
            .map(|block| (block.order, block.hash))
            .collect();
        children.sort_unstable();
        children.into_iter().map(|(_, hash)| hash).collect()
    }

    /// The SDK's leaf set.
    pub(crate) fn leaves(&self) -> &Leaves {
        &self.leaves
    }

    /// The best block, `None` where the finalized head is best.
    pub(crate) fn best(&self) -> Option<&Arc<Imported>> {
        self.best.and_then(|hash| self.blocks.get(&hash))
    }

    pub(crate) fn blocks(&self) -> impl Iterator<Item = &Arc<Imported>> {
        self.blocks.values()
    }

    pub(crate) fn canonical_blocks(&self) -> impl Iterator<Item = &Arc<Imported>> {
        core::iter::successors(self.best(), |block| self.blocks.get(&block.header.parent_hash))
    }

    /// The block at `number` on the chain from the best block down to the finalized head.
    pub(crate) fn canonical(&self, number: u32) -> Option<H256> {
        self.canonical_blocks().find(|block| block.header.number == number).map(|block| block.hash)
    }

    /// Counts one pin of block `hash` at `number` under `lease`, which the caller took before
    /// any other guard; a block already pinned keeps its first lease.
    pub(crate) fn pin(&mut self, hash: &H256, number: u32, lease: crate::store::Lease) {
        self.pins.entry(*hash).or_insert((number, 0, lease)).1 += 1;
        self.update_lowest();
    }

    /// Releases one pin of `hash`. Its last releases a displaced block; returns the blocks it
    /// released.
    #[must_use = "the publication holds no block that the tree released"]
    pub(crate) fn unpin(&mut self, hash: &H256) -> Vec<Arc<Imported>> {
        let mut released = Vec::new();
        if let Some((_, count, _)) = self.pins.get_mut(hash) {
            *count -= 1;
            if *count == 0 {
                let _ = self.pins.remove(hash);
                self.release(*hash, &mut released);
            }
        }
        self.update_lowest();
        released
    }

    /// Moves the displaced block `hash` and then its displaced ancestors to `released`, up to one
    /// that is pinned or that a displaced block descends from.
    fn release(&mut self, mut hash: H256, released: &mut Vec<Arc<Imported>>) {
        while !self.displaced.values().any(|child| child.header.parent_hash == hash) {
            let Some(block) = self.displaced.remove(&hash) else { return };
            hash = block.header.parent_hash;
            released.push(block);
            if self.pins.contains_key(&hash) {
                return;
            }
        }
    }

    fn update_lowest(&self) {
        // reason: the bound publishes no other memory; pruning only needs the latest value.
        self.lowest.store(
            match self.lowest_pin() {
                Some(block) => u64::from(block),
                None => u64::MAX,
            },
            core::sync::atomic::Ordering::Release,
        );
    }

    /// The lowest pinned block, below which pruning may remove history.
    pub(crate) fn lowest_pin(&self) -> Option<u32> {
        self.pins.values().map(|(number, _, _)| *number).min()
    }
}

/// The change rows `block` brings to finality, zero without state.
fn indexed(block: &Imported) -> usize {
    match &block.state {
        Some((materialized, _)) => crate::generation::change_count(&materialized.changes),
        None => 0,
    }
}

#[cfg(test)]
mod tests {
    mod root_payload;

    use crate::state::{BlockTrie, FlatStorage, hashed};
    impl crate::unfinalized::Tree {
        /// The handles of the blocks the tree keeps, unfinalized or displaced, each owning its
        /// journal.
        pub(crate) fn handles(&self) -> Vec<crate::state::BlockOverlay> {
            self.blocks
                .values()
                .chain(self.displaced.values())
                .filter_map(|block| block.state.as_ref())
                .map(|(held, _)| held.overlay.clone())
                .collect()
        }

        /// The blocks with state that the tree answers, unfinalized or displaced.
        pub(crate) fn stateful(&self) -> Vec<crate::block::Key> {
            self.blocks
                .values()
                .chain(self.displaced.values())
                .filter(|block| block.state.is_some())
                .map(|block| block.key())
                .collect()
        }
    }

    use crate::chain::tests::chain;
    use crate::nodes::branches::tests::Position;
    use crate::nodes::delta::Delta;
    use crate::state::backend::tests::{bytes, choice, value};
    use crate::unfinalized::Materialized;
    use crate::{Store, StoreError, Unfinalized};
    use hash_db::{HashDB, Prefix};
    use rayon::ThreadPoolBuilder;
    use sc_client_api::backend::TrieCacheContext;
    use shukuzo_core::block::Header;
    use shukuzo_core::merkle::{EMPTY_TRIE_ROOT, Entry, Key, RawRow, StorageBytes};
    use shukuzo_test_support::spec;

    use sp_core::H256;
    use sp_runtime::traits::{BlakeTwo256, Hash as _};
    use sp_state_machine::{
        Backend as _, ChildStorageCollection, InMemoryBackend, IterArgs, StorageCollection,
    };
    use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
    use sp_storage::{ChildInfo, StateVersion};
    use sp_trie::LayoutV1;
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    /// `block`'s merkle values: its merkle delta over `state`, its parent, applied to the parent's.
    /// The block keeps the rows its update recorded.
    fn values(
        block: &mut Unfinalized,
        state: &BlockTrie<FlatStorage>,
    ) -> shukuzo_core::merkle::MerkleValues {
        let version = block.version;
        let updated = block.materialize(state).unwrap();
        let delta = updated
            .merkle(version, &|hash, prefix| state.flat().node(None, hash, &prefix))
            .unwrap();
        (block.changes, block.children) = (updated.main, updated.children);
        crate::state::successor(state.merkle().unwrap(), delta).unwrap()
    }

    /// Each flat row of a state, keyed by its child's storage key, `None` for the main trie, and
    /// its key: its hashed flag and value.
    type Model = BTreeMap<(Option<Vec<u8>>, Vec<u8>), StorageBytes<Vec<u8>>>;

    fn borrowed(delta: &StorageCollection) -> Vec<(&[u8], Option<&[u8]>)> {
        delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())).collect()
    }

    fn references(
        model: &Model,
        main: &StorageCollection,
        children: &ChildStorageCollection,
        version: StateVersion,
    ) -> crate::changes::References {
        let mut expected_references = Vec::new();
        for (child, rows) in core::iter::once((None, main))
            .chain(children.iter().map(|(child, rows)| (Some(child.as_slice()), rows)))
        {
            for (key, value) in rows {
                let stored = model.get(&(child.map(<[u8]>::to_vec), key.clone()));
                let same = match (stored, value) {
                    (None, None) => true,
                    (Some(stored), Some(value)) => {
                        *stored
                            == StorageBytes {
                                hashed: hashed(version, value.len()),
                                bytes: value.clone(),
                            }
                    }
                    _ => false,
                };
                if same {
                    continue;
                }
                let before = stored
                    .into_iter()
                    .filter(|StorageBytes { hashed, bytes: _ }| *hashed)
                    .map(|value| (&value.bytes, -1));
                let after = value
                    .as_ref()
                    .filter(|value| hashed(version, value.len()))
                    .map(|value| (value, 1));
                for (value, count) in before.chain(after) {
                    let namespace = match child {
                        Some(child) => child,
                        None => &[],
                    };
                    expected_references.push((
                        sp_trie::prefixed_key::<BlakeTwo256>(
                            &BlakeTwo256::hash(value),
                            (&[namespace, key].concat(), None),
                        ),
                        count,
                    ));
                }
            }
        }
        expected_references.sort_unstable();
        expected_references
    }

    // The branch-node table holds every branch of every prefix entry of the main trie. Of
    // the entries here, one keeps its keys, one falls towards empty and one rises from
    // empty, so SDK transactions change, retire and create rows.
    const KEPT_KEYS: usize = 64;

    /// Commit normalization, differential against the SDK's `full_storage_root` over every case of
    /// a commit's writes, at parents written under every pair of versions and under either
    /// requested version: unordered, duplicate and no-op writes, literal empty, no-op, emptied,
    /// recreated and split child groups, and explicit child-root rows that match, are stale or
    /// delete. A supplied group replaces its explicit row, including literal empty and no-op
    /// groups; an uncomputed row must match the parent even under a header carrying the SDK's root.
    /// A held block keeps the canonical transition and reads as the SDK's state.
    #[test]
    fn normalized_changes_match_full_storage_root() {
        let versions = [StateVersion::V0, StateVersion::V1];
        let children = [&b"kept"[..], b"doomed", b"reborn", b"absent"].map(ChildInfo::new_default);
        let prefixed = |child: &ChildInfo| child.prefixed_storage_key().into_inner();
        let main_keys: Vec<Vec<u8>> = (0u8..12)
            .map(|index| {
                let suffix = bytes(&[index], usize::from(index % 4) * 8);
                [&[0x10 + index % 3; 32][..], &suffix].concat()
            })
            .chain([b":code".to_vec(), b"short".to_vec()])
            .collect();
        // reason: a state holds as `:code` only code this binary prepares, a module per salt.
        let main_value = |key: &[u8], salt: &[u8]| {
            if key != b":code" {
                return value(key, salt);
            }
            let spec_version = u32::from_le_bytes(bytes(salt, 4).try_into().unwrap());
            shukuzo_test_support::runtime::module(&[(
                "Core_version",
                parity_scale_codec::Encode::encode(&shukuzo_test_support::runtime::version(
                    "normalized",
                    spec_version,
                    1,
                    &[("Core", 4)],
                )),
            )])
        };
        let child_keys: Vec<Vec<u8>> = (0u8..6).map(|index| vec![b'k', index]).collect();
        let child_value = |child: &ChildInfo, key: &[u8], salt: &[u8]| {
            value(&[child.storage_key(), key].concat(), salt)
        };
        let pairs = |sdk: &InMemoryBackend<BlakeTwo256>, child: &ChildInfo| {
            let mut args = IterArgs::default();
            args.child_info = Some(child.clone());
            sdk.pairs(args).unwrap().map(Result::unwrap).collect::<Vec<_>>()
        };
        let [kept, falling, rising] = [0x50u8, 0x60, 0x70].map(|byte| [byte; 32]);
        let big = |entry: &[u8; 32], index: u32| [&entry[..], &index.to_be_bytes()].concat();
        let big_value =
            |index: u32, salt: u8| vec![(index % 251) as u8 ^ salt; 8 + (index % 48) as usize];
        let table = |model: &Model| {
            let mut entries = BTreeMap::<[u8; 32], Vec<RawRow>>::new();
            for ((child, key), StorageBytes { hashed, bytes: value }) in model {
                if let (None, Key::Prefix(entry)) = (child, Entry::of(key)) {
                    entries.entry(entry).or_default().push(RawRow {
                        key: key[32..].to_vec(),
                        value: StorageBytes { hashed: *hashed, bytes: value.clone() },
                    });
                }
            }
            let mut table = BTreeMap::<Position, Vec<u8>>::new();
            for (entry, rows) in &entries {
                table.extend(
                    crate::nodes::branches::tests::entry(entry, rows)
                        .unwrap()
                        .into_iter()
                        .map(|(position, _, node)| (position, node)),
                );
            }
            table
        };
        let mut seen = BTreeSet::new();
        for base in versions {
            for block in versions {
                let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
                let mut model = Model::new();
                let record = |sdk: &InMemoryBackend<BlakeTwo256>,
                              model: &mut Model,
                              writes: &[(Option<ChildInfo>, StorageCollection)],
                              version: StateVersion| {
                    for (child, delta) in writes {
                        let child = child.as_ref().map(|child| child.storage_key().to_vec());
                        for (key, value) in delta {
                            let row = (child.clone(), key.clone());
                            let _ = match value {
                                Some(value) => model.insert(
                                    row,
                                    StorageBytes {
                                        hashed: hashed(version, value.len()),
                                        bytes: value.clone(),
                                    },
                                ),
                                None => model.remove(&row),
                            };
                        }
                    }
                    for child in &children {
                        let row = (None, prefixed(child));
                        let _ = match sdk.storage(&row.1).unwrap() {
                            Some(root) => model.insert(row, StorageBytes::inline(root)),
                            None => model.remove(&row),
                        };
                    }
                };
                let initial: Vec<(Option<ChildInfo>, StorageCollection)> = core::iter::once((
                    None,
                    main_keys
                        .iter()
                        .map(|key| (key.clone(), Some(main_value(key, b"base"))))
                        .chain([(kept, KEPT_KEYS), (falling, 3), (rising, 0)].into_iter().flat_map(
                            |(entry, keys)| {
                                (0..keys as u32).map(move |index| {
                                    (big(&entry, index), Some(big_value(index, 0)))
                                })
                            },
                        ))
                        .collect(),
                ))
                .chain(children[..3].iter().map(|child| {
                    (
                        Some(child.clone()),
                        child_keys
                            .iter()
                            .map(|key| (key.clone(), Some(child_value(child, key, b"base"))))
                            .collect(),
                    )
                }))
                .collect();
                sdk.insert(initial.clone(), base);
                record(&sdk, &mut model, &initial, base);
                let first = Header {
                    number: 1,
                    parent_hash: H256::zero(),
                    state_root: *sdk.root(),
                    extrinsics_root: H256::zero(),
                    digest: Default::default(),
                };
                let directory = shukuzo_test_utils::directory::scratch();
                let store = crate::store::tests::open(
                    directory.path(),
                    &[spec::fork(0, (first.hash(), first.number))],
                );
                let finalized = store
                    .chain()
                    .authority_set()
                    .advance(core::slice::from_ref(&first), None)
                    .unwrap()
                    .unwrap();
                let rows =
                    model.iter().map(|((child, key), StorageBytes { hashed, bytes: value })| {
                        Ok(crate::Row {
                            child: child.as_deref().map(ChildInfo::new_default),
                            key: key.clone(),
                            value: StorageBytes { hashed: *hashed, bytes: value.clone() },
                        })
                    });
                let _ = {
                    let _import = store.import_lock().write();
                    store.bootstrap(rows, &finalized, None)
                }
                .unwrap();

                // The parent rewrites long values unchanged, so a mixed pair of versions leaves
                // both hashed forms in its trie; it empties `reborn`, which cases write again.
                let parent_writes: Vec<(Option<ChildInfo>, StorageCollection)> = vec![
                    (
                        None,
                        main_keys
                            .iter()
                            .map(|key| match choice(key, b"parent", 3) {
                                0 => (key.clone(), None),
                                1 => (key.clone(), Some(main_value(key, b"base"))),
                                _ => (key.clone(), Some(main_value(key, b"parent"))),
                            })
                            .collect(),
                    ),
                    (
                        Some(children[0].clone()),
                        child_keys
                            .iter()
                            .step_by(2)
                            .map(|key| {
                                (key.clone(), Some(child_value(&children[0], key, b"parent")))
                            })
                            .collect(),
                    ),
                    (
                        Some(children[2].clone()),
                        child_keys.iter().map(|key| (key.clone(), None)).collect(),
                    ),
                ];
                let mut parent_writes = parent_writes;
                parent_writes[0].1.extend(
                    (0..4)
                        .map(|index| (big(&kept, index), Some(big_value(index, 1))))
                        .chain([
                            (big(&kept, 5), None),
                            (big(&kept, 100_000), Some(big_value(7, 1))),
                        ])
                        .chain((0u8..4).map(|index| {
                            (
                                [&[0x80 + index; 32][..], &[0]].concat(),
                                Some(big_value(u32::from(index), 1)),
                            )
                        })),
                );
                let before_parent = model.clone();
                sdk.insert(parent_writes.clone(), block);
                record(&sdk, &mut model, &parent_writes, block);
                let parent_table = table(&model);
                assert!(sdk.storage(&prefixed(&children[2])).unwrap().is_none());
                let second = Header {
                    number: 2,
                    parent_hash: first.hash(),
                    state_root: *sdk.root(),
                    extrinsics_root: H256::zero(),
                    digest: Default::default(),
                };
                let held = Materialized::new(
                    &store.state().unwrap(),
                    Unfinalized::new(
                        second.clone(),
                        parent_writes[0].1.clone(),
                        parent_writes[1..]
                            .iter()
                            .map(|(child, delta)| {
                                (child.as_ref().unwrap().storage_key().to_vec(), delta.clone())
                            })
                            .collect(),
                        block,
                        crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                    ),
                )
                .unwrap();
                let journal = held.overlay.journal().unwrap();
                assert!(journal.node_count() > 0);
                let (held_main, held_children, _) = held.changes.parts();
                let expected_references =
                    references(&before_parent, &held_main, &held_children, block);
                let mut probe = Unfinalized::new(
                    second.clone(),
                    parent_writes[0].1.clone(),
                    parent_writes[1..]
                        .iter()
                        .map(|(child, delta)| {
                            (child.as_ref().unwrap().storage_key().to_vec(), delta.clone())
                        })
                        .collect(),
                    block,
                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                );
                let mut actual_references =
                    probe.materialize(&store.state().unwrap()).unwrap().references;
                actual_references.sort_unstable();
                assert_eq!(actual_references, expected_references, "parent raw references");

                for seed in 0u8..32 {
                    for requested in versions {
                        let salt = [b"case".as_slice(), &[seed]].concat();
                        let mut main = StorageCollection::new();
                        for key in &main_keys {
                            let current = sdk.storage(key).unwrap();
                            match choice(key, &salt, 6) {
                                0 => {
                                    let _ = seen.insert("no-op main write");
                                    main.push((key.clone(), current));
                                }
                                1 => main.push((key.clone(), Some(main_value(key, &salt)))),
                                2 => main.push((key.clone(), None)),
                                3 => {
                                    let _ = seen.insert("duplicate main writes");
                                    main.extend([
                                        (key.clone(), Some(vec![seed; 40])),
                                        (key.clone(), None),
                                        (key.clone(), current),
                                    ]);
                                }
                                _ => {}
                            }
                        }
                        let kept_keys = KEPT_KEYS as u32;
                        main.extend(
                            [
                                (
                                    big(&kept, u32::from(seed) * 7 % kept_keys),
                                    Some(big_value(1, seed)),
                                ),
                                (big(&kept, (u32::from(seed) * 13 + 1) % kept_keys), None),
                                (big(&kept, 20_000 + u32::from(seed)), Some(big_value(2, seed))),
                            ]
                            .into_iter()
                            .chain(
                                (0..u32::from(seed % 4)).map(|index| (big(&falling, index), None)),
                            )
                            .chain((0..u32::from(seed % 4)).map(
                                |index| {
                                    (big(&rising, 30_000 + index), Some(big_value(index, seed)))
                                },
                            )),
                        );
                        main.extend([
                            (b":absent".to_vec(), None),
                            (b":again".to_vec(), Some(vec![seed; 64])),
                            (b":again".to_vec(), None),
                            ([&[0x77; 32][..], &[seed]].concat(), Some(value(&[seed], &salt))),
                        ]);
                        // reason: the reordering is stable, so each key keeps its writes' order.
                        main.sort_by_cached_key(|(key, _)| {
                            bytes(&[key.as_slice(), &salt].concat(), 8)
                        });

                        let mut groups = ChildStorageCollection::new();
                        let mut computed = Vec::new();
                        let mut uncomputed_mismatch = false;
                        for child in &children {
                            let current = pairs(&sdk, child);
                            let mode = choice(child.storage_key(), &salt, 6);
                            let delta: Option<StorageCollection> = match mode {
                                0 => None,
                                1 => Some(Vec::new()),
                                2 => Some(
                                    current
                                        .iter()
                                        .map(|(key, value)| (key.clone(), Some(value.clone())))
                                        .chain([(b"none".to_vec(), None)])
                                        .collect(),
                                ),
                                3 | 5 => Some(
                                    child_keys
                                        .iter()
                                        .filter_map(|key| match choice(key, &salt, 3) {
                                            0 => Some((key.clone(), None)),
                                            1 => Some((
                                                key.clone(),
                                                Some(child_value(child, key, &salt)),
                                            )),
                                            _ => None,
                                        })
                                        .chain([
                                            (b"new".to_vec(), Some(vec![seed; 36])),
                                            (b"new".to_vec(), None),
                                            (b"new".to_vec(), Some(vec![seed; 70])),
                                        ])
                                        .collect(),
                                ),
                                _ => Some(
                                    current
                                        .iter()
                                        .map(|(key, _)| (key.clone(), None))
                                        .chain([(b"none".to_vec(), None)])
                                        .collect(),
                                ),
                            };
                            let row = match &delta {
                                Some(delta) => {
                                    let (root, empty, _) = sdk.child_storage_root(
                                        child,
                                        borrowed(delta).into_iter(),
                                        requested,
                                    );
                                    if !empty { Some(root.as_bytes().to_vec()) } else { None }
                                }
                                None => sdk.storage(&prefixed(child)).unwrap(),
                            };
                            let explicit =
                                match choice(child.storage_key(), &[&salt[..], b"row"].concat(), 8)
                                {
                                    5 => Some(row.clone()),
                                    6 => Some(Some(vec![0x55; 32])),
                                    7 => Some(None),
                                    _ => None,
                                };
                            if let Some(explicit) = explicit {
                                if explicit != row && delta.is_none() {
                                    uncomputed_mismatch = true;
                                }
                                main.push((prefixed(child), explicit));
                            }
                            if let Some(delta) = delta {
                                if mode == 5 {
                                    let half = delta.len() / 2;
                                    groups.push((
                                        child.storage_key().to_vec(),
                                        delta[..half].to_vec(),
                                    ));
                                    groups.push((
                                        child.storage_key().to_vec(),
                                        delta[half..].to_vec(),
                                    ));
                                } else {
                                    groups.push((child.storage_key().to_vec(), delta.clone()));
                                }
                                computed.push((child.clone(), delta, row, mode));
                            }
                        }

                        let child_iter = || {
                            computed
                                .iter()
                                .map(|(child, delta, _, _)| (child, borrowed(delta).into_iter()))
                        };
                        let (expected, mut expected_transaction) = sdk.full_storage_root(
                            borrowed(&main).into_iter(),
                            child_iter(),
                            requested,
                        );
                        let header = Header {
                            number: 3,
                            parent_hash: second.hash(),
                            state_root: expected,
                            extrinsics_root: H256::zero(),
                            digest: Default::default(),
                        };
                        let parent = store.state().unwrap().above(&[&held]).unwrap();
                        let context = format!("{base:?} {block:?} {requested:?} seed {seed}");
                        let mut transactions = (!uncomputed_mismatch).then(|| {
                            let mut probe = Unfinalized::new(
                                header.clone(),
                                main.clone(),
                                groups.clone(),
                                requested,
                                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                            );
                            let applied = probe.materialize(&parent).unwrap();
                            let expected_references =
                                references(&model, &applied.main, &applied.children, requested);
                            let mut actual_references = applied.references.clone();
                            actual_references.sort_unstable();
                            assert_eq!(
                                actual_references, expected_references,
                                "raw references {context}"
                            );
                            applied.transaction
                        });
                        let compare = |actual: std::collections::HashMap<
                            Vec<u8>,
                            (Vec<u8>, i32),
                        >,
                                       expected: std::collections::HashMap<
                            Vec<u8>,
                            (Vec<u8>, i32),
                        >| {
                            let differences = actual
                                .keys()
                                .chain(expected.keys())
                                .collect::<BTreeSet<_>>()
                                .into_iter()
                                .filter_map(|key| {
                                    let before = actual.get(key);
                                    let after = expected.get(key);
                                    if before != after { Some((key, before, after)) } else { None }
                                })
                                .collect::<Vec<_>>();
                            let unobservable = |value: Option<&(Vec<u8>, i32)>| {
                                value.is_none_or(|(_, count)| *count == 0)
                            };
                            let observable = differences
                                .iter()
                                .filter(|(_, before, after)| {
                                    !(unobservable(*before) && unobservable(*after))
                                })
                                .collect::<Vec<_>>();
                            eprintln!("transaction differences {context}: {differences:?}");
                            assert!(observable.is_empty(), "{context}: {observable:?}");
                        };
                        if let Some(actual) = &mut transactions {
                            compare(actual.drain(), expected_transaction.drain());
                        }
                        let result = Materialized::new(
                            &parent,
                            Unfinalized::new(
                                header,
                                main.clone(),
                                groups,
                                requested,
                                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                            ),
                        );
                        if uncomputed_mismatch {
                            let Err(error) = result else {
                                panic!("a mismatched child-root row was held: {context}")
                            };
                            assert_eq!(error.kind(), crate::ErrorKind::Source, "{context}");
                            assert!(
                                matches!(error, StoreError::ChildRootMismatch),
                                "{context}: {error:?}"
                            );
                            let _ = seen.insert("uncomputed root refused");
                            continue;
                        }
                        let case = match result {
                            Ok(case) => case,
                            Err(error) => panic!("{context}: {error:?}"),
                        };
                        drop(transactions);
                        let (case_main, case_children, case_merkle) = case.changes.parts();

                        let unchanged =
                            |child: Option<&[u8]>, key: &[u8], value: &Option<Vec<u8>>| match (
                                model.get(&(child.map(<[u8]>::to_vec), key.to_vec())),
                                value,
                            ) {
                                (None, None) => true,
                                (Some(stored), Some(value)) => {
                                    *stored
                                        == StorageBytes {
                                            hashed: hashed(requested, value.len()),
                                            bytes: value.clone(),
                                        }
                                }
                                _ => false,
                            };
                        let mut rows: BTreeMap<_, _> = main.iter().cloned().collect();
                        for (child, delta, row, mode) in &computed {
                            let _ = rows.insert(prefixed(child), row.clone());
                            let _ = seen.insert(match mode {
                                1 => "literal empty group",
                                2 => "no-op group",
                                5 => "joined groups",
                                3 if child == &children[2] && row.is_some() => "recreated child",
                                4 if !pairs(&sdk, child).is_empty() => "emptied child",
                                _ => "changed group",
                            });
                            if let Some((_, explicit)) =
                                main.iter().find(|(key, _)| *key == prefixed(child))
                            {
                                if explicit == row {
                                    let _ = seen.insert("matching computed row");
                                } else {
                                    let _ = seen.insert("computed root replaced");
                                    match mode {
                                        1 => {
                                            let _ = seen.insert("literal empty root replaced");
                                        }
                                        2 => {
                                            let _ = seen.insert("no-op root replaced");
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            assert!(!delta.is_empty() || *mode == 1);
                        }
                        let rows: Vec<_> = rows
                            .into_iter()
                            .filter(|(key, value)| !unchanged(None, key, value))
                            .collect();
                        assert_eq!(case_main, rows, "{context}");
                        let mut kept: Vec<_> = computed
                            .iter()
                            .filter_map(|(child, delta, _, _)| {
                                let kept: Vec<_> = delta
                                    .iter()
                                    .cloned()
                                    .collect::<BTreeMap<_, _>>()
                                    .into_iter()
                                    .filter(|(key, value)| {
                                        !unchanged(Some(child.storage_key()), key, value)
                                    })
                                    .collect();
                                if !kept.is_empty() {
                                    Some((child.storage_key().to_vec(), kept))
                                } else {
                                    None
                                }
                            })
                            .collect();
                        kept.sort();
                        assert_eq!(case_children, kept, "{context}");
                        // reason: generation reads these vectors in place, so each order holds
                        // as constructed.
                        let ordered = |rows: &StorageCollection| {
                            rows.windows(2).all(|pair| pair[0].0 < pair[1].0)
                        };
                        assert!(ordered(&case_main), "{context}");
                        assert!(
                            case_children.windows(2).all(|pair| pair[0].0 < pair[1].0),
                            "{context}"
                        );
                        assert!(
                            case_children.iter().all(|(_, rows)| !rows.is_empty() && ordered(rows)),
                            "{context}"
                        );
                        assert!(
                            case_merkle
                                .windows(2)
                                .all(|pair| pair[0].0.bytes() < pair[1].0.bytes()),
                            "{context}"
                        );
                        let mut child_model = model.clone();
                        for (key, value) in &case_main {
                            let row = (None, key.clone());
                            let _ = match value {
                                Some(value) => child_model.insert(
                                    row,
                                    StorageBytes {
                                        hashed: hashed(requested, value.len()),
                                        bytes: value.clone(),
                                    },
                                ),
                                None => child_model.remove(&row),
                            };
                        }
                        let expected_table = table(&child_model);
                        let has_rows = |table: &BTreeMap<Position, Vec<u8>>, entry: &[u8; 32]| {
                            table.keys().any(|(bytes, _)| bytes.starts_with(entry))
                        };
                        if has_rows(&parent_table, &falling) && !has_rows(&expected_table, &falling)
                        {
                            let _ = seen.insert("retired entry");
                        }
                        if !has_rows(&parent_table, &rising) && has_rows(&expected_table, &rising) {
                            let _ = seen.insert("risen entry");
                        }
                        assert_eq!(case.changes.version(), requested, "{context}");
                        let reloaded =
                            Materialized::reloaded(&parent, case.header.clone(), &case.changes)
                                .unwrap();
                        assert_eq!(reloaded.changes.encoded(), case.changes.encoded(), "{context}");
                        assert_eq!(reloaded.header.state_root, expected, "{context}");

                        let after = sdk.update(
                            core::iter::once((None, main.clone()))
                                .chain(computed.iter().map(|(child, delta, _, _)| {
                                    (Some(child.clone()), delta.clone())
                                }))
                                .collect::<Vec<_>>(),
                            requested,
                        );
                        assert_eq!(*after.root(), expected, "{context}");
                        let state = store.state().unwrap().above(&[&held, &case]).unwrap();
                        assert_eq!(state.merkle().unwrap().root(), expected, "{context}");
                        for (key, _) in &main {
                            assert_eq!(state.storage(key).unwrap(), after.storage(key).unwrap());
                        }
                        for key in &main_keys {
                            assert_eq!(state.storage(key).unwrap(), after.storage(key).unwrap());
                        }
                        for child in &children {
                            let key = prefixed(child);
                            assert_eq!(state.storage(&key).unwrap(), after.storage(&key).unwrap());
                            for key in
                                child_keys.iter().chain([&b"new".to_vec(), &b"none".to_vec()])
                            {
                                assert_eq!(
                                    state.child_storage(child, key).unwrap(),
                                    after.child_storage(child, key).unwrap(),
                                    "{context} {child:?} {key:?}"
                                );
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(
            seen,
            BTreeSet::from([
                "changed group",
                "computed root replaced",
                "duplicate main writes",
                "emptied child",
                "joined groups",
                "literal empty group",
                "literal empty root replaced",
                "matching computed row",
                "no-op group",
                "no-op root replaced",
                "no-op main write",
                "recreated child",
                "retired entry",
                "risen entry",
                "uncomputed root refused",
            ])
        );
    }

    #[test]
    fn child_roots_preserve_change_buffers() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain(&[spec::small_genesis()]),
            Vec::new(),
            Some(crate::pruning::Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                    sync: crate::sync::testing::observed,
                },
                budgets: crate::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::store::tests::OPEN_FILES,
                },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let state = store.state().unwrap();
        let children = [ChildInfo::new_default(b"a"), ChildInfo::new_default(b"z")];
        for version in [StateVersion::V0, StateVersion::V1] {
            for keys in [vec![0], vec![255], vec![255, 0]] {
                for supplied in [false, true] {
                    let changes: Vec<_> =
                        keys.iter().map(|&key| (vec![key], Some(vec![key; 80]))).collect();
                    let delta = vec![(b"value".to_vec(), Some(vec![7; 80]))];
                    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
                    sdk.insert(
                        vec![
                            (None, changes.clone()),
                            (Some(children[0].clone()), delta.clone()),
                            (Some(children[1].clone()), delta.clone()),
                        ],
                        version,
                    );
                    let header = Header {
                        number: 1,
                        parent_hash: H256::zero(),
                        state_root: *sdk.root(),
                        extrinsics_root: H256::zero(),
                        digest: Default::default(),
                    };
                    let mut main = changes.clone();
                    if supplied {
                        let key = children[0].prefixed_storage_key().into_inner();
                        main.push((key.clone(), sdk.storage(&key).unwrap()));
                    }
                    let mut block = Unfinalized::new(
                        header,
                        main,
                        children
                            .iter()
                            .map(|child| (child.storage_key().to_vec(), delta.clone()))
                            .collect(),
                        version,
                        crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                    );
                    let pointers: Vec<_> = block
                        .changes
                        .iter()
                        .filter(|(key, _)| key.len() == 1)
                        .map(|(key, value)| {
                            (key.clone(), key.as_ptr(), value.as_ref().unwrap().as_ptr())
                        })
                        .collect();
                    assert_eq!(values(&mut block, &state).root(), *sdk.root());
                    assert!(block.changes.windows(2).all(|rows| rows[0].0 < rows[1].0));
                    for (key, key_pointer, value_pointer) in pointers {
                        let row = &block.changes
                            [block.changes.binary_search_by_key(&&key, |row| &row.0).unwrap()];
                        assert_eq!(row.0.as_ptr(), key_pointer);
                        assert_eq!(row.1.as_ref().unwrap().as_ptr(), value_pointer);
                        assert_eq!(row.1, sdk.storage(&key).unwrap());
                    }
                    for child in &children {
                        let key = child.prefixed_storage_key();
                        let index = block
                            .changes
                            .binary_search_by(|row| row.0.as_slice().cmp(key.as_slice()))
                            .unwrap();
                        assert_eq!(block.changes[index].1, sdk.storage(key.as_slice()).unwrap());
                    }
                    assert_eq!(values(&mut block, &state).root(), *sdk.root());
                }
            }
        }
        let key = children[1].prefixed_storage_key().into_inner();
        let mut block = Unfinalized::new(
            Header {
                number: 1,
                parent_hash: H256::zero(),
                state_root: H256::zero(),
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            },
            vec![(key.clone(), Some(vec![1]))],
            children
                .iter()
                .map(|child| {
                    (child.storage_key().to_vec(), vec![(b"value".to_vec(), Some(vec![7; 80]))])
                })
                .collect(),
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        );
        let sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        let (expected, _) = sdk.full_storage_root(
            block.changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            children
                .iter()
                .map(|child| (child, core::iter::once((b"value".as_slice(), Some(&[7; 80][..]))))),
            StateVersion::V1,
        );
        for _ in 0..2 {
            assert_eq!(values(&mut block, &state).root(), expected);
            let root = block.changes.last().unwrap();
            assert_eq!(root.0, key);
            assert_eq!(root.1.as_ref().unwrap().len(), 32);
        }
        assert_eq!(state.merkle().unwrap().root(), EMPTY_TRIE_ROOT);
    }

    /// Entry and child roots are computed on the calling thread, whatever the store pool's width:
    /// every node a child update reads arrives on the caller's thread, and one and four store
    /// threads materialize the same state.
    #[test]
    fn child_roots_are_computed_on_the_calling_thread() {
        let children: Vec<_> =
            (0..4u8).map(|index| ChildInfo::new_default(&[b'c', index])).collect();
        let main: Vec<_> = (0..3u8)
            .flat_map(|entry| {
                (0..24u8).map(move |key| {
                    (
                        [[entry; 32].as_slice(), &[key; 3]].concat(),
                        vec![key; 8 + 8 * usize::from(key % 6)],
                    )
                })
            })
            .chain([(b"short".to_vec(), vec![5; 40])])
            .collect();
        let child = |index: u8| -> Vec<_> {
            (0..24u8)
                .map(|key| (vec![index, key], vec![key; 8 + 8 * usize::from(key % 6)]))
                .collect()
        };
        let main_delta: Vec<_> = [
            ([[0; 32].as_slice(), &[1; 3]].concat(), Some(vec![9; 48])),
            ([[0; 32].as_slice(), &[2; 3]].concat(), None),
            ([[1; 32].as_slice(), &[3; 3]].concat(), Some(vec![9; 4])),
            ([[2; 32].as_slice(), &[99; 3]].concat(), Some(vec![9; 64])),
            (b"short".to_vec(), Some(vec![6; 12])),
        ]
        .into();
        let child_delta = |index: u8| -> Vec<_> {
            vec![
                (vec![index, 1], Some(vec![index; 40])),
                (vec![index, 2], None),
                (vec![index, 99], Some(vec![index; 6])),
            ]
        };
        let sdk = |rows: Vec<(Option<ChildInfo>, StorageCollection)>, version| {
            let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
            sdk.insert(rows, version);
            sdk
        };
        for version in [StateVersion::V0, StateVersion::V1] {
            let present = |rows: Vec<(Vec<u8>, Vec<u8>)>| -> Vec<_> {
                rows.into_iter().map(|(key, value)| (key, Some(value))).collect()
            };
            let before = sdk(
                core::iter::once((None, present(main.clone())))
                    .chain((0..4).map(|index| {
                        (Some(children[usize::from(index)].clone()), present(child(index)))
                    }))
                    .collect(),
                version,
            );
            let mut after = sdk(Vec::new(), version);
            let mut rows = vec![(None, present(main.clone()))];
            rows[0].1.extend(main_delta.iter().cloned());
            for index in 0..4u8 {
                let mut child_rows = present(child(index));
                child_rows.extend(child_delta(index));
                rows.push((Some(children[usize::from(index)].clone()), child_rows));
            }
            after.insert(rows, version);
            let mut bootstrap = Vec::new();
            for info in core::iter::once(None).chain(children.iter().cloned().map(Some)) {
                let mut args = IterArgs::default();
                args.child_info = info.clone();
                bootstrap.extend(before.pairs(args).unwrap().map(|row| {
                    let (key, value) = row.unwrap();
                    crate::Row {
                        child: info.clone(),
                        key,
                        value: StorageBytes { hashed: hashed(version, value.len()), bytes: value },
                    }
                }));
            }
            let first = Header {
                number: 1,
                parent_hash: H256::zero(),
                state_root: *before.root(),
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            };
            let materialized = [1, 4].map(|threads| {
                let directory = shukuzo_test_utils::directory::scratch();
                let store = Store::open(
                    directory.path(),
                    chain(&[spec::fork(0, (first.hash(), first.number))]),
                    Vec::new(),
                    Some(crate::pruning::Pruning::default()),
                    crate::Resources {
                        hasher: crate::SeedableRandomState::fixed(),
                        pools: crate::Pools {
                            state: Arc::new(
                                ThreadPoolBuilder::new().num_threads(threads).build().unwrap(),
                            ),
                            closing: Arc::new(
                                ThreadPoolBuilder::new().num_threads(threads).build().unwrap(),
                            ),
                            sync: crate::sync::testing::observed,
                        },
                        budgets: crate::Budgets {
                            cache_bytes: 64 << 20,
                            open_files: crate::store::tests::OPEN_FILES,
                        },
                    },
                    None,
                    &crate::testing::RANDOMNESS,
                )
                .unwrap();
                let finalized = store
                    .chain()
                    .authority_set()
                    .advance(core::slice::from_ref(&first), None)
                    .unwrap()
                    .unwrap();
                let _ = {
                    let _import = store.import_lock().write();
                    store.bootstrap(bootstrap.iter().cloned().map(Ok), &finalized, None)
                }
                .unwrap();
                let state = store.state().unwrap();
                let mut block = Unfinalized::new(
                    Header {
                        number: 2,
                        parent_hash: first.hash(),
                        state_root: *after.root(),
                        extrinsics_root: H256::zero(),
                        digest: Default::default(),
                    },
                    main_delta.clone(),
                    (0..4u8)
                        .map(|index| {
                            (
                                children[usize::from(index)].storage_key().to_vec(),
                                child_delta(index),
                            )
                        })
                        .collect(),
                    version,
                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                );
                let updated = block.materialize(&state).unwrap();
                let delta = updated
                    .merkle(version, &|hash, prefix| state.flat().node(None, hash, &prefix))
                    .unwrap();
                let nodes = updated.transaction;
                let merkle = crate::state::successor(state.merkle().unwrap(), delta).unwrap();
                assert_eq!(merkle.root(), *after.root(), "{threads} threads");
                let caller = std::thread::current().id();
                let elsewhere = core::sync::atomic::AtomicUsize::new(0);
                let reads = core::sync::atomic::AtomicUsize::new(0);
                let read = |hash: &H256, prefix: Prefix<'_>| {
                    let _ = reads.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
                    if std::thread::current().id() != caller {
                        let _ = elsewhere.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
                    }
                    state.flat().node(None, hash, &prefix)
                };
                let deltas: Vec<_> = (0..4u8).map(child_delta).collect();
                let updates = children
                    .iter()
                    .zip(&deltas)
                    .map(|(info, delta)| (info.storage_key().to_vec(), delta.clone()))
                    .collect();
                let updated = crate::nodes::update::TrieUpdate::compute(
                    state.root(),
                    None,
                    Vec::new(),
                    updates,
                    version,
                    &read,
                )
                .unwrap();
                for info in &children {
                    assert_eq!(
                        updated
                            .main
                            .iter()
                            .find(
                                |(key, _)| key.as_slice() == info.prefixed_storage_key().as_slice()
                            )
                            .unwrap()
                            .1,
                        after.storage(&info.prefixed_storage_key()).unwrap(),
                    );
                }
                assert!(reads.into_inner() > 0, "{threads} threads");
                assert_eq!(
                    elsewhere.into_inner(),
                    0,
                    "{threads} threads: child reads off the calling thread"
                );
                (merkle, nodes, block.changes)
            });
            let [one, four] = materialized;
            assert!(one == four, "{version:?}");
        }
    }

    #[test]
    fn unfinalized_materialization_matches_sdk() {
        let directory = shukuzo_test_utils::directory::scratch();
        let chain = crate::store::tests::Signed::new();
        let store = chain.open(directory.path(), None);
        let parent = chain.headers[0].clone();
        let mut initial = sp_state_machine::new_in_mem::<BlakeTwo256>();
        initial.insert(
            vec![(
                None,
                chain.storage().top.into_iter().map(|(key, value)| (key, Some(value))).collect(),
            )],
            StateVersion::V1,
        );
        let child = ChildInfo::new_default(b"child");
        for number in 1..=16 {
            let version = if number % 2 == 0 { StateVersion::V0 } else { StateVersion::V1 };
            let changes = vec![
                (vec![1; 33], Some(vec![number as u8; 64])),
                (vec![2; 33], (number % 3 != 0).then(|| vec![number as u8; 12])),
                (b"short".to_vec(), Some(vec![number as u8; 48])),
                (vec![number as u8 + 10; 34], Some(vec![number as u8; 80])),
            ];
            let child_changes = vec![
                (b"a".to_vec(), Some(vec![number as u8; 48])),
                (b"b".to_vec(), (number % 2 == 0).then(|| vec![number as u8; 64])),
            ];
            let mut sdk = initial.clone();
            sdk.insert(
                vec![(None, changes.clone()), (Some(child.clone()), child_changes.clone())],
                version,
            );
            let header = Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                state_root: *sdk.root(),
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            };
            let block = Unfinalized::new(
                header,
                changes,
                vec![
                    (child.storage_key().to_vec(), vec![(b"b".to_vec(), Some(vec![99; 40]))]),
                    (child.storage_key().to_vec(), child_changes),
                ],
                version,
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            );
            let state = store.state().unwrap();
            let held = Materialized::new(&state, block).unwrap();
            let executed = state.above(&[&held]).unwrap();
            assert_eq!(executed.merkle().unwrap().root(), *sdk.root());
            let read = |hash: &H256, prefix: Prefix<'_>| executed.flat().node(None, hash, &prefix);
            let overlay = Delta::over(read, crate::SeedableRandomState::fixed());
            let overlay: &dyn HashDB<BlakeTwo256, Vec<u8>> = &overlay;
            for row in sdk.pairs(Default::default()).unwrap() {
                let (key, value) = row.unwrap();
                assert_eq!(
                    sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(
                        &overlay,
                        sdk.root(),
                        &key,
                        None,
                        None,
                    )
                    .unwrap(),
                    Some(value)
                );
            }
            let root = H256::from_slice(
                &sdk.storage(child.prefixed_storage_key().as_slice()).unwrap().unwrap(),
            );
            for key in [b"a", b"b"] {
                assert_eq!(
                    sp_trie::read_child_trie_value::<LayoutV1<BlakeTwo256>, _>(
                        child.keyspace(),
                        &overlay,
                        &root,
                        key,
                        None,
                        None,
                    )
                    .unwrap(),
                    sdk.child_storage(&child, key).unwrap()
                );
            }
        }
    }

    #[test]
    fn recreated_node_keeps_signed_transaction_records() {
        let chain = crate::store::tests::Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![(
                None,
                chain.storage().top.into_iter().map(|(key, value)| (key, Some(value))).collect(),
            )],
            StateVersion::V1,
        );
        let mut state = store.state().unwrap();
        let mut parent = chain.headers[0].clone();
        for value in [vec![7; 64], Vec::new(), vec![7; 64]] {
            let changes = vec![(b"recreate".to_vec(), (!value.is_empty()).then_some(value))];
            let header = Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                state_root: {
                    let mut next = sdk.clone();
                    next.insert(vec![(None, changes.clone())], StateVersion::V1);
                    *next.root()
                },
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            };
            let block = Unfinalized::new(
                header.clone(),
                changes.clone(),
                Vec::new(),
                StateVersion::V1,
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            );
            let mut actual = block.clone().materialize(&state).unwrap().transaction;
            let mut expected = sdk
                .storage_root(
                    changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    StateVersion::V1,
                )
                .1;
            assert_eq!(actual.drain(), expected.drain());
            let held = Materialized::new(&state, block).unwrap();
            state = state.above(&[&held]).unwrap();
            sdk.insert(vec![(None, changes)], StateVersion::V1);
            parent = header;
        }
    }

    #[test]
    fn child_deletion_reads_the_parent_root() {
        let directory = shukuzo_test_utils::directory::scratch();
        let child = ChildInfo::new_default(b"a");
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![
                (None, vec![(vec![1], Some(vec![1; 8]))]),
                (
                    Some(child.clone()),
                    vec![
                        (b"other".to_vec(), Some(vec![6; 8])),
                        (b"value".to_vec(), Some(vec![7; 8])),
                    ],
                ),
            ],
            StateVersion::V1,
        );
        let pairs = |sdk: &InMemoryBackend<BlakeTwo256>, child: Option<&ChildInfo>| {
            let mut args = IterArgs::default();
            args.child_info = child.cloned();
            sdk.pairs(args).unwrap().map(Result::unwrap).collect::<Vec<_>>()
        };
        let rows = pairs(&sdk, None)
            .into_iter()
            .map(|(key, value)| {
                Ok(crate::Row { child: None, key, value: StorageBytes::inline(value) })
            })
            .chain(pairs(&sdk, Some(&child)).into_iter().map(|(key, value)| {
                Ok(crate::Row {
                    child: Some(child.clone()),
                    key,
                    value: StorageBytes::inline(value),
                })
            }))
            .collect::<Vec<_>>();
        let first = Header {
            number: 1,
            parent_hash: H256::zero(),
            state_root: *sdk.root(),
            extrinsics_root: H256::zero(),
            digest: Default::default(),
        };
        let store = crate::store::tests::open(
            directory.path(),
            &[spec::fork(0, (first.hash(), first.number))],
        );
        let finalized = store
            .chain()
            .authority_set()
            .advance(core::slice::from_ref(&first), None)
            .unwrap()
            .unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(rows.into_iter(), &finalized, None)
        }
        .unwrap();
        let key = child.prefixed_storage_key().into_inner();
        for deleted in [&[&b"value"[..]][..], &[b"other", b"value"]] {
            let delta: Vec<_> = deleted.iter().map(|key| (key.to_vec(), None)).collect();
            let mut next = sp_state_machine::new_in_mem::<BlakeTwo256>();
            next.insert(
                vec![
                    (
                        None,
                        pairs(&sdk, None)
                            .into_iter()
                            .filter(|(key, _)| !key.starts_with(DEFAULT_CHILD_STORAGE_KEY_PREFIX))
                            .map(|(key, value)| (key, Some(value)))
                            .collect(),
                    ),
                    (
                        Some(child.clone()),
                        pairs(&sdk, Some(&child))
                            .into_iter()
                            .filter(|(key, _)| !deleted.contains(&key.as_slice()))
                            .map(|(key, value)| (key, Some(value)))
                            .collect(),
                    ),
                ],
                StateVersion::V1,
            );
            let mut block = Unfinalized::new(
                Header {
                    number: 2,
                    parent_hash: first.hash(),
                    state_root: *next.root(),
                    extrinsics_root: H256::zero(),
                    digest: Default::default(),
                },
                Vec::new(),
                vec![(child.storage_key().to_vec(), delta)],
                StateVersion::V1,
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            );
            assert_eq!(values(&mut block, &store.state().unwrap()).root(), *next.root());
            assert_eq!(block.changes, vec![(key.clone(), next.storage(&key).unwrap())]);
        }

        // A header matching an unproven main-trie root still cannot mint a State whose child
        // rows disagree with it.
        for explicit in [None, Some(vec![1]), Some(vec![0x55; 32])] {
            assert_ne!(sdk.storage(&key).unwrap(), explicit);
            let root = sdk
                .storage_root(
                    core::iter::once((key.as_slice(), explicit.as_deref())),
                    StateVersion::V1,
                )
                .0;
            let header = Header {
                number: first.number + 1,
                parent_hash: first.hash(),
                state_root: root,
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            };
            let state = sc_client_api::backend::Backend::state_at(
                &*store,
                first.hash(),
                TrieCacheContext::Trusted,
            )
            .unwrap();
            assert_eq!(
                state
                    .storage_root(
                        core::iter::once((key.as_slice(), explicit.as_deref())),
                        StateVersion::V1,
                    )
                    .0,
                root,
                "standalone roots retain the SDK's calculation contract"
            );
            let block = Unfinalized::new(
                header,
                vec![(key.clone(), explicit.clone())],
                Vec::new(),
                StateVersion::V1,
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            );
            let Err(error) = Materialized::new(&state, block) else {
                panic!("an uncomputed child root minted a State")
            };
            assert_eq!(error.kind(), crate::ErrorKind::Source);
            assert!(matches!(error, StoreError::ChildRootMismatch), "{error}");
            assert_eq!(state.merkle().unwrap().root(), *sdk.root());
            assert_eq!(state.child_storage(&child, b"value").unwrap(), Some(vec![7; 8]));
        }

        let state = store.state().unwrap();
        let block = Unfinalized::new(
            Header {
                number: first.number + 1,
                parent_hash: first.hash(),
                state_root: *sdk.root(),
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            },
            vec![(key.clone(), sdk.storage(&key).unwrap())],
            Vec::new(),
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        );
        let held = Materialized::new(&state, block).unwrap();
        assert_eq!(state.above(&[&held]).unwrap().merkle().unwrap().root(), *sdk.root());
        assert!(held.changes.main().is_empty());
        assert_eq!(held.changes.children_len(), 0);
    }

    /// A block's changes keep only its state transition: a write of the value and form the parent
    /// holds, in the main trie or a child trie, and a removal of a key the parent lacks are
    /// dropped from SDK import; a write of a value in another hashed form is kept, because it
    /// changes the root. The archive API separately preserves its supplied logical writes.
    #[test]
    fn materialization_keeps_only_the_transition() {
        let directory = shukuzo_test_utils::directory::scratch();
        let child = ChildInfo::new_default(b"a");
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![
                (
                    None,
                    vec![
                        (b"kept".to_vec(), Some(vec![1; 8])),
                        (b"inline".to_vec(), Some(vec![3; 40])),
                    ],
                ),
                (Some(child.clone()), vec![(b"value".to_vec(), Some(vec![7; 8]))]),
            ],
            StateVersion::V0,
        );
        let mut rows: Vec<_> = sdk
            .pairs(Default::default())
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                Ok(crate::Row { child: None, key, value: StorageBytes::inline(value) })
            })
            .collect();
        let mut args = IterArgs::default();
        args.child_info = Some(child.clone());
        rows.extend(sdk.pairs(args).unwrap().map(|row| {
            let (key, value) = row.unwrap();
            Ok(crate::Row { child: Some(child.clone()), key, value: StorageBytes::inline(value) })
        }));
        let first = Header {
            number: 1,
            parent_hash: H256::zero(),
            state_root: *sdk.root(),
            extrinsics_root: H256::zero(),
            digest: Default::default(),
        };
        let store = crate::store::tests::open(
            directory.path(),
            &[spec::fork(0, (first.hash(), first.number))],
        );
        let finalized = store
            .chain()
            .authority_set()
            .advance(core::slice::from_ref(&first), None)
            .unwrap()
            .unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(rows.into_iter(), &finalized, None)
        }
        .unwrap();
        let changes = vec![
            (b"absent".to_vec(), None),
            (b"inline".to_vec(), Some(vec![3; 40])),
            (b"kept".to_vec(), Some(vec![1; 8])),
            (b"new".to_vec(), Some(vec![2; 8])),
        ];
        let delta = vec![(b"gone".to_vec(), None), (b"value".to_vec(), Some(vec![7; 8]))];
        let mut next = sdk.clone();
        next.insert(
            vec![(None, changes.clone()), (Some(child.clone()), delta.clone())],
            StateVersion::V1,
        );
        let block = Unfinalized::new(
            Header {
                number: 2,
                parent_hash: first.hash(),
                state_root: *next.root(),
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            },
            changes,
            vec![(child.storage_key().to_vec(), delta)],
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        );
        let state = store.state().unwrap();
        let (_, transaction) = state.full_storage_root(
            block.changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            block
                .children
                .iter()
                .map(|(child, rows)| (ChildInfo::new_default(child), rows))
                .collect::<Vec<_>>()
                .iter()
                .map(|(child, rows)| {
                    (child, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                }),
            block.version,
        );
        crate::changes::tests::OLD_VALUE_READS.with(|reads| reads.set(0));
        drop(transaction);
        let held = Materialized::new(&state, block).unwrap();
        crate::changes::tests::OLD_VALUE_READS.with(|reads| {
            assert_eq!(reads.get(), 0, "the update must supply old values without flat reads");
        });
        assert_eq!(
            held.changes.main().to_vec(),
            vec![(b"inline".to_vec(), Some(vec![3; 40])), (b"new".to_vec(), Some(vec![2; 8])),]
        );
        assert_eq!(held.changes.children_len(), 0);
    }

    #[test]
    fn held_index_nodes_are_bounded() {
        let per = crate::unfinalized::UNFINALIZED_INDICES / crate::unfinalized::UNFINALIZED_BLOCKS;
        let changes = |rows: usize| {
            Arc::new(
                crate::changes::Changes::new(
                    1,
                    StateVersion::V1,
                    vec![(Vec::new(), None); rows],
                    Vec::new(),
                    Vec::new(),
                )
                .unwrap(),
            )
        };
        let header = |number: u32| Header {
            number,
            parent_hash: H256::zero(),
            state_root: H256::zero(),
            extrinsics_root: H256::zero(),
            digest: Default::default(),
        };
        let materialized = |changes: Arc<crate::changes::Changes>| {
            Arc::new(Materialized {
                before_ethereum: false,
                header: header(1),
                hash: header(1).hash(),
                overlay: crate::state::BlockOverlay::new(
                    Arc::new(crate::state::NonCanonicalOverlay::unbounded()),
                    Arc::clone(&changes),
                    crate::changes::Journal::default(),
                )
                .unwrap(),
                changes,
                code: None,
            })
        };
        let block = |number: u32, state: &Arc<Materialized>| crate::unfinalized::Imported {
            header: header(number),
            hash: header(number).hash(),
            body: None,
            justifications: None,
            state: Some((Arc::clone(state), StateVersion::V1)),
            order: u64::from(number),
        };
        // Each held block shares one materialization whose rows make `per` key-index nodes.
        let shared = materialized(changes(per));
        assert_eq!(crate::generation::change_count(&shared.changes), per);
        let mut tree = crate::unfinalized::Tree::new(
            crate::unfinalized::Leaves::new(),
            None,
            crate::SeedableRandomState::fixed(),
        );
        for number in 1..crate::unfinalized::UNFINALIZED_BLOCKS as u32 {
            let held = block(number, &shared);
            let _ = tree.blocks.insert(held.hash, Arc::new(held));
        }
        let number = crate::unfinalized::UNFINALIZED_BLOCKS as u32;
        let Err(refused) = tree.update(
            Some(block(number, &materialized(changes(per + 1)))),
            crate::unfinalized::Finality::None,
            None,
            None,
        ) else {
            panic!("a block beyond the held change count is refused");
        };
        assert_eq!(refused.kind(), crate::ErrorKind::Exhausted);
        assert!(matches!(refused, StoreError::TooManyIndexNodes), "{refused}");
        let _ = tree
            .update(Some(block(number, &shared)), crate::unfinalized::Finality::None, None, None)
            .unwrap();
    }

    /// Writes of block `number` in four 32-byte key regions and one short key, `seed` telling
    /// sibling blocks apart.
    fn written(number: u32, seed: u8) -> StorageCollection {
        (0..4u8)
            .map(|region| {
                let key = [[region * 64 + seed; 32].as_slice(), &number.to_le_bytes()].concat();
                (key, Some(vec![seed; 40]))
            })
            .chain(core::iter::once((number.to_le_bytes().to_vec(), Some(vec![seed]))))
            .collect()
    }

    /// The finality an archive authenticates for `headers`, a chain above `store`'s finalized
    /// head: the last block's by its justification, each other as an ancestor of the last.
    fn finalities(
        chain: &crate::store::backend::tests::Signed,
        store: &Store,
        headers: &[Header],
    ) -> Vec<crate::finality::Finalized> {
        let last = store
            .authority_set()
            .advance(headers, Some(&chain.justify(headers.last().unwrap())))
            .unwrap()
            .unwrap();
        let mut finalized = vec![last];
        for header in headers.iter().rev().skip(1) {
            let parent = finalized.last().unwrap().parent(header.clone()).unwrap();
            finalized.push(parent);
        }
        finalized.reverse();
        finalized
    }

    /// `block` staged over its held parent, with the merkle deltas staging applied to merkle
    /// values.
    fn staged(
        store: &Store,
        block: crate::Candidate,
        finalized: &crate::finality::Finalized,
    ) -> (crate::Staged, usize) {
        let _import = store.import_lock().write();
        crate::state::tests::MERKLE_VIEWS.with(|views| views.set(0));
        let staged = store.stage(block, finalized).unwrap();
        (staged, crate::state::tests::MERKLE_VIEWS.with(core::cell::Cell::get))
    }

    /// The rows of `table` in `store`'s chain database, owned.
    fn rows<K: redb::Key + 'static, V: redb::Value + 'static, T>(
        store: &Store,
        table: redb::TableDefinition<'_, K, V>,
        owned: impl Fn(K::SelfType<'_>, V::SelfType<'_>) -> T,
    ) -> Vec<T> {
        let read = redb::ReadableDatabase::begin_read(&*store.core().db).unwrap();
        let table = read.open_table(table).unwrap();
        redb::ReadableTable::iter(&table)
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                owned(key.value(), value.value())
            })
            .collect()
    }

    /// Staging a block over a held chain applies no merkle delta to merkle values at any depth
    /// of its batch: the state root is the trie update's, checked against the header, and the
    /// block keeps only its delta. A finalized staged batch stores the rows and state that
    /// committing its blocks one by one stores, and each held block reads its own state.
    #[test]
    fn staging_derives_no_merkle_values_and_stores_what_commits_store() {
        let mut chain = crate::store::backend::tests::Signed::new();
        // No file range ends within the batch.
        chain.blocks_per_file = 4096;
        let mut sdk = InMemoryBackend::<BlakeTwo256>::from((chain.storage(), StateVersion::V1));
        let mut headers = vec![chain.headers[0].clone()];
        let mut writes = Vec::new();
        for _ in 0..crate::store::SEGMENT_BLOCKS {
            let parent = headers.last().unwrap();
            let main = written(parent.number + 1, 1);
            sdk.insert([(None, main.clone())], StateVersion::V1);
            headers.push(shukuzo_test_support::history::child(parent, *sdk.root()));
            writes.push(main);
        }
        let headers = headers.split_off(1);
        let staging_directory = shukuzo_test_utils::directory::scratch();
        let committing_directory = shukuzo_test_utils::directory::scratch();
        let staging = chain.open(staging_directory.path(), None);
        let committing = chain.open(committing_directory.path(), None);
        let finalized = finalities(&chain, &staging, &headers);
        let block = |index: usize| crate::Candidate {
            changes: Unfinalized::new(
                headers[index].clone(),
                writes[index].clone(),
                Vec::new(),
                StateVersion::V1,
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            ),
            body: shukuzo_test_support::history::empty_body(),
            version: StateVersion::V0,
        };
        let mut batch = Vec::new();
        for (index, finalized) in finalized.iter().enumerate() {
            let (staged, applied) = staged(&staging, block(index), finalized);
            assert_eq!(applied, 0, "merkle deltas applied staging at held depth {index}");
            batch.push(staged);
        }
        for (header, main) in headers.iter().zip(&writes) {
            let state = sc_client_api::Backend::state_at(
                &*staging,
                header.hash(),
                TrieCacheContext::Untrusted,
            )
            .unwrap();
            assert_eq!(state.merkle().unwrap().root(), header.state_root);
            for (key, value) in main {
                assert_eq!(&state.storage(key).unwrap(), value);
            }
        }
        {
            let _import = staging.import_lock().write();
            staging.finalize(&batch).unwrap();
        }
        for (index, finalized) in finalized.iter().enumerate() {
            let _import = committing.import_lock().write();
            let _ = committing.commit(block(index), finalized).unwrap();
        }
        for store in [&staging, &committing] {
            let state = store.state().unwrap();
            assert_eq!(state.merkle().unwrap().root(), headers.last().unwrap().state_root);
        }
        assert_eq!(
            staging.state().unwrap().merkle().unwrap(),
            committing.state().unwrap().merkle().unwrap()
        );
        let changes = |store| {
            rows(store, crate::changes::CHANGES, |key, value| (key, value.map(<[u8]>::to_vec)))
        };
        assert_eq!(changes(&staging), changes(&committing));
        let bodies = |store| rows(store, crate::block::BODIES, |key, value| (key, value.to_vec()));
        assert_eq!(bodies(&staging), bodies(&committing));
        // The revision counts later facts: a staged block's row gains its proof at finality.
        let blocks = |store| {
            rows(
                store,
                crate::block::BLOCKS,
                |key, crate::block::Row { header, body: version, proofs, .. }| {
                    (key, header.to_vec(), version, proofs.map(<[u8]>::to_vec))
                },
            )
        };
        assert_eq!(blocks(&staging), blocks(&committing));
    }

    /// Two children staged over one held block each start from that block's state, and a child
    /// staged over the first after the second became best starts from the first's.
    #[test]
    fn sibling_blocks_stage_over_their_held_parent() {
        let mut chain = crate::store::backend::tests::Signed::new();
        chain.blocks_per_file = 4096;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let mut sdk = InMemoryBackend::<BlakeTwo256>::from((chain.storage(), StateVersion::V1));
        let extend = |sdk: &mut InMemoryBackend<BlakeTwo256>, parent: &Header, seed: u8| {
            let main = written(parent.number + 1, seed);
            sdk.insert([(None, main.clone())], StateVersion::V1);
            (shukuzo_test_support::history::child(parent, *sdk.root()), main)
        };
        let block = |header: &Header, main: &StorageCollection| crate::Candidate {
            changes: Unfinalized::new(
                header.clone(),
                main.clone(),
                Vec::new(),
                StateVersion::V1,
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            ),
            body: shukuzo_test_support::history::empty_body(),
            version: StateVersion::V0,
        };
        let first = extend(&mut sdk, &chain.headers[0], 1);
        let (_, applied) = staged(
            &store,
            block(&first.0, &first.1),
            &finalities(&chain, &store, core::slice::from_ref(&first.0))[0],
        );
        assert_eq!(applied, 0);
        let mut left_sdk = sdk.clone();
        let left = extend(&mut left_sdk, &first.0, 2);
        let right = extend(&mut sdk, &first.0, 3);
        let above = extend(&mut left_sdk, &left.0, 4);
        for (path, (header, main)) in [
            (vec![first.0.clone(), left.0.clone()], &left),
            (vec![first.0.clone(), right.0.clone()], &right),
            (vec![first.0.clone(), left.0.clone(), above.0.clone()], &above),
        ] {
            let finalized = finalities(&chain, &store, &path).pop().unwrap();
            let (_, applied) = staged(&store, block(header, main), &finalized);
            assert_eq!(applied, 0, "block {}", header.number);
        }
        for (header, main) in [&first, &left, &right, &above] {
            let state = sc_client_api::Backend::state_at(
                &*store,
                header.hash(),
                TrieCacheContext::Untrusted,
            )
            .unwrap();
            assert_eq!(state.merkle().unwrap().root(), header.state_root);
            for (key, value) in main {
                assert_eq!(&state.storage(key).unwrap(), value);
            }
        }
        let state =
            sc_client_api::Backend::state_at(&*store, right.0.hash(), TrieCacheContext::Untrusted)
                .unwrap();
        assert_eq!(state.storage(&left.1[0].0).unwrap(), None);
    }

    /// Staging refuses the changes of a block other than the finalized one it names.
    #[test]
    fn staging_refuses_changes_of_another_block() {
        let mut chain = crate::store::backend::tests::Signed::new();
        chain.blocks_per_file = 4096;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let mut sdk = InMemoryBackend::<BlakeTwo256>::from((chain.storage(), StateVersion::V1));
        let mut other = sdk.clone();
        let parent = &chain.headers[0];
        let main = written(parent.number + 1, 1);
        sdk.insert([(None, main.clone())], StateVersion::V1);
        let header = shukuzo_test_support::history::child(parent, *sdk.root());
        let sibling = written(parent.number + 1, 2);
        other.insert([(None, sibling.clone())], StateVersion::V1);
        let sibling = Unfinalized::new(
            shukuzo_test_support::history::child(parent, *other.root()),
            sibling,
            Vec::new(),
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        );
        let finalized = finalities(&chain, &store, core::slice::from_ref(&header)).remove(0);
        let _import = store.import_lock().write();
        let Err(refused) = store.stage(
            crate::Candidate {
                changes: sibling,
                body: shukuzo_test_support::history::empty_body(),
                version: StateVersion::V0,
            },
            &finalized,
        ) else {
            panic!("a sibling's changes are refused");
        };
        assert!(matches!(refused, StoreError::ChangesMismatch), "{refused}");
    }

    /// `Parents` holds a node only under the hash of its bytes, so a node supplied under another
    /// node's hash, which could pass the root check yet write values the parent lacks, cannot be
    /// expressed; the only way in hashes the bytes.
    #[test]
    fn parents_hold_a_node_only_under_its_hash() {
        let chain = crate::store::backend::tests::Signed::new();
        let parent = &chain.headers[0];
        let mut parents = super::Parents::seeded(crate::SeedableRandomState::fixed());
        let forged = b"not a node";
        let (hash, new) = parents.insert(forged);
        assert!(new);
        assert_eq!(hash, <BlakeTwo256 as sp_runtime::traits::Hash>::hash(forged));
        assert_eq!(parents.get(&hash).as_deref(), Some(&forged[..]));
        assert_eq!(parents.get(&parent.state_root), None);
        assert_eq!(parents.insert(forged), (hash, false));
        let mut taken = super::Parents::seeded(crate::SeedableRandomState::fixed());
        assert_eq!(taken.take(&mut parents, &parent.state_root), None);
        assert_eq!(taken.take(&mut parents, &hash), Some((forged.len(), true)));
        assert_eq!(taken.get(&hash).as_deref(), Some(&forged[..]));
        assert_eq!(parents.get(&hash), None);
        assert_eq!(taken.take(&mut parents, &hash), None);
        assert_eq!(parents.drain().len(), 0);
        let mut parents = taken;
        assert_eq!(
            parents.clone().drain().into_iter().collect::<Vec<_>>(),
            vec![(hash, (forged.to_vec(), 1))]
        );
        // reason: the parent's own root node, held under its hash, materializes the block as the
        // store's nodes do.
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let state = store.state().unwrap();
        let root =
            state.flat().node(None, &parent.state_root, &hash_db::EMPTY_PREFIX).unwrap().unwrap();
        assert_eq!(parents.insert(&root), (parent.state_root, true));
        let block = Unfinalized::new(
            shukuzo_test_support::history::child(parent, parent.state_root),
            vec![(b"key".to_vec(), Some(b"value".to_vec()))],
            Vec::new(),
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        );
        let expected = block.clone().materialize(&state).unwrap().root;
        let mut block = Unfinalized { parents, ..block };
        assert_eq!(block.materialize(&state).unwrap().root, expected);
    }
}
