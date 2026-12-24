use std::collections::HashSet;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use parking_lot::RwLock;
use redb::{ReadTransaction, ReadableDatabase as _, ReadableTable as _};
use sc_client_api::UsageInfo;
use sc_client_api::backend::{
    self, BlockImportOperation as _, LocalBackend, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::StorageBytes;
use sp_blockchain::{Backend as _, HeaderBackend, HeaderMetadata as _};
use sp_core::H256;
use sp_core::offchain::storage::InMemOffchainStorage;
use sp_runtime::traits::BlakeTwo256;
use sp_runtime::{Justification, Justifications, OpaqueExtrinsic};
use sp_state_machine::{
    BackendTransaction, ChildStorageCollection, IndexOperation, StorageCollection,
};
use sp_storage::{StateVersion, Storage};

use crate::finality::AuthoritySet;
use crate::store::{Committed, Finalizing, Lease, Recorder, StateRows};
use crate::unfinalized::{Finality, FinalityDisposition, Imported, Materialized, Tree, TreeUpdate};
use crate::{BlockTrie, Store, StoreError, Unfinalized, limits};

/// A block's header, body, received justifications and leaf state, as `set_block_data` supplies
/// them.
#[derive(Debug, Clone, PartialEq)]
struct Submission {
    header: Header,
    body: Option<Vec<u8>>,
    justifications: Option<Justifications>,
    leaf: NewBlockState,
}

/// One SDK client operation over the store: a block with its logical changes or replacing state,
/// auxiliary writes, finality marks and a new best block. The SDK client's import lock serializes
/// operations.
#[derive(Default)]
pub struct BlockImportOperation {
    parent: Option<BlockTrie>,
    transaction: BackendTransaction<BlakeTwo256>,
    block: Option<Submission>,
    changes: Option<(StorageCollection, ChildStorageCollection)>,
    storage: Option<Reset>,
    /// The sync target's state handed to this import's preparation when the operation began.
    received: Option<(H256, crate::prepare::Target)>,
    aux: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    finalized: Vec<(H256, Option<Justification>)>,
    head: Option<H256>,
}

impl core::fmt::Debug for BlockImportOperation {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("BlockImportOperation").field("head", &self.head).finish_non_exhaustive()
    }
}

/// The state an operation resets to: the SDK's pairs under their version, or a sync target's state
/// bound to its authenticated block.
enum Reset {
    Pairs(Box<crate::genesis::Rooted>),
    Target(crate::prepare::Target),
}

/// What an operation hands to the import of its block: the parent's state, the SDK's transaction
/// and logical changes, and the state the block replaces the store's with.
struct Parts<'parent> {
    parent: &'parent mut Option<BlockTrie>,
    transaction: BackendTransaction<BlakeTwo256>,
    changes: Option<(StorageCollection, ChildStorageCollection)>,
    storage: Option<Reset>,
}

/// What the verification of a state import settles: the blocks kept below its target, the target,
/// the authority set verified at it and the change that set enacted there.
struct VerifiedImport {
    kept: crate::store::WarpHistory,
    target: crate::finality::Finalized,
    authorities: AuthoritySet,
    change: Option<(u64, u32)>,
}

/// What an operation's block leaves for its commit: a finalized block's recorded facts, the block
/// held unfinalized or the one imported final with its justification, and the best block.
struct Imports {
    recording: Option<FinalizedReimport>,
    imported: Option<Imported>,
    pending: Option<(Imported, Option<Vec<u8>>)>,
    best: Option<H256>,
}

/// Later facts of a finalized block, prepared under closing and published with its SDK operation.
pub(crate) struct FinalizedReimport {
    header: Header,
    body: Option<(StateVersion, Vec<u8>)>,
    proofs: Vec<crate::close::gap::Proved>,
}

impl FinalizedReimport {
    /// The caller holds closing from this preparation through the commit that records it.
    pub(crate) fn prepare<'store, 'reimport>(
        &'reimport self,
        store: &'store Store,
    ) -> Result<PreparedReimport<'store, 'reimport>, StoreError> {
        let staging = store.pending()?;
        let appended = crate::close::gap::advanced_appended(store)?;
        let mut written = crate::close::gap::prepare_justifications(
            store,
            staging.path(),
            &self.proofs,
            appended,
        )?;
        if let Some((version, body)) = &self.body
            && crate::store::blockchain::Read::new(store, store.core.files.read())
                .encoded_body(&self.header.hash(), |encoded, refuse| {
                    for extrinsic in crate::block::extrinsics(encoded, refuse)? {
                        let _ = extrinsic?;
                    }
                    Ok(())
                })?
                .is_none()
        {
            written.push(crate::close::gap::prepare_body(
                store,
                staging.path(),
                self.header.number,
                *version,
                body,
            )?);
        }
        let files = store.core.files.write();
        Ok(PreparedReimport {
            store,
            reimport: self,
            directory: staging,
            written,
            appended,
            persisted: 0,
            files,
        })
    }
}

/// Staged replacement files for a finalized reimport, cleaned up on drop unless retired.
#[clippy::has_significant_drop]
pub(crate) struct PreparedReimport<'store, 'reimport> {
    store: &'store Store,
    reimport: &'reimport FinalizedReimport,
    directory: tempfile::TempDir,
    written: Vec<crate::close::Replacement>,
    appended: u32,
    persisted: usize,
    #[expect(
        dead_code,
        reason = "keeps the files write lock held until the reimport retires or rolls back"
    )]
    files: parking_lot::RwLockWriteGuard<'store, ()>,
}

impl PreparedReimport<'_, '_> {
    pub(crate) fn write(
        &mut self,
        transaction: &redb::WriteTransaction,
        next: &mut crate::store::Published,
    ) -> Result<(), StoreError> {
        let mut files = transaction.open_table(crate::store::FILES)?;
        for file in &self.written {
            if !file.removed.matches(&files)? {
                return Err(StoreError::CatalogueMismatch);
            }
        }
        for file in &self.written {
            let claim = &file.record;
            let destination = self.store.core.shared.directory.join(claim.file.name());
            std::fs::rename(self.directory.path().join(claim.file.name()), &destination)
                .map_err(crate::error::access(&destination))?;
            self.persisted += 1;
        }
        if self.persisted > 0 {
            crate::store::sync_directory(
                &self.store.core.writes,
                &self.store.core.shared.directory,
            );
        }
        crate::close::gap::install(
            self.store,
            &mut self.written,
            next,
            &mut files,
            &mut transaction.open_table(crate::store::CATALOGUE_REVISION)?,
        )?;
        if !self.reimport.proofs.is_empty() {
            let _ = transaction
                .open_table(crate::store::METADATA)?
                .insert(crate::store::APPENDED, self.appended)?;
        }
        crate::close::gap::appended_to_head(next, &self.reimport.proofs);
        if !crate::close::holds(
            &files,
            &crate::file::Kind::Chain(crate::file::Chain::Block),
            &crate::file::Range::Changes(self.reimport.header.number..=self.reimport.header.number),
        )? {
            crate::block::insert(
                &mut transaction.open_table(crate::block::BLOCKS)?,
                &mut transaction.open_table(crate::block::BODIES)?,
                &self.reimport.header.hash(),
                &self.reimport.header,
                None,
                self.reimport.proofs.iter().map(|proved| {
                    (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proved.proof.as_slice())
                }),
                u64::from(self.appended),
            )?;
        }
        Ok(())
    }

    pub(crate) fn retire(mut self) {
        self.persisted = 0;
        for file in &self.written {
            file.removed.retire_except(Some(&file.record.file));
        }
    }
}

impl Drop for PreparedReimport<'_, '_> {
    fn drop(&mut self) {
        if self.persisted == 0 {
            return;
        }
        // `files` stays held until this owner drops. A commit error can follow an applied commit,
        // so decide ownership from the database, not publication.
        let cleanup: Result<(), StoreError> = (|| {
            let read = self.store.core.db.begin_read()?;
            let files = read.open_table(crate::store::FILES)?;
            let mut unrecorded = Vec::new();
            // reason: `write` persists the prepared files in order, and `close::replace` records
            // each at its first block, so one keyed read decides each persisted file's owner.
            for written in self.written.iter().take(self.persisted) {
                let claim = &written.record;
                let recorded = files
                    .get((written.kind.clone(), *written.record.range.blocks().start()))?
                    .is_some_and(|row| row.value().file == claim.file);
                if recorded {
                    written.removed.retire_except(Some(&claim.file));
                } else {
                    unrecorded.push(claim.file.hash());
                }
            }
            drop((files, read));
            crate::prune::unlink(self.store, unrecorded)?;
            crate::store::sync_directory(
                &self.store.core.writes,
                &self.store.core.shared.directory,
            );
            Ok(())
        })();
        if let Err(error) = cleanup {
            // An unreadable database or failed unlink needs restart's unreferenced-file sweep.
            log::error!(
                "Cannot clean re-import files; reopen store: {}",
                shukuzo_core::error::report(&error)
            );
        }
    }
}

impl BlockImportOperation {
    /// Keeps the prepared pairs and their tries together until commit.
    pub fn install_state(&mut self, state: crate::genesis::Rooted) {
        self.storage = Some(Reset::Pairs(Box::new(state)));
    }

    /// The handed target's root, when the SDK client resets to exactly that state's `:code`,
    /// which it reads the target's state version from.
    fn received(
        &mut self,
        hash: &H256,
        target: crate::prepare::Target,
        storage: &Storage,
    ) -> Result<H256, StoreError> {
        let header = target.header();
        if header.hash() != *hash {
            return Err(StoreError::from(sp_blockchain::Error::InvalidState));
        }
        let block = header.number;
        if !storage.children_default.is_empty() || storage.top.len() != 1 {
            return Err(StoreError::ImportedKeys { block });
        }
        let supplied = storage.top.get(sp_storage::well_known_keys::CODE);
        let code = match &target {
            crate::prepare::Target::Received(completed) => {
                supplied == completed.value(None, sp_storage::well_known_keys::CODE)?.as_ref()
            }
            crate::prepare::Target::Committed { block: materialized, body: _ } => {
                supplied.map(|code| crate::code::history::hash(code)) == materialized.code
            }
        };
        if !code {
            return Err(StoreError::ImportedCode { block });
        }
        let root = header.state_root;
        self.storage = Some(Reset::Target(target));
        Ok(root)
    }
}

impl backend::BlockImportOperation<Block> for BlockImportOperation {
    type State = BlockTrie;

    fn state(&self) -> sp_blockchain::Result<Option<&Self::State>> {
        Ok(self.parent.as_ref())
    }

    // plainstyle-allow(accessor-prefix): the SDK's `BlockImportOperation` trait fixes this method name.
    fn set_block_data(
        &mut self,
        header: Header,
        body: Option<Vec<OpaqueExtrinsic>>,
        indexed_body: Option<Vec<Vec<u8>>>,
        justifications: Option<Justifications>,
        state: NewBlockState,
    ) -> sp_blockchain::Result<()> {
        if indexed_body.is_some_and(|indexed| !indexed.is_empty()) {
            return Err(refused_index());
        }
        // reason: `sc-client-db` asserts one block per operation
        // (`substrate/client/db/src/lib.rs:916`); a second is refused, the first kept.
        if self.block.is_some() {
            return Err(sp_blockchain::Error::Backend(String::from(
                "Only one block per operation is allowed",
            )));
        }
        // reason: the store keeps a body as the network encodes it; this is its one encoding,
        // into a buffer of its exact size: `Encode for [T]` reserves only the slice's in-memory
        // size, so `encode` would grow and copy the buffer while it writes a large body.
        let body = match body {
            Some(extrinsics) => {
                let mut encoded = Vec::with_capacity(extrinsics.encoded_size());
                extrinsics.encode_to(&mut encoded);
                Some(encoded)
            }
            None => None,
        };
        self.block = Some(Submission { header, body, justifications, leaf: state });
        Ok(())
    }

    /// Moves the SDK transaction into the block that owns its node records.
    fn update_db_storage(
        &mut self,
        update: BackendTransaction<BlakeTwo256>,
    ) -> sp_blockchain::Result<()> {
        self.transaction.consolidate(update);
        Ok(())
    }

    // plainstyle-allow(accessor-prefix): the SDK's `BlockImportOperation` trait fixes this method name.
    fn set_genesis_state(
        &mut self,
        storage: Storage,
        commit: bool,
        state_version: StateVersion,
    ) -> sp_blockchain::Result<H256> {
        let state = crate::genesis::Rooted::try_new(storage, state_version)?;
        let root = state.root();
        if commit {
            self.install_state(state);
        }
        Ok(root)
    }

    fn reset_storage(
        &mut self,
        storage: Storage,
        state_version: StateVersion,
    ) -> sp_blockchain::Result<H256> {
        let root = match self.received.take() {
            Some((hash, target)) => self.received(&hash, target, &storage)?,
            None => self.set_genesis_state(storage, true, state_version)?,
        };
        Ok(root)
    }

    fn update_storage(
        &mut self,
        update: StorageCollection,
        child_update: ChildStorageCollection,
    ) -> sp_blockchain::Result<()> {
        self.changes = Some((update, child_update));
        Ok(())
    }

    fn insert_aux<I: IntoIterator<Item = (Vec<u8>, Option<Vec<u8>>)>>(
        &mut self,
        ops: I,
    ) -> sp_blockchain::Result<()> {
        self.aux.extend(ops);
        Ok(())
    }

    fn mark_finalized(
        &mut self,
        hash: H256,
        justification: Option<Justification>,
    ) -> sp_blockchain::Result<()> {
        self.finalized.push((hash, justification));
        Ok(())
    }

    fn mark_head(&mut self, hash: H256) -> sp_blockchain::Result<()> {
        // reason: `sc-client-db` asserts one head per operation
        // (`substrate/client/db/src/lib.rs:987`); a second is refused, the first kept.
        if self.head.is_some() {
            return Err(sp_blockchain::Error::Backend(String::from(
                "Only one set head per operation is allowed",
            )));
        }
        self.head = Some(hash);
        Ok(())
    }

    fn update_transaction_index(
        &mut self,
        index: Vec<IndexOperation>,
    ) -> sp_blockchain::Result<()> {
        if index.is_empty() {
            return Ok(());
        }
        Err(refused_index())
    }

    /// The store reports no block gap, so the SDK's gap sync never starts; its backfill fills below
    /// the warp target newest first.
    // plainstyle-allow(accessor-prefix): the SDK's `BlockImportOperation` trait fixes this method name.
    fn set_create_gap(&mut self, _: bool) {}
}

fn refused_index() -> sp_blockchain::Error {
    sp_blockchain::Error::from(StoreError::UnsupportedRequest)
}

/// The refusal to pin `hash`, whose state the store pruned or never held.
fn discarded(hash: &H256) -> sp_blockchain::Error {
    sp_blockchain::Error::UnknownBlock(format!(
        "Unable to pin: state already discarded for `{hash:?}`"
    ))
}

/// The held blocks from the oldest held ancestor of `hash` through `hash`, including blocks
/// displaced while pinned.
fn held_chain(tree: &Tree, hash: &H256) -> Vec<Arc<Imported>> {
    let mut chain: Vec<_> =
        core::iter::successors(tree.get(hash), |block| tree.get(&block.header.parent_hash))
            .cloned()
            .collect();
    chain.reverse();
    chain
}

/// The publication and held lineage captured for one leased state read.
struct Resolved {
    lease: Lease,
    number: Option<u32>,
    published: Arc<Committed>,
    chain: Vec<Arc<Imported>>,
}

/// Captured publication, lease, and branch for reading missed keys in one batch.
struct ValueSource {
    published: Arc<Committed>,
    number: u32,
    lease: Lease,
    branch: Arc<crate::state::held::Branch>,
}

/// Output slots filled from the value cache and held branch, plus indices still needing storage.
struct CollectedValues {
    output: Vec<Option<Vec<u8>>>,
    missed: Vec<usize>,
    #[expect(dead_code, reason = "holds the missed-index reservation until read_missed finishes")]
    missed_charge: shukuzo_core::memory::Charge,
}

/// The number of the head when it is `hash`.
fn head_number(published: &Committed, hash: &H256) -> Option<u32> {
    published.published.committed.filter(|head| head.hash() == *hash).map(|head| head.number())
}

/// A block `fold_marked` folds: with the proof, body and state version of its row that this
/// operation supplies.
#[expect(
    clippy::rc_buffer,
    reason = "the body is the `Arc<Vec<u8>>` that `Imported` and `Finalizing` share"
)]
struct FinalizingInput {
    block: Arc<Imported>,
    proof: Option<Vec<u8>>,
    body: Option<Arc<Vec<u8>>>,
    blob: Option<StateVersion>,
}

/// The finality an operation marks: the last committed block it finalizes, with its proof, then
/// the held blocks after it.
struct Marked {
    committed: Option<(u32, Option<Vec<u8>>)>,
    held: Vec<FinalizingInput>,
    disposition: FinalityDisposition,
}

const _: () =
    assert!(size_of::<FinalizingInput>() == 48, "a held block, its proof, body and state version");

/// A marked finality folded: the authority set it leaves, the set changes it enacted, and the
/// held blocks it commits.
struct MarkedFold {
    authorities: AuthoritySet,
    enacted: Vec<(u64, u32)>,
    blocks: Option<crate::store::Finalization>,
}

/// Folds a held block under GRANDPA's signing set and records any change it enacted.
/// A block imported without state or body is refused.
fn fold_input(
    authorities: &mut AuthoritySet,
    signing: &crate::finality::Signing,
    changes: &mut Vec<(u64, u32)>,
    input: FinalizingInput,
) -> Result<Finalizing, StoreError> {
    let block = &input.block;
    let Some((held, version)) = &block.state else {
        return Err(StoreError::InvalidBlock { hash: block.hash });
    };
    let body = match (input.body, &block.body) {
        (Some(body), _) => (body, Some(*version)),
        (None, Some(body)) => (Arc::clone(body), None),
        (None, None) => return Err(StoreError::InvalidBlock { hash: block.hash }),
    };
    let (finalized, change) = authorities.follow(&block.header, input.proof.as_deref(), signing)?;
    changes.extend(change);
    Ok(Finalizing { held: Arc::clone(held), body, blob: input.blob, finalized })
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the store's methods are kept by the file of the SDK backend that calls them"
)]
impl Store {
    /// The state after block `hash`: the finalized head, or an unfinalized block over the chain
    /// below it, each block applied as its import materialized it. The head and the unfinalized blocks
    /// are captured under tree's read guard, which pairs it with the finalized publication; the
    /// lease precedes both.
    pub(crate) fn state_of(&self, hash: &H256) -> Result<Option<BlockTrie>, StoreError> {
        self.resolved_state(self.resolve(hash)?, hash)
    }

    /// For ordinary state, reads `state_at(child.parent_hash)` in the untrusted context.
    /// The ordinary path makes no canonicality claim about either block. A best or
    /// unfinalized child may use it, and callers that require a canonical header select it first.
    /// The private predecessor is served only to the canonical finalized child at the public
    /// state floor. Body lookup is separate.
    #[cfg(any(test, feature = "testing"))]
    pub fn replay_parent(&self, child: &Header) -> Result<Option<BlockTrie>, StoreError> {
        let Some(number) = child.number.checked_sub(1) else { return Ok(None) };
        let resolved = self.resolve(&child.parent_hash)?;
        self.resolved_replay(child, number, resolved)
    }

    /// `key`'s top-level value in the state after block `hash`, as `Client::storage` answers it
    /// (`substrate/client/service/src/client/client.rs:1448-1458`): finalized and unfinalized
    /// blocks are read directly through the value cache, held branch, and flat or historical
    /// storage without constructing a `BlockTrie`.
    pub fn value(&self, hash: &H256, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        let mut values = self.values(
            hash,
            None,
            core::slice::from_ref(&key),
            &mut shukuzo_core::memory::Charge::default(),
        )?;
        Ok(match values.pop() {
            Some(value) => value,
            None => None,
        })
    }

    /// Reads raw SCALE-encoded extrinsics of block `hash` under `charge` without decoding and
    /// re-encoding `Vec<OpaqueExtrinsic>`.
    pub fn body_raw(
        &self,
        hash: &H256,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Option<Vec<Vec<u8>>>, StoreError> {
        let files = self.core.files.read();
        crate::store::blockchain::Read::new(self, files).encoded_body(hash, |encoded, refuse| {
            let walk = crate::block::extrinsics(encoded, refuse)?;
            let count =
                usize::try_from(walk.left()).map_err(|_overflow| StoreError::SizeOverflow)?;
            let mut extrinsics = Vec::new();
            charge.reserve(&mut extrinsics, count)?;
            for extrinsic in walk {
                let (raw, _) = extrinsic?;
                let mut bytes = Vec::new();
                charge.reserve(&mut bytes, raw.len())?;
                bytes.extend_from_slice(raw);
                extrinsics.push(bytes);
            }
            Ok(extrinsics)
        })
    }

    /// Reads one auxiliary store value under `charge`, reserving bytes before copying out of redb.
    pub fn aux_charged(
        &self,
        key: &[u8],
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let published = self.core.published.load();
        let table = published.read.open_table(crate::store::blockchain::AUX)?;
        let Some(value) = table.get(key)? else { return Ok(None) };
        let raw = value.value();
        let mut bytes = Vec::new();
        charge.reserve(&mut bytes, raw.len())?;
        bytes.extend_from_slice(raw);
        Ok(Some(bytes))
    }

    /// Reads `keys` in order from the main trie (`child == None`) or from `child` in the state
    /// after block `hash`, capturing the publication and held branch once for the batch without
    /// constructing a `BlockTrie`. Returned values and temporary file workspaces are charged
    /// against `charge`.
    pub fn values<K: AsRef<[u8]>>(
        &self,
        hash: &H256,
        child: Option<&sp_storage::ChildInfo>,
        keys: &[K],
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Vec<Option<Vec<u8>>>, StoreError> {
        let fast_head = head_number(&self.core.published.load(), hash);
        let (source, mut collected, _read_guard) = if let Some(head) = fast_head {
            // A hit at the immutable finalized head needs no lease.
            let timer = self.metrics.as_ref().map(|metrics| metrics.head.start_timer());
            let collected = self.collect_cached_and_branch(hash, child, keys, None, charge)?;
            if collected.missed.is_empty() {
                return Ok(collected.output);
            }
            let lease = self.core.lease(head);
            let published = self.core.published.load_full();
            if head_number(&published, hash).is_none()
                && Self::kept(&published, hash, Some(head))?.is_none()
            {
                return Err(StoreError::from(self.absent(hash)));
            }
            let branch = Arc::clone(published.branch_at(head));
            (ValueSource { published, number: head, lease, branch }, collected, timer)
        } else {
            let (mut source, reads) = self.resolve_values(hash)?;
            let timer = reads.map(substrate_prometheus_endpoint::Histogram::start_timer);
            let collected =
                self.collect_cached_and_branch(hash, child, keys, Some(&source.branch), charge)?;
            // The captured branch already covers every write above the drained base.
            source.branch = Arc::clone(source.published.published.held.drained());
            (source, collected, timer)
        };
        if !collected.missed.is_empty() {
            self.read_missed(source, hash, child, keys, charge, &mut collected)?;
        }
        Ok(collected.output)
    }

    /// Reloads authenticated block changes in import order without executing trie updates.
    pub(crate) fn reload(
        &self,
        read: &ReadTransaction,
        blocks: &redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
        bodies: &redb::ReadOnlyTable<crate::block::Key, &'static [u8]>,
        change_rows: &redb::ReadOnlyTable<crate::block::Key, Option<&'static [u8]>>,
    ) -> Result<(), StoreError> {
        let orders = read.open_table(crate::changes::ORDER)?;
        let appended = u64::from(crate::store::metadata(
            &read.open_table(crate::store::METADATA)?,
            crate::store::APPENDED,
        )?);
        let best = read.open_table(crate::unfinalized::BEST)?.get(())?.map(|best| best.value());
        let tree = Tree::new(
            crate::unfinalized::leaves(read)?,
            best.map(H256::from).as_ref(),
            Arc::clone(&self.lowest_pin),
        );
        // reason: pruning loads the pin floor with Acquire. The Release store pairs with those
        // loads, and the floor is the only value the readers take from this reset.
        self.lowest_pin.store(u64::MAX, core::sync::atomic::Ordering::Release);
        *self.tree.write() = tree;
        // reason: the row key orders parents before children; each entry keeps its import order.
        for row in orders.iter()? {
            let (key, order) = row?;
            let (key, order) = (key.value(), order.value());
            let Some(changes) = change_rows.get(key)? else {
                return Err(StoreError::MissingRecord);
            };
            let Some(block) = blocks.get(key)? else { return Err(StoreError::MissingRecord) };
            let crate::block::Row { header, body, proofs, revision: _ } = block.value();
            let header: Header = shukuzo_core::scale::decode_all(header)?;
            let body = match body {
                Some(_) => {
                    let Some(stored) = bodies.get(key)? else {
                        return Err(StoreError::MissingRecord);
                    };
                    Some(Vec::from(stored.value()))
                }
                None => None,
            };
            let justifications = crate::block::justifications(proofs, appended)?;
            let changes = changes.value().map(crate::changes::Changes::read).transpose()?;
            let hash = H256::from(key.hash);
            let state = match changes {
                Some((version, changes)) => {
                    let parent = self.state_of(&header.parent_hash)?;
                    let Some(parent) = parent else { return Err(StoreError::MissingRecord) };
                    let materialized = Materialized::reloaded(&parent, header.clone(), &changes)
                        .map_err(|error| {
                            crate::store::unsupported::refusal(header.number, error)
                        })?;
                    let held = &self.core.published.load_full().published.held;
                    // reason: a block over a held parent has tries; one without them has no held
                    // parent either.
                    let Some(held) = materialized.overlay.head().cloned().and_then(|head| {
                        held.commit(&header.parent_hash, &hash, &materialized.changes, head)
                    }) else {
                        return Err(StoreError::MissingRecord);
                    };
                    self.core.install_held(held)?;
                    Some((Arc::new(materialized), version))
                }
                None => None,
            };
            self.tree.write().insert(Arc::new(Imported {
                header,
                hash,
                body: body.map(Arc::new),
                justifications,
                state,
                order,
            }));
        }
        Ok(())
    }

    /// Commits `aux` and the update `plan` makes from the unfinalized blocks and the finalized head in
    /// one transaction, then applies the update to the unfinalized blocks; with `recording`, the
    /// transaction also records the finalized reimport it prepares under the closing slot, and
    /// with `records`, the finality of committed blocks, which flushes before it returns.
    pub(crate) fn write_held<
        F: FnOnce(&Tree, Option<(u32, H256)>) -> Result<TreeUpdate, StoreError>,
    >(
        &self,
        aux: &[(Vec<u8>, Option<Vec<u8>>)],
        recording: Option<&FinalizedReimport>,
        records: Option<crate::store::AuthorityRecords<'_>>,
        plan: F,
    ) -> Result<(), StoreError> {
        let _closing_guard = recording.map(|_| self.closing.lock());
        let mut prepared = recording.map(|reimport| reimport.prepare(self)).transpose()?;
        let writing = self.core.writing.lock();
        // reason: below the held blocks the leaves a finality displaces are the forks a bound
        // commit cut.
        let finalizing = records
            .as_ref()
            .and_then(|records| records.authorities.head().map(|head| (head, records.step)));
        let displaced = match finalizing {
            Some((head, step)) => self.displacing(head, Some(step))?.displaced_leaves,
            None => Vec::new(),
        };
        let head = self.core.published.load().published.base();
        let tree = self.tree.read();
        // reason: a store not yet bootstrapped holds the client's genesis as its finalized head.
        let head = match (head, tree.genesis()) {
            (Some(head), _) => Some(head),
            (None, true) => Some((0, self.chain().genesis_hash())),
            (None, false) => None,
        };
        let mut update = plan(&tree, head)?;
        drop(tree);
        update.displace_leaves(displaced);
        let write = self.core.db.begin_write()?;
        let next = match prepared.as_mut() {
            Some(prepared) => {
                let mut next = self.core.facts();
                prepared.write(&write, &mut next)?;
                Some(next)
            }
            None => None,
        };
        crate::store::blockchain::aux(&write, aux)?;
        update.write(
            &write,
            &mut write.open_table(crate::block::BLOCKS)?,
            &mut write.open_table(crate::block::BODIES)?,
            &mut write.open_table(crate::changes::CHANGES)?,
        )?;
        let (mut next, mut durability) = match next {
            Some(next) => (next, crate::store::Durability::Flushed),
            // GRANDPA can broadcast a vote as soon as its voter state write returns.
            None if aux
                .iter()
                .any(|(key, _)| key == crate::finality::record::GRANDPA_VOTER_ROUNDS) =>
            {
                (self.core.facts(), crate::store::Durability::Flushed)
            }
            None => (self.core.facts(), crate::store::Durability::Unflushed),
        };
        if let Some(records) = records {
            crate::finality::record_changes(&write, records.recorded.iter().copied())?;
            records.authorities.write(&write, records.step.recorder())?;
            next.authorities = Arc::new(records.authorities);
            durability = crate::store::Durability::Flushed;
        }
        if let Some(block) = update.extending_state() {
            next.held = block.committed(&next.held);
        }
        let committed = self.core.commit(write, next, durability)?;
        self.install_tree(update, committed, None);
        if let Some(prepared) = prepared {
            prepared.retire();
        }
        self.progress.notify();
        parking_lot::MutexGuard::unlock_fair(writing);
        Ok(())
    }

    /// Waits until committing `blocks` is admissible: commit refuses a block ending a file range
    /// while the one before it awaits closing, so the operation waits for the node's closing task
    /// to close it, or ends with that task's failure. It waits holding only the import lock, which
    /// neither closing nor any writer queued for the closing slot takes, so the order import,
    /// closing, files has no exception.
    pub(crate) fn until_closable(
        &self,
        blocks: &crate::store::Finalization,
    ) -> Result<(), StoreError> {
        if core::iter::once(&blocks.last)
            .chain(blocks.prefix.iter())
            .any(|step| self.chain.is_file_range_end(step.finalized.header().number))
        {
            self.until_closing(|| Ok(self.unclosed()?.is_none()))?;
        }
        Ok(())
    }

    /// The block at `number` on `parent` that branches at a committed block from the finalized
    /// head up to the committed head, which GRANDPA may still finalize on a chain the store no
    /// longer holds, and the hold it sets. Import refuses it, as `sc-client-db` refuses a block
    /// below its canonical front (`state-db/src/noncanonical.rs:264-285`), and the import check
    /// answers it with missing state, which sync drops without penalty
    /// (`chain_sync.rs:762-767`). A branch below the finalized head is displaced as one beside
    /// it is.
    pub fn below_committed(
        &self,
        parent: &H256,
        number: u32,
    ) -> Result<Option<crate::BelowCommitted>, StoreError> {
        let published = self.core.published.load();
        let Some(committed) = published.published.committed.map(|head| head.number()) else {
            return Ok(None);
        };
        if number > committed {
            return Ok(None);
        }
        let Some(branch) = published.finalized_number(parent)? else { return Ok(None) };
        if published.published.finalized().is_some_and(|head| branch < head.number()) {
            return Ok(None);
        }
        let refused = crate::BelowCommitted { block: number, branch, committed };
        self.holding.branched(refused);
        Ok(Some(refused))
    }

    /// An unknown header has its own SDK error. Only a known block can have discarded state.
    fn absent(&self, hash: &H256) -> sp_blockchain::Error {
        match self.header_metadata(*hash) {
            Ok(_) => {
                sp_blockchain::Error::UnknownBlock(format!("State already discarded for {hash:?}"))
            }
            Err(error) => error,
        }
    }

    /// Bootstraps the store at genesis from the SDK's pairs, the chain's first hard fork.
    fn bootstrap_genesis(
        &self,
        header: &Header,
        justification: Option<&[u8]>,
        state: Box<crate::genesis::Rooted>,
        aux: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<(), StoreError> {
        let mut authorities = self.authority_set();
        let headers = core::slice::from_ref(header);
        let (target, change) = crate::finality::enacted(&mut authorities, 0, |authorities| {
            authorities.advance(headers, justification)
        })?;
        let Some(target) = target else { return Err(StoreError::InvalidHardForks) };
        let _ = self.import_state(
            StateRows::Pairs(state),
            crate::store::StateImport {
                finalized: &target,
                authorities,
                recorder: Recorder::Store,
                kept: &[],
                enacted: change,
                aux: &core::mem::take(aux),
                body: None,
            },
        )?;
        self.close_snapshots()
    }

    /// A lease taken before any other guard: at `hash`'s block where the current publication
    /// numbers it, otherwise at the head's, which every unfinalized block extends, or at genesis
    /// before the first head, below every block a later head names; with `hash`'s number. The
    /// caller loads the publication it checks after this returns.
    fn lease_of(&self, hash: &H256) -> Result<(Lease, Option<u32>), StoreError> {
        let (number, floor) = {
            let published = self.core.published.load();
            match head_number(&published, hash) {
                Some(head) => (Some(head), head),
                None => Self::numbered(&published, hash)?,
            }
        };
        Ok((self.core.lease(floor), number))
    }

    /// The finalized number of a hash other than the head, and the floor for its lease.
    fn numbered(published: &Committed, hash: &H256) -> Result<(Option<u32>, u32), StoreError> {
        let number = published.finalized_number(hash)?;
        let floor = match (number, published.published.committed) {
            (Some(number), _) => number,
            (None, Some(head)) => head.number(),
            (None, None) => 0,
        };
        Ok((number, floor))
    }

    fn resolve(&self, hash: &H256) -> Result<Resolved, StoreError> {
        if self.tree.read().get(hash).is_some() {
            let resolved = self.resolve_held(hash, self.head_lease());
            if !resolved.chain.is_empty() {
                return Ok(resolved);
            }
        }
        let (lease, number) = self.lease_of(hash)?;
        // A known finalized block cannot move back into the tree.
        if number.is_some() {
            let published = self.core.published.load_full();
            return Ok(Resolved { lease, number, published, chain: Vec::new() });
        }
        Ok(self.resolve_held(hash, lease))
    }

    fn resolve_held(&self, hash: &H256, lease: Lease) -> Resolved {
        // The tree and publication must name the same side of a finalization.
        let tree = self.tree.read();
        let chain = held_chain(&tree, hash);
        let published = self.core.published.load_full();
        Resolved { lease, number: None, published, chain }
    }

    /// Admits the execution parent against the publication captured after taking its lease.
    #[cfg(any(test, feature = "testing"))]
    fn resolved_replay(
        &self,
        child: &Header,
        number: u32,
        resolved: Resolved,
    ) -> Result<Option<BlockTrie>, StoreError> {
        let hash = &child.parent_hash;
        let floor = resolved.published.published.first_kept;
        let finalized = match resolved.number {
            None if child.number == floor => resolved.published.finalized_number(hash)?,
            known => known,
        };
        if finalized != Some(number) || number >= floor {
            return self.resolved_state(resolved, hash);
        }
        let Resolved { lease, number: _, published, chain: _ } = resolved;
        let canonical_child = child.number == floor
            && published.finalized_number(&child.hash())? == Some(child.number);
        if canonical_child
            && published.holding(child.number).state().is_some()
            && published.holding(number).component().is_some()
            && let Some(parent) = crate::store::blockchain::Read::owned(self)
                .finalized_header(&published, number, hash)?
            && parent.hash() == *hash
        {
            return self
                .historical_state(
                    hash,
                    number,
                    &published,
                    crate::store::Hold::Work(lease),
                    &parent.state_root,
                )
                .map(Some);
        }
        Ok(None)
    }

    fn resolved_state(
        &self,
        resolved: Resolved,
        hash: &H256,
    ) -> Result<Option<BlockTrie>, StoreError> {
        let Resolved { lease, number, published, chain } = resolved;
        let Some(held) = chain
            .iter()
            .map(|block| block.state.as_ref().map(|(held, _)| &**held))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let head = published.published.committed.map(|head| head.hash());
        // reason: a block displaced while pinned extends a finalized block below the head, whose
        // state is a historical state like any other.
        if let Some(first) = held.first()
            && head != Some(first.header.parent_hash)
        {
            let parent = first.header.parent_hash;
            drop(lease);
            return self.displaced_state(hash, &parent);
        }
        self.state_above(hash, lease, number, &published, &held)
    }

    /// The state after `hash`, a displaced block over the finalized block `parent`, or none once
    /// the tree has let it go. The lease at `parent` precedes the one publication that names the
    /// block's held part and the files beneath it.
    fn displaced_state(&self, hash: &H256, parent: &H256) -> Result<Option<BlockTrie>, StoreError> {
        let (lease, parent_number) = self.lease_of(parent)?;
        let Resolved { lease, number: _, published, chain } = self.resolve_held(hash, lease);
        let held: Option<Vec<_>> =
            chain.iter().map(|block| block.state.as_ref().map(|(held, _)| &**held)).collect();
        let Some(held) = held.filter(|held| !held.is_empty()) else { return Ok(None) };
        let below = self.state_above(parent, lease, parent_number, &published, &[])?;
        match below {
            Some(state) => Ok(Some(state.held_above(&held, &published.published.held)?)),
            None => Ok(None),
        }
    }

    /// The state after block `hash`, of `number` where the store knows it, whose `held` blocks
    /// run from the finalized head of `published` up to it.
    fn state_above(
        &self,
        hash: &H256,
        lease: Lease,
        number: Option<u32>,
        published: &Arc<Committed>,
        held: &[&Materialized],
    ) -> Result<Option<BlockTrie>, StoreError> {
        if !held.is_empty() || head_number(published, hash).is_some() {
            return Ok(Some(
                self.head_state(published, crate::store::Hold::Read(lease))?
                    .held_above(held, &published.published.held)?,
            ));
        }
        let Some(number) = Self::kept(published, hash, number)? else { return Ok(None) };
        let open = crate::store::blockchain::Read::owned(self)
            .finalized_header(published, number, hash)?;
        let Some(header) = open else { return Ok(None) };
        self.historical_state(
            hash,
            number,
            published,
            crate::store::Hold::Read(lease),
            &header.state_root,
        )
        .map(Some)
    }

    /// Constructs a historical state after its caller admits the block.
    fn historical_state(
        &self,
        hash: &H256,
        number: u32,
        published: &Arc<Committed>,
        hold: crate::store::Hold,
        state_root: &H256,
    ) -> Result<BlockTrie, StoreError> {
        self.trie(
            crate::state::FinalizedView {
                core: Arc::clone(&self.core),
                published: Arc::clone(published),
                hold: Some(hold),
                at: Some(crate::block::Key { number, hash: hash.0 }),
                root: *state_root,
                merkle: None,
                code: None,
            },
            |metrics| &metrics.historical,
            &mut shukuzo_core::memory::Charge::default(),
        )
    }

    /// A displaced pinned branch needs a lease at its historical parent before we
    /// capture the publication and held chain together again.
    fn resolve_values(
        &self,
        hash: &H256,
    ) -> Result<(ValueSource, Option<&substrate_prometheus_endpoint::Histogram>), StoreError> {
        let mut resolved = self.resolve(hash)?;
        let base = match resolved.chain.first() {
            Some(first) => first.header.parent_hash,
            None => *hash,
        };
        let (number, reads) = match head_number(&resolved.published, &base) {
            Some(head) => (head, self.metrics.as_ref().map(|metrics| &metrics.head)),
            None => {
                if !resolved.chain.is_empty() {
                    drop(resolved);
                    let (lease, number) = self.lease_of(&base)?;
                    resolved = self.resolve_held(hash, lease);
                    if resolved.chain.is_empty() {
                        return Err(StoreError::from(self.absent(hash)));
                    }
                    resolved.number = number;
                }
                let Some(number) = Self::kept(&resolved.published, &base, resolved.number)? else {
                    return Err(StoreError::from(self.absent(hash)));
                };
                (number, self.metrics.as_ref().map(|metrics| &metrics.historical))
            }
        };
        let Resolved { lease, number: _, published, chain } = resolved;
        if chain.iter().any(|block| block.state.is_none()) {
            return Err(StoreError::from(self.absent(hash)));
        }
        let branch = match chain.last() {
            Some(top) => {
                let Some(branch) = published.published.held.branch(&top.key()) else {
                    return Err(StoreError::from(self.absent(hash)));
                };
                branch
            }
            None => published.branch_at(number),
        };
        let branch = Arc::clone(branch);
        Ok((ValueSource { published, number, lease, branch }, reads))
    }

    /// Satisfies each key in `keys` from the value cache and, when provided, `branch`, returning
    /// the output slots and the indices that still need a flat or historical storage read.
    fn collect_cached_and_branch<K: AsRef<[u8]>>(
        &self,
        block: &H256,
        child: Option<&sp_storage::ChildInfo>,
        keys: &[K],
        branch: Option<&crate::state::held::Branch>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<CollectedValues, StoreError> {
        let slots_bytes =
            keys.len().checked_mul(size_of::<Option<Vec<u8>>>()).ok_or(StoreError::SizeOverflow)?;
        charge.grow(slots_bytes)?;
        let mut output = vec![None; keys.len()];
        let mut missed = Vec::new();
        let mut missed_charge = charge.split(0);
        let child_key = child.map(sp_storage::ChildInfo::storage_key);
        let trie = crate::state::held::Trie::of(child_key);
        for (index, key) in keys.iter().enumerate() {
            let key = key.as_ref();
            let found = self.cached_or_branch(block, child_key, trie, key, branch, charge)?;
            if let Some(found) = found {
                if let Some(slot) = output.get_mut(index) {
                    *slot = found;
                }
            } else {
                if missed.is_empty() {
                    missed_charge.reserve(&mut missed, keys.len() - index)?;
                }
                missed.push(index);
            }
        }
        Ok(CollectedValues { output, missed, missed_charge })
    }

    /// Looks up one key in the value cache and, on miss, in `branch` (populating the value cache).
    #[expect(
        clippy::option_option,
        reason = "outer Option distinguishes a cache/branch hit from a miss; inner Option is storage presence"
    )]
    fn cached_or_branch(
        &self,
        block: &H256,
        child_key: Option<&[u8]>,
        trie: crate::state::held::Trie<'_>,
        key: &[u8],
        branch: Option<&crate::state::held::Branch>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Option<Option<Vec<u8>>>, StoreError> {
        let cached: Option<Result<Option<Vec<u8>>, StoreError>> =
            self.core.values.with(&block.0, child_key, key, &mut |outcome| {
                let Some(value) = outcome else { return Ok(None) };
                charge.grow(value.bytes.len())?;
                Ok(Some(Vec::from(value.bytes)))
            });
        if let Some(value) = cached {
            return Ok(Some(value?));
        }
        let Some(branch) = branch else { return Ok(None) };
        let Some(place) = branch.get(trie, key) else { return Ok(None) };
        let outcome = crate::generation::value(branch.changes(place), place.item());
        self.core.values.insert(&block.0, child_key, key, outcome.as_ref());
        let Some(value) = outcome else { return Ok(Some(None)) };
        charge.grow(value.bytes.len())?;
        Ok(Some(Some(Vec::from(value.bytes))))
    }

    /// Opens one leased publication for `source` and reads all `missed` key positions in one pass.
    fn read_missed<K: AsRef<[u8]>>(
        &self,
        source: ValueSource,
        block: &H256,
        child: Option<&sp_storage::ChildInfo>,
        keys: &[K],
        charge: &mut shukuzo_core::memory::Charge,
        collected: &mut CollectedValues,
    ) -> Result<(), StoreError> {
        let ValueSource { published, number, lease, branch } = source;
        let publication = crate::state::kept::Publication::held(
            &self.core,
            published,
            Some(crate::store::Hold::Read(lease)),
            number,
        )?;
        let layers = crate::state::kept::Layers { block: number, branch: &branch };
        let child_key = child.map(sp_storage::ChildInfo::storage_key);
        let genesis = self.chain.genesis_hash();
        for &index in &collected.missed {
            let key = keys.get(index).expect("missed index lies within keys").as_ref();
            let mut workspace = charge.split(0);
            let value = crate::state::kept::value_of(
                &publication,
                &genesis,
                layers,
                &crate::state::kept::Target { child, key },
                &mut workspace,
                &mut |outcome| {
                    let cached = outcome.as_ref().map(StorageBytes::as_slice);
                    self.core.values.insert(&block.0, child_key, key, cached.as_ref());
                    match outcome {
                        Some(value) => {
                            charge.grow(value.bytes.len())?;
                            Ok(Some(value.bytes.into_owned()))
                        }
                        None => Ok(None),
                    }
                },
            )?;
            if let Some(slot) = collected.output.get_mut(index) {
                *slot = value;
            }
        }
        Ok(())
    }

    /// Whether `state_of(hash)` constructs a state: unfinalized blocks need their changes and a
    /// parent in the publication's kept state intervals.
    /// reason: `Backend::have_state_at` returns `bool` (`client/api/src/backend.rs:615`), so a
    /// failed read answers that the state is not held, as `sc-client-db`'s `hint` answers it.
    fn holds_state(&self, mut hash: H256) -> bool {
        let tree = self.tree.read();
        // Bound: Follow one parent per held block until state is missing or the tree ends.
        while let Some(block) = tree.get(&hash) {
            if block.state.is_none() {
                return false;
            }
            hash = block.header.parent_hash;
        }
        let published = self.core.published.load_full();
        drop(tree);
        Self::kept(&published, &hash, head_number(&published, &hash))
            .is_ok_and(|kept| kept.is_some())
    }

    /// The number of the finalized block `hash` at or below the head whose state `published` holds in
    /// full, as its kept state intervals decide. A block inside a requested window that an
    /// earlier removal discarded is refused as missing history.
    /// `number` is `hash`'s where the caller already read it.
    fn kept(
        published: &Committed,
        hash: &H256,
        number: Option<u32>,
    ) -> Result<Option<u32>, StoreError> {
        let number = match number {
            Some(number) => number,
            None => match published.finalized_number(hash)? {
                Some(found) => found,
                None => return Ok(None),
            },
        };
        if published.published.committed.is_none() {
            return Ok(None);
        }
        if published.holding(number).state().is_some() {
            return Ok(Some(number));
        }
        if number < published.published.first_kept
            && published.published.requested_first.is_some_and(|first| number >= first)
        {
            return Err(StoreError::MissingHistory { block: number });
        }
        Ok(None)
    }

    /// Materializes `header` over `parent`, refusing a root mismatch. The held block keeps its
    /// canonical transition and merkle values; derived nodes stay temporary until commit admits
    /// them to the bounded hash cache.
    fn hold(
        &self,
        parent: Option<&BlockTrie>,
        header: Header,
        body: Option<Vec<u8>>,
        justifications: Option<Justifications>,
        changes: Option<(StorageCollection, ChildStorageCollection)>,
        transaction: BackendTransaction<BlakeTwo256>,
    ) -> Result<Imported, StoreError> {
        let hash = header.hash();
        let state = match (changes, parent) {
            (Some((main, child)), Some(parent)) => {
                let (version, extrinsics) = parent.execution_version()?;
                let built = match self.core.prepared.take(&hash) {
                    Some(result) => {
                        self.core.report(&crate::sync::Event::ResultReleased);
                        // reason: the prepared update owns the rows its root was computed over.
                        drop((transaction, main, child));
                        // reason: the prepared execution stands in for the SDK client's, which
                        // refuses a block whose root differs from its header's as this error.
                        Materialized::prepared(parent, header.clone(), &hash, result)
                            .map_err(client_refusal)
                    }
                    None => {
                        drop(transaction);
                        let unfinalized = Unfinalized::new(header.clone(), main, child, version);
                        Materialized::try_new(parent, unfinalized)
                    }
                };
                let layout = match &body {
                    Some(body) => {
                        let slices: Result<Vec<_>, _> =
                            crate::block::extrinsics(body, || StoreError::MalformedBody)?
                                .map(|extrinsic| extrinsic.map(|(slice, _)| slice))
                                .collect();
                        crate::store::gap::layout(&slices?, extrinsics)
                    }
                    None => extrinsics,
                };
                Some((Arc::new(self.admitted(header.number, built)?), layout))
            }
            (Some(_), None) => {
                return Err(StoreError::InvalidBlock { hash });
            }
            (None, _) => None,
        };
        Ok(Imported { header, hash, body: body.map(Arc::new), justifications, state, order: 0 })
    }

    /// Commits operation `operation`: a state import bootstraps the store, a block with changes
    /// is materialized over its parent and held, finality commits the unfinalized chain it marks, and
    /// the best block moves, each in one transaction with the operation's auxiliary writes; a
    /// state import then closes its own snapshot.
    fn operate(&self, operation: BlockImportOperation) -> Result<(), StoreError> {
        let BlockImportOperation {
            mut parent,
            transaction,
            block,
            changes,
            storage,
            received: _,
            mut aux,
            finalized,
            head,
        } = operation;
        let mut imports = Imports { recording: None, imported: None, pending: None, best: head };
        if let Some(submission) = block {
            self.import_block(
                submission,
                Parts { parent: &mut parent, transaction, changes, storage },
                &mut aux,
                &mut imports,
            )?;
        }
        let Imports { mut recording, imported, pending, best } = imports;
        let admitted = imported.is_some() || pending.is_some();
        let marked = self.finalizing_chain(finalized, pending)?;
        let folded = self.fold_marked(marked, &mut recording)?;
        let (set, enacted, finalization) = match folded {
            Some(MarkedFold { authorities, enacted, blocks }) => {
                (Some(authorities), enacted, blocks)
            }
            None => (None, Vec::new(), None),
        };
        let records = set.map(|authorities| crate::store::AuthorityRecords {
            authorities,
            step: crate::store::Step::Client,
            recorded: &enacted,
        });
        match (records, finalization) {
            (Some(proven), Some(blocks)) => {
                self.until_closable(&blocks)?;
                self.write_blocks(
                    &blocks,
                    &aux,
                    imported,
                    best.as_ref(),
                    Some(proven),
                    recording.as_ref(),
                )?;
            }
            (held, _) => {
                self.write_held(&aux, recording.as_ref(), held, |unfinalized, finalized_head| {
                    unfinalized.update(
                        imported,
                        Finality::None,
                        best.as_ref(),
                        finalized_head.as_ref().map(|(_, hash)| hash),
                    )
                })?;
            }
        }
        if admitted {
            self.holding.imported();
        }
        // Bound: Each pass commits a prefix until within bounds or short of state or body.
        loop {
            let Some(blocks) = self.over_bound()? else { break };
            self.until_closable(&blocks)?;
            self.write_blocks(&blocks, &[], None, None, None, None)?;
        }
        Ok(())
    }

    /// The fold of the finality `marked` marks, or `None` where it marks none: the authority set
    /// it leaves, the set changes it enacted and the held blocks it commits. The client's proof of
    /// a committed block becomes `recording`, appended to that block in the transaction that
    /// finalizes it as a later proof is.
    fn fold_marked(
        &self,
        marked: Marked,
        recording: &mut Option<FinalizedReimport>,
    ) -> Result<Option<MarkedFold>, StoreError> {
        let Marked { committed, held, disposition } = marked;
        if committed.is_none() && held.is_empty() {
            return Ok(None);
        }
        let mut authorities = self.authority_set();
        // reason: a forced change is already persisted at import, whereas this operation's
        // standard-change writes describe the set after its finalizing set.
        let signing = self.grandpa_set()?;
        let mut enacted = Vec::new();
        let proven = match committed {
            Some((target, proof)) => {
                let published = self.core.published.load_full();
                let events =
                    crate::finality::committed_events(self, &published, &authorities, target)?;
                drop(published);
                let mut last = None;
                for header in events {
                    let given = proof.as_deref().filter(|_| header.number == target);
                    let (_, change) =
                        self.fail_on_mismatch(authorities.follow(&header, given, &signing))?;
                    enacted.extend(change);
                    last = Some(header);
                }
                last.map(|header| (header, proof))
            }
            None => None,
        };
        let mut blocks = Vec::with_capacity(held.len());
        for input in held {
            let block =
                self.fail_on_mismatch(fold_input(&mut authorities, &signing, &mut enacted, input))?;
            blocks.push(block);
        }
        if let Some((header, Some(proof))) = proven {
            if recording.is_some() {
                return Err(StoreError::UnsupportedRequest);
            }
            let proofs = Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof));
            *recording = Some(self.prepare_finalized_reimport(header, None, Some(&proofs))?);
        }
        let last = blocks.pop();
        let finalization =
            last.map(|last| crate::store::Finalization { disposition, last, prefix: blocks });
        Ok(Some(MarkedFold { authorities, enacted, blocks: finalization }))
    }

    fn fail_on_mismatch<T>(&self, result: Result<T, StoreError>) -> Result<T, StoreError> {
        // The importer ends a declared fork with Crossed so restart can adopt its set.
        // Elsewhere GRANDPA could retry the same inconsistent set indefinitely.
        if let Err(StoreError::AuthoritySetMismatch { block }) = result
            && !self.authority_set().adopts(block)
        {
            let _ =
                self.end(crate::End::Failed(Arc::new(StoreError::AuthoritySetMismatch { block })));
        }
        result
    }

    /// The held blocks of the best chain from the committed head through the end of its segment,
    /// or up to the first held without state, while the held blocks pass their bound: committed,
    /// they leave the tree and are one segment for the drain, and the authority set stays where
    /// GRANDPA left it.
    fn over_bound(&self) -> Result<Option<crate::store::Finalization>, StoreError> {
        let tree = self.tree.read();
        // Before the first state no held block has state, and admission bounds them.
        let Some(head) = self.core.published.load().published.committed else { return Ok(None) };
        if !tree.over_bound(&head) {
            return Ok(None);
        }
        let committed = head.number();
        let segment = limits::SEGMENT_BLOCKS;
        let count = match segment - 1 - committed % segment {
            0 => segment,
            count => count,
        };
        let chain: Vec<_> = tree.canonical_blocks().collect();
        let Ok(count) = usize::try_from(count) else { return Err(StoreError::SizeOverflow) };
        let mut blocks = Vec::with_capacity(count);
        for block in chain.iter().rev().take(count) {
            // reason: `sc-client-db` stops canonicalizing at the first block without state
            // (`lib.rs:1453-1459`); the bound commits up to a block held without state or body.
            let (Some((held, _)), Some(body)) = (&block.state, &block.body) else { break };
            let finalized = crate::finality::Finalized::retained(&block.header, &block.hash, None);
            blocks.push(Finalizing {
                held: Arc::clone(held),
                body: (Arc::clone(body), None),
                blob: None,
                finalized,
            });
        }
        let Some(last) = blocks.pop() else { return Ok(None) };
        Ok(Some(crate::store::Finalization {
            disposition: FinalityDisposition::Held,
            last,
            prefix: blocks,
        }))
    }

    /// Imports the genesis block of an operation: the store bootstraps from it where the first
    /// hard fork is block 0, and otherwise holds it without state.
    fn import_genesis(
        &self,
        header: &Header,
        hash: &H256,
        justification: Option<&[u8]>,
        storage: Option<Reset>,
        aux: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<(), StoreError> {
        // reason: block 0 is final whatever its leaf state, as `sc-client-db` finalizes
        // it (`substrate/client/db/src/lib.rs:1643-1647`).
        if *header != *self.chain().genesis() {
            return Err(StoreError::GenesisMismatch { found: *hash });
        }
        match storage {
            Some(Reset::Target(_)) => {
                return Err(StoreError::UnexpectedState);
            }
            Some(Reset::Pairs(state)) if self.chain().first_hard_fork().1 == 0 => {
                self.bootstrap_genesis(header, justification, state, aux)?;
            }
            // reason: finality is trusted from the first hard fork, so a store whose first hard
            // fork is later bootstraps there and until then holds the chain's genesis in memory,
            // finalized without state and with no committed head change to publish. The SDK
            // client writes genesis again without storage at each start while no state is
            // committed.
            Some(Reset::Pairs(_)) | None => {
                self.tree.write().hold_genesis(hash, header);
            }
        }
        Ok(())
    }

    /// Imports a block whose state replaces the store's: the received state of a sync or the
    /// pairs of a hard fork, finalized at the block, then closes its snapshot; or commits the
    /// history cursor's top.
    fn import_received_state(
        &self,
        header: &Header,
        hash: &H256,
        body: Option<&[u8]>,
        justification: Option<&[u8]>,
        reset: Reset,
        aux: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<(), StoreError> {
        if let Reset::Target(target) = &reset
            && target.header().hash() != *hash
        {
            return Err(StoreError::InvalidBlock { hash: *hash });
        }
        let VerifiedImport { kept, target, authorities: verified, change } =
            self.verified_state(header, hash, justification)?;
        // reason: GRANDPA's state import writes the set its own verification of the same
        // warp proof derived (`import.rs:480-560`), which is the set the store verified.
        let restored = match crate::finality::written(aux) {
            Some(recorded) => {
                let mut derived = self.chain().authority_set();
                derived.restore(recorded, Some(target.clone()))?;
                Some(derived)
            }
            None => None,
        };
        if let Some(derived) = restored
            && !derived.same_set(&verified)
        {
            return Err(StoreError::AuthoritySetMismatch { block: header.number });
        }
        let completed;
        let mut received_rows;
        let rows = match reset {
            Reset::Pairs(state) => StateRows::Pairs(state),
            Reset::Target(crate::prepare::Target::Received(received)) => {
                completed = received;
                received_rows = completed.rows()?;
                StateRows::Stream(&mut received_rows)
            }
            // reason: the cursor committed every block below its top, which this import commits
            // finalized by the verified target, with GRANDPA's and BABE's records, under the set
            // the warp proof verified.
            Reset::Target(crate::prepare::Target::Committed { block, body: encoded }) => {
                let aux = core::mem::take(aux);
                let proof = target.justification();
                return self.commit_target(block, encoded, proof, &verified, &aux);
            }
        };
        let _ = self.import_state(
            rows,
            crate::store::StateImport {
                finalized: &target,
                authorities: verified,
                recorder: Recorder::Client,
                kept: kept.blocks.as_slice(),
                enacted: kept.changes.iter().copied().chain(change),
                aux: &core::mem::take(aux),
                body,
            },
        )?;
        self.close_snapshots()
    }

    /// The blocks a state import keeps below its target with the set changes its verification
    /// enacted, the target, the authority set verified at it and the change that set enacted at
    /// the target: a warp sync's carried proof where the target is its head, otherwise the
    /// target's own justification.
    fn verified_state(
        &self,
        header: &Header,
        hash: &H256,
        justification: Option<&[u8]>,
    ) -> Result<VerifiedImport, StoreError> {
        // reason: an imported state is final. A warp sync's target is finalized by the
        // warp proof the SDK verified, whose last fragment is the target's justification,
        // which the peer that served the block need not store.
        let warped = self.warp.lock().take();
        if let Some(crate::store::Warped { authorities, history: kept }) = warped
            && let Some(target) = authorities.head().filter(|tip| tip.hash() == *hash).cloned()
        {
            let policy = self.chain().authority_set();
            let verified = AuthoritySet::from_warp(&policy, authorities);
            return Ok(VerifiedImport { kept, target, authorities: verified, change: None });
        }
        let mut authorities = self.authority_set();
        let headers = core::slice::from_ref(header);
        let (target, change) =
            crate::finality::enacted(&mut authorities, header.number, |authorities| {
                authorities.advance(headers, justification)
            })?;
        let Some(target) = target else { return Err(StoreError::InvalidBlock { hash: *hash }) };
        let kept = crate::store::WarpHistory::default();
        Ok(VerifiedImport { kept, target, authorities, change })
    }

    /// Imports an operation's block: genesis bootstraps or is held, a block over replacing state
    /// imports that state, a finalized block imported again records its facts in place, and any
    /// other block is held with its parent's state.
    fn import_block(
        &self,
        submission: Submission,
        parts: Parts<'_>,
        aux: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
        imports: &mut Imports,
    ) -> Result<(), StoreError> {
        let Parts { parent, mut transaction, changes, storage } = parts;
        let Submission { header, body, justifications, leaf } = submission;
        let hash = header.hash();
        let justification = justifications
            .as_ref()
            .and_then(|justifications| justifications.get(sp_consensus_grandpa::GRANDPA_ENGINE_ID))
            .cloned();
        if header.number == 0 {
            self.import_genesis(&header, &hash, justification.as_deref(), storage, aux)?;
        } else if let Some(reset) = storage {
            self.import_received_state(
                &header,
                &hash,
                body.as_deref(),
                justification.as_deref(),
                reset,
                aux,
            )?;
        } else if self.is_closed_import(header.number, &hash)? {
            // KEY_LOOKUP contains authenticated finalized hashes, including closed blocks.
            // SDK db/lib.rs:1530-1550 records their facts in place, never as a new leaf.
            if changes.is_some() || !transaction.drain().is_empty() {
                return Err(StoreError::UnsupportedRequest);
            }
            imports.recording =
                Some(self.prepare_finalized_reimport(header, body, justifications.as_ref())?);
            if leaf.is_best() {
                let _ = imports.best.get_or_insert(hash);
            }
        } else {
            if let Some(refused) = self.below_committed(&header.parent_hash, header.number)? {
                return Err(StoreError::BranchBelowCommitted(refused));
            }
            if !leaf.is_final() {
                self.held_admission()?;
            }
            let admitted =
                self.hold(parent.as_ref(), header, body, justifications, changes, transaction)?;
            drop(parent.take());
            // reason: a marked head wins over the block's own leaf state, as
            // `sc-client-db` sets it (`lib.rs:1815-1839`).
            if leaf.is_final() || leaf.is_best() {
                let _ = imports.best.get_or_insert(hash);
            }
            if leaf.is_final() {
                imports.pending = Some((admitted, justification));
            } else {
                imports.imported = Some(admitted);
            }
        }
        Ok(())
    }

    /// Whether the block `hash` at `number` is one the store already finalized, as its
    /// `KEY_LOOKUP` row records.
    fn is_closed_import(&self, number: u32, hash: &H256) -> Result<bool, StoreError> {
        let published = self.core.published.load();
        if published.published.committed.is_none_or(|head| number > head.number()) {
            return Ok(false);
        }
        let found = published.key_lookup()?.get(hash.0)?.map(|found| found.value());
        Ok(found == Some(number))
    }

    /// The finality an operation marks: the last committed block its marks finalize, whose
    /// committed predecessors carry no proof, each unfinalized block they finalize, then the
    /// block it imported final, and how the last of them disposes of the tree's held block.
    /// `commit_operation` proved the marks a chain from the finalized head, so the committed
    /// blocks, all at or below the root of the held tree, come first.
    fn finalizing_chain(
        &self,
        finalized: Vec<(H256, Option<Justification>)>,
        pending: Option<(Imported, Option<Vec<u8>>)>,
    ) -> Result<Marked, StoreError> {
        let mut chain = Vec::with_capacity(finalized.len() + usize::from(pending.is_some()));
        let mut committed: Option<(u32, Option<Vec<u8>>)> = None;
        let published = self.core.published.load_full();
        let tree = self.tree.read();
        for (hash, justification) in finalized {
            let proof = match justification {
                Some((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof)) => Some(proof),
                Some((_, _)) => {
                    return Err(StoreError::UnsupportedJustification);
                }
                None => None,
            };
            if let Some(held) = tree.unfinalized(&hash).cloned() {
                chain.push(FinalizingInput { block: held, proof, body: None, blob: None });
                continue;
            }
            let Some(number) = published.finalized_number(&hash)? else {
                return Err(StoreError::InvalidBlock { hash });
            };
            if committed.as_ref().is_some_and(|(_, kept)| kept.is_some()) {
                return Err(StoreError::UnsupportedRequest);
            }
            committed = Some((number, proof));
        }
        let disposition = match pending {
            Some((mut closing, proof)) => {
                let previous = tree.unfinalized(&closing.hash);
                let disposition = match previous {
                    Some(_) => FinalityDisposition::Held,
                    None => FinalityDisposition::Head,
                };
                // reason: the received bytes move to the block's row; a held block whose row
                // already keeps the same bytes writes none.
                let body = match previous {
                    Some(held) if held.body == closing.body => None,
                    _ => closing.body.take(),
                };
                let blob = closing
                    .state
                    .as_ref()
                    .filter(|_| previous.is_none_or(|held| held.state.is_none()))
                    .map(|(_, version)| *version);
                // reason: a held block's handle is the one its States and generation share, so
                // the drain releases what they read; the materialization just made drops unused.
                if let Some(state) = previous.and_then(|held| held.state.clone()) {
                    closing.state = Some(state);
                }
                chain.push(FinalizingInput { block: Arc::new(closing), proof, body, blob });
                disposition
            }
            None => FinalityDisposition::Held,
        };
        drop((tree, published));
        Ok(Marked { committed, held: chain, disposition })
    }

    /// Prepares later facts under closing without changing any logical row or catalogue entry.
    /// A closed range may be rewritten; stalled I/O has no finite bound.
    fn prepare_finalized_reimport(
        &self,
        header: Header,
        body: Option<Vec<u8>>,
        justifications: Option<&Justifications>,
    ) -> Result<FinalizedReimport, StoreError> {
        // SDK db/lib.rs:1924-1944 prunes bodies below its finalized window. Refuse their
        // re-supply: a pruned range has no future closing that could retire an open body row.
        if body.is_some() {
            let published = self.core.published.load_full();
            if !crate::availability::holds_body(self, &published.published, header.number) {
                return Err(StoreError::MissingHistory { block: header.number });
            }
        }
        let hash = header.hash();
        let body = body
            .map(|body| {
                crate::store::gap::opaque_version(&header, &body).map(|version| (version, body))
            })
            .transpose()?;
        let kept = self.justifications(hash)?;
        let mut proofs = Vec::new();
        for (engine, proof) in justifications.into_iter().flat_map(Justifications::iter) {
            if *engine != sp_consensus_grandpa::GRANDPA_ENGINE_ID {
                return Err(StoreError::UnsupportedJustification);
            }
            if kept.as_ref().is_none_or(|kept| kept.get(*engine).is_none()) {
                proofs.push(crate::close::gap::Proved {
                    hash,
                    header: header.clone(),
                    proof: proof.clone(),
                });
            }
        }
        Ok(FinalizedReimport { header, body, proofs })
    }

    /// Closes the snapshot of the state an operation imported, before the operation returns, so no
    /// closing of it runs beside the block import that follows a state import. The first history
    /// point's snapshot, which the finality of the block after an imported state makes due, is the
    /// node's closing thread's, as every file range is: it is written from one database snapshot
    /// beside import and recorded in one transaction, so no finality operation holds the import
    /// lock while a whole state is written.
    fn close_snapshots(&self) -> Result<(), StoreError> {
        let _closing_guard = self.closing.lock();
        // Bound: Each close advances the snapshot point or clears it. Stop when no snapshot is due.
        while matches!(
            crate::close::boundary(&self.core.db.begin_read()?, self.chain.blocks_per_file())?,
            Some(crate::file::Range::Snapshot(_))
        ) {
            let _ = crate::close::close(self)?;
        }
        Ok(())
    }
}

/// `error`, where it is a root other than the header's, as the SDK client refuses it.
fn client_refusal(error: StoreError) -> StoreError {
    if matches!(error, StoreError::StateRootMismatch { block: _, found: _ }) {
        StoreError::CallClient(Box::new(sp_blockchain::Error::InvalidStateRoot))
    } else {
        error
    }
}

impl backend::Backend<Block> for Store {
    type BlockImportOperation = BlockImportOperation;
    type Blockchain = Self;
    type State = BlockTrie;
    type OffchainStorage = InMemOffchainStorage;

    fn begin_operation(&self) -> sp_blockchain::Result<BlockImportOperation> {
        // reason: `Backend::begin_operation` returns an empty operation, as `sc-client-db`'s,
        // naming the reception its import's preparation handed over, which `reset_storage` reads.
        let received = self.core.prepared.target();
        Ok(BlockImportOperation { received, ..BlockImportOperation::default() })
    }

    fn begin_state_operation(
        &self,
        operation: &mut BlockImportOperation,
        block: H256,
    ) -> sp_blockchain::Result<()> {
        // reason: the operation's parent state lives through its commit, which executes nothing.
        operation.parent = Some(self.state_at(block, TrieCacheContext::Untrusted)?);
        Ok(())
    }

    /// Commits `operation`. Each block it finalizes extends the last, its marks first and then
    /// its own block imported final, unless the last is genesis, and a head it marks must be
    /// known and must not retract the finalized head, its own block included, as `sc-client-db`
    /// refuses them (`substrate/client/db/src/lib.rs:1337,1368-1384,1489-1502,1665-1667,1820-1839`).
    fn commit_operation(&self, transaction: BlockImportOperation) -> sp_blockchain::Result<()> {
        let _commit_guard = match (&transaction.block, &*transaction.finalized) {
            (Some(_), _) => self.timer(|metrics| &metrics.commit),
            (None, [_, ..]) => self.timer(|metrics| &metrics.finality),
            (None, []) => None,
        };
        let info = self.info();
        let final_block = transaction
            .block
            .as_ref()
            .filter(|data| data.leaf.is_final())
            .map(|data| Ok(data.header.clone()));
        let mut last = info.finalized_hash;
        for header in transaction
            .finalized
            .iter()
            .map(|(hash, _)| self.expect_header(*hash).map_err(StoreError::from))
            .chain(final_block)
        {
            let header = header?;
            if last != info.genesis_hash && header.parent_hash != last {
                return Err(sp_blockchain::Error::NonSequentialFinalization(format!(
                    "Last finalized {last:?} not parent of {:?}",
                    header.hash()
                )));
            }
            last = header.hash();
        }
        // reason: a head is the operation's block, its last finalized block or a unfinalized block; a
        // known block elsewhere would retract the finalized head, as `sc-client-db` refuses it.
        if let Some(head) = transaction.head
            && head != last
            && transaction.block.as_ref().is_none_or(|data| data.header.hash() != head)
            && self.tree.read().unfinalized(&head).is_none()
        {
            return Err(match HeaderBackend::number(self, head)? {
                Some(_) => sp_blockchain::Error::NotInFinalizedChain,
                None => sp_blockchain::Error::UnknownBlock(format!("Cannot set head {head:?}")),
            });
        }
        Ok(self.operate(transaction).map_err(|error| self.core.failed(error))?)
    }

    fn finalize_block(
        &self,
        hash: H256,
        justification: Option<Justification>,
    ) -> sp_blockchain::Result<()> {
        let mut operation = BlockImportOperation::default();
        operation.mark_finalized(hash, justification)?;
        self.commit_operation(operation)
    }

    /// Appends a GRANDPA justification to a block of the finalized chain that has none, as
    /// `sc-client-db` appends it (`substrate/client/db/src/lib.rs:2205-2240`), in the block's open
    /// row or a new revision of its closed block file, at a new catalogue revision.
    fn append_justification(
        &self,
        hash: H256,
        justification: Justification,
    ) -> sp_blockchain::Result<()> {
        let (engine, proof) = justification;
        let header = self.expect_header(hash)?;
        let number = header.number;
        if number > self.info().finalized_number || self.hash(number)? != Some(hash) {
            return Err(sp_blockchain::Error::NotInFinalizedChain);
        }
        if engine == sp_consensus_grandpa::GRANDPA_ENGINE_ID && self.justifications(hash)?.is_some()
        {
            return Err(sp_blockchain::Error::BadJustification(String::from(
                "Duplicate consensus engine ID",
            )));
        }
        if engine != sp_consensus_grandpa::GRANDPA_ENGINE_ID {
            return Err(sp_blockchain::Error::BadJustification(format!(
                "the store keeps a GRANDPA justification for block {number} {hash:?}, not a {engine:?} justification"
            )));
        }
        let proved = crate::close::gap::Proved { hash, header, proof };
        crate::close::gap::justifications(self, &[proved], |_, _, _, _, _| Ok(()))
            .map_err(|error| self.core.failed(error))?;
        self.progress.notify();
        Ok(())
    }

    fn blockchain(&self) -> &Self {
        self
    }

    /// The store counts no reads, writes or cache use, so it reports none, as the SDK's
    /// in-memory backend reports none.
    fn usage_info(&self) -> Option<UsageInfo> {
        None
    }

    /// Subtensor's runtime never writes offchain storage, so the store holds none.
    fn offchain_storage(&self) -> Option<InMemOffchainStorage> {
        None
    }

    /// Counts a pin on a unfinalized block with state, which stays answerable after finality displaces
    /// it, or on a finalized block whose state the store holds, whose files pruning keeps from the
    /// lowest pinned block. The pin owns a lease from the first pin to the last unpin, so no
    /// removal claims meanwhile; pin and unpin change the tree under writing, so a pin waits out
    /// at most one commit. Any other block refuses as `sc-client-db` refuses it
    /// (`substrate/client/db/src/lib.rs:2607-2619`, state-db `lib.rs:458-483`): one whose state the
    /// store pruned or never held, and an unknown one.
    fn pin_block(&self, hash: H256) -> sp_blockchain::Result<()> {
        // reason: the lease precedes writing. Taking the writing lock holds finality still
        // while the pin resolves, so a block that moved below the head is checked there.
        let (lease, known) = self.lease_of(&hash)?;
        crate::probe::reach(crate::probe::Site::PinLeased);
        let writing = self.core.writing.lock();
        let number = match self.tree.read().get(&hash) {
            Some(block) if block.state.is_none() => return Err(discarded(&hash)),
            Some(block) => Some(block.header.number),
            // reason: the finalized head is pinned while an import holds the import lock.
            None => {
                let published = self.core.published.load();
                match head_number(&published, &hash) {
                    Some(number) => Some(number),
                    None => Self::kept(&published, &hash, known)?,
                }
            }
        };
        if let Some(number) = number {
            self.tree.write().pin(&hash, number, lease);
            drop(writing);
            self.progress.notify();
            return Ok(());
        }
        drop(writing);
        Err(match HeaderBackend::number(self, hash)? {
            Some(_) => discarded(&hash),
            None => sp_blockchain::Error::UnknownBlock(format!(
                "Can not pin block with hash `{hash:?}`. Block not found."
            )),
        })
    }

    fn unpin_block(&self, hash: H256) {
        let _writing_guard = self.core.writing.lock();
        let mut tree = self.tree.write();
        let released = tree.unpin(&hash);
        if !released.is_empty() {
            let mut held = self.core.published.load().published.held.clone();
            for block in &released {
                held = held.without(&block.key());
            }
            // reason: the trait returns no error, so the store ends with this one.
            if let Err(error) = self.core.install_held(held) {
                let _ = self.progress.fail(error);
            }
        }
        drop(tree);
        self.progress.notify();
    }

    fn have_state_at(&self, hash: H256, _: u32) -> bool {
        self.holds_state(hash)
    }

    /// The state after block `hash`; an unknown block is refused as `sc-client-db` refuses it,
    /// by its header metadata (`substrate/client/db/src/lib.rs:2496-2544`).
    /// A state for `TrieCacheContext::Trusted`, which the client asks for only to execute an
    /// imported block and derive its changes (`client.rs:833-849`), times that execution and
    /// uses its SDK transaction records for the commit.
    fn state_at(
        &self,
        hash: H256,
        trie_cache_context: TrieCacheContext,
    ) -> sp_blockchain::Result<BlockTrie> {
        self.core.report(&crate::sync::Event::StateAt(hash));
        let held = self.state_of(&hash)?;
        if let Some(state) = held {
            return Ok(match trie_cache_context {
                TrieCacheContext::Trusted => {
                    state.flat().sample_reads();
                    state.executing(self.timer(|metrics| &metrics.execution))
                }
                TrieCacheContext::Untrusted => state,
            });
        }
        Err(self.absent(&hash))
    }

    /// Reverts unfinalized blocks only, as `sc-client-db` reverts them
    /// (`substrate/client/db/src/lib.rs:2288-2421`): from the highest leaf down to the best
    /// block's number, then down the best chain, counting each; the leaves above the new best
    /// block stop being leaves, their blocks displaced. Finalized blocks are the store's
    /// persisted history, so a revert reaching one is refused before anything changes.
    fn revert(
        &self,
        n: u32,
        revert_finalized: bool,
    ) -> sp_blockchain::Result<(u32, HashSet<H256>)> {
        // reason: the tree holds the blocks above the committed head, which no revert removes;
        // it is loaded first, and best never falls below a later committed head.
        let committed = self.core.published.load().published.committed;
        let info = self.info();
        let base = match committed {
            Some(head) => (head.number(), head.hash()),
            None => (info.finalized_number, info.finalized_hash),
        };
        let revertible = info.best_number - base.0;
        if revert_finalized && n > revertible {
            return Err(sp_blockchain::Error::from(StoreError::InvalidBlock { hash: base.1 }));
        }
        let mut reverted = 0;
        self.write_held(&[], None, None, |tree, head| {
            let Some(head) = head else { return tree.update(None, Finality::None, None, None) };
            let update;
            (reverted, update) = tree.revert(n.min(revertible), &head)?;
            Ok(update)
        })
        .map_err(|error| self.core.failed(error))?;
        #[expect(
            clippy::disallowed_methods,
            reason = "the trait fixes the returned set to the standard hasher"
        )]
        let unreferenced = HashSet::new();
        Ok((reverted, unreferenced))
    }

    /// Removes leaf `hash` with its state, refusing as `sc-client-db` refuses
    /// (`substrate/client/db/src/lib.rs:2428-2489`): the best block, an unknown block, a block
    /// without state, and a block that is not a leaf, checked under the commit lock as the SDK
    /// checks it under its leaf set's.
    fn remove_leaf_block(&self, hash: H256) -> sp_blockchain::Result<()> {
        if self.info().best_hash == hash {
            return Err(sp_blockchain::Error::Backend(format!("Can't remove best block {hash:?}")));
        }
        let number = self.header_metadata(hash)?.number;
        if !self.have_state_at(hash, number) {
            return Err(self.absent(&hash));
        }
        self.write_held(&[], None, None, |tree, _| {
            let Some(update) = tree.remove(&hash) else {
                let reason = format!("Can't remove non-leaf block {hash:?}");
                return Err(StoreError::from(sp_blockchain::Error::Backend(reason)));
            };
            Ok(update)
        })
        .map_err(|error| self.core.failed(error))?;
        self.header_metadata.remove_header_metadata(hash);
        Ok(())
    }

    // plainstyle-allow(accessor-prefix): the SDK's `Backend` trait fixes this method name.
    fn get_import_lock(&self) -> &RwLock<()> {
        &self.import_lock
    }

    /// Warp sync bootstraps the store, so it never requires full sync.
    fn requires_full_sync(&self) -> bool {
        false
    }
}

impl LocalBackend<Block> for Store {}

#[cfg(test)]
pub(crate) mod tests {
    use core::future::Future as _;
    use core::task::{Context, Poll, Waker};
    use std::task::Wake;
    mod backlog;
    pub(crate) mod committed;
    mod head_tries;
    mod held_blocks;
    mod held_nodes;
    mod held_pages;
    mod released;
    mod transactions;
    mod values;

    const BLOCKS_PER_FILE: u32 = 32;

    use core::num::NonZeroU32;
    use core::sync::atomic::{AtomicBool, Ordering};
    use core::time::Duration;

    use rayon::ThreadPoolBuilder;

    use super::*;
    use crate::chain::tests::chain;
    use crate::pruning::Pruning;
    use crate::state::backend::tests::value;
    use crate::state::flat;
    use crate::store::drain::tests::History;
    // claim(imports): the file's own import of this module does not carry the name, which only the tests use.
    use sc_client_api::backend::Backend;
    use sc_consensus_grandpa::AuthoritySetHardFork;
    use shukuzo_core::merkle::Entry;
    use shukuzo_test_support::justification;
    use sp_state_machine::Backend as _;
    // claim(imports): the file's own import of this module does not carry the trait, which only the tests use.
    use sp_core::Pair as _;
    // claim(imports): the file's own import of this module does not carry the trait, which only the tests use.
    use sp_runtime::traits::Hash as _;
    use sp_state_machine::backend::AsTrieBackend as _;
    // claim(imports): the file's own import of this module does not carry the name, which only the tests use.
    use sp_storage::{ChildInfo, well_known_keys};
    // claim(imports): the file's own import of this module does not carry the name, which only the tests use.
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::Path;

    /// A `Signed` chain whose blocks after genesis each finalize one write of `b"k"`.
    fn finalized_chain(
        pruning: Option<u32>,
        count: u8,
    ) -> (shukuzo_test_utils::directory::Scratch, Signed, Arc<Store>, Vec<Header>) {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), pruning);
        let mut headers = vec![chain.headers[0].clone()];
        for index in 1..=count {
            extend(&chain, &store, &mut headers, index);
        }
        (directory, chain, store, headers)
    }

    /// Imports and finalizes the block after the last of `headers`, writing `index` to `b"k"`.
    fn extend(chain: &Signed, store: &Store, headers: &mut Vec<Header>, index: u8) {
        let (header, writes) =
            chain.child(store, headers.last().unwrap(), (b"k", vec![index; 40]), &[]);
        import(store, &header, writes, Vec::new(), NewBlockState::Final).unwrap();
        headers.push(header);
    }

    #[test]
    fn a_parent_that_finalized_during_lease_acquisition_replays() {
        let (_directory, _chain, store, headers) = finalized_chain(Some(1), 3);
        settle(&store).unwrap();
        let child = &headers[3];
        let parent = &headers[2];
        assert_eq!(store.prune().unwrap(), Some(child.number));
        assert_eq!(store.core().facts().first_kept, child.number);
        assert_eq!(
            store.replay_parent(child).unwrap().unwrap().storage(b"k").unwrap(),
            Some(vec![2; 40])
        );

        // reason: the earlier lookup saw an unfinalized parent, and the captured one sees it
        // finalized under the lease just acquired.
        let resolved = store.resolve_held(&child.parent_hash, store.core.lease(parent.number));
        assert_eq!(resolved.number, None);
        let state = store.resolved_replay(child, parent.number, resolved).unwrap().unwrap();
        assert_eq!(state.storage(b"k").unwrap(), Some(vec![2; 40]));
    }

    /// Pins and their removal change no publication: retained state keeps answering after its
    /// last unpin, until a removal publishes a higher first kept block.
    #[test]
    fn unpin_keeps_state_until_a_removal() {
        let (_directory, chain, store, mut headers) = finalized_chain(Some(1), 1);
        store.pin_block(headers[1].hash()).unwrap();
        extend(&chain, &store, &mut headers, 2);
        extend(&chain, &store, &mut headers, 3);
        let header = headers[2].clone();
        let committed = store.core.published.load_full();
        let held = |header: &Header| {
            let answered = Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted)
                .map(|state| state.storage(b"k").unwrap());
            assert_eq!(
                store.have_state_at(header.hash(), header.number),
                answered.is_ok(),
                "have_state_at and state_at agree at {}",
                header.number
            );
            answered.is_ok()
        };
        assert!(
            !crate::prune::committed(&committed.published, store.pruning().states)
                .unwrap()
                .contains(&header.number)
        );
        store.pin_block(header.hash()).unwrap();
        assert!(held(&header), "a pin below the committed window answers");
        store.unpin_block(headers[1].hash());
        assert!(held(&headers[1]), "the unpin removes no state");
        assert!(held(&header));
        store.unpin_block(header.hash());
        assert!(held(&header));
        assert!(Arc::ptr_eq(&committed, &store.core.published.load_full()), "no commit intervened");
        drop(committed);
        store.record_first_kept_test(headers[3].number).unwrap();
        assert!(!held(&headers[1]));
        assert!(!held(&header));
    }

    /// A pin resolves its block under writing: the finalized head and an unfinalized block that
    /// finality moves below the head between the pin's lease and its writing stay pinnable.
    #[test]
    fn pin_resolves_blocks_finality_moves_meanwhile() {
        for (pruning, unfinalized) in
            [(None, false), (None, true), (Some(2), false), (Some(2), true)]
        {
            let (_directory, chain, store, mut headers) = finalized_chain(pruning, 2);
            if unfinalized {
                let (header, writes) =
                    chain.child(&store, headers.last().unwrap(), (b"k", vec![3; 40]), &[]);
                import(&store, &header, writes, Vec::new(), NewBlockState::Normal).unwrap();
                headers.push(header);
            }
            let pinned = headers.last().unwrap().clone();
            let (chain, store) = (Arc::new(chain), Arc::clone(&store));
            let (finalizing, extending) = (Arc::clone(&chain), Arc::clone(&store));
            crate::probe::tests::once(crate::probe::Site::PinLeased, move || {
                if unfinalized {
                    let last = headers.last().unwrap();
                    finalize(&extending, &[last], finalizing.justify(last), Vec::new()).unwrap();
                }
                extend(&finalizing, &extending, &mut headers, 4);
            });
            let case =
                format!("block {} unfinalized {unfinalized} pruning {pruning:?}", pinned.number);
            if let Err(error) = store.pin_block(pinned.hash()) {
                panic!("{case}: {error}");
            }
            assert!(
                store.core.published.load().published.committed.unwrap().number() > pinned.number,
                "{case}: finality moved below the head meanwhile"
            );
            assert!(store.have_state_at(pinned.hash(), pinned.number), "{case}");
            store.unpin_block(pinned.hash());
        }
    }

    /// Pin and unpin change the tree under writing, not the files lock: both complete while the
    /// files lock is held exclusively.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the thread that pins while it holds the files lock"
    )]
    fn pin_takes_no_files_lock() {
        let (_directory, _chain, store, headers) = finalized_chain(None, 3);
        let _files = store.core.files.write();
        let pinning = Arc::clone(&store);
        let hashes: Vec<_> = headers.iter().map(Header::hash).collect();
        let (done, finished) = std::sync::mpsc::sync_channel(1);
        let _ = std::thread::spawn(move || {
            for hash in &hashes[1..] {
                pinning.pin_block(*hash).unwrap();
            }
            for hash in &hashes[1..] {
                pinning.unpin_block(*hash);
            }
            done.send(()).unwrap();
        });
        finished.recv_timeout(Duration::from_secs(10)).expect("pins complete under the files lock");
    }

    /// With the files lock, writing and the identity registry held, a historical `state_at`
    /// and its value, node and iteration reads answer, with the store's decoded headers kept and
    /// dropped.
    #[test]
    fn historical_read_takes_no_global_lock() {
        let (_directory, _chain, store, headers) = finalized_chain(None, 3);
        let historical = headers[1].clone();
        let expected = Backend::state_at(&*store, historical.hash(), TrieCacheContext::Untrusted)
            .unwrap()
            .storage(b"k")
            .unwrap();
        assert_eq!(expected, Some(vec![1; 40]));
        for decoded in [true, false] {
            if !decoded {
                store.headers.lock().clear();
            }
            read_under_global_locks(&store, &historical, expected.clone());
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the reader while it holds the store's global locks"
    )]
    fn read_under_global_locks(store: &Arc<Store>, historical: &Header, expected: Option<Vec<u8>>) {
        let (historical, state_root) = (historical.clone(), historical.state_root);
        let files = store.core.files.write();
        let writing = store.core.writing.lock();
        let pins = store.core.shared.pins.lock();
        let reading = Arc::clone(store);
        let (answered, answer) = std::sync::mpsc::sync_channel(1);
        let _ = std::thread::spawn(move || {
            let state =
                Backend::state_at(&*reading, historical.hash(), TrieCacheContext::Untrusted)
                    .unwrap();
            let value = state.storage(b"k").unwrap();
            let root = state.storage_root(core::iter::empty(), StateVersion::V1).0;
            let keys =
                state.keys(Default::default()).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
            answered.send((value, root, keys.len())).unwrap();
        });
        let (value, root, keys) = answer
            .recv_timeout(Duration::from_secs(10))
            .expect("historical reads take no global lock");
        drop((pins, writing, files));
        assert_eq!(value, expected);
        assert_eq!(root, state_root);
        assert!(keys > 0);
    }

    /// Finalized headers read in rotation past the eight the store keeps decoded answer exactly,
    /// and every block answers the same header, number and state root with them kept and dropped.
    #[test]
    fn finalized_headers_answer_past_eviction() {
        let (_directory, _chain, store, headers) = finalized_chain(None, 12);
        let answers = |store: &Store| {
            headers
                .iter()
                .map(|header| {
                    let hash = header.hash();
                    let state = store.have_state_at(hash, header.number).then(|| {
                        Backend::state_at(store, hash, TrieCacheContext::Untrusted)
                            .unwrap()
                            .storage_root(core::iter::empty(), StateVersion::V1)
                            .0
                    });
                    (
                        HeaderBackend::header(store, hash).unwrap(),
                        HeaderBackend::number(store, hash).unwrap(),
                        state,
                    )
                })
                .collect::<Vec<_>>()
        };
        let expected = headers
            .iter()
            .map(|header| (Some(header.clone()), Some(header.number), Some(header.state_root)))
            .collect::<Vec<_>>();
        for _ in 0..2 {
            assert_eq!(answers(&store), expected);
        }
        store.headers.lock().clear();
        assert_eq!(answers(&store), expected);
    }

    /// Header metadata the client inserts for a block the store does not hold makes it no member:
    /// its header, number, status and state answer unknown.
    #[test]
    fn inserted_metadata_is_no_membership() {
        let (_directory, _chain, store, headers) = finalized_chain(None, 3);
        let unknown = H256::repeat_byte(0xEE);
        let mut metadata = sp_blockchain::CachedHeaderMetadata::from(&headers[2]);
        metadata.hash = unknown;
        sp_blockchain::HeaderMetadata::insert_header_metadata(&*store, unknown, metadata);
        assert_eq!(HeaderBackend::header(&*store, unknown).unwrap(), None);
        assert_eq!(HeaderBackend::number(&*store, unknown).unwrap(), None);
        assert_eq!(
            HeaderBackend::status(&*store, unknown).unwrap(),
            sp_blockchain::BlockStatus::Unknown
        );
        assert!(!store.have_state_at(unknown, headers[2].number));
        // reason: the SDK refuses a hash its header-metadata cache names as discarded state
        // (`substrate/client/db/src/lib.rs:2520-2544`).
        assert!(matches!(
            Backend::state_at(&*store, unknown, TrieCacheContext::Untrusted),
            Err(sp_blockchain::Error::UnknownBlock(reason))
                if reason == format!("State already discarded for {unknown:?}")
        ));
        assert!(matches!(
            store.pin_block(unknown),
            Err(sp_blockchain::Error::UnknownBlock(reason))
                if reason == format!("Can not pin block with hash `{unknown:?}`. Block not found.")
        ));
    }

    #[test]
    fn a_value_read_answers_and_refuses_as_state_at() {
        let (_directory, chain, store, headers) = finalized_chain(Some(2), 5);
        let (child, writes) = chain.child(&store, &headers[5], (b"k", vec![9; 40]), &[]);
        import(&store, &child, writes, Vec::new(), NewBlockState::Best).unwrap();
        assert_eq!(store.value(&child.hash(), b"k").unwrap(), Some(vec![9; 40]));
        store.record_first_kept_test(headers[4].number).unwrap();
        for hash in [H256::repeat_byte(0xEE), headers[1].hash()] {
            let Err(refused) = store.state_at(hash, TrieCacheContext::Untrusted) else {
                panic!("{hash:?} has a state")
            };
            assert_eq!(
                sp_blockchain::Error::from(store.value(&hash, b"k").unwrap_err()).to_string(),
                refused.to_string()
            );
        }
    }

    /// A cached value and an external cached answer use the same refusal as a fresh State when
    /// the requested window includes history a removal already lost.
    #[test]
    fn lost_state_within_the_window_refuses_cached_reads() {
        let (_directory, _chain, store, headers) = finalized_chain(None, 3);
        let block = &headers[1];
        assert_eq!(store.value(&block.hash(), b"k").unwrap(), Some(vec![1; 40]));
        store.record_first_kept_test(headers[2].number).unwrap();
        let refused = store.state_at(block.hash(), TrieCacheContext::Untrusted).err().unwrap();
        assert!(
            refused
                .to_string()
                .contains(&StoreError::MissingHistory { block: block.number }.to_string()),
            "{refused}"
        );
        assert_eq!(
            sp_blockchain::Error::from(store.value(&block.hash(), b"k").unwrap_err()).to_string(),
            refused.to_string()
        );
        assert!(!store.have_state_at(block.hash(), block.number));
    }

    /// Refused state and value reads return the same error from the published requested bound.
    #[test]
    fn refused_state_and_value_reads_return_matching_errors() {
        let (_directory, _chain, store, headers) = finalized_chain(Some(3), 5);
        crate::store::tests::drain(&store);
        for index in [2, 3] {
            assert_eq!(
                store.value(&headers[index].hash(), b"k").unwrap(),
                Some(vec![index as u8; 40])
            );
        }
        let first = headers[4].number;
        store.record_first_kept_test(first).unwrap();
        for (index, inside) in [(2, false), (3, true)] {
            let block = &headers[index];
            let hash = block.hash();
            let state =
                store.state_at(hash, TrieCacheContext::Untrusted).err().unwrap().to_string();
            let value =
                sp_blockchain::Error::from(store.value(&hash, b"k").unwrap_err()).to_string();
            let held = store.have_state_at(hash, block.number);
            if inside {
                assert!(
                    state.contains(&StoreError::MissingHistory { block: block.number }.to_string()),
                    "{state}"
                );
            } else {
                assert_eq!(state, format!("UnknownBlock: State already discarded for {hash:?}"));
            }
            assert_eq!(value, state);
            assert!(!held);
        }
    }

    /// A retained block below the moving window gives the same values through a verified read
    /// proof as the SDK backend, including an absent key.
    #[test]
    fn retained_state_read_proof_equals_sdk_backend() {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(2));
        for index in 1..=5 {
            let parent = chain.headers.last().unwrap();
            let (header, changes) = chain.child(&store, parent, (b"k", vec![index; 40]), &[]);
            import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
            chain.headers.push(header);
        }
        let block = &chain.headers[1];
        assert!(block.number < store.window().start);
        assert!(block.number >= store.core.published.load().published.first_kept);
        let keys = BTreeSet::from([b"k".to_vec(), b"never written".to_vec()]);
        let state = Backend::state_at(&*store, block.hash(), TrieCacheContext::Untrusted).unwrap();
        let expected: BTreeMap<_, _> =
            keys.iter().map(|key| (key.clone(), state.storage(key).unwrap())).collect();
        assert_eq!(expected[b"k".as_slice()], Some(vec![1; 40]));
        assert_eq!(expected[b"never written".as_slice()], None);
        let proof = crate::proof::produce::point(&store, block.number, None, &keys, None).unwrap();
        let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
        let either::Either::Left(read) = proof.verify(store.chain(), &budget).unwrap() else {
            panic!("a point proof verifies to storage values")
        };
        assert_eq!(read.values(), &expected);
    }

    /// A block's number read in one publication answers no later one: a value read at a kept
    /// block refuses it, as `state_at` does, once removal records a first kept block above it.
    #[test]
    fn a_value_read_refuses_a_block_pruned_after_it_was_read() {
        let (_directory, chain, store, mut headers) = finalized_chain(Some(2), 5);
        let cached = [(headers[4].hash(), 4), (headers[5].hash(), 5)];
        for (hash, value) in cached {
            assert_eq!(store.value(&hash, b"k").unwrap(), Some(vec![value; 40]));
            assert_eq!(store.value(&hash, b"k").unwrap(), Some(vec![value; 40]));
        }
        for index in 6..9 {
            extend(&chain, &store, &mut headers, index);
        }
        for (hash, value) in cached {
            assert_eq!(store.value(&hash, b"k").unwrap(), Some(vec![value; 40]));
        }
        store.record_first_kept_test(headers[7].number).unwrap();
        for (hash, _) in cached {
            let Err(refused) = store.state_at(hash, TrieCacheContext::Untrusted) else {
                panic!("{hash:?} kept its state")
            };
            assert_eq!(
                sp_blockchain::Error::from(store.value(&hash, b"k").unwrap_err()).to_string(),
                refused.to_string()
            );
        }
    }

    /// An unknown hash and an unfinalized block whose header was read both lease at the finalized
    /// head; a finalized block leases at its own number.
    #[test]
    fn unknown_and_unfinalized_blocks_lease_at_the_finalized_head() {
        let (_directory, chain, store, headers) = finalized_chain(None, 3);
        let head = headers.last().unwrap();
        let (lease, number) = store.lease_of(&H256::repeat_byte(0xEE)).unwrap();
        assert_eq!((lease.number(), number), (head.number, None));
        drop(lease);
        let (child, writes) = chain.child(&store, head, (b"k", vec![9; 40]), &[]);
        import(&store, &child, writes, Vec::new(), NewBlockState::Best).unwrap();
        assert_eq!(HeaderBackend::header(&*store, child.hash()).unwrap().as_ref(), Some(&child));
        let (lease, number) = store.lease_of(&child.hash()).unwrap();
        assert_eq!((lease.number(), number), (head.number, None));
        drop(lease);
        let (lease, number) = store.lease_of(&headers[1].hash()).unwrap();
        assert_eq!((lease.number(), number), (headers[1].number, Some(headers[1].number)));
    }

    /// `state_at` racing the revert of its unfinalized block answers that block's state or the
    /// SDK's refusal of an unknown header while the revert is in flight, and only the refusal for
    /// every call that starts after the revert returned.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test owns the reader racing the revert")]
    fn state_at_racing_a_revert_answers_the_state_or_refuses() {
        let (_directory, chain, store, headers) = finalized_chain(None, 3);
        let (child, writes) =
            chain.child(&store, headers.last().unwrap(), (b"k", vec![9; 40]), &[]);
        import(&store, &child, writes, Vec::new(), NewBlockState::Best).unwrap();
        let (hash, root) = (child.hash(), child.state_root);
        let refused = move |error: &sp_blockchain::Error| {
            matches!(
                error,
                sp_blockchain::Error::UnknownBlock(reason)
                    if *reason == format!("Header was not found in the database: {hash:?}")
            )
        };
        let reading = Arc::clone(&store);
        let reverted = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&reverted);
        let (started, start) = std::sync::mpsc::sync_channel(1);
        let reader = std::thread::spawn(move || {
            let (mut answered, mut refused_after, mut signalled) = (0_u32, 0_u32, false);
            while refused_after < 100 {
                let after = observed.load(Ordering::Acquire);
                match Backend::state_at(&*reading, hash, TrieCacheContext::Untrusted) {
                    Ok(state) => {
                        assert!(!after, "a read started after the revert answered");
                        assert_eq!(
                            state.storage_root(core::iter::empty(), StateVersion::V1).0,
                            root
                        );
                        answered += 1;
                    }
                    Err(error) => {
                        assert!(refused(&error), "{error}");
                        refused_after += u32::from(after);
                    }
                }
                // reason: the main thread reverts only once a read has answered, while the reader
                // keeps reading.
                if answered == 1 && !signalled {
                    started.send(()).unwrap();
                    signalled = true;
                }
            }
            answered
        });
        start.recv().unwrap();
        assert_eq!(Backend::revert(&*store, 1, false).unwrap().0, 1);
        reverted.store(true, Ordering::Release);
        let answered = reader.join().unwrap();
        assert!(answered >= 1);
        let error = Backend::state_at(&*store, hash, TrieCacheContext::Untrusted).err().unwrap();
        assert!(refused(&error), "{error}");
        assert!(!store.have_state_at(hash, child.number));
    }

    /// `have_state_at`, `state_at` and `pin_block` agree at each recorded first kept block,
    /// including every retained block below the moving window.
    #[test]
    fn held_reduces_to_the_publication_interval() {
        let (_directory, _chain, store, headers) = finalized_chain(Some(2), 5);
        for (first, floor) in [
            (0, headers[0].number),
            (headers[1].number, headers[1].number),
            (headers[4].number, headers[4].number),
        ] {
            store.record_first_kept_test(first).unwrap();
            for header in &headers {
                let have = store.have_state_at(header.hash(), header.number);
                let state =
                    Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted).is_ok();
                let pin = store.pin_block(header.hash()).is_ok();
                if pin {
                    store.unpin_block(header.hash());
                }
                assert_eq!(
                    (have, state, pin),
                    (header.number >= floor, header.number >= floor, header.number >= floor),
                    "block {} from {first}",
                    header.number
                );
            }
        }
    }

    /// Existing States read through a removal claim. Selection leases and SDK pins refuse it.
    #[test]
    fn a_captured_state_reads_while_a_removal_claim_is_held() {
        let (_directory, _chain, store, headers) = finalized_chain(None, 3);
        let state =
            Backend::state_at(&*store, headers[1].hash(), TrieCacheContext::Untrusted).unwrap();
        let claim = store.core.claim_below(u32::MAX).expect("State owns its read sources");
        assert_eq!(state.storage(b"k").unwrap(), Some(vec![1; 40]));
        drop(claim);
        drop(state);
        let lease = store.core.lease(1);
        assert!(store.core.claim_below(u32::MAX).is_none(), "a capture's lease refuses the claim");
        drop(lease);
        store.pin_block(headers[1].hash()).unwrap();
        assert!(store.core.claim_below(u32::MAX).is_none(), "a pin's lease refuses the claim");
        assert_eq!(
            Backend::state_at(&*store, headers[1].hash(), TrieCacheContext::Untrusted)
                .unwrap()
                .storage(b"k")
                .unwrap(),
            Some(vec![1; 40])
        );
        store.unpin_block(headers[1].hash());
        assert!(store.core.claim_below(u32::MAX).is_some(), "nothing holds a lease");
    }

    #[test]
    fn state_at_during_flushed_commit() {
        let signed = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = signed.open(directory.path(), None);
        let pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
        let parent = &signed.headers[0];
        let (header, writes) = signed.child(&store, parent, (b"next", vec![7]), &[]);
        import(&store, &header, writes, Vec::new(), NewBlockState::Best).unwrap();
        let expected = store.info();
        let path = store.core.shared.directory.join("store.redb");
        let (entered, entering) = std::sync::mpsc::sync_channel(1);
        let (resume, resumed) = std::sync::mpsc::sync_channel(1);
        let resumed = parking_lot::Mutex::new(resumed);
        let once = AtomicBool::new(false);
        let observer: crate::sync::testing::Observer = Arc::new(move |_, syncing, _| {
            if syncing == path && !once.swap(true, Ordering::SeqCst) {
                entered.send(()).unwrap();
                resumed.lock().recv().unwrap();
            }
        });
        let observing = crate::sync::testing::observe(directory.path(), observer);
        let writer = Arc::clone(&store);
        let justification = signed.justify(&header);
        let (committed, commit) = std::sync::mpsc::sync_channel(1);
        pool.spawn(move || {
            let _import = writer.import_lock().write();
            let mut operation = writer.begin_operation().unwrap();
            operation
                .mark_finalized(
                    header.hash(),
                    Some((sp_consensus_grandpa::GRANDPA_ENGINE_ID, justification)),
                )
                .unwrap();
            committed.send(writer.commit_operation(operation)).unwrap();
        });
        let blocked = entering.recv_timeout(Duration::from_secs(10));
        let head_guard_available = store.tree.try_read().is_some();
        let reader = Arc::clone(&store);
        let hash = parent.hash();
        let (answered, answer) = std::sync::mpsc::sync_channel(1);
        pool.spawn(move || {
            let state = reader.state_at(hash, TrieCacheContext::Untrusted).unwrap();
            answered.send((state.merkle().unwrap().root(), reader.info())).unwrap();
        });
        let observed = answer.recv_timeout(Duration::from_secs(5));
        resume.send(()).unwrap();
        commit.recv_timeout(Duration::from_secs(10)).unwrap().unwrap();
        if observed.is_err() {
            let _ = answer.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        drop(observing);
        blocked.unwrap();
        assert!(head_guard_available, "head guard must remain available during a blocked flush");
        let (root, info) =
            observed.expect("state_at and info must complete during a blocked flush");
        assert_eq!(root, parent.state_root);
        assert_eq!(info, expected);
    }

    /// A read paused inside its publication's transaction while a finality commit installs
    /// answers that publication's head, never a mix with the newer commit.
    #[test]
    fn read_answers_its_publication_across_a_commit() {
        let signed = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = signed.open(directory.path(), None);
        let (header, writes) = signed.child(&store, &signed.headers[0], (b"next", vec![7]), &[]);
        import(&store, &header, writes, Vec::new(), NewBlockState::Best).unwrap();
        let (store, io, entering, resume) = crate::store::tests::with_backend(store);
        let revision = store.core.published.load().published.revision;
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let core = Arc::clone(&store.core);
        let (answered, answer) = std::sync::mpsc::sync_channel(1);
        io.read.store(true, Ordering::SeqCst);
        pool.spawn(move || {
            let published = core.published.load_full();
            let read = &published.read;
            let finalized =
                read.open_table(crate::store::RESUME).unwrap().get(0).unwrap().unwrap().value();
            answered.send((finalized, published.published.committed)).unwrap();
        });
        let entered = entering.recv_timeout(Duration::from_secs(5));
        let committed = finalize(&store, &[&header], signed.justify(&header), Vec::new());
        resume.send(()).unwrap();
        committed.unwrap();
        entered.unwrap();
        let (finalized, published) = answer.recv_timeout(Duration::from_secs(5)).unwrap();
        let parent = &signed.headers[0];
        assert_eq!(
            published,
            Some(crate::store::CommittedHead::new(parent.number, &parent.hash()))
        );
        assert_eq!(finalized, (parent.number, parent.hash().0));
        assert_eq!(
            store.core.published.load().published.committed,
            Some(crate::store::CommittedHead::new(header.number, &header.hash()))
        );
        assert_eq!(store.core.published.load().published.revision, revision);
    }

    /// The exact public backend handoff of SDK ApplyChanges(Changes), without asking this Store
    /// to compute the transition root first. The SDK reference alone mints the supplied changes.
    #[test]
    fn cold_logical_changes_accept_valid_and_refuse_altered_root() {
        logical_changes_refuse_altered_root(false);
    }

    /// A prepared result keeps the rows its root was computed over: the SDK's drained rows,
    /// altered or not, are not read.
    #[test]
    fn prepared_root_result_keeps_its_own_rows_over_altered_logical_changes() {
        logical_changes_refuse_altered_root(true);
    }

    fn logical_changes_refuse_altered_root(prepared_input: bool) {
        let child = ChildInfo::new_default(b"cold");
        let key = vec![0x37; 33];
        let child_key = b"value".to_vec();
        let chain = Signed::bootstrapped(vec![
            (None, vec![(key.clone(), Some(vec![1; 64]))]),
            (Some(child.clone()), vec![(child_key.clone(), Some(vec![2; 64]))]),
        ]);
        let version = chain.chain().code().version().state_version();
        assert_eq!(version, StateVersion::V1);
        for change in 0..=2 {
            let altered = change != 0;
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let before = crate::store::tests::finalization::snapshot(&store);
            let mut overlay = sp_state_machine::OverlayedChanges::<BlakeTwo256>::default();
            overlay.set_storage(key.clone(), Some(vec![3; 64]));
            overlay.set_child_storage(&child, child_key.clone(), Some(vec![4; 64]));
            let changes = overlay.drain_storage_changes(&chain.state, version).unwrap();
            let expected = changes.transaction_storage_root;
            let (mut main, mut children, _, transaction, _, transaction_index) =
                changes.into_inner();
            let preparing = crate::prepare::Backend::new(Arc::clone(&store));
            let permit = preparing.lock();
            let prepared = if prepared_input {
                let scope = preparing.scope();
                let parent = preparing
                    .state_at(chain.headers[0].hash(), TrieCacheContext::Untrusted)
                    .unwrap();
                let children_info: Vec<_> = children
                    .iter()
                    .map(|(key, delta)| (ChildInfo::new_default(key), delta))
                    .collect();
                assert_eq!(
                    parent
                        .full_storage_root(
                            main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                            children_info.iter().map(|(child, delta)| (
                                child,
                                delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref()))
                            )),
                            version,
                        )
                        .0,
                    expected
                );
                Some(scope.finish().unwrap())
            } else {
                None
            };
            if change == 1 {
                main.iter_mut().find(|(written, _)| written == &key).unwrap().1 = Some(vec![5; 64]);
            }
            if change == 2 {
                children
                    .iter_mut()
                    .find(|(key, _)| key.as_slice() == child.storage_key())
                    .unwrap()
                    .1
                    .iter_mut()
                    .find(|(key, _)| key == &child_key)
                    .unwrap()
                    .1 = Some(vec![5; 64]);
            }
            let supplied = chain
                .state
                .full_storage_root(
                    main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    children
                        .iter()
                        .map(|(key, delta)| (ChildInfo::new_default(key), delta))
                        .collect::<Vec<_>>()
                        .iter()
                        .map(|(child, delta)| {
                            (
                                child,
                                delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                            )
                        }),
                    version,
                )
                .0;
            assert_eq!(supplied == expected, !altered);
            let header = Header {
                number: chain.headers[0].number + 1,
                parent_hash: chain.headers[0].hash(),
                state_root: expected,
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                digest: Default::default(),
            };
            let _published_guard;
            if let Some(result) = prepared {
                _published_guard = permit.publish(&header.hash(), result);
            }
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
            operation.update_db_storage(transaction).unwrap();
            operation.update_storage(main, children).unwrap();
            operation.update_transaction_index(transaction_index).unwrap();
            operation
                .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
                .unwrap();
            let updates = crate::sync::testing::counts(&store).root_updates;
            let result = store.commit_operation(operation);
            assert_eq!(
                crate::sync::testing::counts(&store).root_updates - updates,
                u64::from(!prepared_input)
            );
            if altered && !prepared_input {
                let expected_error =
                    StoreError::StateRootMismatch { block: header.number, found: supplied }
                        .to_string();
                assert!(
                    matches!(result, Err(sp_blockchain::Error::Backend(ref message)) if message.ends_with(&expected_error)),
                    "{result:?}"
                );
                assert!(store.header(header.hash()).unwrap().is_none());
                assert_eq!(store.info().best_hash, chain.headers[0].hash());
                assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
            } else {
                result.unwrap();
                assert_eq!(store.info().best_hash, header.hash());
                let state =
                    Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted).unwrap();
                assert_eq!(state.merkle().unwrap().root(), expected);
                assert_eq!(state.storage(&key).unwrap(), Some(vec![3; 64]));
                assert_eq!(state.child_storage(&child, &child_key).unwrap(), Some(vec![4; 64]));
            }
        }
    }

    /// SDK execution and storage-change extraction can request the same root twice.
    #[test]
    fn repeated_sdk_root_requests_share_one_update() {
        for repeated in [false, true] {
            let chain =
                Signed::bootstrapped(vec![(None, vec![(b"key".to_vec(), Some(vec![1; 64]))])]);
            let mut counts = Vec::new();
            for rpc in [false, true] {
                let directory = shukuzo_test_utils::directory::scratch();
                let store = chain.open(directory.path(), None);
                let parent = chain.headers[0].hash();
                let preparing = crate::prepare::Backend::new(Arc::clone(&store));
                let permit = preparing.lock();
                let scope = preparing.scope();
                let state = preparing.state_at(parent, TrieCacheContext::Untrusted).unwrap();
                let delta = vec![(b"key".to_vec(), Some(vec![2; 64]))];
                let before = crate::sync::testing::counts(&store).root_updates;
                let (root, transaction) = state.full_storage_root(
                    delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
                    StateVersion::V1,
                );
                if repeated {
                    let (again, mut records) =
                        state.full_storage_root(
                            delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                            core::iter::empty::<(
                                &ChildInfo,
                                core::iter::Empty<(&[u8], Option<&[u8]>)>,
                            )>(),
                            StateVersion::V1,
                        );
                    let mut original = transaction.clone();
                    assert_eq!(again, root);
                    assert_eq!(records.drain(), original.drain());
                }
                if rpc {
                    std::thread::scope(|scope| {
                        std::thread::Builder::new()
                            .spawn_scoped(scope, || {
                                let state =
                                    store.state_at(parent, TrieCacheContext::Untrusted).unwrap();

                                let _ = state.full_storage_root(
                                    [(b"rpc".as_slice(), Some(b"other".as_slice()))].into_iter(),
                                    core::iter::empty::<(
                                        &ChildInfo,
                                        core::iter::Empty<(&[u8], Option<&[u8]>)>,
                                    )>(),
                                    StateVersion::V1,
                                );
                            })
                            .unwrap()
                            .join()
                            .unwrap();
                    });
                }
                let header = Header {
                    number: chain.headers[0].number + 1,
                    parent_hash: parent,
                    state_root: root,
                    extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                    digest: Default::default(),
                };
                let result = scope.finish().unwrap();
                let _published_guard = permit.publish(&header.hash(), result);
                let mut operation = store.begin_operation().unwrap();
                store.begin_state_operation(&mut operation, parent).unwrap();
                operation.update_db_storage(transaction).unwrap();
                operation.update_storage(delta, Vec::new()).unwrap();
                operation
                    .set_block_data(
                        header.clone(),
                        Some(Vec::new()),
                        None,
                        None,
                        NewBlockState::Best,
                    )
                    .unwrap();
                store.commit_operation(operation).unwrap();
                assert_eq!(store.info().best_hash, header.hash());
                counts.push((rpc, crate::sync::testing::counts(&store).root_updates - before));
            }
            assert_eq!(
                counts,
                vec![(false, 1), (true, 2)],
                "one checked block update, plus the independent RPC update"
            );
        }
    }

    /// Roots computed under one state version answer only that version: the same delta under
    /// the other is computed again, as the SDK computes it.
    #[test]
    fn root_updates_use_the_requested_version() {
        let key = vec![0x39; 33];
        let chain = Signed::bootstrapped(vec![(None, vec![(key.clone(), Some(vec![1; 64]))])]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let trusted =
            Backend::state_at(&*store, chain.headers[0].hash(), TrieCacheContext::Trusted).unwrap();
        let delta = [(key.as_slice(), Some(&[5; 64][..]))];
        let mut roots = Vec::new();
        let mut transactions = Vec::new();
        for version in [StateVersion::V1, StateVersion::V0, StateVersion::V1] {
            let (root, transaction) = trusted.storage_root(delta.iter().copied(), version);
            assert_eq!(
                root,
                chain.state.storage_root(delta.iter().copied(), version).0,
                "{version:?}"
            );
            roots.push(root);
            transactions.push(transaction);
        }
        assert_ne!(roots[0], roots[1]);
        assert_eq!(roots[0], roots[2]);
        assert!(transactions[0] == transactions[2]);
        assert!(
            transactions[2] == chain.state.storage_root(delta.iter().copied(), StateVersion::V1).1
        );
        drop((trusted, transactions));

        let untrusted =
            Backend::state_at(&*store, chain.headers[0].hash(), TrieCacheContext::Untrusted)
                .unwrap();
        let delta = [(key.as_slice(), Some(&[7; 64][..]))];
        let first = untrusted.storage_root(delta.iter().copied(), StateVersion::V1);
        let second = untrusted.storage_root(delta.iter().copied(), StateVersion::V1);
        assert!(first == second);
    }

    /// A chain from a bootstrap block three blocks before a file boundary, finalized by one GRANDPA
    /// authority, whose blocks the SDK client imports and finalizes through operations.
    #[derive(Clone)]
    #[expect(
        clippy::field_scoped_visibility_modifiers,
        reason = "the tests of many modules read and assign the chain's headers, key and file size directly"
    )]
    pub(crate) struct Signed {
        pub(crate) blocks_per_file: u32,
        pub(crate) key: sp_consensus_grandpa::AuthorityPair,
        pub(crate) headers: Vec<Header>,
        /// The `grandpaWarpSyncCheckpoint` the chain spec declares, if any.
        pub(crate) checkpoint: Option<serde_json::Value>,
        state: sp_state_machine::InMemoryBackend<BlakeTwo256>,
    }

    static SIGNED: std::sync::LazyLock<Signed> =
        std::sync::LazyLock::new(|| Signed::bootstrapped(Vec::new()));

    impl Signed {
        pub(crate) fn new() -> Self {
            SIGNED.clone()
        }

        /// The chain whose bootstrap state holds `:code` and `writes`.
        pub(crate) fn bootstrapped(writes: Vec<(Option<ChildInfo>, StorageCollection)>) -> Self {
            let mut state = sp_state_machine::new_in_mem::<BlakeTwo256>();
            state.insert(
                core::iter::once((
                    None,
                    vec![(
                        well_known_keys::CODE.to_vec(),
                        Some(
                            chain(&[shukuzo_test_support::spec::small_genesis()])
                                .code()
                                .blob()
                                .to_vec(),
                        ),
                    )],
                ))
                .chain(writes),
                StateVersion::V1,
            );
            let header = Header {
                number: limits::SEGMENT_BLOCKS - 3,
                parent_hash: H256::zero(),
                state_root: *state.root(),
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                digest: Default::default(),
            };
            Self {
                blocks_per_file: limits::SEGMENT_BLOCKS,
                key: sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]),
                headers: vec![header],
                checkpoint: None,
                state,
            }
        }

        /// The bootstrap state as a state import carries it.
        pub(crate) fn storage(&self) -> Storage {
            Storage {
                top: self.state.pairs(Default::default()).unwrap().map(Result::unwrap).collect(),
                children_default: Default::default(),
            }
        }

        /// The chain whose authority set starts at the first block, declaring the checkpoint.
        pub(crate) fn chain(&self) -> crate::chain::Request {
            let mut document: serde_json::Value =
                serde_json::from_slice(&shukuzo_test_support::spec::small(&[
                    AuthoritySetHardFork {
                        set_id: 0,
                        block: (self.headers[0].hash(), self.headers[0].number),
                        authorities: vec![(self.key.public().into(), 1)],
                        last_finalized: None,
                    },
                ]))
                .unwrap();
            if let Some(checkpoint) = &self.checkpoint {
                document["grandpaWarpSyncCheckpoint"] = checkpoint.clone();
            }
            crate::chain::Request::try_new(
                &serde_json::to_vec(&document).unwrap(),
                &shukuzo_test_support::runtime::executor(),
                NonZeroU32::new(self.blocks_per_file),
                None,
            )
            .unwrap()
            .0
        }

        /// Opens a store keeping the last `blocks` blocks and bootstraps it at the first block.
        pub(crate) fn open(&self, path: &Path, blocks: Option<u32>) -> Arc<Store> {
            self.open_pruned(
                path,
                Pruning {
                    states: blocks.map(|blocks| NonZeroU32::new(blocks).unwrap()),
                    blocks: blocks.map(|blocks| NonZeroU32::new(blocks).unwrap()),
                },
            )
        }

        /// Opens a store under `pruning` and bootstraps it at the first block.
        pub(crate) fn open_pruned(&self, path: &Path, pruning: Pruning) -> Arc<Store> {
            let store = self.reopen_pruned(path, pruning);
            self.bootstrap(&store);
            store
        }

        /// Opens the store at `path` again under `pruning`.
        pub(crate) fn reopen_pruned(&self, path: &Path, pruning: Pruning) -> Arc<Store> {
            self.reopen_within(path, Some(pruning), 64 << 20)
        }

        /// Opens the store at `path` again with its recorded pruning.
        pub(crate) fn reopen(&self, path: &Path) -> Arc<Store> {
            self.reopen_within(path, None, 64 << 20)
        }

        /// Opens an archive store within a cache budget of `cache_bytes` and bootstraps it at
        /// the first block.
        pub(crate) fn open_within(&self, path: &Path, cache_bytes: u64) -> Arc<Store> {
            let store =
                self.reopen_within(path, Some(Pruning { states: None, blocks: None }), cache_bytes);
            self.bootstrap(&store);
            store
        }

        pub(crate) fn bootstrap(&self, store: &Arc<Store>) {
            self.import_state(store).unwrap();
            settle(store).unwrap();
        }

        /// Imports the bootstrap state into `store` at the first block.
        pub(crate) fn import_state(&self, store: &Arc<Store>) -> Result<(), StoreError> {
            let finalized =
                store.authority_set().advance(&self.headers[..1], None).unwrap().unwrap();
            let children: Vec<_> = self
                .state
                .keys(Default::default())
                .unwrap()
                .filter_map(|key| {
                    key.unwrap()
                        .strip_prefix(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                        .map(ChildInfo::new_default)
                })
                .collect();
            let rows = shukuzo_test_support::rows!(crate, &self.state, &children, StateVersion::V1);
            let _import = store.import_lock().write();
            let _ = store.bootstrap(rows.into_iter(), finalized.header(), None)?;
            Ok(())
        }

        /// The child of `parent` writing `value` at `key`, with `body`, and its writes.
        pub(crate) fn child(
            &self,
            store: &Store,
            parent: &Header,
            (key, value): (&[u8], Vec<u8>),
            body: &[OpaqueExtrinsic],
        ) -> (Header, StorageCollection) {
            let changes = vec![(key.to_vec(), Some(value))];
            (child_header(store, parent, &changes, &[], body), changes)
        }

        /// A GRANDPA justification of `header` by the chain's authority.
        pub(crate) fn justify(&self, header: &Header) -> Vec<u8> {
            justification::encode(justification::justification(
                header,
                core::slice::from_ref(&self.key),
                1,
                0,
            ))
        }

        /// Imports a block without changes over the store's head through `last`, each justified,
        /// committed and closed as the native import commits and closes a finalized block, so a
        /// file recorded through `last` names finalized headers.
        pub(crate) fn finalize_through(&self, store: &Arc<Store>, last: u32) {
            let (_, hash) = store.head().unwrap();
            let mut parent = HeaderBackend::header(&**store, hash).unwrap().unwrap();
            while parent.number < last {
                let header = shukuzo_test_support::history::child(&parent, parent.state_root);
                let finalized = store
                    .authority_set()
                    .advance(core::slice::from_ref(&header), Some(&self.justify(&header)))
                    .unwrap()
                    .unwrap();
                {
                    let _import = store.import_lock().write();
                    store
                        .commit(
                            Materialized::received(
                                &store.state().unwrap(),
                                header.clone(),
                                Vec::new(),
                                Vec::new(),
                            )
                            .unwrap(),
                            shukuzo_test_support::history::empty_body(),
                            finalized.justification(),
                        )
                        .unwrap();
                }
                store.close_all().unwrap();
                parent = header;
            }
        }

        fn reopen_within(
            &self,
            path: &Path,
            pruning: Option<Pruning>,
            cache_bytes: u64,
        ) -> Arc<Store> {
            Store::open(
                path,
                self.chain(),
                pruning,
                Self::resources(cache_bytes, crate::SeedableRandomState::fixed()),
                None,
                &crate::testing::RANDOMNESS,
            )
            .unwrap()
        }

        fn resources(cache_bytes: u64, hasher: crate::SeedableRandomState) -> crate::Resources {
            crate::Resources {
                hasher,
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes },
            }
        }
    }

    fn child_header(
        store: &Store,
        parent: &Header,
        main: &StorageCollection,
        children: &[(Vec<u8>, StorageCollection)],
        body: &[OpaqueExtrinsic],
    ) -> Header {
        let state = crate::state::versions::tests::opened(store, parent);
        let root = if children.is_empty() {
            state
                .storage_root(
                    main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    StateVersion::V1,
                )
                .0
        } else {
            let infos: Vec<_> =
                children.iter().map(|(key, _)| ChildInfo::new_default(key)).collect();
            state
                .full_storage_root(
                    main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    infos.iter().zip(children).map(|(info, (_, rows))| {
                        (info, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                    }),
                    StateVersion::V1,
                )
                .0
        };
        Header {
            number: parent.number + 1,
            parent_hash: parent.hash(),
            state_root: root,
            extrinsics_root: BlakeTwo256::ordered_trie_root(
                body.iter().map(parity_scale_codec::Encode::encode).collect(),
                StateVersion::V0,
            ),
            digest: shukuzo_test_support::history::digest(u64::from(parent.number) + 1),
        }
    }

    /// The child of `parent` writing `main` and `children`, imported as the SDK client imports it.
    pub(crate) fn import_child(
        store: &Store,
        parent: &Header,
        main: StorageCollection,
        children: ChildStorageCollection,
        leaf: NewBlockState,
    ) -> Header {
        let header = child_header(store, parent, &main, &children, &[]);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
        update_storage(&mut operation, main, children, StateVersion::V1).unwrap();
        operation.set_block_data(header.clone(), Some(Vec::new()), None, None, leaf).unwrap();
        store.commit_operation(operation).unwrap();
        header
    }

    /// Drains every generation at or below `block`.
    pub(crate) fn drain_through(store: &Store, block: u32) {
        // Bound: each pass drains one pending generation until `published.drained()` reaches `block`.
        while store.core.published.load().published.drained() < block {
            crate::store::tests::drain(store);
        }
    }

    pub(crate) fn update_storage(
        operation: &mut BlockImportOperation,
        main: StorageCollection,
        children: ChildStorageCollection,
        version: StateVersion,
    ) -> Result<(), StoreError> {
        let namespaces: Vec<_> =
            children.iter().map(|(key, _)| ChildInfo::new_default(key)).collect();
        let (_, transaction) =
            operation.state()?.expect("begun state operation").full_storage_root(
                main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                namespaces.iter().zip(&children).map(|(child, (_, rows))| {
                    (child, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                }),
                version,
            );
        operation.update_db_storage(transaction)?;
        Ok(operation.update_storage(main, children)?)
    }

    /// Imports `header` with `changes` and `body` over its parent, as the SDK client imports an
    /// executed block.
    pub(crate) fn import(
        store: &Store,
        header: &Header,
        changes: StorageCollection,
        body: Vec<OpaqueExtrinsic>,
        leaf: NewBlockState,
    ) -> Result<(), StoreError> {
        let mut operation = store.begin_operation()?;
        store.begin_state_operation(&mut operation, header.parent_hash)?;
        update_storage(&mut operation, changes, Vec::new(), StateVersion::V1)?;
        operation.set_block_data(header.clone(), Some(body), None, None, leaf)?;
        Ok(store.commit_operation(operation)?)
    }

    /// Marks `blocks` finalized, the last justified, with `aux`, in one operation.
    pub(crate) fn finalize(
        store: &Store,
        blocks: &[&Header],
        justification: Vec<u8>,
        aux: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<(), StoreError> {
        let mut operation = store.begin_operation()?;
        let (last, route) = blocks.split_last().unwrap();
        for header in route {
            operation.mark_finalized(header.hash(), None)?;
        }
        operation.mark_finalized(
            last.hash(),
            Some((sp_consensus_grandpa::GRANDPA_ENGINE_ID, justification)),
        )?;
        operation.insert_aux(aux)?;
        Ok(store.commit_operation(operation)?)
    }

    #[test]
    fn import_batches_flush_once_unless_finality_already_flushed() {
        for blocks in [1_u32, 128] {
            for finalized in [false, true] {
                let mut signed = Signed::new();
                signed.blocks_per_file = 4096;
                let genesis = signed.chain().genesis().hash();
                signed.headers[0].number = 1;
                signed.headers[0].parent_hash = genesis;
                let directory = shukuzo_test_utils::directory::scratch();
                let store = signed.open(directory.path(), None);
                let writes = &store.core.writes;
                let before =
                    (writes.unflushed.get(), writes.flushed.get(), writes.database_syncs.get());
                let mut parent = signed.headers[0].clone();
                let mut headers = Vec::new();
                for number in 1..=blocks {
                    let (header, changes) =
                        signed.child(&store, &parent, (b"batch", number.encode()), &[]);
                    import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
                    parent = header.clone();
                    headers.push(header);
                }
                assert_eq!(writes.unflushed.get() - before.0, u64::from(blocks));
                assert_eq!(
                    (writes.flushed.get(), writes.database_syncs.get()),
                    (before.1, before.2),
                    "individual imports never synchronize"
                );
                if finalized {
                    finalize(
                        &store,
                        &headers.iter().collect::<Vec<_>>(),
                        signed.justify(&parent),
                        Vec::new(),
                    )
                    .unwrap();
                    assert_eq!(
                        (writes.flushed.get() - before.1, writes.database_syncs.get() - before.2),
                        (1, 2)
                    );
                }
                let finished = (writes.flushed.get(), writes.database_syncs.get());
                let written = writes.database_bytes.get();
                store.finish_import_batch(blocks as usize).unwrap();
                let added = if finalized || blocks == 1 { (0, 0) } else { (1, 2) };
                assert_eq!(
                    (writes.flushed.get() - finished.0, writes.database_syncs.get() - finished.1),
                    added,
                    "one completion flush covers {blocks} imports; finality={finalized}"
                );
                if blocks == 1 || finalized {
                    assert_eq!(
                        writes.database_bytes.get(),
                        written,
                        "singleton or finality-covered completion writes no added bytes"
                    );
                }
                let finished = (writes.flushed.get(), writes.database_syncs.get());
                store.finish_import_batch(blocks as usize).unwrap();
                assert_eq!(
                    (writes.flushed.get(), writes.database_syncs.get()),
                    finished,
                    "completion without new work issues no transaction or synchronization"
                );
            }
        }
    }

    /// A commit inside a segment leaves the store unflushed, and the segment's last commit flushes
    /// it.
    #[test]
    fn a_commit_flushes_only_at_the_end_of_its_segment() {
        let mut signed = Signed::new();
        signed.blocks_per_file = 4096;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = signed.open(directory.path(), None);
        let writes = &store.core.writes;
        let mut parent = signed.headers[0].clone();
        let last = limits::SEGMENT_BLOCKS - 1;
        for (number, flushed) in [(last - 1, 0), (last, 1)] {
            let (header, changes) =
                signed.child(&store, &parent, (b"segment", number.encode()), &[]);
            let finalized = store
                .authority_set()
                .advance(core::slice::from_ref(&header), Some(&signed.justify(&header)))
                .unwrap()
                .unwrap();
            let before = (writes.unflushed.get(), writes.flushed.get());
            crate::testing::commit(
                &store,
                header.clone(),
                changes,
                Vec::new(),
                shukuzo_test_support::history::empty_body(),
                &finalized,
            )
            .unwrap();
            assert_eq!(
                (writes.unflushed.get() - before.0, writes.flushed.get() - before.1),
                (1 - flushed, flushed),
                "block {number}"
            );
            parent = header;
        }
    }

    /// Finality leaves the first history snapshot to closing and completes while that closing
    /// slot remains held, including the next finality operation.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test holds the native closing slot until the finality worker reports completion or the deadlock guard fires, then releases it before joining"
    )]
    fn first_history_point_closes_beside_finality() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let (first, changes) = chain.child(&store, &chain.headers[0], (b"first", vec![1]), &[]);
        import(&store, &first, changes, Vec::new(), NewBlockState::Best).unwrap();
        let (second, changes) = chain.child(&store, &first, (b"second", vec![2]), &[]);
        import(&store, &second, changes, Vec::new(), NewBlockState::Best).unwrap();
        let point = first.number;
        std::thread::scope(|scope| {
            let closing = store.closing.lock();
            let (done, result) = std::sync::mpsc::sync_channel(1);
            let store = &store;
            let first = &first;
            let second = &second;
            let chain = &chain;
            let worker = scope.spawn(move || {
                let _import = store.import_lock().write();
                finalize(store, &[first], chain.justify(first), Vec::new()).unwrap();
                finalize(store, &[second], chain.justify(second), Vec::new()).unwrap();
                done.send(()).unwrap();
            });
            let completed = result.recv_timeout(Duration::from_secs(10));
            drop(closing);
            worker.join().unwrap();
            completed.expect("finality waited for the closing slot");
        });
        assert_eq!(store.info().finalized_hash, second.hash());
        assert_eq!(store.boundary().unwrap(), Some(point..=point));
        assert_eq!(store.close().unwrap(), Some(point..=point));
        assert_eq!(store.boundary().unwrap(), Some(point + 1..=point + 1));
    }

    #[test]
    fn state_openings_defer_code_identity() {
        let blocks = limits::SEGMENT_BLOCKS;
        let mut history = History::new(blocks, Vec::new());
        for _ in blocks..2 * blocks {
            let _ = history.commit(Vec::new(), Vec::new());
            crate::store::drain::tests::drain_frozen(&history.store);
        }
        history.store.close_all().unwrap();
        let closed = history.states[1].0.clone();
        let head = history.commit(Vec::new(), Vec::new());
        let store = &*history.store;
        assert!(
            store
                .core
                .published
                .load()
                .blocks()
                .unwrap()
                .get(crate::block::Key { number: closed.number, hash: closed.hash().0 })
                .unwrap()
                .is_none()
        );
        let expected = Some(H256(store.chain().code().hash()));
        for header in [&head, &closed] {
            store.headers.lock().clear();
            if header.number == head.number {
                let published = store.core.published.load_full();
                let read = crate::store::blockchain::Read::owned(store);
                let hash = header.hash();
                let (root, bytes) = crate::tests::allocated_bytes(|| {
                    read.finalized_header(&published, header.number, &hash)
                        .unwrap()
                        .unwrap()
                        .state_root
                });
                assert_eq!(root, header.state_root);
                assert_eq!(crate::tests::calls(), 0);
                assert_eq!(bytes, 0);
            }
            let first = store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
            let decoded = store.headers.lock().get(&header.hash()).cloned();
            let second = store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
            if header.number == closed.number {
                assert!(Arc::ptr_eq(
                    decoded.as_ref().unwrap(),
                    store.headers.lock().get(&header.hash()).unwrap()
                ));
            }
            for state in [first, second] {
                assert_eq!(
                    state.storage_root(core::iter::empty(), StateVersion::V1).0,
                    header.state_root
                );
                assert_eq!(state.flat().code_hash().unwrap(), expected);
                assert_eq!(state.flat().code_hash().unwrap(), expected);
            }
        }
    }

    #[test]
    fn state_code_identity_matches_sdk_across_an_upgrade_and_reopen() {
        let mut history = History::new(limits::SEGMENT_BLOCKS, Vec::new());
        let original = history.states[0].0.clone();
        let captured =
            history.store.state_at(original.hash(), TrieCacheContext::Untrusted).unwrap();
        let upgrade = shukuzo_test_support::runtime::metadata_code(
            1,
            2,
            shukuzo_test_support::runtime::empty_metadata(),
        );
        assert_ne!(BlakeTwo256::hash(&upgrade), H256(history.store.chain().code().hash()));
        let _ = history.commit(vec![(well_known_keys::CODE.to_vec(), Some(upgrade))], Vec::new());
        let _ = history.commit(Vec::new(), Vec::new());
        assert_eq!(
            captured.flat().code_hash().unwrap(),
            Some(H256(history.store.chain().code().hash()))
        );
        drop(captured);
        let check = |history: &History| {
            for (header, sdk) in &history.states {
                let state =
                    history.store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
                let code = sdk.storage(well_known_keys::CODE).unwrap().unwrap();
                let expected = BlakeTwo256::hash(&code);
                assert_eq!(state.flat().code_hash().unwrap(), Some(expected));
                assert_eq!(state.storage(well_known_keys::CODE).unwrap(), Some(code));
                assert_eq!(
                    state.code(sp_core::traits::CallContext::Offchain).unwrap().code().hash(),
                    expected.0
                );
                assert_eq!(
                    state.storage_root(core::iter::empty(), StateVersion::V1).0,
                    *sdk.root()
                );
            }
        };
        check(&history);
        history = history.reopened();
        check(&history);
    }

    #[test]
    fn historical_state_code_uses_its_own_position() {
        let signed = Signed::new();
        let base = signed.chain();
        let original = base.code().hash();
        let from = signed.headers[0].number + 2;
        let substitute = shukuzo_test_support::runtime::metadata_code(
            1,
            2,
            shukuzo_test_support::runtime::empty_metadata(),
        );
        let substituted = BlakeTwo256::hash(&substitute).0;
        let mut document: serde_json::Value =
            serde_json::from_slice(&shukuzo_test_support::spec::small(
                &crate::chain::tests::sdk_forks(base.extension().hard_forks()),
            ))
            .unwrap();
        document["codeSubstitutes"] = serde_json::json!({
            from.to_string(): format!("0x{}", hex::encode(substitute))
        });
        let (chain, _) = crate::chain::Request::try_new(
            &serde_json::to_vec(&document).unwrap(),
            &shukuzo_test_support::runtime::executor(),
            NonZeroU32::new(32),
            None,
        )
        .unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::testing::open(
            directory.path(),
            chain,
            Some(Pruning::default()),
            crate::sync::testing::observed,
        );
        assert!(matches!(
            store.state().unwrap().flat().position(),
            Err(error) if error.kind() == crate::ErrorKind::Unavailable
        ));
        let finalized = store.authority_set().advance(&signed.headers, None).unwrap().unwrap();
        let rows = shukuzo_test_support::rows!(crate, &signed.state, &[], StateVersion::V1);
        {
            let _import = store.import_lock().write();
            let _ = store.bootstrap(rows.into_iter(), finalized.header(), None).unwrap();
        }
        settle(&store).unwrap();
        let (first, changes) = signed.child(&store, &signed.headers[0], (b"first", vec![1]), &[]);
        import(&store, &first, changes, Vec::new(), NewBlockState::Best).unwrap();
        let (second, changes) = signed.child(&store, &first, (b"second", vec![2]), &[]);
        import(&store, &second, changes, Vec::new(), NewBlockState::Best).unwrap();
        let check = |state: &BlockTrie, header: &Header, substitute, hash| {
            for context in
                [sp_core::traits::CallContext::Onchain, sp_core::traits::CallContext::Offchain]
            {
                let selected = state.code(context).unwrap();
                assert_eq!(selected.at(), (header.number, header.hash()));
                assert_eq!(selected.context(), context);
                assert_eq!(selected.substitute(), substitute);
                assert_eq!(selected.code().hash(), hash);
            }
        };
        let pending =
            Backend::state_at(&*store, second.hash(), TrieCacheContext::Untrusted).unwrap();
        check(&pending, &second, Some(from), substituted);
        finalize(&store, &[&first], signed.justify(&first), Vec::new()).unwrap();
        let held = Backend::state_at(&*store, first.hash(), TrieCacheContext::Untrusted).unwrap();
        check(&held, &first, None, original);
        finalize(&store, &[&second], signed.justify(&second), Vec::new()).unwrap();
        let historical =
            Backend::state_at(&*store, first.hash(), TrieCacheContext::Untrusted).unwrap();
        check(&historical, &first, None, original);
        check(&held, &first, None, original);
        let head = Backend::state_at(&*store, second.hash(), TrieCacheContext::Untrusted).unwrap();
        check(&head, &second, Some(from), substituted);
        drop((historical, held, head, pending));
        settle(&store).unwrap();
        let kept = Backend::state_at(&*store, first.hash(), TrieCacheContext::Untrusted).unwrap();
        assert!(store.core.published.load().published.drained() >= first.number);
        check(&kept, &first, None, original);
    }

    /// Open-state code history leaves unrelated inventory out of the caller's budget.
    #[test]
    fn code_history_budget_does_not_include_other_entries() {
        for count in [0_u32, 512] {
            let rows = (0..count)
                .map(|index| {
                    let mut key = index.to_be_bytes().repeat(8);
                    key.push(1);
                    (key, Some(vec![1]))
                })
                .collect();
            let signed = Signed::bootstrapped(vec![(None, rows)]);
            let directory = shukuzo_test_utils::directory::scratch();
            let store = signed.open(directory.path(), None);
            let head = store.authority_set().head().unwrap().clone();
            let number = head.header().number;
            let bytes = 16 << 10;
            let budget = Arc::new(shukuzo_core::memory::Budget::try_new(bytes).unwrap());
            let captured = store
                .code_history(
                    &head,
                    number..=number,
                    sp_core::traits::CallContext::Offchain,
                    Some(&budget),
                )
                .expect("code history copies only its requested entry");
            assert_eq!(
                crate::code::tests::hashes(&captured),
                [(number..=number, Some(H256(store.chain().code().hash())))],
            );
        }
    }

    type Journal = (
        u32,
        StateVersion,
        StorageCollection,
        ChildStorageCollection,
        Vec<(shukuzo_core::merkle::Key<Box<[u8]>>, Option<(bool, Vec<u8>)>)>,
    );

    /// The held journal's row keeps the code write among its storage rows and no merkle rows, and
    /// reload derives code identity from the delta it derives.
    #[test]
    fn held_code_reloads_from_the_authenticated_delta() {
        let signed = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = signed.open(directory.path(), None);
        let code = shukuzo_test_support::runtime::module(&[(
            "Core_version",
            shukuzo_test_support::runtime::version("reloaded", 1, 1, &[("Core", 4)]).encode(),
        )]);
        let expected = BlakeTwo256::hash(&code);
        let (header, changes) =
            signed.child(&store, &signed.headers[0], (well_known_keys::CODE, code), &[]);
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        {
            let read = store.core.db.begin_read().unwrap();
            let table = read.open_table(crate::changes::CHANGES).unwrap();
            let bytes = table
                .get(crate::block::Key { number: header.number, hash: header.hash().0 })
                .unwrap()
                .unwrap();
            let bytes = zstd::stream::decode_all(bytes.value().unwrap()).unwrap();
            let (_, journal): (StateVersion, Journal) =
                shukuzo_core::scale::decode_all_with(&bytes, |_| Ok(()), crate::error::scale)
                    .expect("one journal delta, without a second code identity");
            assert!(journal.2.iter().any(|(key, _)| key.as_slice() == well_known_keys::CODE));
            assert!(journal.4.is_empty(), "a row keeps no merkle rows");
        }
        drop(store);
        let store = crate::testing::open(
            directory.path(),
            signed.chain(),
            Some(Pruning::default()),
            crate::sync::testing::observed,
        );
        let state = Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(state.flat().code_hash().unwrap(), Some(expected));
        finalize(&store, &[&header], signed.justify(&header), Vec::new()).unwrap();
        assert_eq!(store.state().unwrap().flat().code_hash().unwrap(), Some(expected));
    }

    /// Imports blocks through the end of the second file range over `chain`, finalizing all but
    /// that end while the first range stays unclosed: finality of the end waits for its close.
    /// The range's last block.
    fn before_a_range_end(chain: &Signed, store: &Store) -> Header {
        let end = 2 * BLOCKS_PER_FILE - 1;
        let mut parent = chain.headers[0].clone();
        let mut held = Vec::new();
        while parent.number < end {
            let header = Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                state_root: parent.state_root,
                extrinsics_root: parent.extrinsics_root,
                digest: shukuzo_test_support::history::digest(u64::from(parent.number) + 1),
            };
            let _import = store.import_lock().write();
            import(store, &header, Vec::new(), Vec::new(), NewBlockState::Best).unwrap();
            held.push(header.clone());
            if held.len() == 16_usize || header.number + 1 == end {
                let blocks: Vec<_> = held.iter().collect();
                finalize(store, &blocks, chain.justify(&header), Vec::new()).unwrap();
                held.clear();
                if store.boundary().unwrap() == Some(30..=30) {
                    assert_eq!(store.close().unwrap(), Some(30..=30));
                }
                let closing = store.closing.lock();
                while store.drain(&closing, None).unwrap() {}
            }
            parent = header;
        }
        assert_eq!(store.unclosed().unwrap(), Some(end - BLOCKS_PER_FILE..=end - BLOCKS_PER_FILE));
        parent
    }

    /// Finality of a block ending a file range, waiting for the preceding range's close, ends
    /// with the closing worker's own failure, whether the worker fails during the wait or had
    /// already stopped; the import lock is free again and the store closes.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "a detached thread lets the timeout fail the test where a joined thread would hang on the wait under test"
    )]
    fn range_end_finality_ends_with_the_closing_failure() {
        let chain = Signed::new();
        let timeout = Duration::from_secs(60);
        for stopped in [false, true] {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let end = before_a_range_end(&chain, &store);
            let failure = || StoreError::Write(std::io::Error::other("No space left on device"));
            if stopped {
                let _ = store.progress.fail(failure());
            }
            let finality = {
                let store = Arc::clone(&store);
                let proof = chain.justify(&end);
                let header = end.clone();
                let (done, result) = std::sync::mpsc::sync_channel(1);
                let _ = std::thread::spawn(move || {
                    let finalized = {
                        let _import = store.import_lock().write();
                        finalize(&store, &[&header], proof, Vec::new())
                    };
                    done.send(finalized).unwrap();
                });
                result
            };
            if !stopped {
                let deadline = std::time::Instant::now() + timeout;
                loop {
                    let probe = store.progress.committed().listen();
                    store.progress.committed().notify(1);
                    // reason: native FIFO notification leaves this later probe unnotified only if
                    // finality registered first.
                    if !probe.discard() {
                        break;
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "finality did not wait for the preceding range's close"
                    );
                    std::thread::yield_now();
                }
                let _ = store.progress.fail(failure());
            }
            let Ok(result) = finality.recv_timeout(timeout) else {
                panic!("finality outlived the closing worker (stopped before: {stopped})")
            };
            let error = result.unwrap_err();
            assert!(format!("{error:?}").contains("No space left on device"), "{error:?}");
            assert!(store.import_lock().try_write().is_some());
            assert_eq!(store.info().finalized_number, end.number - 1);
        }
    }

    type Work = Box<dyn FnOnce(&Store) -> Result<(), String> + Send>;

    /// Pruning takes closing before files and completes while the SDK import lock is held.
    /// Finality of a block ending a file range listens for the preceding closing while holding
    /// import alone; that closing, pruning and finality then all complete.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "detached threads let the timeout fail the test where joined threads would hang on the deadlock under test"
    )]
    fn client_finality_waits_for_the_closing_task() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let end = 2 * BLOCKS_PER_FILE - 1;
        let parent = before_a_range_end(&chain, &store);
        let spawn = |work: Work| {
            let store = Arc::clone(&store);
            let (done, result) = std::sync::mpsc::sync_channel(1);
            let _ = std::thread::spawn(move || done.send(work(&store)).unwrap());
            result
        };
        let timeout = Duration::from_secs(60);
        {
            let import = store.import_lock().write();
            let files = store.core.files.read();
            assert!(!store.closing.is_locked());
            let pruning =
                spawn(Box::new(|store| store.prune().map(drop).map_err(|error| error.to_string())));
            let deadline = std::time::Instant::now() + timeout;
            while !store.closing.is_locked() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "pruning did not acquire closing before waiting for files"
                );
                std::thread::yield_now();
            }
            drop(files);
            pruning
                .recv_timeout(timeout)
                .expect("pruning did not complete while import remained held")
                .unwrap();
            drop(import);
        }
        let writing = store.core.writing.lock();
        let closing = spawn(Box::new(|store| {
            while store.close().map_err(|error| error.to_string())?.is_some() {
                let _ = store.prune().map_err(|error| error.to_string())?;
            }
            Ok(())
        }));
        let deadline = std::time::Instant::now() + timeout;
        while !store.closing.is_locked() {
            assert!(std::time::Instant::now() < deadline, "closing did not acquire its slot");
            std::thread::yield_now();
        }
        let pruning =
            spawn(Box::new(|store| store.prune().map(drop).map_err(|error| error.to_string())));
        let finality = {
            let (header, proof) = (parent.clone(), chain.justify(&parent));
            spawn(Box::new(move |store| {
                let _import = store.import_lock().write();
                finalize(store, &[&header], proof, Vec::new())
                    .map_err(|error| shukuzo_core::error::report(&error))
            }))
        };
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let probe = store.progress.committed().listen();
            store.progress.committed().notify(1);
            // reason: native FIFO notification leaves this later probe unnotified only if
            // finality registered first; discard never passes this probe's wake onward.
            if !probe.discard() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "finality did not register its closing listener while writing remained held"
            );
            std::thread::yield_now();
        }
        drop(writing);
        for (name, result) in [("finality", finality), ("pruning", pruning), ("closing", closing)] {
            let Ok(result) = result.recv_timeout(timeout) else { panic!("{name} deadlocked") };
            result.unwrap();
        }
        assert_eq!(store.info().finalized_number, end);
        if let Some(unclosed) = store.unclosed().unwrap() {
            assert_eq!(unclosed, end - BLOCKS_PER_FILE + 1..=end);
        }
        settle(&store).unwrap();
        assert_eq!(store.unclosed().unwrap(), None);
    }

    pub(crate) fn settle(store: &Store) -> Result<(), StoreError> {
        while store.close()?.is_some() {}
        Ok(())
    }

    /// `count` blocks over the bootstrap block, each writing one short key, imported as the SDK
    /// client imports them.
    pub(crate) fn held_chain(chain: &Signed, store: &Store, count: u8) -> Vec<Header> {
        let mut parent = chain.headers[0].clone();
        let mut headers = Vec::new();
        for index in 0..count {
            let (header, changes) =
                chain.child(store, &parent, (&[b'k', index][..], vec![index; 40]), &[]);
            import(store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
            headers.push(header.clone());
            parent = header;
        }
        headers
    }

    #[test]
    fn held_blocks_share_bounded_node_cache() {
        let rows = (0..128_u32)
            .map(|index| (index.to_be_bytes().to_vec(), Some(index.to_le_bytes().repeat(16))))
            .collect();
        let chain = Signed::bootstrapped(vec![(None, rows)]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let key = 0_u32.to_be_bytes();
        let mut parent = chain.headers[0].clone();
        let mut headers = Vec::new();
        for index in 0..15_u8 {
            let (header, changes) = chain.child(&store, &parent, (&key, vec![index; 64]), &[]);
            import(&store, &header, changes, Vec::new(), NewBlockState::Best)
                .expect("canonical held blocks fit beside a bounded shared node cache");
            headers.push(header.clone());
            parent = header;
        }
        let snapshots: Vec<_> = [0, 7, 14]
            .into_iter()
            .map(|index| {
                let header = &headers[index];
                let state =
                    Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted).unwrap();
                (header.clone(), state)
            })
            .collect();
        let (fork, changes) = chain.child(&store, &headers[7], (b"fork", vec![9; 40]), &[]);
        import(&store, &fork, changes, Vec::new(), NewBlockState::Normal).unwrap();
        Backend::pin_block(&*store, fork.hash()).unwrap();
        let pinned = Backend::state_at(&*store, fork.hash(), TrieCacheContext::Untrusted).unwrap();
        finalize(
            &store,
            &headers.iter().collect::<Vec<_>>(),
            chain.justify(headers.last().unwrap()),
            Vec::new(),
        )
        .unwrap();
        settle(&store).unwrap();
        for (header, state) in snapshots
            .iter()
            .map(|(header, state)| (header, state))
            .chain(core::iter::once((&fork, &pinned)))
        {
            crate::nodes::tests::clear(&store.nodes);
            let root = state
                .flat()
                .node(None, &header.state_root, &hash_db::EMPTY_PREFIX)
                .unwrap()
                .unwrap();
            assert_eq!(BlakeTwo256::hash(&root), header.state_root);
            assert_eq!(
                state.storage(&1_u32.to_be_bytes()).unwrap(),
                Some(1_u32.to_le_bytes().repeat(16))
            );
            crate::nodes::tests::clear(&store.nodes);
            let keys =
                [0_u32.to_be_bytes().to_vec(), 1_u32.to_be_bytes().to_vec(), b"fork".to_vec()];
            let proof =
                sp_state_machine::prove_read_on_trie_backend(state.as_trie_backend(), &keys)
                    .unwrap();
            let values = sp_state_machine::read_proof_check::<BlakeTwo256, _>(
                header.state_root,
                proof,
                &keys,
            )
            .unwrap();
            let changed = if header.hash() == fork.hash() {
                7
            } else {
                (header.number - chain.headers[0].number - 1) as u8
            };
            assert_eq!(values.get(&keys[0]), Some(&Some(vec![changed; 64])));
            assert_eq!(values.get(&keys[1]), Some(&Some(1_u32.to_le_bytes().repeat(16))));
            assert_eq!(
                values.get(&keys[2]),
                Some(&if header.hash() == fork.hash() { Some(vec![9; 40]) } else { None })
            );
        }
        assert_eq!(pinned.storage(b"fork").unwrap(), Some(vec![9; 40]));
        let displaced =
            Backend::state_at(&*store, fork.hash(), TrieCacheContext::Untrusted).unwrap();
        crate::nodes::tests::clear(&store.nodes);
        let root =
            displaced.flat().node(None, &fork.state_root, &hash_db::EMPTY_PREFIX).unwrap().unwrap();
        assert_eq!(BlakeTwo256::hash(&root), fork.state_root);
        Backend::unpin_block(&*store, fork.hash());
        drop((snapshots, pinned, displaced));
        drop(store);
        let store = chain.reopen(directory.path());
        let last = headers.last().unwrap();
        let state = Backend::state_at(&*store, last.hash(), TrieCacheContext::Untrusted).unwrap();
        crate::nodes::tests::clear(&store.nodes);
        let root =
            state.flat().node(None, &last.state_root, &hash_db::EMPTY_PREFIX).unwrap().unwrap();
        assert_eq!(BlakeTwo256::hash(&root), last.state_root);
    }

    #[test]
    fn pinned_fork_journals_and_cursors_outlive_finality() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let canonical = held_chain(&chain, &store, 3);
        let mut parent = chain.headers[0].clone();
        let mut fork = Vec::new();
        let mut sdk = chain.state.clone();
        let mut version = StateVersion::V1;
        for (index, next) in
            [(0_u8, StateVersion::V0), (1, StateVersion::V1), (2, StateVersion::V0)]
        {
            let changes = vec![
                (well_known_keys::CODE.to_vec(), Some(head_tries::code(next))),
                (vec![b'f', index], Some(vec![index; 40])),
            ];
            sdk.insert([(None, changes.clone())], version);
            let header = shukuzo_test_support::history::child(&parent, *sdk.root());
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, parent.hash()).unwrap();
            update_storage(&mut operation, changes, Vec::new(), version).unwrap();
            operation
                .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Normal)
                .unwrap();
            store.commit_operation(operation).unwrap();
            fork.push(header.clone());
            parent = header;
            version = next;
        }
        let tip = fork.last().unwrap().hash();
        Backend::pin_block(&*store, tip).unwrap();
        let captured = Backend::state_at(&*store, tip, TrieCacheContext::Untrusted).unwrap();
        let mut cursor = captured
            .flat()
            .owned_rows(
                None,
                &(
                    core::ops::Bound::Included(&[b'f', 0][..]),
                    core::ops::Bound::Excluded(b"g".as_slice()),
                ),
            )
            .unwrap();
        drop(captured);
        let mut args = sp_state_machine::IterArgs::default();
        args.prefix = Some(b"f");
        let mut expected = sdk.pairs(args).unwrap().map(Result::unwrap);
        let (key, value) = cursor.next().unwrap().unwrap();
        assert!(value.hashed);
        assert_eq!(Some((key, value.bytes)), expected.next());
        finalize(
            &store,
            &canonical.iter().collect::<Vec<_>>(),
            chain.justify(canonical.last().unwrap()),
            Vec::new(),
        )
        .unwrap();
        settle(&store).unwrap();
        let pinned = Backend::state_at(&*store, tip, TrieCacheContext::Untrusted).unwrap();
        for index in 0..3_u8 {
            assert_eq!(pinned.storage(&[b'f', index]).unwrap(), Some(vec![index; 40]));
        }
        Backend::unpin_block(&*store, tip);
        let _ = Backend::state_at(&*store, tip, TrieCacheContext::Untrusted).unwrap_err();
        for hashed in [false, true] {
            let (key, value) = cursor.next().unwrap().unwrap();
            assert_eq!(value.hashed, hashed);
            assert_eq!(Some((key, value.bytes)), expected.next());
        }
        assert!(cursor.next().is_none());
        assert!(expected.next().is_none());
        assert_eq!(pinned.storage(&[b'f', 0]).unwrap(), Some(vec![0; 40]));
        drop((pinned, cursor));
        assert!(store.tree.read().get(&fork[0].hash()).is_none());
    }

    /// A main value whose bytes are a child trie's branch node, removed while the child keeps
    /// that branch, leaves the child readable through drain and reopen.
    #[test]
    fn value_aliasing_a_child_branch_reads_through_drain() {
        let namespace = [0x40; 32];
        let child = ChildInfo::new_default(&namespace);
        let children: StorageCollection =
            vec![(vec![0x10], Some(vec![1; 40])), (vec![0x20], Some(vec![2; 40]))];
        let empty = sp_state_machine::new_in_mem::<BlakeTwo256>();
        let (root, _empty, child_records) = empty.child_storage_root(
            &child,
            children.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            StateVersion::V1,
        );
        let branch = child_records.raw(&root, (&namespace, None)).unwrap().0.clone();
        for raw_value in [true, false] {
            let main_keys = children
                .iter()
                .map(|(key, value)| ([namespace.as_slice(), key].concat(), value.clone()))
                .collect::<StorageCollection>();
            let initial = if raw_value {
                vec![(None, vec![(namespace.to_vec(), Some(branch.clone()))])]
            } else {
                let mut neighbor = namespace;
                neighbor[31] += 1;
                vec![
                    (
                        None,
                        main_keys
                            .iter()
                            .cloned()
                            .chain([(neighbor.to_vec(), Some(vec![3; 40]))])
                            .collect(),
                    ),
                    (Some(child.clone()), children.clone()),
                ]
            };
            let chain = Signed::bootstrapped(initial);
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let main: StorageCollection = if raw_value {
                vec![(namespace.to_vec(), None)]
            } else {
                main_keys.iter().map(|(key, _)| (key.clone(), None)).collect()
            };
            let child_changes = if raw_value { children.clone() } else { Vec::new() };
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, chain.headers[0].hash()).unwrap();
            let (state_root, transaction) = operation.state().unwrap().unwrap().full_storage_root(
                main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                core::iter::once((
                    &child,
                    child_changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                )),
                StateVersion::V1,
            );
            let header = shukuzo_test_support::history::child(&chain.headers[0], state_root);
            operation.update_db_storage(transaction).unwrap();
            operation
                .update_storage(main.clone(), vec![(namespace.to_vec(), child_changes.clone())])
                .unwrap();
            operation
                .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
                .unwrap();
            store.commit_operation(operation).unwrap();
            let check = |store: &Store| {
                let state = store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
                crate::nodes::tests::clear(&store.nodes);
                assert_eq!(
                    state.as_trie_backend().child_storage(&child, &[0x10]).unwrap(),
                    Some(vec![1; 40])
                );
                assert_eq!(
                    state.as_trie_backend().child_storage(&child, &[0x20]).unwrap(),
                    Some(vec![2; 40])
                );
                state
            };
            let changes = {
                let tree = store.tree.read();
                let (block, _) = tree.get(&header.hash()).unwrap().state.as_ref().unwrap();
                Arc::downgrade(&block.changes)
            };
            drop(check(&store));
            drop(store);
            assert!(changes.upgrade().is_none());
            let store = chain.reopen(directory.path());
            let pinned = check(&store);
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
            drop(check(&store));
            crate::store::tests::drain(&store);
            drop(check(&store));
            crate::nodes::tests::clear(&store.nodes);
            assert_eq!(
                pinned.as_trie_backend().child_storage(&child, &[0x10]).unwrap(),
                Some(vec![1; 40])
            );
            let (next, changes) = chain.child(&store, &header, (b"next", vec![1]), &[]);
            import(&store, &next, changes, Vec::new(), NewBlockState::Best).unwrap();
            finalize(&store, &[&next], chain.justify(&next), Vec::new()).unwrap();
            store.close_all().unwrap();
            assert_eq!(
                store.state().unwrap().as_trie_backend().child_storage(&child, &[0x10]).unwrap(),
                Some(vec![1; 40]),
                "the range's close keeps the child readable"
            );
        }
    }

    /// `changes` with the first byte of its first written main value changed: a valid encoding
    /// whose root differs.
    fn damaged(changes: &crate::changes::Changes) -> crate::changes::Changes {
        let (mut main, children, merkle) = changes.parts();
        let (_, value) = main.iter_mut().find(|(_, value)| value.is_some()).unwrap();
        value.as_mut().unwrap()[0] ^= 1;
        crate::changes::Changes::try_new(
            changes.number(),
            changes.version(),
            main,
            children,
            &merkle,
        )
        .unwrap()
    }
    #[test]
    fn reloaded_held_changes_refuse_a_validly_encoded_wrong_root() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let header = held_chain(&chain, &store, 1).pop().unwrap();
        let key = crate::block::Key { number: header.number, hash: header.hash().0 };
        let (version, damaged) = {
            let tree = store.tree.read();
            let (held, version) = tree.get(&header.hash()).unwrap().state.as_ref().unwrap();
            (*version, damaged(&held.changes))
        };
        let write = store.core.db.begin_write().unwrap();
        {
            let mut table = write.open_table(crate::changes::CHANGES).unwrap();
            crate::changes::insert(&mut table, &key, Some((version, &damaged))).unwrap();
        }
        store.commit_flushed(write, store.core.facts()).unwrap();
        drop(store);
        let Err(error) = Store::open_existing(
            directory.path(),
            chain.chain(),
            crate::Resources {
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
                hasher: crate::SeedableRandomState::fixed(),
            },
        ) else {
            panic!("a damaged held commitment reopened")
        };
        assert!(matches!(error, StoreError::RecordMismatch), "{error}");
        let database = redb::Database::open(directory.path().join("store.redb")).unwrap();
        let read = database.begin_read().unwrap();
        let row = read.open_table(crate::changes::CHANGES).unwrap().get(key).unwrap().unwrap();
        let (kept_version, kept) = crate::changes::Changes::read(row.value().unwrap()).unwrap();
        assert_eq!(kept_version, version);
        let (main, children, _) = damaged.parts();
        assert_eq!(
            kept.parts(),
            (main, children, Vec::new()),
            "the row keeps the damaged storage rows and no merkle rows"
        );
    }

    /// Open recomputes every finalized block above DRAINED over the block before it and checks
    /// its header root: a validly encoded wrong delta at an intermediate or at the terminal
    /// finalized block is refused on every open, and its row stays as committed.
    #[test]
    fn reopened_finalized_changes_refuse_a_validly_encoded_wrong_root() {
        for damaged_at in [1, 2] {
            let chain = Signed::new();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let headers = held_chain(&chain, &store, 3);
            let last = headers.last().unwrap();
            finalize(&store, &headers.iter().collect::<Vec<_>>(), chain.justify(last), Vec::new())
                .unwrap();
            assert!(store.core.published.load().published.drained() < headers[0].number);
            let header = &headers[damaged_at];
            let key = crate::block::Key { number: header.number, hash: header.hash().0 };
            let row = store
                .core
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::changes::CHANGES)
                .unwrap()
                .get(key)
                .unwrap()
                .unwrap()
                .value()
                .unwrap()
                .to_vec();
            let (version, read) = crate::changes::Changes::read(&row).unwrap();
            let damaged = damaged(&read);
            let write = store.core.db.begin_write().unwrap();
            {
                let mut table = write.open_table(crate::changes::CHANGES).unwrap();
                crate::changes::insert(&mut table, &key, Some((version, &damaged))).unwrap();
            }
            store.commit_flushed(write, store.core.facts()).unwrap();
            let committed = store
                .core
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::changes::CHANGES)
                .unwrap()
                .get(key)
                .unwrap()
                .unwrap()
                .value()
                .unwrap()
                .to_vec();
            drop(store);
            for _ in 0..2 {
                let Err(error) = Store::open_existing(
                    directory.path(),
                    chain.chain(),
                    crate::Resources {
                        effects: crate::sync::testing::observed,
                        budgets: crate::Budgets { cache_bytes: 64 << 20 },
                        hasher: crate::SeedableRandomState::fixed(),
                    },
                ) else {
                    panic!("a damaged finalized commitment at {damaged_at} reopened")
                };
                assert!(matches!(error, StoreError::RecordMismatch), "{error}");
                let database = redb::Database::open(directory.path().join("store.redb")).unwrap();
                let read = database.begin_read().unwrap();
                assert_eq!(
                    read.open_table(crate::changes::CHANGES)
                        .unwrap()
                        .get(key)
                        .unwrap()
                        .unwrap()
                        .value(),
                    Some(committed.as_slice())
                );
            }
        }
    }

    /// Open derives every recorded block's merkle delta from the update its header root checks:
    /// storage-only `changes` rows rebuild both the finalized head's merkle root and a held
    /// block's, `Materialized::reloaded` ignores any merkle rows carried on `Changes`, and a
    /// persisted row with a nonzero merkle tail is refused.
    #[test]
    fn reopened_merkle_values_are_their_headers_and_nonzero_merkle_tails_are_refused() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let headers = held_chain(&chain, &store, 3);
        finalize(&store, &[&headers[0], &headers[1]], chain.justify(&headers[1]), Vec::new())
            .unwrap();
        assert!(store.core.published.load().published.drained() < headers[0].number);
        let parent_state = store.state_of(&headers[1].hash()).unwrap().unwrap();
        let (version, clean, altered) = {
            let read = store.core.db.begin_read().unwrap();
            let table = read.open_table(crate::changes::CHANGES).unwrap();
            let mut held_altered = None;
            for header in &headers {
                let key = crate::block::Key { number: header.number, hash: header.hash().0 };
                let row = table.get(key).unwrap().unwrap().value().unwrap().to_vec();
                let (version, recorded) = crate::changes::Changes::read(&row).unwrap();
                let (main, children, merkle) = recorded.parts();
                assert!(merkle.is_empty(), "a row keeps no merkle rows");
                if header.number == headers[2].number {
                    let altered = crate::changes::Changes::try_new(
                        recorded.number(),
                        recorded.version(),
                        main,
                        children,
                        &[(
                            Entry::of(b"altered").into_owned(),
                            Some(StorageBytes::inline(vec![1])),
                        )],
                    )
                    .unwrap();
                    held_altered = Some((version, recorded, altered));
                }
            }
            held_altered.unwrap()
        };
        let from_clean = Materialized::reloaded(&parent_state, headers[2].clone(), &clean).unwrap();
        let reloaded = Materialized::reloaded(&parent_state, headers[2].clone(), &altered).unwrap();
        assert_eq!(reloaded.changes.merkle_delta(), from_clean.changes.merkle_delta());
        assert!(reloaded.changes.merkle_rows().all(|row| row.key != b"altered"));
        drop(parent_state);
        drop(store);

        let store = chain.reopen(directory.path());
        assert_eq!(store.core.published.load().published.merkle.root(), headers[1].state_root);
        let held = store.state_of(&headers[2].hash()).unwrap().unwrap();
        assert_eq!(held.merkle().unwrap().root(), headers[2].state_root);

        let nonzero_tail = zstd::stream::encode_all(
            [version.encode(), altered.encoded()].concat().as_slice(),
            zstd::DEFAULT_COMPRESSION_LEVEL,
        )
        .unwrap();
        assert!(matches!(crate::changes::Changes::read(&nonzero_tail), Err(StoreError::Decode(_))));
    }

    /// Open compares the root of the tries it rebuilds from the drained state's rows with the
    /// drained header's state root: a well-formed altered head row of a store drained through its
    /// finalized head, which no replay covers, refuses the open at the drained block.
    #[test]
    fn an_open_refuses_head_rows_whose_root_is_not_the_finalized_header() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let headers = held_chain(&chain, &store, 2);
        finalize(
            &store,
            &headers.iter().collect::<Vec<_>>(),
            chain.justify(&headers[1]),
            Vec::new(),
        )
        .unwrap();
        crate::store::tests::freeze(&store);
        let closing = store.closing.lock();
        while store.drain(&closing, None).unwrap() {}
        drop(closing);
        assert_eq!(store.core.published.load().published.drained(), headers[1].number);
        drop(store);
        {
            let database = redb::Database::open(directory.path().join("state.redb")).unwrap();
            let (key, flat::tests::Fact { value, block, runs: _ }) = {
                let read = database.begin_read().unwrap();
                flat::tests::facts(&read, flat::MAIN)
                    .0
                    .into_iter()
                    .find(|(_, fact)| fact.value.is_some())
                    .unwrap()
            };
            let StorageBytes { hashed, bytes: mut value } = value.unwrap();
            value[0] ^= 1;
            let write = database.begin_write().unwrap();
            flat::tests::insert(
                &write,
                flat::MAIN,
                key.as_slice(),
                Some(StorageBytes { hashed, bytes: value.as_slice() }),
                block,
            );
            write.commit().unwrap();
        }
        let Err(refused) = Store::open_existing(
            directory.path(),
            chain.chain(),
            crate::Resources {
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
                hasher: crate::SeedableRandomState::fixed(),
            },
        ) else {
            panic!("an open over an altered head row succeeded");
        };
        assert_eq!(refused.kind(), crate::ErrorKind::Backend, "{refused}");
        assert!(
            matches!(refused, StoreError::RebuiltRootMismatch { block, roots: _ } if block == headers[1].number),
            "{refused}"
        );
    }

    /// One finality batch ending two or three file ranges commits once; closing then drains
    /// the segments through a range's end in one transaction and closes that range before it
    /// drains past it, and the generation above the last end stays active.
    #[test]
    fn batch_ending_several_ranges_drains_up_to_each_end() {
        for (count, ranges) in [(40, 2), (70, 3)] {
            let chain = Signed::new();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let headers = held_chain(&chain, &store, count);
            let ends = headers
                .iter()
                .map(|header| header.number)
                .filter(|number| store.chain().is_file_range_end(*number))
                .collect::<Vec<_>>();
            assert_eq!(ends.len(), ranges);
            let commit = store.core.published.load().commit;
            finalize(
                &store,
                &headers.iter().collect::<Vec<_>>(),
                chain.justify(headers.last().unwrap()),
                Vec::new(),
            )
            .unwrap();
            let published = store.core.published.load_full();
            assert_eq!(published.commit, commit + 1, "one finality commit");
            let generation_ends = published
                .published
                .generations
                .iter()
                .map(|crate::store::LiveGeneration { ordinal: _, blocks, generation: _ }| {
                    *blocks.end()
                })
                .collect::<Vec<_>>();
            assert!(ends.iter().all(|end| generation_ends.contains(end)));
            drop(published);
            let mut steps = Vec::new();
            while let Some(closed) = store.close().unwrap() {
                // reason: the bootstrap snapshot closes once finality passes its block.
                if store.chain().is_file_range_end(*closed.end()) {
                    steps.push((store.core.published.load().published.drained(), *closed.end()));
                }
            }
            assert_eq!(
                steps,
                ends.iter().map(|end| (*end, *end)).collect::<Vec<_>>(),
                "each drain stops at the range awaiting closing"
            );
            assert_eq!(store.overlay.read().frozen().count(), 0);
            assert_eq!(store.core.published.load().published.drained(), *ends.last().unwrap());
        }
    }

    /// Blocks of one entry finalized in one client operation each keep their rows: after
    /// reopening, the recovered generations and files hold every open block's row, and the closed file range's
    /// snapshot and changes files hold every closed block's row.
    #[test]
    fn one_commit_keeps_every_block_rows() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let key = [[0x33; 32].as_slice(), &[0]].concat();
        let mut sdk = chain.state.clone();
        let mut parent = chain.headers[0].clone();
        let mut headers = Vec::new();
        for number in 30..=34_u32 {
            let changes = vec![(key.clone(), Some(number.to_le_bytes().repeat(10)))];
            sdk.insert(vec![(None, changes.clone())], StateVersion::V1);
            let header = shukuzo_test_support::history::header(number, parent.hash(), *sdk.root());
            import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
            headers.push(header.clone());
            parent = header;
        }
        let last = headers.last().unwrap();
        finalize(&store, &headers.iter().collect::<Vec<_>>(), chain.justify(last), Vec::new())
            .unwrap();
        let check_versions = |store: &Arc<Store>| {
            let state = store.state().unwrap();
            assert_eq!(
                state.flat().position().unwrap(),
                crate::block::Key { number: last.number, hash: last.hash().0 }
            );
            let oracle = headers
                .iter()
                .map(|header| {
                    let at =
                        Backend::state_at(&**store, header.hash(), TrieCacheContext::Untrusted)
                            .unwrap();
                    (header.number, sp_state_machine::Backend::storage(&at, &key).unwrap())
                })
                .collect::<Vec<_>>();
            let actual = state
                .storage_changes(None, &key, 30..=34)
                .unwrap()
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            assert_eq!(
                actual, oracle,
                "range candidates agree with every SDK state before drain, after closing and after reopen"
            );
            let missing = state
                .storage_changes(None, &[key.as_slice(), &[255]].concat(), 30..=34)
                .unwrap()
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            assert_eq!(missing, []);
        };
        check_versions(&store);
        settle(&store).unwrap();
        check_versions(&store);
        drop(store);
        let store = Store::open_existing(
            directory.path(),
            chain.chain(),
            crate::Resources {
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
                hasher: crate::SeedableRandomState::fixed(),
            },
        )
        .unwrap();
        check_versions(&store);
        let row =
            |number: u32| (number, Some(StorageBytes::hashed(number.to_le_bytes().repeat(10))));

        let mut input = crate::import::cursor::Rows::try_new(
            store.core.clone(),
            &store.chain().genesis_hash(),
            crate::file::Kind::Storage(crate::file::Storage::Changes(Entry::Main(
                Entry::of(&key).into_owned(),
            ))),
            32..=34,
            crate::store::Hold::Work(store.core.lease(*(32..=34).start())),
        )
        .unwrap();
        let mut open = Vec::new();
        while let Some(rows) = input
            .read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)
            .unwrap()
        {
            for written in rows {
                assert_eq!(written.key(), key);
                open.push((
                    written.block,
                    crate::file::storage(written.payload()).unwrap().map(StorageBytes::into_owned),
                ));
            }
        }
        open.sort_unstable_by_key(|row| row.0);
        assert_eq!(open, (32..=34).map(row).collect::<Vec<_>>());

        // reason: the bootstrap state holds only `:code`, so the entry's first snapshot is the
        // first history point's, and its changes file starts there, after the bootstrap state.
        let entry = Entry::Main(Entry::of(&key).into_owned());
        let mut closed = Vec::new();
        for (file, from) in [
            (crate::file::Storage::Snapshot(entry.clone()), 30),
            (crate::file::Storage::Changes(entry), 30),
        ] {
            let file = store.changes(&crate::file::Kind::Storage(file), from).unwrap();
            let input = file.scan_keys(0..=u32::MAX, None, crate::file::READ_BYTES).unwrap();
            for written in crate::tests::read_rows(input).unwrap() {
                assert_eq!(written.key(), key.as_slice());
                closed.push((
                    written.block,
                    crate::file::storage(written.payload()).unwrap().map(StorageBytes::into_owned),
                ));
            }
        }
        assert_eq!(closed, [30, 30, 31].map(row));
    }

    #[test]
    fn point_reads_have_bounded_historical_cost() {
        let primary = vec![0x37; 33];
        let stable = vec![0x38; 33];
        let missing_member = [&[0x37; 32][..], &[2]].concat();
        let missing_entry = vec![0x39; 33];
        let child = ChildInfo::new_default(b"kept");
        let absent_child = ChildInfo::new_default(b"absent");
        let mut chain = Signed::bootstrapped(vec![
            (
                None,
                vec![
                    (primary.clone(), Some(vec![0; 40])),
                    (stable.clone(), Some(vec![9; 40])),
                    (b"constant".to_vec(), Some(b"base".to_vec())),
                ],
            ),
            (Some(child.clone()), vec![(b"key".to_vec(), Some(vec![7; 64]))]),
        ]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        for index in 1..=4 {
            let (header, changes) = chain.child(
                &store,
                chain.headers.last().unwrap(),
                (&primary, vec![index; 40]),
                &[],
            );
            import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
            chain.headers.push(header);
            settle(&store).unwrap();
            if index == 3 {
                crate::store::tests::drain(&store);
            }
        }
        let read = |header: &Header, namespace: Option<&ChildInfo>, key: &[u8]| {
            let lookup = || {
                let state =
                    Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted).unwrap();
                match namespace {
                    Some(child) => state.child_storage(child, key).unwrap(),
                    None => state.storage(key).unwrap(),
                }
            };
            let value = lookup();
            assert_eq!(lookup(), value);
            value
        };
        for phase in 0..3 {
            if phase == 1 {
                crate::store::tests::drain(&store);
            }
            if phase == 2 {
                let (header, changes) = chain.child(
                    &store,
                    chain.headers.last().unwrap(),
                    (&primary, vec![5; 40]),
                    &[],
                );
                import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
                finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
                chain.headers.push(header);
            }
            let published = store.core.published.load_full();
            let drained = published.published.drained();
            let head = chain.headers.last().unwrap();
            assert!(published.published.catalogue.keys().any(|(kind, _)| matches!(
                kind,
                crate::file::Kind::Storage(crate::file::Storage::Changes(_))
            )));
            if phase == 1 {
                assert_eq!(drained, head.number);
                let mut sources: Vec<_> = published
                    .published
                    .catalogue
                    .iter()
                    .filter(|((kind, from), _)| {
                        *kind == crate::file::Kind::Chain(crate::file::Chain::Merkle)
                            && crate::close::tests::segment(&store, kind, *from)
                    })
                    .map(|(_, record)| record.record().range.blocks())
                    .collect();
                sources.sort_unstable_by_key(|range| *range.start());
                assert!(sources.len() >= 2);
            } else {
                assert!(drained < head.number);
            }
            if phase > 0 {
                assert!(
                    published
                        .published
                        .catalogue
                        .keys()
                        .any(|(kind, from)| crate::close::tests::segment(&store, kind, *from))
                );
            }
            drop(published);
            for (namespace, key) in [
                (None, primary.as_slice()),
                (None, stable.as_slice()),
                (None, b"constant".as_slice()),
                (None, missing_member.as_slice()),
                (None, missing_entry.as_slice()),
                (Some(&child), b"key".as_slice()),
                (Some(&child), b"missing".as_slice()),
                (Some(&absent_child), b"key".as_slice()),
            ] {
                let _ = read(head, namespace, key);
                for header in &chain.headers {
                    let value = read(header, namespace, key);
                    let expected = match namespace {
                        Some(namespace) if namespace == &child && key == b"key" => {
                            Some(vec![7; 64])
                        }
                        Some(_) => None,
                        None if key == primary => {
                            Some(vec![(header.number - chain.headers[0].number) as u8; 40])
                        }
                        None if key == stable => Some(vec![9; 40]),
                        None if key == b"constant" => Some(b"base".to_vec()),
                        None => None,
                    };
                    assert_eq!(
                        value, expected,
                        "phase {phase}, block {}, {namespace:?}, {key:?}",
                        header.number
                    );
                }
            }
        }
        let entry = Entry::Main(Entry::of(&primary).into_owned());
        let block = chain.headers[1].number;
        let cold = || {
            let mut cost = Vec::new();
            for (key, expected) in [(&primary, Some(vec![1; 40])), (&missing_member, None)] {
                store.core.shared.cache.clear();
                store.core.values.clear();
                let state = Backend::state_at(
                    &*store,
                    chain.headers[1].hash(),
                    TrieCacheContext::Untrusted,
                )
                .unwrap();
                assert_eq!(state.storage(key).unwrap(), expected);
                store.core.shared.cache.clear();
                store.core.values.clear();
                let head = store.finalized(None).unwrap().unwrap();
                let history = store
                    .history(
                        &head,
                        &[crate::import::Requested {
                            entries: BTreeSet::from([entry.clone()]),
                            blocks: block..=block,
                        }],
                        None,
                    )
                    .unwrap();
                let (row, reads) = history.point_row(
                    &entry,
                    block,
                    key,
                    crate::import::history::point::Provenance::Applied,
                    &mut shukuzo_core::memory::Charge::default(),
                );
                let actual = match row.unwrap() {
                    Some(row) => crate::file::storage(row.payload())
                        .unwrap()
                        .map(|value| value.bytes.to_vec()),
                    None => None,
                };
                assert_eq!(actual, expected);
                cost.push(reads);
            }
            cost
        };
        crate::store::tests::drain(&store);
        let short = cold();
        assert_ne!(short[0], []);
        let mut headers = vec![chain.headers.last().unwrap().clone()];
        for index in 6..=37 {
            extend(&chain, &store, &mut headers, index);
        }
        crate::store::tests::drain(&store);
        assert_eq!(cold(), short);
    }

    /// Finality commits to the database before its publication installs. A reader between the two
    /// sees the window of the publication it reads: its first kept block and the block after it
    /// lie at or below that publication's finalized head, so both are readable.
    #[test]
    fn window_is_the_publications() {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(4));
        let mut held = Vec::new();
        for index in 1..=12_u8 {
            let parent = chain.headers[chain.headers.len() - 1].clone();
            let (header, changes) = chain.child(&store, &parent, (b"a", vec![index; 40]), &[]);
            import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
            if index <= 4 {
                finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
            } else {
                held.push(header.clone());
            }
            chain.headers.push(header);
        }
        let published = store.core.published.load_full();
        let last = held.last().unwrap().clone();
        finalize(&store, &held.iter().collect::<Vec<_>>(), chain.justify(&last), Vec::new())
            .unwrap();
        let installed = store.core.published.load_full();
        store.core.published.store(Arc::clone(&published));
        let window = store.window();
        let child = store.finalized(Some(&sp_runtime::generic::BlockId::Number(window.start + 1)));
        store.core.published.store(installed);
        assert_eq!(window.head, published.published.committed.map(|head| head.number()));
        assert!(child.is_ok(), "window {window:?}: {:?}", child.err());
    }

    /// The SDK client's pins balance: a finalized block's pins keep its history from pruning
    /// until the last unpin, after which a pin of it is refused, and an unfinalized block finality
    /// displaces keeps its body and state while pinned, its header afterwards and no justifications, as
    /// `sc-client-db` prunes a displaced block; an unpin without a pin changes nothing. A pinned
    /// displaced block can be pinned again; after its last unpin, a block imported without state,
    /// and an unknown block, refuse a pin with `sc-client-db`'s errors.
    #[test]
    fn pins_balance() {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(8));
        let check_state = |header: &Header, value: &[u8]| {
            assert!(store.have_state_at(header.hash(), header.number));
            let state =
                Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted).unwrap();
            assert_eq!(state.storage(b"a").unwrap(), Some(value.to_vec()));
            let versions = state
                .storage_changes(None, b"a", header.number..=header.number)
                .unwrap()
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            assert_eq!(
                versions,
                [(header.number, Some(value.to_vec()))],
                "retained fork candidates use only the captured lineage across finality and pin changes"
            );
            drop(versions);

            assert_eq!(
                state.storage_root(core::iter::empty(), StateVersion::V1).0,
                header.state_root,
            );
        };
        let body = vec![OpaqueExtrinsic::from_bytes(&vec![5_u8; 3].encode()).unwrap()];
        for index in 1..=24_u8 {
            let parent = chain.headers[chain.headers.len() - 1].clone();
            let (header, changes) = chain.child(&store, &parent, (b"a", vec![index; 40]), &body);
            import(&store, &header, changes, body.clone(), NewBlockState::Best).unwrap();
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
            if index == 24 {
                let published = store.core.published.load_full();
                assert!(!published.published.generations.is_empty(), "live generation required");
                let files: Vec<_> = published
                    .published
                    .catalogue
                    .iter()
                    .filter_map(|((kind, from), row)| {
                        if crate::close::tests::segment(&store, kind, *from) {
                            Some(row.record().file)
                        } else {
                            None
                        }
                    })
                    .collect();
                let files = files
                    .into_iter()
                    .map(|file| (file.hash(), file))
                    .collect::<BTreeMap<_, _>>()
                    .into_values()
                    .collect::<Vec<_>>();
                assert!(!files.is_empty(), "persisted segment history required");
                drop(published);
                let head = store.finalized(None).unwrap().unwrap();
                let capture = || {
                    store.history(
                        &head,
                        &[crate::import::Requested {
                            entries: BTreeSet::from([Entry::Main(Entry::of(b"a").into_owned())]),
                            blocks: 32..=header.number,
                        }],
                        None,
                    )
                };
                // reason: a publication reads each segment's inventory once, on first use.
                drop(capture().unwrap());
                store.core.shared.cache.clear();
                store.core.shared.checked.lock().clear();
                store.core.shared.pins.lock().clear();
                let mut hidden = Vec::new();
                for file in files {
                    let path = store.core.shared.directory.join(file.name());
                    let displaced = path.with_extension("inventory-source-hidden");
                    std::fs::rename(&path, &displaced).unwrap();
                    hidden.push((path, displaced));
                }
                let capture = capture();
                for (path, displaced) in hidden {
                    std::fs::rename(displaced, path).unwrap();
                }
                assert!(
                    capture.is_ok(),
                    "native history inventory reopened persisted segment payloads: {:?}",
                    capture.as_ref().err()
                );
                drop(capture);
            }
            settle(&store).unwrap();
            if index == 23 {
                crate::store::tests::drain(&store);
            }
            chain.headers.push(header);
            if index == 1 {
                let pinned = chain.headers[1].hash();
                store.pin_block(pinned).unwrap();
                store.pin_block(pinned).unwrap();
                store.unpin_block(pinned);
            }
        }
        let pinned = chain.headers[1].hash();
        let head = chain.headers.last().unwrap().number;
        assert_eq!(
            (store.head().map(|(head, _)| head), store.window().start),
            (Some(head), chain.headers[1].number),
        );
        let _ = store.prune().unwrap();
        assert_eq!(store.body(pinned).unwrap(), Some(body.clone()));
        check_state(&chain.headers[1], &[1; 40]);
        let revision = store.core.published.load().published.revision;
        store.unpin_block(pinned);
        store.unpin_block(pinned);
        assert_eq!(store.core.published.load().published.revision, revision);
        assert_eq!(
            (store.head().map(|(head, _)| head), store.window().start),
            (Some(head), head - 7),
        );
        check_state(&chain.headers[1], &[1; 40]);
        let _ = store.prune().unwrap();
        assert!(!store.have_state_at(pinned, chain.headers[1].number));
        assert!(matches!(
            Backend::state_at(&*store, pinned, TrieCacheContext::Untrusted),
            Err(sp_blockchain::Error::UnknownBlock(_)),
        ));
        assert_eq!(store.body(pinned).unwrap(), None);
        assert_eq!(store.header(pinned).unwrap(), Some(chain.headers[1].clone()));
        // reason: a finalized block whose state pruning removed is refused, as state-db refuses it.
        assert_eq!(
            store.pin_block(pinned).map_err(|error| error.to_string()),
            Err(format!("UnknownBlock: Unable to pin: state already discarded for `{pinned:?}`"))
        );

        let head = chain.headers[chain.headers.len() - 1].clone();
        let (next, changes) = chain.child(&store, &head, (b"a", vec![1; 40]), &[]);
        let (fork, fork_changes) = chain.child(&store, &head, (b"a", vec![2; 40]), &[]);
        import(&store, &next, changes, Vec::new(), NewBlockState::Best).unwrap();
        let justifications = Justifications::from((*b"TEST", vec![1]));
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, fork.parent_hash).unwrap();
        update_storage(&mut operation, fork_changes, Vec::new(), StateVersion::V1).unwrap();
        operation
            .set_block_data(
                fork.clone(),
                Some(Vec::new()),
                None,
                Some(justifications.clone()),
                NewBlockState::Normal,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
        assert_eq!(store.justifications(fork.hash()).unwrap(), Some(justifications));
        store.pin_block(fork.hash()).unwrap();
        store.pin_block(fork.hash()).unwrap();
        check_state(&fork, &[2; 40]);
        finalize(&store, &[&next], chain.justify(&next), Vec::new()).unwrap();
        check_state(&fork, &[2; 40]);
        check_state(&head, &[24; 40]);
        check_state(&next, &[1; 40]);
        assert_eq!(store.leaves().unwrap(), [next.hash()]);
        store.pin_block(fork.hash()).unwrap();
        store.unpin_block(fork.hash());
        assert_eq!(store.header(fork.hash()).unwrap(), Some(fork.clone()));
        assert_eq!(store.body(fork.hash()).unwrap(), Some(Vec::new()));
        check_state(&fork, &[2; 40]);
        assert_eq!(store.justifications(fork.hash()).unwrap(), None);
        store.unpin_block(fork.hash());
        assert_eq!(store.body(fork.hash()).unwrap(), Some(Vec::new()));
        check_state(&fork, &[2; 40]);
        store.unpin_block(fork.hash());
        assert_eq!(store.body(fork.hash()).unwrap(), None);
        assert!(!store.have_state_at(fork.hash(), fork.number));
        assert!(matches!(
            Backend::state_at(&*store, fork.hash(), TrieCacheContext::Untrusted),
            Err(sp_blockchain::Error::UnknownBlock(_)),
        ));
        check_state(&head, &[24; 40]);
        check_state(&next, &[1; 40]);
        assert_eq!(store.header(fork.hash()).unwrap(), Some(fork.clone()));
        store.unpin_block(fork.hash());
        let refused = |hash: H256| store.pin_block(hash).map_err(|error| error.to_string());
        assert_eq!(
            refused(fork.hash()),
            Err(format!(
                "UnknownBlock: Unable to pin: state already discarded for `{:?}`",
                fork.hash()
            ))
        );
        assert_eq!(store.body(fork.hash()).unwrap(), None);
        let unknown = H256::repeat_byte(9);
        assert_eq!(
            refused(unknown),
            Err(format!(
                "UnknownBlock: Can not pin block with hash `{unknown:?}`. Block not found."
            ))
        );
        let (stateless, _) = chain.child(&store, &next, (b"a", vec![3; 40]), &[]);
        let mut operation = store.begin_operation().unwrap();
        operation
            .set_block_data(stateless.clone(), None, None, None, NewBlockState::Normal)
            .unwrap();
        store.commit_operation(operation).unwrap();
        assert_eq!(
            refused(stateless.hash()),
            Err(format!(
                "UnknownBlock: Unable to pin: state already discarded for `{:?}`",
                stateless.hash()
            ))
        );
    }

    #[test]
    fn finalized_reimport_refuses_execution_changes_without_writing() {
        for journal in [false, true] {
            let chain = Signed::new();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let header = &chain.headers[0];
            let before = crate::store::tests::finalization::snapshot(&store);
            let mut operation = store.begin_operation().unwrap();
            operation
                .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Normal)
                .unwrap();
            if journal {
                let state = store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
                let (_, transaction) = state.storage_root(
                    [(b"later".as_slice(), Some(b"value".as_slice()))].into_iter(),
                    StateVersion::V1,
                );
                operation.update_db_storage(transaction).unwrap();
            } else {
                operation
                    .update_storage(vec![(b"later".to_vec(), Some(vec![1]))], Vec::new())
                    .unwrap();
            }
            operation.insert_aux(vec![(b"must-not-write".to_vec(), Some(vec![1]))]).unwrap();
            let error = store
                .operate(operation)
                .expect_err("finalized facts cannot carry execution changes");
            assert_eq!(error.kind(), crate::ErrorKind::Request);
            assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
            assert_eq!(backend::AuxStore::get_aux(&*store, b"must-not-write").unwrap(), None);
        }
    }

    #[test]
    fn finalized_reimport_refuses_a_body_below_the_pruning_window() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(1));
        let header = &chain.headers[0];
        let (next, changes) = chain.child(&store, header, (b"next", vec![1; 40]), &[]);
        import(&store, &next, changes, Vec::new(), NewBlockState::Best).unwrap();
        finalize(&store, &[&next], chain.justify(&next), Vec::new()).unwrap();
        assert_eq!(store.body(header.hash()).unwrap(), None);
        let before = crate::store::tests::finalization::snapshot(&store);
        let mut operation = store.begin_operation().unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Normal)
            .unwrap();
        operation.insert_aux(vec![(b"must-not-write".to_vec(), Some(vec![1]))]).unwrap();
        let error =
            store.operate(operation).expect_err("a pruned body must not create an unretirable row");
        assert_eq!(error.kind(), crate::ErrorKind::Unavailable);
        assert!(
            matches!(error, StoreError::MissingHistory { block } if block == header.number),
            "{error}"
        );
        assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
        assert_eq!(backend::AuxStore::get_aux(&*store, b"must-not-write").unwrap(), None);
    }

    #[test]
    fn finalized_reimport_publishes_all_facts_in_one_transaction() {
        for closed in [false, true] {
            for finalize_child in [false, true] {
                let chain = Signed::new();
                let directory = shukuzo_test_utils::directory::scratch();
                let store = chain.open(directory.path(), None);
                let header = &chain.headers[0];
                if closed {
                    assert!(
                        crate::close::gap::blocks(&store, header.number..=header.number).unwrap()
                    );
                }
                let (next, changes) = chain.child(&store, header, (b"next", vec![1; 40]), &[]);
                import(&store, &next, changes, Vec::new(), NewBlockState::Best).unwrap();
                let mut operation = store.begin_operation().unwrap();
                operation
                    .set_block_data(
                        header.clone(),
                        Some(Vec::new()),
                        None,
                        Some(Justifications::from((
                            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                            chain.justify(header),
                        ))),
                        NewBlockState::Normal,
                    )
                    .unwrap();
                operation.insert_aux(vec![(b"one-transaction".to_vec(), Some(vec![1]))]).unwrap();
                if finalize_child {
                    operation
                        .mark_finalized(
                            next.hash(),
                            Some((sp_consensus_grandpa::GRANDPA_ENGINE_ID, chain.justify(&next))),
                        )
                        .unwrap();
                }
                // One database commit publishes once, independent of durability.
                let before = store.core.published.load().commit;
                store.commit_operation(operation).unwrap();
                assert_eq!(
                    store.core.published.load().commit,
                    before + 1,
                    "closed={closed}, finalize_child={finalize_child}: all facts, aux and tree metadata commit together"
                );
                assert_eq!(store.body(header.hash()).unwrap(), Some(Vec::new()));
                assert!(store.justifications(header.hash()).unwrap().is_some());
                assert_eq!(
                    backend::AuxStore::get_aux(&*store, b"one-transaction").unwrap(),
                    Some(vec![1])
                );
                assert_eq!(
                    store.info().finalized_hash,
                    if finalize_child { next.hash() } else { header.hash() }
                );
            }
        }
    }

    /// redb may apply a commit before reporting failure, without installing publication.
    #[test]
    fn finalized_reimport_applied_commit_error_retires_replaced_sources() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let header = &chain.headers[0];
        assert!(crate::close::gap::blocks(&store, header.number..=header.number).unwrap());
        let kind = crate::file::Kind::Chain(crate::file::Chain::Block);
        let source = store.pin(&kind, header.number).unwrap();
        let old = source.file();
        let recording = store
            .prepare_finalized_reimport(
                header.clone(),
                None,
                Some(&Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    chain.justify(header),
                ))),
            )
            .unwrap();
        let closing = store.closing.lock();
        let mut prepared = recording.prepare(&store).unwrap();
        let writing = store.core.writing.lock();
        let write = store.core.db.begin_write().unwrap();
        let mut next = store.core.facts();
        prepared.write(&write, &mut next).unwrap();
        let replacements: Vec<_> =
            prepared.written.iter().take(prepared.persisted).map(|file| file.record.file).collect();
        assert_ne!(replacements, []);
        // Apply the transaction, then report an error without installing next, as redb may do.
        let result = (|| -> Result<(), StoreError> {
            write.commit()?;
            Err(StoreError::Write(std::io::Error::other("injected error after application")))
        })();
        assert!(result.is_err());
        drop((next, writing, closing));
        drop(prepared);
        assert!(directory.path().join(old.name()).exists(), "a live pin keeps its source");
        for replacement in replacements {
            assert!(directory.path().join(replacement.name()).exists());
        }
        drop(source);
        crate::prune::retired(&store, &store.core.files.write()).unwrap();
        assert!(
            directory.path().join(old.name()).exists(),
            "the last publication, which reads still go through, names its source"
        );
        drop(store);
        drop(chain.reopen(directory.path()));
        assert!(
            !directory.path().join(old.name()).exists(),
            "opening consults the applied catalogue, which no longer names the source"
        );
    }

    #[test]
    fn finalized_reimport_commit_failure_rolls_back_without_deadlock() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let header = &chain.headers[0];
        assert!(crate::close::gap::blocks(&store, header.number..=header.number).unwrap());
        let (next, changes) = chain.child(&store, header, (b"next", vec![1; 40]), &[]);
        import(&store, &next, changes, Vec::new(), NewBlockState::Best).unwrap();
        let names = || {
            let mut names = std::fs::read_dir(directory.path())
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .filter(|name| name != "pending")
                .collect::<Vec<_>>();
            names.sort();
            names
        };
        let before = names();
        let (store, io, _, _) = crate::store::tests::with_backend(store);
        let mut operation = store.begin_operation().unwrap();
        operation
            .set_block_data(
                header.clone(),
                Some(Vec::new()),
                None,
                Some(Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    chain.justify(header),
                ))),
                NewBlockState::Normal,
            )
            .unwrap();
        operation
            .mark_finalized(
                next.hash(),
                Some((sp_consensus_grandpa::GRANDPA_ENGINE_ID, chain.justify(&next))),
            )
            .unwrap();
        crate::store::tests::refuse_writes(&io);
        let error = store.commit_operation(operation).unwrap_err();
        crate::store::tests::ended_with(&store, &error);
        assert_eq!(store.info().finalized_hash, header.hash());
        drop(store);
        std::fs::remove_file(directory.path().join("paused.redb")).unwrap();
        let reopened = chain.reopen(directory.path());
        assert_eq!(reopened.info().finalized_hash, header.hash());
        assert_eq!(names(), before);
    }

    /// A rolled-back operation that persisted body and justification files removes them on drop.
    #[test]
    fn finalized_reimport_rollback_removes_persisted_files() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let header = &chain.headers[0];
        assert!(crate::close::gap::blocks(&store, header.number..=header.number).unwrap());
        let recording = store
            .prepare_finalized_reimport(
                header.clone(),
                Some(shukuzo_test_support::history::empty_body()),
                Some(&Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    chain.justify(header),
                ))),
            )
            .unwrap();
        let closing = store.closing.lock();
        let mut prepared = recording.prepare(&store).unwrap();
        let writing = store.core.writing.lock();
        let write = store.core.db.begin_write().unwrap();
        let mut next = store.core.facts();
        prepared.write(&write, &mut next).unwrap();
        assert!(prepared.persisted >= 2);
        let uninstalled: Vec<_> =
            prepared.written.iter().take(prepared.persisted).map(|file| file.record.file).collect();
        drop((next, write, writing, closing));
        drop(prepared);
        for file in uninstalled {
            assert!(!directory.path().join(file.name()).exists());
        }
    }

    #[test]
    fn finalized_reimport_failed_preparation_leaves_no_files() {
        for recorded in [false, true] {
            let chain = Signed::new();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let header = &chain.headers[0];
            let names = || {
                let mut names = std::fs::read_dir(directory.path())
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name())
                    .collect::<Vec<_>>();
                names.sort();
                names
            };
            let before = names();
            let recording = store
                .prepare_finalized_reimport(
                    header.clone(),
                    Some(shukuzo_test_support::history::empty_body()),
                    None,
                )
                .unwrap();
            let _closing = store.closing.lock();
            let mut prepared = recording.prepare(&store).unwrap();
            if recorded {
                let write = store.core.db.begin_write().unwrap();
                let mut next = store.core.facts();
                prepared.write(&write, &mut next).unwrap();
                // Roll back an operation after its files and catalogue rows were prepared.
                drop(write);
            }
            drop(prepared);
            assert_eq!(
                names(),
                before,
                "recorded={recorded}: an aborted operation owns no native files"
            );
            assert!(std::fs::read_dir(directory.path().join("pending")).unwrap().next().is_none());
            assert_eq!(store.body(header.hash()).unwrap(), None);
        }
    }

    #[test]
    fn finalized_reimport_restart_removes_unrecorded_files() {
        for recorded in [false, true] {
            let chain = Signed::new();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let header = &chain.headers[0];
            let recording = store
                .prepare_finalized_reimport(
                    header.clone(),
                    Some(shukuzo_test_support::history::empty_body()),
                    None,
                )
                .unwrap();
            let closing = store.closing.lock();
            let mut prepared = recording.prepare(&store).unwrap();
            let files: Vec<_> = prepared.written.iter().map(|file| file.record.file).collect();
            assert_ne!(files, []);
            if recorded {
                let write = store.core.db.begin_write().unwrap();
                let mut next = store.core.facts();
                prepared.write(&write, &mut next).unwrap();
                drop(write);
            }
            // Model process loss: neither the native output nor the operation gets its Drop.
            core::mem::forget(prepared);
            drop(closing);
            drop(store);
            let store = chain.reopen(directory.path());
            for file in files {
                assert!(!directory.path().join(file.name()).exists());
            }
            assert!(!directory.path().join("pending").exists());
            assert_eq!(store.body(header.hash()).unwrap(), None);
        }
    }

    #[test]
    fn finalized_reimport_body_survives_closing_the_open_range() {
        let mut chain = Signed::new();
        let body = vec![OpaqueExtrinsic::from_bytes(&vec![5_u8; 3].encode()).unwrap()];
        chain.headers[0].extrinsics_root = BlakeTwo256::ordered_trie_root(
            body.iter().map(parity_scale_codec::Encode::encode).collect(),
            StateVersion::V0,
        );
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let first = chain.headers[0].clone();
        let mut operation = store.begin_operation().unwrap();
        operation
            .set_block_data(first.clone(), Some(body.clone()), None, None, NewBlockState::Normal)
            .unwrap();
        store.commit_operation(operation).unwrap();
        assert_eq!(store.body(first.hash()).unwrap(), Some(body.clone()));
        let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(Entry::Extrinsics));
        let before = store
            .core
            .published
            .load()
            .published
            .catalogue
            .get(&(kind.clone(), first.number))
            .unwrap()
            .record()
            .clone();
        assert_eq!(before.range.blocks(), first.number..=first.number);
        while !store.chain().is_file_range_end(chain.headers.last().unwrap().number) {
            let (header, changes) =
                chain.child(&store, chain.headers.last().unwrap(), (b"later", vec![1; 40]), &[]);
            import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
            chain.headers.push(header);
        }
        let last = chain.headers.last().unwrap().number;
        assert!(crate::testing::close_gap_blocks(&store, first.number..=last).unwrap());
        store.close_all().unwrap();
        let after = store
            .core
            .published
            .load()
            .published
            .catalogue
            .get(&(kind, first.number))
            .unwrap()
            .record()
            .clone();
        assert_eq!(after.range.blocks(), first.number..=last);
        assert_ne!(after.file, before.file, "the one-block file is replaced by the range file");
        let read = store.core.db.begin_read().unwrap();
        assert!(
            read.open_table(crate::block::BLOCKS)
                .unwrap()
                .get(crate::block::Key { number: first.number, hash: first.hash().0 })
                .unwrap()
                .is_none()
        );
        drop(read);
        assert_eq!(store.body(first.hash()).unwrap(), Some(body.clone()));
        drop(store);
        let store = chain.reopen(directory.path());
        assert_eq!(store.body(first.hash()).unwrap(), Some(body));
    }

    /// A body is authenticated once, when it is received, against its header's extrinsics root,
    /// and the store keeps only bytes that frame `Vec<OpaqueExtrinsic>`: bytes that do not are
    /// refused at reception, and the file writer refuses them again even past it, so no body
    /// file of the store's holds them and no read hands them out.
    #[test]
    fn a_body_whose_bytes_do_not_frame_extrinsics_is_refused_at_reception_and_by_the_file_writer() {
        let mut chain = Signed::new();
        let body = vec![OpaqueExtrinsic::from_bytes(&vec![5_u8; 3].encode()).unwrap()];
        chain.headers[0].extrinsics_root = BlakeTwo256::ordered_trie_root(
            body.iter().map(parity_scale_codec::Encode::encode).collect(),
            StateVersion::V0,
        );
        let encoded = body.encode();
        let malformed = [
            // An extrinsic count whose compact length is cut short.
            vec![0b11],
            // An extrinsic length whose compact length is cut short.
            vec![1 << 2, 0b01],
            // An extrinsic longer than the bytes left.
            encoded[..encoded.len() - 1].to_vec(),
            // Bytes after the last extrinsic.
            [encoded.as_slice(), &[0]].concat(),
        ];
        let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(Entry::Extrinsics));
        for bytes in malformed {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let first = chain.headers[0].clone();
            let file = |store: &Store| {
                store
                    .core
                    .published
                    .load()
                    .published
                    .catalogue
                    .get(&(kind.clone(), first.number))
                    .map(|held| held.record().file)
            };
            let before = file(&store);
            let refused = store
                .prepare_finalized_reimport(first.clone(), Some(bytes.clone()), None)
                .err()
                .unwrap();
            assert_eq!(refused.kind(), crate::ErrorKind::Source, "{bytes:?}");
            // reason: a reception checked over the header's own body whose bytes are then
            // replaced reaches the file writer with bytes no reception passes.
            let mut recording = store
                .prepare_finalized_reimport(first.clone(), Some(encoded.clone()), None)
                .unwrap();
            recording.body = Some((StateVersion::V0, bytes.clone()));
            let refused = store
                .write_held(&[], Some(&recording), None, |tree, head| {
                    tree.update(None, Finality::None, None, head.as_ref().map(|(_, hash)| hash))
                })
                .unwrap_err();
            assert_eq!(refused.kind(), crate::ErrorKind::Source, "{bytes:?}");
            assert_eq!(file(&store), before, "{bytes:?}");
            assert_eq!(store.extrinsics(&first.hash(), <[u8]>::to_vec).unwrap(), None);
            assert_eq!(sp_blockchain::Backend::body(&*store, first.hash()).unwrap(), None);
        }
    }

    #[test]
    fn finalized_reimport_preserves_open_and_closed_facts() {
        for closed in [false, true] {
            let chain = Signed::new();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let body = vec![OpaqueExtrinsic::from_bytes(&vec![5_u8; 3].encode()).unwrap()];
            let (header, changes) =
                chain.child(&store, &chain.headers[0], (b"a", vec![1; 40]), &body);
            import(&store, &header, changes, body.clone(), NewBlockState::Best).unwrap();
            let proof = chain.justify(&header);
            finalize(&store, &[&header], proof.clone(), Vec::new()).unwrap();
            if closed {
                assert!(crate::close::gap::blocks(&store, header.number..=header.number).unwrap());
            }
            store.pin_block(header.hash()).unwrap();
            let mut operation = store.begin_operation().unwrap();
            operation
                .set_block_data(header.clone(), None, None, None, NewBlockState::Normal)
                .unwrap();
            store.commit_operation(operation).unwrap();
            for pinned in [true, false] {
                if !pinned {
                    store.unpin_block(header.hash());
                }
                assert_eq!(
                    store.header(header.hash()).unwrap(),
                    Some(header.clone()),
                    "closed={closed}, pinned={pinned}"
                );
                assert_eq!(
                    store.body(header.hash()).unwrap(),
                    Some(body.clone()),
                    "closed={closed}, pinned={pinned}"
                );
                assert_eq!(
                    store.justifications(header.hash()).unwrap(),
                    Some(Justifications::from((
                        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                        proof.clone()
                    ))),
                    "closed={closed}, pinned={pinned}"
                );
                assert!(store.have_state_at(header.hash(), header.number));
                assert!(store.tree.read().get(&header.hash()).is_none());
            }
        }
    }

    #[test]
    fn finalized_reimport_records_later_body_and_justification() {
        for closed in [false, true] {
            let chain = Signed::new();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let header = &chain.headers[0];
            assert_eq!(store.body(header.hash()).unwrap(), None);
            assert_eq!(store.justifications(header.hash()).unwrap(), None);
            if closed {
                assert!(crate::close::gap::blocks(&store, header.number..=header.number).unwrap());
            }
            let proof = chain.justify(header);
            let mut operation = store.begin_operation().unwrap();
            operation
                .set_block_data(
                    header.clone(),
                    Some(Vec::new()),
                    None,
                    Some(Justifications::from((
                        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                        proof.clone(),
                    ))),
                    NewBlockState::Normal,
                )
                .unwrap();
            operation.insert_aux(vec![(b"later".to_vec(), Some(vec![1]))]).unwrap();
            store.commit_operation(operation).unwrap();
            assert_eq!(store.header(header.hash()).unwrap(), Some(header.clone()));
            assert_eq!(store.body(header.hash()).unwrap(), Some(Vec::new()), "closed={closed}");
            assert_eq!(
                store.justifications(header.hash()).unwrap(),
                Some(Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof))),
                "closed={closed}"
            );
            assert_eq!(backend::AuxStore::get_aux(&*store, b"later").unwrap(), Some(vec![1]));
            assert!(store.tree.read().get(&header.hash()).is_none());
        }
    }

    /// A reimport that supplies a body the store already keeps learns that it is kept from the
    /// kept bytes, without decoding them into extrinsics.
    #[test]
    fn finalized_reimport_of_a_kept_body_decodes_no_extrinsic() {
        let mut chain = Signed::new();
        let body = vec![OpaqueExtrinsic::from_bytes(&vec![5_u8; 1013].encode()).unwrap(); 7];
        chain.headers[0].extrinsics_root = BlakeTwo256::ordered_trie_root(
            body.iter().map(parity_scale_codec::Encode::encode).collect(),
            StateVersion::V0,
        );
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let header = chain.headers[0].clone();
        let mut operation = store.begin_operation().unwrap();
        operation
            .set_block_data(header.clone(), Some(body.clone()), None, None, NewBlockState::Normal)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let sizes = [body.len() * size_of::<OpaqueExtrinsic>(), 1013, 1015];
        let (decoded, allocations) = crate::tests::allocations_of_each(sizes, || {
            sp_blockchain::Backend::body(&*store, header.hash()).unwrap()
        });
        assert_eq!(decoded, Some(body.clone()));
        assert_ne!(allocations, [0; 3], "a decoded body allocates these sizes");
        let recording =
            store.prepare_finalized_reimport(header.clone(), Some(body.encode()), None).unwrap();
        let closing = store.closing.lock();
        let (prepared, allocations) =
            crate::tests::allocations_of_each(sizes, || recording.prepare(&store).unwrap());
        drop(closing);
        assert_eq!(allocations, [0; 3]);
        assert!(prepared.written.is_empty(), "a kept body is not written again");
    }

    /// A reimport refuses a kept body whose bytes are not the extrinsics their count describes,
    /// as a read of that body refuses it, rather than keeping the damaged bytes.
    #[test]
    fn finalized_reimport_refuses_a_malformed_kept_body() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let body = vec![OpaqueExtrinsic::from_bytes(&vec![5_u8; 3].encode()).unwrap()];
        let (header, changes) = chain.child(&store, &chain.headers[0], (b"a", vec![1; 40]), &body);
        import(&store, &header, changes, body.clone(), NewBlockState::Best).unwrap();
        finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        let write = store.core.db.begin_write().unwrap();
        let _ = write
            .open_table(crate::block::BODIES)
            .unwrap()
            .insert(
                crate::block::Key { number: header.number, hash: header.hash().0 },
                [4_u8].as_slice(),
            )
            .unwrap();
        store.commit_flushed(write, store.core.facts()).unwrap();
        let _ = sp_blockchain::Backend::body(&*store, header.hash()).unwrap_err();
        let recording =
            store.prepare_finalized_reimport(header.clone(), Some(body.encode()), None).unwrap();
        let closing = store.closing.lock();
        assert!(recording.prepare(&store).is_err());
        drop(closing);
    }

    #[test]
    fn body_raw_refuses_impossible_extrinsic_count_before_reserving() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let body = vec![OpaqueExtrinsic::from_bytes(&vec![5_u8; 3].encode()).unwrap()];
        let (header, changes) = chain.child(&store, &chain.headers[0], (b"a", vec![1; 40]), &body);
        import(&store, &header, changes, body, NewBlockState::Best).unwrap();
        finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        let write = store.core.db.begin_write().unwrap();
        let corrupt = parity_scale_codec::Compact(u32::MAX).encode();
        let _ = write
            .open_table(crate::block::BODIES)
            .unwrap()
            .insert(
                crate::block::Key { number: header.number, hash: header.hash().0 },
                corrupt.as_slice(),
            )
            .unwrap();
        store.commit_flushed(write, store.core.facts()).unwrap();
        let budget = Arc::new(shukuzo_core::memory::Budget::try_new(4096).unwrap());
        let mut charge = crate::import::charge(Some(&budget), 0).unwrap();
        let error = store.body_raw(&header.hash(), &mut charge).unwrap_err();
        assert!(matches!(error, StoreError::MalformedRecord), "{error:?}");
    }

    /// The pruning window decides whether a finalized block keeps its body, as `sc-client-db`
    /// prunes a body beyond `--blocks-pruning`: a block before it has no body, while its state
    /// stays readable until removal records a higher first kept block. The window's blocks keep
    /// both. Every received justification stays, as warp proofs need them.
    #[test]
    fn pruning_window_keeps_bodies_and_history() {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(2));
        let body = vec![OpaqueExtrinsic::from_bytes(&vec![5_u8; 3].encode()).unwrap()];
        for index in 1..=8_u8 {
            let parent = chain.headers[chain.headers.len() - 1].clone();
            let (header, changes) = chain.child(&store, &parent, (b"a", vec![index; 40]), &body);
            import(&store, &header, changes, body.clone(), NewBlockState::Best).unwrap();
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
            settle(&store).unwrap();
            chain.headers.push(header);
        }
        // reason: the blocks after the file range ending at 31 are open rows; the window keeps
        // the last two of them.
        let (pruned, kept) = (&chain.headers[5], &chain.headers[8]);
        assert_eq!((pruned.number, kept.number), (34, 37));
        assert_eq!(store.header(pruned.hash()).unwrap(), Some(pruned.clone()));
        assert_eq!(store.body(pruned.hash()).unwrap(), None);
        assert!(store.justifications(pruned.hash()).unwrap().is_some());
        assert_eq!(store.body(kept.hash()).unwrap(), Some(body.clone()));
        assert!(store.justifications(kept.hash()).unwrap().is_some());
        let head = store.finalized(None).unwrap().unwrap();
        let bodies = BTreeSet::from([Entry::Extrinsics]);
        let entry = Entry::Main(Entry::of(b"a").into_owned());
        let requested = BTreeSet::from([Entry::Extrinsics, entry.clone()]);
        let history = store
            .history(
                &head,
                &[crate::import::Requested {
                    entries: requested,
                    blocks: pruned.number..=kept.number,
                }],
                None,
            )
            .unwrap();
        let rows: Vec<_> = history
            .rows(&bodies, pruned.number..=kept.number, None)
            .unwrap()
            .into_iter()
            .map(|crate::availability::Row { at, available, absent: _ }| {
                (*at, available.contains(&Entry::Extrinsics))
            })
            .collect();
        assert_eq!(rows, [(pruned.number, false), (kept.number - 1, true)]);
        assert!(matches!(
            history.scan(
                &crate::file::Kind::Storage(crate::file::Storage::Changes(Entry::Extrinsics)),
                pruned.number..=pruned.number
            ),
            Err(StoreError::MissingHistory { block: 34 })
        ));
        let _ = history
            .scan(
                &crate::file::Kind::Storage(crate::file::Storage::Changes(Entry::Extrinsics)),
                kept.number - 1..=kept.number,
            )
            .unwrap();
        let state = Backend::state_at(&*store, pruned.hash(), TrieCacheContext::Untrusted).unwrap();
        let expected = state.storage(b"a").unwrap().unwrap();
        assert_eq!(expected, vec![5; 40]);
        let (value, _) = history.point_row(
            &entry,
            pruned.number,
            b"a",
            crate::availability::Provenance::Reported,
            &mut shukuzo_core::memory::Charge::default(),
        );
        assert_eq!(
            crate::file::storage(value.unwrap().unwrap().payload()).unwrap(),
            Some(StorageBytes::hashed(expected.as_slice()))
        );
        let rows = history
            .point_rows(
                entry.clone(),
                pruned.number,
                b"a".to_vec(),
                8,
                1 << 20,
                crate::availability::Provenance::Reported,
                shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
        let values: Vec<_> = rows
            .flat_map(|(rows, _)| rows.unwrap())
            .map(|row| crate::file::storage(row.payload()).unwrap().unwrap().bytes.to_vec())
            .collect();
        assert_eq!(values, [expected]);
        let (value, _) = history.point_row(
            &entry,
            kept.number,
            b"a",
            crate::availability::Provenance::Reported,
            &mut shukuzo_core::memory::Charge::default(),
        );
        let value = value.unwrap().unwrap();
        assert_eq!(
            crate::file::storage(value.payload()).unwrap(),
            Some(StorageBytes::hashed(vec![8; 40].as_slice()))
        );
        let blocks = store.blocks(&head, pruned.number..=kept.number, None).unwrap();
        assert_eq!(
            blocks
                .bodies(blocks.blocks(), &mut shukuzo_core::memory::Charge::default())
                .unwrap()
                .into_keys()
                .collect::<Vec<_>>(),
            [kept.number - 1, kept.number]
        );
    }

    /// The store never prunes a header, so one it lacks was never held: a block below the first
    /// it holds, or an unknown hash, is refused with the SDK's words for an unknown block.
    #[test]
    fn never_held_headers_are_unknown_blocks() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let below = chain.headers[0].number - 1;
        let unknown = H256::repeat_byte(7);
        assert!(matches!(
            store.finalized(Some(&sp_runtime::generic::BlockId::Number(below))),
            Err(StoreError::MissingHeader { block }) if block == below
        ));
        assert!(matches!(
            store.finalized(Some(&sp_runtime::generic::BlockId::Hash(unknown))),
            Err(StoreError::UnknownBlock { hash }) if hash == unknown
        ));
    }

    /// The bootstrap state is kept data: once closing has moved the flat tables past the bootstrap
    /// block W, the store still serves the total state at W, as an SDK node warp-synced to W serves
    /// it, and the states after it.
    #[test]
    fn bootstrap_state_is_served() {
        let child = ChildInfo::new_default(b"child");
        // reason: the chain's runtime code is its own.
        let top: Vec<_> = crate::state::backend::tests::top()
            .into_iter()
            .filter(|key| key != well_known_keys::CODE)
            .collect();
        let child_keys = crate::state::backend::tests::child_keys(&child);
        let written = |keys: &[Vec<u8>]| -> StorageCollection {
            keys.iter().map(|key| (key.clone(), Some(value(key, b"W")))).collect()
        };
        let chain = Signed::bootstrapped(vec![
            (None, written(&top)),
            (Some(child.clone()), written(&child_keys)),
        ]);
        let keys = BTreeMap::from([
            (
                None,
                top.iter()
                    .cloned()
                    .chain([well_known_keys::CODE.to_vec()])
                    .collect::<BTreeSet<_>>(),
            ),
            (Some(child.clone()), child_keys.iter().cloned().collect()),
        ]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let bootstrap = chain.headers[0].clone();
        let mut sdk = chain.state.clone();
        let mut states = vec![(bootstrap.clone(), sdk.clone())];
        let mut parent = bootstrap.clone();
        // reason: every block rewrites and deletes keys of both tries, and the blocks cross the
        // first file range's end, whose closing moves the flat tables past the bootstrap block.
        for index in 0..6_u8 {
            let salt = [index];
            let main: StorageCollection = top
                .iter()
                .filter(|key| crate::state::backend::tests::choice(key, &salt, 3) == 0)
                .map(|key| match crate::state::backend::tests::choice(key, &salt, 4) {
                    0 => (key.clone(), None),
                    _ => (key.clone(), Some(value(key, &salt))),
                })
                .collect();
            let children: StorageCollection = child_keys
                .iter()
                .filter(|key| crate::state::backend::tests::choice(key, &salt, 2) == 0)
                .map(|key| match crate::state::backend::tests::choice(key, &salt, 3) {
                    0 => (key.clone(), None),
                    _ => (key.clone(), Some(value(key, &salt))),
                })
                .collect();
            sdk.insert(
                vec![(None, main.clone()), (Some(child.clone()), children.clone())],
                StateVersion::V1,
            );
            let header = shukuzo_test_support::history::child(&parent, *sdk.root());
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
            update_storage(
                &mut operation,
                main,
                vec![(child.storage_key().to_vec(), children)],
                StateVersion::V1,
            )
            .unwrap();
            operation
                .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
                .unwrap();
            store.commit_operation(operation).unwrap();
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
            settle(&store).unwrap();
            states.push((header.clone(), sdk.clone()));
            parent = header;
        }
        assert!(parent.number > 16);
        for (header, sdk) in &states {
            assert!(store.have_state_at(header.hash(), header.number), "block {}", header.number);
            let state = Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted)
                .map_err(|error| format!("block {}: {error}", header.number))
                .unwrap();
            assert_eq!(
                state.storage_root(core::iter::empty(), StateVersion::V1).0,
                header.state_root
            );
            crate::state::backend::tests::compare(
                &state,
                sdk,
                core::slice::from_ref(&child),
                &keys,
            );
        }
    }

    /// Walking consecutive closed blocks across a file-range boundary through one header reader
    /// serves each state with its block's root.
    #[test]
    fn header_walk_across_closed_file_ranges_serves_every_state() {
        let blocks = limits::SEGMENT_BLOCKS;
        let mut history = History::new(blocks, Vec::new());
        for _ in blocks..4 * blocks {
            let header = history.commit(Vec::new(), Vec::new());
            crate::store::drain::tests::drain_frozen(&history.store);
            if (header.number + 1).is_multiple_of(blocks) {
                history.store.close_all().unwrap();
            }
        }
        let store = &*history.store;
        assert_eq!(store.chain().blocks_per_file(), blocks);
        // reason: the blocks cross the boundary between the file ranges ending at 2n - 1 and
        // starting at 2n.
        let crossed = 2 * blocks - 8..=2 * blocks + 8;
        let headers: Vec<_> = history
            .states
            .iter()
            .map(|(header, _)| header.clone())
            .filter(|header| crossed.contains(&header.number))
            .collect();
        assert_eq!(headers.len(), 17);
        let published = store.core.published.load_full();
        for header in &headers {
            let row = published
                .blocks()
                .unwrap()
                .get(crate::block::Key { number: header.number, hash: header.hash().0 })
                .unwrap();
            assert!(row.is_none(), "block {} is closed", header.number);
        }
        let states: Vec<_> = headers
            .iter()
            .map(|header| {
                Backend::state_at(store, header.hash(), TrieCacheContext::Untrusted).unwrap()
            })
            .collect();
        for (state, header) in states.iter().zip(&headers) {
            assert_eq!(
                state.storage_root(core::iter::empty(), StateVersion::V1).0,
                header.state_root,
                "block {}",
                header.number
            );
        }
    }

    #[test]
    fn babe_epoch_writes_follow_the_post_state_api_table() {
        for declares_babe in [false, true] {
            let mut apis = vec![("Core", 4), ("Metadata", 1), ("AuraApi", 1)];
            if declares_babe {
                apis.push(("BabeApi", 2));
            }
            let code = shukuzo_test_support::runtime::module(&[
                (
                    "Core_version",
                    shukuzo_test_support::runtime::version("handoff", 1, 1, &apis).encode(),
                ),
                (
                    "Metadata_metadata",
                    shukuzo_test_support::runtime::empty_metadata().encode().encode(),
                ),
            ]);
            let chain = Signed::bootstrapped(vec![(
                None,
                vec![(well_known_keys::CODE.to_vec(), Some(code))],
            )]);
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let mut header = chain.headers[0].clone();
            header.digest.push(sp_runtime::DigestItem::PreRuntime(
                crate::finality::record::BABE_ENGINE,
                Vec::new(),
            ));
            let writes = store.produced(&header, || store.state());
            if declares_babe {
                assert!(
                    shukuzo_core::error::report(&writes.unwrap_err())
                        .contains("BabeApi_current_epoch")
                );
            } else {
                assert_eq!(writes.unwrap().len(), 0, "zero BABE auxiliary writes");
            }
        }
    }

    /// BABE's epochs are asked of the runtime under the state's `:heappages`, as the SDK's
    /// runtime API reads them (`state-machine/src/backend.rs:434-439`): a runtime under them
    /// answers. A `:heappages` no instance holds is refused at the state's import.
    #[test]
    fn babe_epochs_run_under_the_states_heap_pages() {
        let chain = |rows: Vec<(&[u8], Vec<u8>)>| {
            Signed::bootstrapped(vec![(
                None,
                rows.into_iter().map(|(key, value)| (key.to_vec(), Some(value))).collect(),
            )])
        };
        let produced = |chain: &Signed| {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let mut header = chain.headers[0].clone();
            header.digest.push(sp_runtime::DigestItem::PreRuntime(
                crate::finality::record::BABE_ENGINE,
                Vec::new(),
            ));
            store.produced(&header, || store.state())
        };
        let epochs = |produced: &[(Vec<u8>, Option<Vec<u8>>)]| {
            produced
                .iter()
                .find(|(key, _)| key.as_slice() == crate::finality::record::BABE_EPOCH_CHANGES)
                .unwrap()
                .1
                .as_ref()
                .is_some_and(|bytes| !bytes.is_empty())
        };
        let ordinary = produced(&chain(vec![(
            well_known_keys::CODE,
            shukuzo_test_support::generated::code(),
        )]))
        .expect("both BABE epochs derive successfully");
        assert!(epochs(&ordinary));

        let code = shukuzo_test_support::generated::versioned(6318, &[]);
        let pages = 2 * sc_executor::DEFAULT_HEAP_ALLOC_PAGES;
        let bounded = produced(&chain(vec![
            (well_known_keys::CODE, code.clone()),
            (well_known_keys::HEAP_PAGES, u64::from(pages).encode()),
        ]))
        .expect("both BABE epochs derive under the state's heap pages");
        assert!(epochs(&bounded));

        let unbounded = chain(vec![
            (well_known_keys::CODE, shukuzo_test_support::generated::code()),
            (well_known_keys::HEAP_PAGES, (1_u64 << 20).encode()),
        ]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store =
            unbounded.reopen_pruned(directory.path(), Pruning { states: None, blocks: None });
        let error = unbounded.import_state(&store).unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Source);
        assert!(
            matches!(
                &error,
                StoreError::CallRuntime(source) if matches!(
                    &**source,
                    sc_executor::error::Error::RuntimeConstruction(
                        sc_executor::error::WasmError::Other(message)
                    ) if message.contains("memory size must be at most 65536 pages")
                )
            ),
            "{}",
            shukuzo_core::error::report(&error)
        );
    }

    /// A pin keeps historical state across closing; unpinning prunes it with the SDK's error.
    #[test]
    fn pruned_state_is_unknown_block() {
        let chain =
            Signed::bootstrapped(vec![(None, vec![(b"unkept".to_vec(), Some(vec![7; 40]))])]);
        let count = (BLOCKS_PER_FILE - chain.headers[0].number).try_into().unwrap();
        let state_at = |store: &Store, header: &Header| {
            let state = Backend::state_at(store, header.hash(), TrieCacheContext::Untrusted)
                .map_err(StoreError::from);
            assert_eq!(
                store.have_state_at(header.hash(), header.number),
                state.is_ok(),
                "block {}",
                header.number
            );
            state
        };
        let discarded = |store: &Store, header: &Header| {
            assert_eq!(
                state_at(store, header)
                    .err()
                    .map(|error| sp_blockchain::Error::from(error).to_string()),
                Some(format!("UnknownBlock: State already discarded for {:?}", header.hash())),
                "block {}",
                header.number
            );
        };
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open_pruned(
            directory.path(),
            Pruning { states: NonZeroU32::new(1), blocks: NonZeroU32::new(1) },
        );
        let headers = held_chain(&chain, &store, count);
        let first = &headers[0];
        finalize(&store, &[first], chain.justify(first), Vec::new()).unwrap();
        store.pin_block(first.hash()).unwrap();
        let last = headers.last().unwrap();
        finalize(&store, &headers[1..].iter().collect::<Vec<_>>(), chain.justify(last), Vec::new())
            .unwrap();
        settle(&store).unwrap();
        assert_eq!(last.number, store.chain().blocks_per_file());
        for (index, header) in headers.iter().enumerate() {
            let state = state_at(&store, header).expect("kept state");
            assert_eq!(
                state.storage_root(core::iter::empty(), StateVersion::V1).0,
                header.state_root
            );
            assert_eq!(state.storage(&[b'k', index as u8]).unwrap(), Some(vec![index as u8; 40]));
            assert_eq!(state.storage(&[b'k', index as u8 + 1]).unwrap(), None);
        }
        assert_eq!(
            state_at(&store, &chain.headers[0]).unwrap().storage(b"unkept").unwrap(),
            Some(vec![7; 40])
        );
        store.unpin_block(first.hash());
        let _ = store.prune().unwrap();
        for header in &headers[..headers.len() - 1] {
            discarded(&store, header);
        }
        assert!(store.pin_block(first.hash()).is_err());
        let _ = state_at(&store, last).unwrap();
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded channels release pruning before reporting a finality deadlock"
    )]
    fn pruning_keeps_finality_published_after_file_selection() {
        let signed = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = signed.open(directory.path(), Some(1));
        let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(Entry::Main(
            Entry::of(b"a").into_owned(),
        )));
        let key = (kind, 1);
        let obsolete = crate::prune::tests::file(&store, &key.0, key.1..=key.1);
        let durable = || {
            store
                .core
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::store::FILES)
                .unwrap()
                .get(key.clone())
                .unwrap()
                .is_some()
        };
        let (child, changes) = signed.child(&store, &signed.headers[0], (b"new", vec![7]), &[]);
        {
            let _import = store.import_lock().write();
            import(&store, &child, changes, Vec::new(), NewBlockState::Best).unwrap();
        }
        let before = store.core.published.load_full();
        assert!(before.published.catalogue.contains_key(&key));
        assert!(durable());
        let (entered, entering) = std::sync::mpsc::sync_channel(1);
        let (proceed, proceeding) = std::sync::mpsc::sync_channel(1);
        let (pruned, pruning) = std::sync::mpsc::sync_channel(1);
        let pruning_store = Arc::clone(&store);
        let pruner = std::thread::spawn(move || {
            crate::prune::tests::hold_publication(entered, proceeding);
            pruned.send(pruning_store.prune()).unwrap();
        });
        entering.recv_timeout(Duration::from_secs(10)).unwrap();
        let (committed, committing) = std::sync::mpsc::sync_channel(1);
        let finalizing_store = Arc::clone(&store);
        let finalized = child.clone();
        let proof = signed.justify(&child);
        let finalizer = std::thread::spawn(move || {
            let _import = finalizing_store.import_lock().write();
            committed.send(finalize(&finalizing_store, &[&finalized], proof, Vec::new())).unwrap();
        });
        let committed = committing.recv_timeout(Duration::from_secs(10));
        let latest = store.core.published.load_full();
        proceed.send(()).unwrap();
        let pruned = pruning.recv_timeout(Duration::from_secs(10));
        committed.unwrap().unwrap();
        let _ = pruned.unwrap().unwrap();
        finalizer.join().unwrap();
        pruner.join().unwrap();

        assert_eq!(
            latest.published.committed,
            Some(crate::store::CommittedHead::new(child.number, &child.hash()))
        );
        assert_ne!(latest.published.merkle, before.published.merkle);
        assert!(!latest.published.generations.is_empty());
        let after = store.core.published.load_full();
        assert_eq!(after.published.committed, latest.published.committed);
        assert_eq!(after.published.merkle, latest.published.merkle);
        assert_eq!(after.published.drained(), latest.published.drained());
        assert_eq!(after.published.generations.len(), latest.published.generations.len());
        for (
            crate::store::LiveGeneration { ordinal, blocks: range, generation },
            crate::store::LiveGeneration {
                ordinal: expected_ordinal,
                blocks: expected_range,
                generation: expected,
            },
        ) in after.published.generations.iter().zip(latest.published.generations.iter())
        {
            assert_eq!(ordinal, expected_ordinal);
            assert_eq!(range, expected_range);
            assert!(Arc::ptr_eq(generation, expected));
        }
        assert!(after.published.revision > latest.published.revision);
        assert!(!after.published.catalogue.contains_key(&key));
        assert!(!durable());
        assert_eq!(store.head(), Some((child.number, child.hash())));
        let state = store.state().unwrap();
        assert_eq!(state.storage(b"new").unwrap(), Some(vec![7]));
        assert_eq!(*state.merkle().unwrap(), latest.published.merkle);
        // reason: the captured publications name the obsolete file until they drop.
        drop((before, latest, after));
        crate::prune::retired(&store, &store.core.files.write()).unwrap();
        assert!(!directory.path().join(obsolete.name()).exists());
    }
    #[test]
    fn initial_state_import_retires_its_held_target_order() {
        let mut signed = Signed::new();
        let genesis = signed.chain().genesis().clone();
        signed.headers[0].number = 1;
        signed.headers[0].parent_hash = genesis.hash();
        let target = &signed.headers[0];
        let key = crate::block::Key { number: target.number, hash: target.hash().0 };
        let directory = shukuzo_test_utils::directory::scratch();
        let open = || {
            crate::testing::open(
                directory.path(),
                signed.chain(),
                None,
                crate::sync::testing::observed,
            )
        };
        let store = open();
        for (header, leaf) in [(&genesis, NewBlockState::Final), (target, NewBlockState::Best)] {
            let mut operation = store.begin_operation().unwrap();
            operation.set_block_data(header.clone(), None, None, None, leaf).unwrap();
            store.commit_operation(operation).unwrap();
        }
        assert!(store.tree.read().unfinalized(&target.hash()).is_some());
        assert!(
            store
                .core
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::changes::ORDER)
                .unwrap()
                .get(key)
                .unwrap()
                .is_some()
        );
        let leaves = store.leaves().unwrap();
        let mut operation = store.begin_operation().unwrap();
        assert_eq!(
            operation.reset_storage(signed.storage(), StateVersion::V1).unwrap(),
            target.state_root
        );
        operation.set_block_data(target.clone(), None, None, None, NewBlockState::Final).unwrap();
        store.commit_operation(operation).unwrap();
        assert!(
            store
                .core
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::changes::ORDER)
                .unwrap()
                .get(key)
                .unwrap()
                .is_none()
        );
        assert!(store.tree.read().unfinalized(&target.hash()).is_none());
        assert_eq!(store.leaves().unwrap(), leaves);
        let head = Some((target.number, target.hash()));
        assert_eq!(store.head(), head);
        drop(store);
        let store = open();
        assert!(store.tree.read().unfinalized(&target.hash()).is_none());
        assert_eq!(store.leaves().unwrap(), leaves);
        assert_eq!(store.head(), head);
        let state = Backend::state_at(&*store, target.hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(state.merkle().unwrap().root(), target.state_root);
    }

    #[test]
    fn stateless_to_final_upgrade_keeps_body_and_changes_across_reopen() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let (header, changes) =
            chain.child(&store, &chain.headers[0], (b"upgrade", vec![9; 65536]), &[]);
        let mut operation = store.begin_operation().unwrap();
        operation.set_block_data(header.clone(), None, None, None, NewBlockState::Best).unwrap();
        store.commit_operation(operation).unwrap();
        let key = crate::block::Key { number: header.number, hash: header.hash().0 };
        assert!(
            store
                .core
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::changes::CHANGES)
                .unwrap()
                .get(key)
                .unwrap()
                .unwrap()
                .value()
                .is_none()
        );
        assert!(sp_blockchain::Backend::body(&*store, header.hash()).unwrap().is_none());
        import(&store, &header, changes, Vec::new(), NewBlockState::Final).unwrap();
        let check = |store: &Arc<Store>| {
            assert_eq!(store.head(), Some((header.number, header.hash())));
            assert_eq!(
                sp_blockchain::Backend::body(&**store, header.hash()).unwrap(),
                Some(Vec::new())
            );
            assert!(
                store
                    .core
                    .db
                    .begin_read()
                    .unwrap()
                    .open_table(crate::changes::CHANGES)
                    .unwrap()
                    .get(key)
                    .unwrap()
                    .unwrap()
                    .value()
                    .is_some()
            );
            let state =
                Backend::state_at(&**store, header.hash(), TrieCacheContext::Untrusted).unwrap();
            assert_eq!(state.merkle().unwrap().root(), header.state_root);
            assert_eq!(state.storage(b"upgrade").unwrap(), Some(vec![9; 65536]));
        };
        check(&store);
        drop(store);
        let store = chain.reopen(directory.path());
        check(&store);
    }

    /// The SDK hands a received body decoded; the store encodes it once, as the network encodes
    /// it, checks its extrinsics root over slices of that buffer and keeps that buffer, held
    /// unfinalized or moved to the row of a block imported final: no extrinsic is encoded alone,
    /// nothing decodes it again and nothing copies it.
    #[test]
    fn a_received_body_is_encoded_once_and_kept_as_encoded() {
        for leaf in [NewBlockState::Best, NewBlockState::Final] {
            let chain = Signed::new();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            // reason: sizes no other allocation of the import takes, so each count is one kind of
            // pass over the body: a decoded extrinsic, an extrinsic encoded alone, the whole body.
            let payload = 70_001;
            let body: Vec<OpaqueExtrinsic> = (0..5_u8)
                .map(|index| OpaqueExtrinsic::from_bytes(&vec![index; payload].encode()).unwrap())
                .collect();
            let sizes = [payload, body[0].encoded_size(), body.encoded_size()];
            let encoded = body.encode();
            let (header, changes) =
                chain.child(&store, &chain.headers[0], (b"body", vec![1]), &body);
            let (result, [decoded, extrinsics, bodies]) =
                crate::tests::allocations_of_each(sizes, || {
                    import(&store, &header, changes, body, leaf)
                });
            result.unwrap();
            assert_eq!((decoded, extrinsics, bodies), (0, 0, 1), "{leaf:?}");
            let read = store.core.db.begin_read().unwrap();
            let kept = read.open_table(crate::block::BODIES).unwrap();
            assert_eq!(
                kept.get(crate::block::Key { number: header.number, hash: header.hash().0 })
                    .unwrap()
                    .unwrap()
                    .value(),
                encoded.as_slice(),
                "{leaf:?}"
            );
        }
    }

    /// An archive's body reaches the store as its source keeps it, the network's encoding: its
    /// extrinsics root is checked over slices of it and that buffer is kept, never decoded,
    /// encoded or copied before the database writes it.
    #[test]
    fn an_archive_body_is_kept_without_a_decode_an_encode_or_a_copy() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let payload = 70_001;
        let body: Vec<OpaqueExtrinsic> = (0..5_u8)
            .map(|index| OpaqueExtrinsic::from_bytes(&vec![index; payload].encode()).unwrap())
            .collect();
        let sizes = [payload, body[0].encoded_size(), body.encoded_size()];
        let (header, changes) = chain.child(&store, &chain.headers[0], (b"body", vec![1]), &body);
        let finalized = store
            .authority_set()
            .advance(core::slice::from_ref(&header), Some(&chain.justify(&header)))
            .unwrap()
            .unwrap();
        let encoded = body.encode();
        let (result, counts) = crate::tests::allocations_of_each(sizes, || {
            let _import = store.import_lock().write();
            let block =
                Materialized::received(&store.state()?, header.clone(), changes, Vec::new())?;
            store.commit(block, encoded, finalized.justification())
        });
        result.unwrap();
        assert_eq!(counts, [0, 0, 0]);
        let read = store.core.db.begin_read().unwrap();
        let kept = read.open_table(crate::block::BODIES).unwrap();
        assert_eq!(
            kept.get(crate::block::Key { number: header.number, hash: header.hash().0 })
                .unwrap()
                .unwrap()
                .value(),
            body.encode().as_slice()
        );
    }

    #[test]
    fn finalizing_held_changes_preserves_blobs_and_overlay() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, io, _, _) =
            crate::store::tests::with_backend(chain.open(directory.path(), None));
        let genesis = chain.headers[0].clone();
        let observed_import = |header: &Header, changes: StorageCollection, justifications| {
            let parent =
                Backend::state_at(&*store, header.parent_hash, TrieCacheContext::Untrusted)
                    .unwrap();
            let held = Materialized::try_new(
                &parent,
                Unfinalized::new(header.clone(), changes.clone(), Vec::new(), StateVersion::V1),
            )
            .unwrap();
            // reason: a held block builds its exact-size flat values buffer once and streams its
            // changes row into zstd without allocating an intermediate full SCALE encoding.
            let values_size = held.changes.values_len();
            let encoded_size = held.changes.encoded().len();
            let written = io.written.load(Ordering::Relaxed);
            let (result, _, [calls, scale_calls]) =
                crate::tests::allocated_sizes([values_size, encoded_size], || {
                    let mut operation = store.begin_operation()?;
                    store.begin_state_operation(&mut operation, header.parent_hash)?;
                    update_storage(&mut operation, changes, Vec::new(), StateVersion::V1)?;
                    operation.set_block_data(
                        header.clone(),
                        Some(Vec::new()),
                        None,
                        justifications,
                        NewBlockState::Best,
                    )?;
                    Ok::<_, StoreError>(store.commit_operation(operation)?)
                });
            result.unwrap();
            assert_eq!(scale_calls, 0, "changes::row must not allocate a full SCALE buffer");
            (values_size, calls, io.written.load(Ordering::Relaxed) - written)
        };
        let (first, changes) = chain.child(&store, &genesis, (b"first", vec![1; 384 * 1024]), &[]);
        let first_size = observed_import(&first, changes, None);
        let (second, changes) = chain.child(&store, &first, (b"second", vec![2; 512 * 1024]), &[]);
        let second_size = observed_import(&second, changes, None);
        let (reverted, changes) =
            chain.child(&store, &first, (b"reverted", vec![3; 1024 * 1024]), &[]);
        let reverted_size = observed_import(&reverted, changes, None);
        let (fork, changes) = chain.child(&store, &genesis, (b"fork", vec![4; 2048 * 1024]), &[]);
        let fork_size = observed_import(&fork, changes, None);
        let imports = [first_size, second_size, reverted_size, fork_size];
        let blobs = |store: &Store| {
            let read = store.core.db.begin_read().unwrap();
            read.open_table(crate::changes::CHANGES)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    (key.value(), value.value().map(<[u8]>::to_vec))
                })
                .collect::<Vec<_>>()
        };
        let orders = |store: &Store| {
            let read = store.core.db.begin_read().unwrap();
            read.open_table(crate::changes::ORDER)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, order) = row.unwrap();
                    (key.value(), order.value())
                })
                .collect::<Vec<_>>()
        };
        let leaves = |store: &Store| {
            store
                .core
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::unfinalized::LEAVES)
                .unwrap()
                .get(())
                .unwrap()
                .unwrap()
                .value()
                .to_vec()
        };
        let imported = blobs(&store);
        for (_, bytes) in &imported {
            let bytes = bytes.as_ref().unwrap();
            let (_, decoded) = crate::changes::Changes::read(bytes).unwrap();
            assert_eq!(
                zstd::stream::decode_all(bytes.as_slice()).unwrap().len(),
                1 + decoded.encoded().len()
            );
        }
        let (_, best_changes) = chain.child(&store, &second, (b"second", vec![2; 512 * 1024]), &[]);
        let identical = observed_import(&second, best_changes.clone(), None);
        let proof =
            Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, chain.justify(&second)));
        let revision = observed_import(&second, best_changes, Some(proof.clone()));
        assert_eq!(
            sp_blockchain::Backend::justifications(&*store, second.hash()).unwrap(),
            Some(proof)
        );
        assert_eq!(blobs(&store), imported);
        let before = imported
            .iter()
            .filter(|(key, _)| {
                *key == crate::block::Key { number: first.number, hash: first.hash().0 }
                    || *key == crate::block::Key { number: second.number, hash: second.hash().0 }
            })
            .cloned()
            .collect::<Vec<_>>();
        let finalities = [(&first, first_size.0), (&second, second_size.0)]
            .map(|(header, encoded_size)| {
                let written = io.written.load(Ordering::Relaxed);
                let (result, calls) = crate::tests::allocations_of(encoded_size, || {
                    finalize(&store, &[header], chain.justify(header), Vec::new())
                });
                result.unwrap();
                (encoded_size, calls, io.written.load(Ordering::Relaxed) - written)
            })
            .to_vec();
        println!(
            "changes observations imports={imports:?} identical_reimport={identical:?} justification_revision={revision:?} finality={finalities:?} imported_blob_bytes={} retained_blob_bytes={} orders={:?}",
            imported
                .iter()
                .map(|(_, bytes)| match bytes {
                    Some(bytes) => bytes.len(),
                    None => 0,
                })
                .sum::<usize>(),
            before
                .iter()
                .map(|(_, bytes)| match bytes {
                    Some(bytes) => bytes.len(),
                    None => 0,
                })
                .sum::<usize>(),
            orders(&store),
        );
        println!("operation blob_bytes exact_size_allocations written_bytes");
        for (index, (size, calls, written)) in imports.iter().enumerate() {
            println!("import_{index} {size} {calls} {written}");
        }
        println!("identical_reimport {} {} {}", identical.0, identical.1, identical.2);
        println!("justification_revision {} {} {}", revision.0, revision.1, revision.2);
        for (index, (size, calls, written)) in finalities.iter().enumerate() {
            println!("finality_{index} {size} {calls} {written}");
        }
        // reason: each row is its compressed encoding, which the import writes once.
        let stored = [&first, &second, &reverted, &fork].map(|header| {
            imported
                .iter()
                .find(|(key, _)| {
                    *key == crate::block::Key { number: header.number, hash: header.hash().0 }
                })
                .and_then(|(_, bytes)| bytes.as_ref())
                .expect("each imported block's changes row")
                .len()
        });
        assert!(
            imports.iter().zip(stored).all(|(&(size, calls, written), stored)| size >= 64 * 1024
                && calls == 1
                && written >= stored)
                && identical.1 == 1
                && identical.2 < identical.0
                && revision.1 == 1
                && revision.2 < revision.0
                && finalities.iter().all(|&(size, calls, written)| calls == 0 && written < size),
            "transaction observations must match the whole table"
        );
        assert_eq!(blobs(&store), before);
        assert_eq!(orders(&store), Vec::new());
        let leaf_order = leaves(&store);
        let expected = store.state().unwrap().merkle().unwrap().root();
        drop(store);
        drop(io);
        std::fs::rename(directory.path().join("paused.redb"), directory.path().join("store.redb"))
            .unwrap();

        let store = chain.reopen(directory.path());
        assert_eq!(blobs(&store), before);
        assert_eq!(orders(&store), Vec::new());
        assert_eq!(leaves(&store), leaf_order);
        assert_eq!(store.state().unwrap().merkle().unwrap().root(), expected);
        let finalized_state =
            Backend::state_at(&*store, second.hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(finalized_state.merkle().unwrap().root(), second.state_root);
    }

    #[test]
    fn hash_and_header_read_only_their_block_fields() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let header = held_chain(&chain, &store, 1).pop().unwrap();
        finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        let key = crate::block::Key { number: header.number, hash: header.hash().0 };
        let write = store.core.db.begin_write().unwrap();
        {
            let mut blocks = write.open_table(crate::block::BLOCKS).unwrap();
            let row = blocks.get(key).unwrap().unwrap();
            let crate::block::Row { body, proofs, revision, header: _ } = row.value();
            let proofs = proofs.map(<[u8]>::to_vec);
            drop(row);
            let row =
                crate::block::Row { header: &[255], body, proofs: proofs.as_deref(), revision };
            let _ = blocks.insert(key, row).unwrap();
        }
        write.commit().unwrap();
        // reason: the rows change outside a store commit, so reads see them once published.
        store.core.install(store.core.opened(store.core.facts()).unwrap());
        assert_eq!(store.hash(header.number).unwrap(), Some(header.hash()));
        let write = store.core.db.begin_write().unwrap();
        {
            let mut blocks = write.open_table(crate::block::BLOCKS).unwrap();
            let row = blocks.get(key).unwrap().unwrap();
            let crate::block::Row { body, revision, header: _, proofs: _ } = row.value();
            drop(row);
            let header = header.encode();
            let row = crate::block::Row { header: &header, body, proofs: Some(&[255]), revision };
            let _ = blocks.insert(key, row).unwrap();
        }
        write.commit().unwrap();
        // reason: the rows change outside a store commit, so reads see them once published.
        store.core.install(store.core.opened(store.core.facts()).unwrap());
        assert_eq!(store.header(header.hash()).unwrap(), Some(header.clone()));
        assert_eq!(store.hash(header.number).unwrap(), Some(header.hash()));
        let _ = sp_blockchain::Backend::justifications(&*store, header.hash()).unwrap_err();
    }

    struct OnWake {
        store: std::sync::Weak<Store>,
        best: parking_lot::Mutex<Vec<H256>>,
    }

    impl Wake for OnWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            let store = self.store.upgrade().unwrap();
            self.best.lock().push(store.info().best_hash);
        }
    }

    #[test]
    fn commit_wakes_waiters_after_installing_the_best_block() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let (header, changes) = chain.child(&store, &chain.headers[0], (b"k", vec![1; 40]), &[]);
        let on_wake = Arc::new(OnWake {
            store: Arc::downgrade(&store),
            best: parking_lot::Mutex::new(Vec::new()),
        });
        let waker = Waker::from(Arc::clone(&on_wake));
        let mut context = Context::from_waker(&waker);
        let mut changed = core::pin::pin!(store.changed().unwrap());
        assert!(changed.as_mut().poll(&mut context).is_pending());

        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();

        assert_eq!(*on_wake.best.lock(), [header.hash()]);
        assert!(matches!(changed.as_mut().poll(&mut context), Poll::Ready(Ok(()))));
    }

    #[test]
    fn unfinalized_value_and_values_match_state_at_across_overwrites_deletes_children_and_forks() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let child_key = b"child-alpha".to_vec();
        let child = ChildInfo::new_default(&child_key);

        let import_block = |parent: &Header,
                            main: StorageCollection,
                            children: ChildStorageCollection,
                            leaf: NewBlockState| {
            let header = child_header(&store, parent, &main, &children, &[]);
            let mut op = store.begin_operation().unwrap();
            store.begin_state_operation(&mut op, header.parent_hash).unwrap();
            update_storage(&mut op, main, children, StateVersion::V1).unwrap();
            op.set_block_data(header.clone(), Some(Vec::new()), None, None, leaf).unwrap();
            store.commit_operation(op).unwrap();
            header
        };

        let base = import_block(
            &chain.headers[0],
            vec![
                (b"untouched".to_vec(), Some(b"committed-untouched".to_vec())),
                (b"overwrite".to_vec(), Some(b"committed-v0".to_vec())),
                (b"delete".to_vec(), Some(b"committed-to-delete".to_vec())),
                (b"fork".to_vec(), Some(b"committed-fork".to_vec())),
            ],
            vec![(
                child_key.clone(),
                vec![
                    (b"c-untouched".to_vec(), Some(b"child-v0".to_vec())),
                    (b"c-overwrite".to_vec(), Some(b"child-old".to_vec())),
                    (b"c-delete".to_vec(), Some(b"child-gone".to_vec())),
                ],
            )],
            NewBlockState::Best,
        );
        finalize(&store, &[&base], chain.justify(&base), Vec::new()).unwrap();

        let u1 = import_block(
            &base,
            vec![
                (b"overwrite".to_vec(), Some(b"u1-v1".to_vec())),
                (b"u1-only".to_vec(), Some(vec![7; 48])),
                (b"fork".to_vec(), Some(b"fork-a-v1".to_vec())),
            ],
            vec![(
                child_key.clone(),
                vec![
                    (b"c-overwrite".to_vec(), Some(b"child-u1".to_vec())),
                    (b"c-u1".to_vec(), Some(vec![9; 40])),
                ],
            )],
            NewBlockState::Best,
        );

        let u2 = import_block(
            &u1,
            vec![
                (b"overwrite".to_vec(), Some(b"u2-v2".to_vec())),
                (b"delete".to_vec(), None),
                (b"u2-only".to_vec(), Some(b"fresh".to_vec())),
            ],
            vec![(
                child_key.clone(),
                vec![
                    (b"c-overwrite".to_vec(), Some(b"child-u2".to_vec())),
                    (b"c-delete".to_vec(), None),
                ],
            )],
            NewBlockState::Best,
        );

        let fork_b = import_block(
            &base,
            vec![
                (b"fork".to_vec(), Some(b"fork-b-v1".to_vec())),
                (b"overwrite".to_vec(), Some(b"fork-b-overwrite".to_vec())),
            ],
            Vec::new(),
            NewBlockState::Normal,
        );

        let top_keys: [&[u8]; 7] =
            [b"untouched", b"overwrite", b"delete", b"u1-only", b"u2-only", b"fork", b"absent"];
        let child_keys: [&[u8]; 5] =
            [b"c-untouched", b"c-overwrite", b"c-delete", b"c-u1", b"c-absent"];

        let assert_block_matches = |hash: H256| {
            for cold in [true, false] {
                if cold {
                    store.core.values.clear();
                }
                let batch_top = store
                    .values(&hash, None, &top_keys, &mut shukuzo_core::memory::Charge::default())
                    .unwrap();
                let batch_child = store
                    .values(
                        &hash,
                        Some(&child),
                        &child_keys,
                        &mut shukuzo_core::memory::Charge::default(),
                    )
                    .unwrap();
                for (key, expected) in top_keys.iter().zip(&batch_top) {
                    assert_eq!(
                        store
                            .core
                            .values
                            .get(&hash.0, None, key)
                            .map(|val| val.map(|entry| entry.bytes)),
                        Some(expected.clone()),
                        "Store::values must populate value cache for {key:?}"
                    );
                }
                let single_top: Vec<_> =
                    top_keys.iter().map(|key| store.value(&hash, key).unwrap()).collect();
                assert_eq!(single_top, batch_top);
                let state = Backend::state_at(&*store, hash, TrieCacheContext::Untrusted).unwrap();
                let expected_top: Vec<_> =
                    top_keys.iter().map(|key| state.storage(key).unwrap()).collect();
                let expected_child: Vec<_> = child_keys
                    .iter()
                    .map(|key| state.child_storage(&child, key).unwrap())
                    .collect();
                assert_eq!(batch_top, expected_top, "cold={cold} hash={hash:?}");
                assert_eq!(batch_child, expected_child, "cold={cold} hash={hash:?}");
            }
        };

        for hash in [base.hash(), u1.hash(), u2.hash(), fork_b.hash()] {
            assert_block_matches(hash);
        }

        // Reorg best head onto fork_b and verify value cache retargets cleanly.
        let fork_b2 = import_block(
            &fork_b,
            vec![(b"fork".to_vec(), Some(b"fork-b-v2".to_vec()))],
            Vec::new(),
            NewBlockState::Best,
        );
        assert_eq!(store.info().best_hash, fork_b2.hash());
        assert_block_matches(fork_b2.hash());
        assert_block_matches(u2.hash());

        // Pin u2, finalize fork_b -> fork_b2 so u2 becomes a displaced pinned fork over historical base.
        store.pin_block(u2.hash()).unwrap();
        finalize(&store, &[&fork_b, &fork_b2], chain.justify(&fork_b2), Vec::new()).unwrap();
        assert_block_matches(u2.hash());
        store.unpin_block(u2.hash());

        // Empty batch succeeds on live block and fails on unknown / displaced unpinned block.
        let empty: [&[u8]; 0] = [];
        assert_eq!(
            store
                .values(
                    &fork_b2.hash(),
                    None,
                    &empty,
                    &mut shukuzo_core::memory::Charge::default(),
                )
                .unwrap(),
            Vec::<Option<Vec<u8>>>::new()
        );
        let _ = store.value(&u2.hash(), b"overwrite").unwrap_err();
        let _ = store.value(&H256::repeat_byte(0xFE), b"overwrite").unwrap_err();

        // Stateless unfinalized block returns missing-state error matching state_at.
        let stateless = Header {
            parent_hash: fork_b2.hash(),
            number: fork_b2.number + 1,
            state_root: fork_b2.state_root,
            extrinsics_root: fork_b2.extrinsics_root,
            digest: Default::default(),
        };
        let mut op = store.begin_operation().unwrap();
        op.set_block_data(stateless.clone(), None, None, None, NewBlockState::Normal).unwrap();
        store.commit_operation(op).unwrap();
        let _ = store.value(&stateless.hash(), b"overwrite").unwrap_err();
        let _ =
            Backend::state_at(&*store, stateless.hash(), TrieCacheContext::Untrusted).unwrap_err();

        // Charge limit rejects oversized batch before allocating unbounded memory.
        let tight = Arc::new(shukuzo_core::memory::Budget::try_new(64).unwrap());
        let mut charge = tight.charge(0).unwrap();
        let error = store.values(&fork_b2.hash(), None, &top_keys, &mut charge).unwrap_err();
        assert!(matches!(error, StoreError::InsufficientMemory));

        // Missed-index Vec<usize> is charged during collect_cached_and_branch.
        let missed_keys: Vec<Vec<u8>> =
            (0..32_u32).map(|index| index.to_le_bytes().to_vec()).collect();
        let slots_only = missed_keys.len() * size_of::<Option<Vec<u8>>>();
        let slots_budget = Arc::new(shukuzo_core::memory::Budget::try_new(slots_only).unwrap());
        let mut slots_charge = slots_budget.charge(0).unwrap();
        let missed_err =
            store.values(&fork_b2.hash(), None, &missed_keys, &mut slots_charge).unwrap_err();
        assert!(matches!(missed_err, StoreError::InsufficientMemory));
        let with_missed = slots_only + missed_keys.len() * size_of::<usize>();
        let full_budget = Arc::new(shukuzo_core::memory::Budget::try_new(with_missed).unwrap());
        let mut full_charge = full_budget.charge(0).unwrap();
        let results = store.values(&fork_b2.hash(), None, &missed_keys, &mut full_charge).unwrap();
        assert_eq!(results.len(), missed_keys.len());
    }

    #[test]
    fn state_observer_tracks_commit_finalize_and_revert_synchronously() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let base = &chain.headers[0];
        let observed = Arc::new(parking_lot::Mutex::new(Vec::new()));
        {
            let observed = Arc::clone(&observed);
            store.attach_state_observer(Arc::new(move |info, floor| {
                observed.lock().push((
                    info.best_hash,
                    info.best_number,
                    info.finalized_hash,
                    info.finalized_number,
                    info.finalized_state.is_some(),
                    floor,
                ));
            }));
        }
        assert_eq!(
            observed.lock().last().copied(),
            Some((base.hash(), base.number, base.hash(), base.number, true, Some(base.number)))
        );

        let (u1, w1) = chain.child(&store, base, (b"k", vec![1]), &[]);
        import(&store, &u1, w1, Vec::new(), NewBlockState::Best).unwrap();
        assert_eq!(
            observed.lock().last().copied(),
            Some((u1.hash(), u1.number, base.hash(), base.number, true, Some(base.number)))
        );

        let (u2, w2) = chain.child(&store, &u1, (b"k", vec![2]), &[]);
        import(&store, &u2, w2, Vec::new(), NewBlockState::Best).unwrap();
        assert_eq!(
            observed.lock().last().copied(),
            Some((u2.hash(), u2.number, base.hash(), base.number, true, Some(base.number)))
        );

        assert_eq!(store.revert(1, false).unwrap().0, 1);
        assert_eq!(
            observed.lock().last().copied(),
            Some((u1.hash(), u1.number, base.hash(), base.number, true, Some(base.number)))
        );

        finalize(&store, &[&u1], chain.justify(&u1), Vec::new()).unwrap();
        assert_eq!(
            observed.lock().last().copied(),
            Some((u1.hash(), u1.number, u1.hash(), u1.number, true, Some(base.number)))
        );

        let before_flush = observed.lock().len();
        let lowered = base.number - 1;
        let write = store.core.db.begin_write().unwrap();
        let _ = write
            .open_table(crate::store::METADATA)
            .unwrap()
            .insert(crate::store::COMPLETE, lowered)
            .unwrap();
        store.commit_flushed(write, store.core.facts()).unwrap();
        assert_eq!(observed.lock().len(), before_flush + 1);
        assert_eq!(
            observed.lock().last().copied(),
            Some((u1.hash(), u1.number, u1.hash(), u1.number, true, Some(lowered)))
        );
    }
}
