use crate::finality::AuthoritySet;
use crate::state::FlatStorage;
use crate::store::{Committed, Finalizing, Lease, Recorder};
use crate::unfinalized::{
    BEST, Finality, FinalityDisposition, Imported, Materialized, Tree, TreeUpdate,
};
use crate::{BlockTrie, Store, StoreError, Unfinalized};
use parity_scale_codec::Encode as _;
use parking_lot::RwLock;
use redb::{ReadTransaction, ReadableDatabase as _, ReadableTable as _};
use shukuzo_core::merkle::StorageBytes;

use sc_client_api::UsageInfo;
use sc_client_api::backend::{
    self, BlockImportOperation as _, LocalBackend, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::{Block, Header};
use sp_blockchain::{Backend as _, HeaderBackend, HeaderMetadata as _};
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::H256;
use sp_core::offchain::storage::InMemOffchainStorage;
use sp_runtime::traits::BlakeTwo256;
use sp_runtime::{Justification, Justifications, OpaqueExtrinsic};
use sp_state_machine::{
    Backend as _, BackendTransaction, ChildStorageCollection, InMemoryBackend, IndexOperation,
    StorageCollection,
};
use sp_storage::well_known_keys::is_child_storage_key;
use sp_storage::{StateVersion, Storage};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

/// Counts one lookup of a file row while a reimport drops its files.
fn cleanup_lookup() {
    cfg_select! {
        test => tests::CLEANUP_LOOKUPS.with(|count| count.set(count.get() + 1)),
        _ => {}
    }
}

/// Runs the hook a test set, once a pin holds its lease and has not yet taken writing.
fn pin_leased() {
    cfg_select! {
        test => {
            if let Some(leased) = tests::PIN_LEASED.take() {
                leased();
            }
        }
        _ => {}
    }
}

/// Counts one `writing` acquisition of a pin.
fn pin_writing() {
    cfg_select! {
        test => tests::PIN_WRITINGS.set(tests::PIN_WRITINGS.get() + 1),
        _ => {}
    }
}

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
    parent: Option<BlockTrie<FlatStorage>>,
    transaction: BackendTransaction<BlakeTwo256>,
    block: Option<Submission>,
    changes: Option<(StorageCollection, ChildStorageCollection)>,
    storage: Option<Reset>,
    /// The completed reception handed to this import's preparation when the operation began.
    received: Option<(H256, Arc<crate::execution::Completed>)>,
    aux: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    finalized: Vec<(H256, Option<Justification>)>,
    head: Option<H256>,
}

impl core::fmt::Debug for BlockImportOperation {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("BlockImportOperation").field("head", &self.head).finish_non_exhaustive()
    }
}

/// The state an operation resets to: the SDK's pairs under their version, or a completed reception
/// bound to its authenticated block.
enum Reset {
    Pairs { state: Box<Storage>, version: StateVersion },
    Received(Arc<crate::execution::Completed>),
}

/// What an operation hands to the import of its block: the parent's state, the SDK's transaction
/// and logical changes, and the state the block replaces the store's with.
struct Parts<'parent> {
    parent: &'parent mut Option<BlockTrie<FlatStorage>>,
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
struct Imports<'store> {
    recording: Option<FinalizedReimport<'store>>,
    imported: Option<Imported>,
    successor: Option<crate::finality::Finalized>,
    pending: Option<(Imported, Option<Vec<u8>>)>,
    best: Option<H256>,
}

/// Later facts of a finalized block, serialized under closing and published with its SDK operation.
#[clippy::has_significant_drop]
pub(crate) struct FinalizedReimport<'store> {
    store: &'store Store,
    /// The prepared files and the appended count the operation's commit advances to, which its
    /// proofs record.
    preparation: Option<(tempfile::TempDir, Vec<crate::close::Replacement>, u32)>,
    persisted: Vec<crate::file::File>,
    header: Header,
    body: Option<(StateVersion, Vec<u8>)>,
    proofs: Vec<crate::close::gap::Proved>,
}

impl FinalizedReimport<'_> {
    /// The caller holds closing from this preparation through the commit that records it.
    pub(crate) fn prepare(&mut self, store: &Store) -> Result<(), StoreError> {
        self.preparation = None;
        let staging = store.pending()?;
        let appended = crate::close::gap::advanced_appended(store)?;
        let mut written = crate::close::gap::prepare_justifications(
            store,
            staging.path(),
            &self.proofs,
            appended,
        )?;
        if let Some((version, body)) = &self.body
            && super::blockchain::Read::new(store, store.core.files.read())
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
        self.preparation = Some((staging, written, appended));
        Ok(())
    }

    pub(crate) fn write(
        &mut self,
        store: &Store,
        transaction: &redb::WriteTransaction,
        next: &mut crate::store::Published,
    ) -> Result<(), StoreError> {
        let mut files = transaction.open_table(crate::store::FILES)?;
        if let Some((directory, written, appended)) = &mut self.preparation {
            for file in &*written {
                if !file.removed.matches(&files)? {
                    return Err(StoreError::CatalogueMismatch);
                }
            }
            let reserved = self.persisted.try_reserve(written.len());
            let Ok(()) = reserved else { return Err(StoreError::OutOfMemory) };
            for file in &*written {
                let claim = &file.record;
                let destination = store.core.directory.join(claim.file.name());
                std::fs::rename(directory.path().join(claim.file.name()), &destination)
                    .map_err(StoreError::Rename)?;
                self.persisted.push(claim.file);
            }
            if !self.persisted.is_empty() {
                crate::sync::directory(store.core.writes.sync, &store.core.directory);
                store.core.writes.directory_syncs.inc();
            }
            crate::close::gap::install(
                store,
                written,
                next,
                &mut files,
                &mut transaction.open_table(crate::store::METADATA)?,
                &mut transaction.open_table(crate::store::CATALOGUE_REVISION)?,
            )?;
            if !self.proofs.is_empty() {
                let _ = transaction
                    .open_table(crate::store::METADATA)?
                    .insert(crate::store::APPENDED, *appended)?;
            }
            crate::close::gap::appended_to_head(next, &self.proofs)?;
            if !crate::close::holds(
                &files,
                &crate::file::Kind::Chain(crate::file::Chain::Block),
                &crate::file::Range::Changes(self.header.number..=self.header.number),
            )? {
                crate::block::insert(
                    &mut transaction.open_table(crate::block::BLOCKS)?,
                    &mut transaction.open_table(crate::block::BODIES)?,
                    &self.header.hash(),
                    &self.header,
                    None,
                    self.proofs.iter().map(|proved| (GRANDPA_ENGINE_ID, proved.proof.as_slice())),
                    u64::from(*appended),
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn retire(mut self) {
        self.persisted.clear();
        if let Some((_, written, _)) = self.preparation.take() {
            for file in written {
                file.removed.retire_except(Some(&file.record.file));
            }
        }
    }
}

impl Drop for FinalizedReimport<'_> {
    fn drop(&mut self) {
        if self.persisted.is_empty() {
            return;
        }
        // Operation locals release files/writing before this owner drops. A commit error can
        // follow an applied commit, so decide ownership from the database, not publication.
        let _files_guard = self.store.core.files.write();
        let cleanup = (|| -> Result<(), StoreError> {
            let read = self.store.core.db.begin_read()?;
            let files = read.open_table(crate::store::FILES)?;
            let mut unrecorded = Vec::new();
            // reason: `write` persists the prepared files in order, and `close::replace` records
            // each at its first block, so one keyed read decides each persisted file's owner.
            for (written, _) in
                self.preparation.iter().flat_map(|(_, written, _)| written).zip(&self.persisted)
            {
                cleanup_lookup();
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
            crate::sync::directory(self.store.core.writes.sync, &self.store.core.directory);
            self.store.core.writes.directory_syncs.inc();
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

/// A storage root and the child roots its top rows must hold.
struct Roots {
    root: H256,
    children: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl BlockImportOperation {
    /// The root of `storage` under `version`, through the SDK's full storage root as
    /// `sc-client-db`'s `apply_new_state` computes it, and the child roots its top rows must hold.
    fn root(storage: &Storage, version: StateVersion) -> Result<Roots, StoreError> {
        let backend = InMemoryBackend::<BlakeTwo256>::default();
        let (root, transaction) = backend.full_storage_root(
            storage.top.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
            storage.children_default.values().map(|child| {
                (
                    &child.child_info,
                    child.data.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
                )
            }),
            version,
        );
        let backend = backend.update_backend(root, transaction);
        let mut children = BTreeMap::new();
        #[expect(
            clippy::iter_over_hash_type,
            reason = "the children are collected into a BTreeMap"
        )]
        for child in storage.children_default.values() {
            let key = child.child_info.prefixed_storage_key().into_inner();
            let value = backend
                .storage(&key)
                .map_err(|error| StoreError::from(sp_blockchain::Error::Backend(error)))?;
            if let Some(value) = value {
                let _ = children.insert(key, value);
            }
        }
        if storage
            .top
            .iter()
            .any(|(key, value)| is_child_storage_key(key) && children.get(key) != Some(value))
        {
            return Err(StoreError::from(sp_blockchain::Error::InvalidState));
        }
        Ok(Roots { root, children })
    }

    /// The root of `storage` under `version`; the state is kept for the commit, which takes its
    /// rows once.
    fn storage(&mut self, mut storage: Storage, version: StateVersion) -> Result<H256, StoreError> {
        let Roots { root, children } = Self::root(&storage, version)?;
        storage.top.extend(children);
        self.storage = Some(Reset::Pairs { state: Box::new(storage), version });
        Ok(root)
    }

    /// The handed reception's root, when the SDK client resets to exactly that state's `:code`,
    /// which it reads the target's state version from.
    fn received(
        &mut self,
        hash: &H256,
        completed: Arc<crate::execution::Completed>,
        storage: &Storage,
    ) -> Result<H256, StoreError> {
        let header = completed.header();
        let code = completed.value(None, sp_storage::well_known_keys::CODE)?;
        let only_code = storage.children_default.is_empty()
            && storage.top.len() == 1
            && storage.top.get(sp_storage::well_known_keys::CODE) == code.as_ref();
        if header.hash() != *hash || !only_code {
            return Err(StoreError::from(sp_blockchain::Error::InvalidState));
        }
        let root = header.state_root;
        self.storage = Some(Reset::Received(completed));
        Ok(root)
    }
}

impl backend::BlockImportOperation<Block> for BlockImportOperation {
    type State = BlockTrie<FlatStorage>;

    fn state(&self) -> sp_blockchain::Result<Option<&Self::State>> {
        Ok(self.parent.as_ref())
    }

    // claim(accessor-prefix): the SDK trait names this method.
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

    // claim(accessor-prefix): the SDK trait names this method.
    fn set_genesis_state(
        &mut self,
        storage: Storage,
        commit: bool,
        state_version: StateVersion,
    ) -> sp_blockchain::Result<H256> {
        let root = if commit {
            self.storage(storage, state_version)?
        } else {
            Self::root(&storage, state_version)?.root
        };
        Ok(root)
    }

    fn reset_storage(
        &mut self,
        storage: Storage,
        state_version: StateVersion,
    ) -> sp_blockchain::Result<H256> {
        let root = match self.received.take() {
            Some((hash, completed)) => self.received(&hash, completed, &storage)?,
            None => self.storage(storage, state_version)?,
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
    // claim(accessor-prefix): the SDK trait names this method.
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

/// The number of the head when it is `hash`.
fn head_number(published: &Committed, hash: &H256) -> Option<u32> {
    published
        .published
        .finalized
        .as_ref()
        .filter(|(_, head)| head == hash)
        .map(|(number, _)| *number)
}

/// The answer for a state the store cannot construct after block `number`: `sc-client-db`'s
/// `UnknownBlock` (`substrate/client/db/src/lib.rs:2541-2543`), whose message names a block in
/// the kept interval that history execution has not yet validated, whose state becomes
/// readable once validated, and any other block as `sc-client-db` names it.
fn absent(store: &Store, hash: &H256, number: u32) -> sp_blockchain::Error {
    let published = store.core.published.load_full();
    let unvalidated = number >= published.published.first_kept
        && published.published.unvalidated.as_ref().is_some_and(|range| range.contains(&number));
    let reason = if unvalidated { "not yet validated" } else { "already discarded" };
    sp_blockchain::Error::UnknownBlock(format!("State {reason} for {hash:?}"))
}

/// A held block as its rows keep it, in import order.
struct Reloaded {
    order: u64,
    hash: H256,
    header: Header,
    body: Option<Vec<u8>>,
    justifications: Option<Justifications>,
    changes: Option<(StateVersion, crate::changes::Changes)>,
}

/// One row of the import order: a block key and the position it was held at.
type OrderRow<'row> = Result<
    (redb::AccessGuard<'row, crate::block::Key>, redb::AccessGuard<'row, u64>),
    redb::StorageError,
>;

/// The tables a reload reads a block from.
struct ReloadTables<'tables> {
    blocks: &'tables redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
    bodies: &'tables redb::ReadOnlyTable<crate::block::Key, &'static [u8]>,
    change_rows: &'tables redb::ReadOnlyTable<crate::block::Key, Option<&'static [u8]>>,
}

/// The block of one import-order row, read from the changes, block and body rows its key names.
fn reload_row(
    tables: &ReloadTables<'_>,
    appended: u64,
    row: OrderRow<'_>,
) -> Result<Reloaded, StoreError> {
    let ReloadTables { blocks, bodies, change_rows } = tables;
    let (key, order) = row?;
    let key = key.value();
    let order = order.value();
    let Some(changes) = change_rows.get(key)? else { return Err(StoreError::MissingRecord) };
    let changes = changes.value();
    let Some(block) = blocks.get(key)? else { return Err(StoreError::MissingRecord) };
    let crate::block::Row { header, body, proofs, revision: _ } = block.value();
    let header: Header = shukuzo_core::scale::decode_all(header)?;
    let body = match body {
        Some(_) => {
            let Some(stored) = bodies.get(key)? else { return Err(StoreError::MissingRecord) };
            Some(Vec::from(stored.value()))
        }
        None => None,
    };
    let justifications = crate::block::justifications(proofs, appended)?;
    let changes = changes.map(crate::changes::Changes::read).transpose()?;
    Ok(Reloaded { order, hash: H256::from(key.hash), header, body, justifications, changes })
}

/// A block `finalizing` folds: with the proof, body and state version of its row that this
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

/// What `finalizing` folds: the authority set after the last block, the blocks to write, and the
/// set changes the fold enacted.
struct FinalizingFold {
    authorities: AuthoritySet,
    blocks: crate::store::Finalization,
    changes: Vec<(u64, u32)>,
}

/// `input` folded onto `authorities` as the client's GRANDPA finalized it under set `set_id` of
/// `voters`, with the set change that enacted recorded in `changes`; a block imported without
/// state or body is refused.
fn fold_input(
    authorities: &mut AuthoritySet,
    set_id: u64,
    voters: &finality_grandpa::voter_set::VoterSet<sp_consensus_grandpa::AuthorityId>,
    changes: &mut Vec<(u64, u32)>,
    input: FinalizingInput,
) -> Result<Finalizing, StoreError> {
    let block = &input.block;
    let kept = input.body.as_ref().or(block.body.as_ref());
    let (Some((held, version)), Some(_)) = (&block.state, kept) else {
        return Err(StoreError::InvalidBlock { hash: block.hash });
    };
    let previous = authorities.set_id();
    let finalized = authorities.follow(&block.header, input.proof.as_deref(), set_id, voters)?;
    if authorities.set_id() != previous {
        changes.push((previous, block.header.number));
    }
    Ok(Finalizing {
        held: Arc::clone(held),
        body: input.body.map(|body| (body, *version)),
        blob: input.blob,
        finalized,
    })
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the store's methods are kept by the file of the SDK backend that calls them"
)]
impl Store {
    /// Bootstraps the store at genesis from the SDK's pairs, the chain's first hard fork.
    fn bootstrap_genesis(
        &self,
        header: &Header,
        justification: Option<&[u8]>,
        state: Storage,
        version: StateVersion,
        aux: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<(), StoreError> {
        let mut authorities = self.authority_set();
        let headers = core::slice::from_ref(header);
        let (target, change) = crate::finality::enacted(&mut authorities, 0, |authorities| {
            authorities.advance(headers, justification)
        })?;
        let Some(target) = target else { return Err(StoreError::InvalidHardForks) };
        let _ = self.import_state(
            crate::genesis::rows(state, version).map(Ok),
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
        let floor = match (number, published.published.finalized) {
            (Some(number), _) | (None, Some((number, _))) => number,
            (None, None) => 0,
        };
        Ok((number, floor))
    }

    fn resolve(&self, hash: &H256) -> Result<Resolved, StoreError> {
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

    /// The state after block `hash`: the finalized head, or an unfinalized block over the chain
    /// below it, each block applied as its import materialized it. The head and the unfinalized blocks
    /// are captured under tree's read guard, which pairs it with the finalized publication; the
    /// lease precedes both.
    pub(crate) fn state_of(
        &self,
        hash: &H256,
    ) -> Result<Option<BlockTrie<FlatStorage>>, StoreError> {
        self.state_read(hash, None)
    }

    /// For ordinary state, reads `state_at(child.parent_hash)` in the untrusted context.
    /// The ordinary path makes no canonicality claim about either block. A best or
    /// unfinalized child may use it, and callers that require a canonical header select it first.
    /// The private predecessor is served only to the canonical finalized child at the public
    /// state floor. Body lookup is separate.
    pub fn replay_parent(
        &self,
        child: &Header,
    ) -> Result<Option<BlockTrie<FlatStorage>>, StoreError> {
        let Some(number) = child.number.checked_sub(1) else { return Ok(None) };
        let resolved = self.resolve(&child.parent_hash)?;
        self.resolved_replay(child, number, resolved)
    }

    /// Admits the execution parent against the publication captured after taking its lease.
    fn resolved_replay(
        &self,
        child: &Header,
        number: u32,
        resolved: Resolved,
    ) -> Result<Option<BlockTrie<FlatStorage>>, StoreError> {
        let hash = &child.parent_hash;
        let floor = resolved.published.published.first_kept;
        let finalized = match resolved.number {
            None if child.number == floor => resolved.published.finalized_number(hash)?,
            known => known,
        };
        if finalized != Some(number) || number >= floor {
            return self.resolved_state(resolved, hash, None);
        }
        let Resolved { lease, number: _, published, chain: _ } = resolved;
        let canonical_child = child.number == floor
            && published.finalized_number(&child.hash())? == Some(child.number);
        if canonical_child
            && published.holding(child.number).state().is_some()
            && published.holding(number).component().is_some()
            && let Some(parent) =
                super::blockchain::Read::owned(self).finalized_header(&published, number, hash)?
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

    /// [`Self::state_of`], a closed block's header read through `headers` where the caller
    /// passes one call's reader.
    fn state_read(
        &self,
        hash: &H256,
        headers: Option<&mut crate::finality::Headers<'_>>,
    ) -> Result<Option<BlockTrie<FlatStorage>>, StoreError> {
        self.resolved_state(self.resolve(hash)?, hash, headers)
    }

    fn resolved_state(
        &self,
        resolved: Resolved,
        hash: &H256,
        headers: Option<&mut crate::finality::Headers<'_>>,
    ) -> Result<Option<BlockTrie<FlatStorage>>, StoreError> {
        let Resolved { lease, number, published, chain } = resolved;
        let Some(held) = chain
            .iter()
            .map(|block| block.state.as_ref().map(|(held, _)| &**held))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let head = published.published.finalized.map(|(_, head)| head);
        // reason: a block displaced while pinned extends a finalized block below the head, whose
        // state is a historical state like any other.
        if let Some(first) = held.first()
            && head != Some(first.header.parent_hash)
        {
            let parent = first.header.parent_hash;
            drop(lease);
            return self.displaced_state(hash, &parent, headers);
        }
        self.state_above(hash, lease, number, &published, &held, headers)
    }

    /// The state after `hash`, a displaced block over the finalized block `parent`, or none once
    /// the tree has let it go. The lease at `parent` precedes the one publication that names the
    /// block's held part and the files beneath it.
    fn displaced_state(
        &self,
        hash: &H256,
        parent: &H256,
        headers: Option<&mut crate::finality::Headers<'_>>,
    ) -> Result<Option<BlockTrie<FlatStorage>>, StoreError> {
        let (lease, parent_number) = self.lease_of(parent)?;
        let Resolved { lease, number: _, published, chain } = self.resolve_held(hash, lease);
        let held: Option<Vec<_>> =
            chain.iter().map(|block| block.state.as_ref().map(|(held, _)| &**held)).collect();
        let Some(held) = held.filter(|held| !held.is_empty()) else { return Ok(None) };
        let below = self.state_above(parent, lease, parent_number, &published, &[], headers)?;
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
        headers: Option<&mut crate::finality::Headers<'_>>,
    ) -> Result<Option<BlockTrie<FlatStorage>>, StoreError> {
        if !held.is_empty() || head_number(published, hash).is_some() {
            return Ok(Some(
                self.head_state(published, crate::store::Hold::Read(lease))?
                    .held_above(held, &published.published.held)?,
            ));
        }
        let Some(number) = Self::kept(published, hash, number)? else { return Ok(None) };
        // reason: the root is the one fact the State needs from the header; a block a Block file
        // holds is read through the call's reader, and one in its open row from the row.
        let filed = match headers {
            Some(headers) => headers.header(&published.published.catalogue, number)?,
            None => None,
        };
        let state_root = match filed {
            Some(header) => header.state_root,
            None => {
                let open = super::blockchain::Read::owned(self)
                    .finalized_header(published, number, hash)?;
                match open {
                    Some(header) => header.state_root,
                    None => return Ok(None),
                }
            }
        };
        self.historical_state(hash, number, published, crate::store::Hold::Read(lease), &state_root)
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
    ) -> Result<BlockTrie<FlatStorage>, StoreError> {
        BlockTrie::new(
            crate::state::FinalizedView {
                core: Arc::clone(&self.core),
                published: Arc::clone(published),
                hold: Some(hold),
                at: Some(crate::block::Key { number, hash: hash.0 }),
                root: *state_root,
                merkle: None,
                code: None,
            },
            Arc::clone(&self.chain),
            Arc::clone(&self.nodes),
            Arc::clone(&self.runtimes),
            self.reads(|metrics| &metrics.historical),
        )
    }

    /// `key`'s top-level value in the state after block `hash`, as `Client::storage` answers it
    /// (`substrate/client/service/src/client/client.rs:1448-1458`): a finalized block's value is
    /// read as its state reads it (`FlatStorage::with_storage`), through the value cache and the flat
    /// state, with a lease on the sources and no `BlockTrie` constructed. An unfinalized block's
    /// value comes from its state.
    pub fn value(&self, hash: &H256, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        let (known, floor) = {
            let published = self.core.published.load();
            if let Some(head) = head_number(&published, hash) {
                drop(published);
                return self.head_value(hash, key, head);
            }
            Self::numbered(&published, hash)?
        };
        let initial_lease = self.core.lease(floor);
        if known.is_some() {
            let published = self.core.published.load_full();
            return self.flat_value(&published, hash, known, initial_lease, key);
        }
        let resolved = self.resolve_held(hash, initial_lease);
        if !resolved.chain.is_empty() {
            self.observe_state(hash);
            let state =
                self.resolved_state(resolved, hash, None).map_err(sp_blockchain::Error::from)?;
            if let Some(state) = state {
                return state.storage(key);
            }
            let number = self.header_metadata(*hash)?.number;
            return Err(StoreError::from(absent(self, hash, number)));
        }
        let Resolved { lease, number, published, chain: _ } = resolved;
        self.flat_value(&published, hash, number, lease, key)
    }

    /// One call's reader of this store's closed headers, which the consecutive closed blocks of
    /// a storage query share through [`crate::finality::Headers::state`].
    pub fn headers(&self) -> crate::finality::Headers<'_> {
        crate::finality::Headers::new(self)
    }

    /// The state after block `hash` as the client's `state_at` answers it, a closed block's
    /// header read through `headers`, this store's reader.
    pub(crate) fn state_through(
        &self,
        hash: &H256,
        headers: &mut crate::finality::Headers<'_>,
    ) -> Result<BlockTrie<FlatStorage>, StoreError> {
        self.observe_state(hash);
        let read = self.state_read(hash, Some(headers))?;
        if let Some(state) = read {
            return Ok(state);
        }
        let number = self.header_metadata(*hash)?.number;
        Err(StoreError::from(absent(self, hash, number)))
    }

    fn observe_state(&self, hash: &H256) {
        for states in &self.states {
            *states.lock().entry(*hash).or_insert(0) += 1;
        }
    }

    /// A cached value at the observed head needs no file lease: finalized state is immutable
    /// and a hit owns its bytes. A miss takes its lease before capturing the sources it reads.
    fn head_value(
        &self,
        hash: &H256,
        key: &[u8],
        head: u32,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let _read_guard = self.metrics.as_ref().map(|metrics| metrics.head.start_timer());
        let values = &self.core.values;
        if let Some(outcome) = values.get(&hash.0, None, key) {
            return Ok(outcome.map(|value| value.bytes));
        }
        let lease = self.core.lease(head);
        let published = self.core.published.load_full();
        let (number, merkle) = match head_number(&published, hash) {
            Some(number) => (number, Some(&published.published.merkle)),
            None => (self.kept_number(&published, hash, Some(head))?, None),
        };
        self.read_flat_value(hash, key, &published, number, merkle, lease)
    }

    fn kept_number(
        &self,
        published: &Committed,
        hash: &H256,
        number: Option<u32>,
    ) -> Result<u32, StoreError> {
        if let Some(kept) = Self::kept(published, hash, number)? {
            return Ok(kept);
        }
        let missing = self.header_metadata(*hash)?.number;
        Err(StoreError::from(absent(self, hash, missing)))
    }

    /// `key`'s value in the finalized state after `hash` under `lease`.
    fn flat_value(
        &self,
        published: &Arc<Committed>,
        hash: &H256,
        number: Option<u32>,
        lease: Lease,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let (number, merkle, reads) = match head_number(published, hash) {
            Some(head) => (
                head,
                Some(&published.published.merkle),
                self.metrics.as_ref().map(|metrics| &metrics.head),
            ),
            None => (
                self.kept_number(published, hash, number)?,
                None,
                self.metrics.as_ref().map(|metrics| &metrics.historical),
            ),
        };
        let _read_guard = reads.map(substrate_prometheus_endpoint::Histogram::start_timer);
        let values = &self.core.values;
        if let Some(outcome) = values.get(&hash.0, None, key) {
            return Ok(outcome.map(|value| value.bytes));
        }
        self.read_flat_value(hash, key, published, number, merkle, lease)
    }

    fn read_flat_value(
        &self,
        block: &H256,
        key: &[u8],
        published: &Arc<Committed>,
        number: u32,
        merkle: Option<&shukuzo_core::merkle::MerkleValues>,
        lease: Lease,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let publication = crate::state::kept::Publication::held(
            &self.core,
            Arc::clone(published),
            Some(crate::store::Hold::Read(lease)),
            number,
        )?;
        crate::state::kept::value(
            &publication,
            &self.chain.genesis_hash(),
            number,
            merkle,
            &crate::state::kept::Target { child: None, key },
            &mut shukuzo_core::memory::Charge::default(),
            &mut |outcome| {
                let cached = outcome.as_ref().map(StorageBytes::as_slice);
                self.core.values.insert(&block.0, None, key, cached.as_ref());
                Ok(outcome.map(|value| value.bytes.into_owned()))
            },
        )
    }

    /// Whether `state_of(hash)` constructs a state: unfinalized blocks need their changes and a
    /// parent in the publication's kept state intervals.
    /// reason: `Backend::have_state_at` returns `bool` (`client/api/src/backend.rs:615`), so a
    /// failed read answers that the state is not held, as `sc-client-db`'s `hint` answers it.
    fn holds_state(&self, mut hash: H256) -> bool {
        let tree = self.tree.read();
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
        if published.published.finalized.is_none() {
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
        parent: Option<&BlockTrie<FlatStorage>>,
        header: Header,
        body: Option<Vec<u8>>,
        justifications: Option<Justifications>,
        changes: Option<(StorageCollection, ChildStorageCollection)>,
        transaction: BackendTransaction<BlakeTwo256>,
    ) -> Result<(Imported, Option<crate::finality::Finalized>), StoreError> {
        let hash = header.hash();
        let mut successor = None;
        let state = match (changes, parent) {
            (Some((main, child)), Some(parent)) => {
                let (version, extrinsics) = parent.execution_version()?;
                let prepared = self.core.prepared.lock().take_if(|(prepared, handoff)| {
                    *prepared == hash
                        && matches!(
                            handoff,
                            crate::prepare::Handoff::Prepared { result: _, successor: _ }
                        )
                });
                let built = match prepared {
                    Some((_, crate::prepare::Handoff::Prepared { result, successor: proven })) => {
                        // reason: the prepared update owns the rows its root was computed over.
                        drop((transaction, main, child));
                        successor = proven;
                        // reason: the prepared execution stands in for the SDK client's, which
                        // refuses a block whose root differs from its header's as this error.
                        Materialized::from_prepared(parent, header.clone(), &hash, version, result)
                            .map_err(|error| {
                                if matches!(
                                    error,
                                    StoreError::StateRootMismatch { block: _, found: _ }
                                ) {
                                    StoreError::CallClient(Box::new(
                                        sp_blockchain::Error::InvalidStateRoot,
                                    ))
                                } else {
                                    error
                                }
                            })
                    }
                    // reason: the take above accepts only a prepared result.
                    Some((_, crate::prepare::Handoff::Received(_))) => {
                        unreachable!("a block import took a received state")
                    }
                    None => {
                        drop(transaction);
                        let unfinalized = Unfinalized::new(
                            header.clone(),
                            main,
                            child,
                            version,
                            crate::Parents::seeded(*self.hasher()),
                        );
                        Materialized::new(parent, unfinalized)
                    }
                };
                Some((Arc::new(self.admitted(header.number, built)?), extrinsics))
            }
            (Some(_), None) => {
                return Err(StoreError::InvalidBlock { hash });
            }
            (None, _) => None,
        };
        Ok((
            Imported { header, hash, body: body.map(Arc::new), justifications, state, order: 0 },
            successor,
        ))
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
        let tables = ReloadTables { blocks, bodies, change_rows };
        let ordered = orders.iter()?.map(|row| reload_row(&tables, appended, row));
        let rows = ordered;
        let best = read.open_table(BEST)?.get(())?.map(|best| best.value());
        let mut tree = Tree::new(
            crate::unfinalized::leaves(read)?,
            best.map(H256::from).as_ref(),
            *self.hasher(),
        );
        tree.share_lowest(Arc::clone(&self.lowest_pin));
        // reason: validation loads the pin floor with Acquire; the Release store pairs with those
        // loads, and the floor is the only value the readers take from this reset.
        self.lowest_pin.store(u64::MAX, core::sync::atomic::Ordering::Release);
        *self.tree.write() = tree;
        // reason: the row key orders parents before children; each entry keeps its import order.
        for row in rows {
            let row = row?;
            let Reloaded { order, hash, header, body, justifications, changes } = row;
            let state = match changes {
                Some((version, changes)) => {
                    let parent = self.state_of(&header.parent_hash)?;
                    let Some(parent) = parent else { return Err(StoreError::MissingRecord) };
                    let materialized = Materialized::reloaded(&parent, header.clone(), &changes)
                        .map_err(|error| super::unsupported::refusal(header.number, error))?;
                    let held = &self.core.published.load_full().published.held;
                    let Some(held) = held.commit(&header.parent_hash, &hash, &materialized.changes)
                    else {
                        return Err(StoreError::MissingRecord);
                    };
                    self.core.install_held(held)?;
                    Some((Arc::new(materialized), version))
                }
                None => None,
            };
            {
                self.tree.write().insert(Arc::new(Imported {
                    header,
                    hash,
                    body: body.map(Arc::new),
                    justifications,
                    state,
                    order,
                }));
            }
        }
        Ok(())
    }

    /// Commits `aux` and the update `plan` makes from the unfinalized blocks and the finalized head in
    /// one transaction, then applies the update to the unfinalized blocks; with `recording`, the
    /// transaction also records the finalized reimport it prepares under the closing slot.
    pub(crate) fn write_held(
        &self,
        aux: &[(Vec<u8>, Option<Vec<u8>>)],
        mut recording: Option<FinalizedReimport<'_>>,
        plan: impl FnOnce(&Tree, Option<(u32, H256)>) -> Result<TreeUpdate, StoreError>,
    ) -> Result<(), StoreError> {
        let _closing_guard = recording.as_ref().map(|_| self.closing.lock());
        if let Some(recording) = &mut recording {
            recording.prepare(self)?;
        }
        let _files_guard = recording.as_ref().map(|_| self.core.files.write());
        let writing = self.core.writing.lock();
        let head = self
            .core
            .published
            .load()
            .published
            .authorities
            .head()
            .map(|head| (head.header().number, head.hash()));
        let tree = self.tree.read();
        // reason: a store not yet bootstrapped holds the client's genesis as its finalized head.
        let head = match (head, tree.genesis()) {
            (Some(head), _) => Some(head),
            (None, true) => Some((0, self.chain().genesis_hash())),
            (None, false) => None,
        };
        let planned = plan(&tree, head);
        // reason: the refusal at the bound is where the held blocks start to wait for a proof.
        let limit = if matches!(planned, Err(StoreError::TooManyUnfinalizedBlocks)) {
            Some(crate::store::Limit::Blocks)
        } else if matches!(planned, Err(StoreError::TooManyIndexNodes)) {
            Some(crate::store::Limit::IndexNodes)
        } else {
            None
        };
        if let (Some(limit), Some((number, hash))) = (limit, head) {
            let best = self.info_in(&tree, &self.core.published.load()).best_number;
            self.holding.refused(&(hash, number), best, limit);
        }
        let mut update = planned?;
        drop(tree);
        let write = self.core.db.begin_write()?;
        let next = match recording.as_mut() {
            Some(recording) => {
                let mut next = self.core.facts();
                recording.write(self, &write, &mut next)?;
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
        let (mut next, durability) = match next {
            Some(next) => (next, crate::store::Durability::Flushed),
            None => (self.core.facts(), crate::store::Durability::Unflushed),
        };
        if let Some(block) = update.extending_state() {
            next.held = block.committed(&next.held);
        }
        let committed = self.core.commit(write, next, durability)?;
        self.install_tree(update, committed, None);
        if let Some(recording) = recording {
            recording.retire();
        }
        self.progress.notify();
        parking_lot::MutexGuard::unlock_fair(writing);
        Ok(())
    }

    /// The unfinalized blocks `marks` finalize, in order, then `pending`, the operation's own block
    /// imported final, each folded onto the authority set as the client's GRANDPA finalized it:
    /// `commit_operation` proved each extends the last, and a block the store does not hold
    /// with its state and body, which it keeps for every finalized block, is refused.
    fn finalizing(
        &self,
        disposition: FinalityDisposition,
        last: FinalizingInput,
        prefix: Vec<FinalizingInput>,
    ) -> Result<FinalizingFold, StoreError> {
        let mut authorities = self.authority_set();
        // reason: a forced change is already persisted at import, whereas this operation's
        // standard-change writes describe the set after its finalizing set.
        let (set_id, voters) = self.grandpa_set()?;
        let mut changes = Vec::new();
        let mut folded = Vec::with_capacity(prefix.len());
        for input in prefix {
            folded.push(fold_input(&mut authorities, set_id, &voters, &mut changes, input)?);
        }
        let last = fold_input(&mut authorities, set_id, &voters, &mut changes, last)?;
        Ok(FinalizingFold {
            authorities,
            blocks: crate::store::Finalization { disposition, last, prefix: folded },
            changes,
        })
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
        let mut imports =
            Imports { recording: None, imported: None, successor: None, pending: None, best: head };
        if let Some(submission) = block {
            self.import_block(
                submission,
                Parts { parent: &mut parent, transaction, changes, storage },
                &mut aux,
                &mut imports,
            )?;
        }
        let Imports { recording, imported, successor, pending, best } = imports;
        let (mut chain, disposition) = self.finalizing_chain(finalized, pending)?;
        if let Some(last) = chain.pop() {
            let FinalizingFold { authorities, blocks, changes: enacted } =
                self.finalizing(disposition, last, chain)?;
            // reason: commit refuses a block ending a file range while the one before it awaits
            // closing, so the operation waits for the node's closing task to close it, or ends
            // with that task's failure. It waits
            // holding only the import lock, which neither closing nor any writer queued for the
            // closing slot takes, so the order import, closing, files has no exception.
            if core::iter::once(&blocks.last)
                .chain(blocks.prefix.iter())
                .any(|step| self.chain.is_file_range_end(step.finalized.header().number))
            {
                self.until_closing(|| Ok(self.unclosed()?.is_none()))?;
            }
            self.write_blocks(
                &blocks,
                &aux,
                imported,
                best.as_ref(),
                crate::store::AuthorityRecords {
                    authorities,
                    step: crate::store::Step::Client,
                    recorded: &enacted,
                },
                recording,
            )?;
        } else {
            self.write_held(&aux, recording, |unfinalized, finalized_head| {
                match (imported, successor) {
                    (Some(child), Some(target)) => {
                        self.admit_successor(unfinalized, finalized_head.as_ref(), child, &target)
                    }
                    (child, None) => unfinalized.update(
                        child,
                        Finality::None,
                        best.as_ref(),
                        finalized_head.as_ref().map(|(_, hash)| hash),
                    ),
                    (None, Some(_)) => Err(StoreError::InvalidHeaderPath),
                }
            })?;
        }
        Ok(())
    }

    /// Rechecks the proof at the head the commit lock protects. The ordinary GRANDPA import
    /// still owns finality and its auxiliary writes after this transaction admits the child.
    fn admit_successor(
        &self,
        tree: &Tree,
        head: Option<&(u32, H256)>,
        block: Imported,
        target: &crate::finality::Finalized,
    ) -> Result<TreeUpdate, StoreError> {
        let Some(&(number, hash)) = head else { return Err(StoreError::InvalidHeaderPath) };
        let waiting = self.holding.watch();
        let awaiting = matches!(waiting.borrow().as_ref(), Some(crate::ImportHold::Limit(held))
            if held.awaiting == crate::Awaiting::Proof && held.finalized == (hash, number));
        if !awaiting
            || block.header.parent_hash != hash
            || number.checked_add(1) != Some(block.header.number)
            || block.hash != target.hash()
        {
            return Err(StoreError::InvalidHeaderPath);
        }
        let Some(proof) = target.justification() else {
            return Err(StoreError::MissingJustification { block: block.header.number });
        };
        let verified =
            self.authority_set().advance(core::slice::from_ref(&block.header), Some(proof))?;
        if verified.as_ref().is_none_or(|child| child.hash() != block.hash) {
            return Err(StoreError::InvalidHeaderPath);
        }
        tree.proven_successor(block, proof)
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
            Some(Reset::Received(_)) => {
                return Err(StoreError::UnexpectedState);
            }
            Some(Reset::Pairs { state, version }) if self.chain().first_hard_fork().1 == 0 => {
                self.bootstrap_genesis(header, justification, *state, version, aux)?;
            }
            // reason: finality is trusted from the first hard fork, so a store whose
            // first hard fork is later bootstraps there; until then it answers the
            // chain's genesis as finalized without state, and the SDK client writes it
            // again at each start, as it does while no state is committed.
            // This in-memory fallback has no committed head change to publish.
            _ => self.tree.write().hold_genesis(hash, header),
        }
        Ok(())
    }

    /// Imports a block whose state replaces the store's: the received state of a sync or the
    /// pairs of a hard fork, finalized at the block, then closes its snapshot.
    fn import_received_state(
        &self,
        header: &Header,
        hash: &H256,
        body: Option<&[u8]>,
        justification: Option<&[u8]>,
        reset: Reset,
        aux: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<(), StoreError> {
        if let Reset::Received(completed) = &reset
            && completed.header().hash() != *hash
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
        let rows: Box<dyn Iterator<Item = Result<crate::Row, StoreError>>> = match reset {
            Reset::Pairs { state, version } => {
                Box::new(crate::genesis::rows(*state, version).map(Ok))
            }
            Reset::Received(received) => {
                completed = received;
                Box::new(completed.rows()?)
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
        let warped = self
            .warp
            .lock()
            .take()
            .filter(|warped| warped.authorities.head().is_some_and(|tip| tip.hash() == *hash));
        match warped {
            Some(crate::store::Warped { authorities, history: kept }) => {
                let Some(target) = authorities.head().cloned() else {
                    return Err(StoreError::InvalidBlock { hash: *hash });
                };
                let policy = self.chain().authority_set().with_hasher(*self.hasher());
                let verified = AuthoritySet::from_warp(&policy, authorities);
                Ok(VerifiedImport { kept, target, authorities: verified, change: None })
            }
            None => {
                let mut authorities = self.authority_set();
                let headers = core::slice::from_ref(header);
                let (target, change) =
                    crate::finality::enacted(&mut authorities, header.number, |authorities| {
                        authorities.advance(headers, justification)
                    })?;
                let Some(target) = target else {
                    return Err(StoreError::InvalidBlock { hash: *hash });
                };
                let kept = crate::store::WarpHistory::default();
                Ok(VerifiedImport { kept, target, authorities, change })
            }
        }
    }

    /// Imports an operation's block: genesis bootstraps or is held, a block over replacing state
    /// imports that state, a finalized block imported again records its facts in place, and any
    /// other block is held with its parent's state.
    fn import_block<'store>(
        &'store self,
        submission: Submission,
        parts: Parts<'_>,
        aux: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
        imports: &mut Imports<'store>,
    ) -> Result<(), StoreError> {
        let Parts { parent, mut transaction, changes, storage } = parts;
        let Submission { header, body, justifications, leaf } = submission;
        let hash = header.hash();
        let justification = justifications
            .as_ref()
            .and_then(|justifications| justifications.get(GRANDPA_ENGINE_ID))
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
                imports.best = imports.best.or(Some(hash));
            }
        } else {
            let has_successor = matches!(
                self.core.prepared.lock().as_ref(),
                Some((prepared, crate::prepare::Handoff::Prepared { result: _, successor: Some(_) }))
                    if *prepared == hash
            );
            if !leaf.is_final() && !has_successor {
                self.held_admission()?;
            }
            let (admitted, successor) =
                self.hold(parent.as_ref(), header, body, justifications, changes, transaction)?;
            drop(parent.take());
            // reason: a marked head wins over the block's own leaf state, as
            // `sc-client-db` sets it (`lib.rs:1815-1839`).
            if leaf.is_final() || leaf.is_best() {
                imports.best = imports.best.or(Some(hash));
            }
            if leaf.is_final() {
                imports.pending = Some((admitted, justification));
            } else {
                imports.imported = Some(admitted);
                imports.successor = successor;
            }
        }
        Ok(())
    }

    /// Whether the block `hash` at `number` is one the store already finalized, as its
    /// `KEY_LOOKUP` row records.
    fn is_closed_import(&self, number: u32, hash: &H256) -> Result<bool, StoreError> {
        let published = self.core.published.load();
        if published.published.finalized.is_none_or(|(finalized, _)| number > finalized) {
            return Ok(false);
        }
        let found = published.key_lookup()?.get(hash.0)?.map(|found| found.value());
        Ok(found == Some(number))
    }

    /// The finalizing inputs of an operation: each block its marks finalize, then the block it
    /// imported final, and how the last of them disposes of the tree's held block.
    fn finalizing_chain(
        &self,
        finalized: Vec<(H256, Option<Justification>)>,
        pending: Option<(Imported, Option<Vec<u8>>)>,
    ) -> Result<(Vec<FinalizingInput>, FinalityDisposition), StoreError> {
        let mut chain = Vec::with_capacity(finalized.len() + usize::from(pending.is_some()));
        let tree = self.tree.read();
        for (hash, justification) in finalized {
            let Some(held) = tree.unfinalized(&hash).cloned() else {
                return Err(StoreError::InvalidBlock { hash });
            };
            let proof = match justification {
                Some((GRANDPA_ENGINE_ID, proof)) => Some(proof),
                Some((_, _)) => {
                    return Err(StoreError::UnsupportedJustification);
                }
                None => None,
            };
            chain.push(FinalizingInput { block: held, proof, body: None, blob: None });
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
        drop(tree);
        Ok((chain, disposition))
    }

    /// Prepares later facts under closing without changing any logical row or catalogue entry.
    /// A closed range may be rewritten; stalled I/O has no finite bound.
    fn prepare_finalized_reimport(
        &self,
        header: Header,
        body: Option<Vec<u8>>,
        justifications: Option<&Justifications>,
    ) -> Result<FinalizedReimport<'_>, StoreError> {
        // SDK db/lib.rs:1924-1944 prunes bodies below its finalized window. Refuse their
        // re-supply: a pruned range has no future closing that could retire an open body row.
        if body.is_some() {
            let published = self.core.published.load_full();
            // reason: before the store's first finalized head pruning has removed nothing.
            if let Some((head, _)) = published.published.finalized
                && !crate::availability::holds_body(self, header.number, head)
            {
                return Err(StoreError::MissingHistory { block: header.number });
            }
        }
        let hash = header.hash();
        let body = body
            .map(|body| {
                crate::store::gap::opaque_version(&header, &body, StateVersion::V0)
                    .map(|version| (version, body))
            })
            .transpose()?;
        let kept = self.justifications(hash)?;
        let mut proofs = Vec::new();
        for (engine, proof) in justifications.into_iter().flat_map(Justifications::iter) {
            if *engine != GRANDPA_ENGINE_ID {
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
        Ok(FinalizedReimport {
            store: self,
            preparation: None,
            persisted: Vec::new(),
            header,
            body,
            proofs,
        })
    }

    /// Closes the snapshot of the state an operation imported, before the operation returns, so no
    /// closing of it runs beside the block import that follows a state import. The first history
    /// point's snapshot, which the finality of the block after an imported state makes due, is the
    /// node's closing thread's, as every file range is: it is written from one database snapshot
    /// beside import and recorded in one transaction, so no finality operation holds the import
    /// lock while a whole state is written.
    fn close_snapshots(&self) -> Result<(), StoreError> {
        let _closing_guard = self.closing.lock();
        while matches!(
            crate::close::boundary(&self.core.db.begin_read()?, self.chain.blocks_per_file())?,
            Some(crate::file::Range::Snapshot(_))
        ) {
            let _ = crate::close::close(self, &self.closing_pool)?;
        }
        Ok(())
    }
}

impl backend::Backend<Block> for Store {
    type BlockImportOperation = BlockImportOperation;
    type Blockchain = Self;
    type State = BlockTrie<FlatStorage>;
    type OffchainStorage = InMemOffchainStorage;

    fn begin_operation(&self) -> sp_blockchain::Result<BlockImportOperation> {
        // reason: `Backend::begin_operation` returns an empty operation, as `sc-client-db`'s,
        // naming the reception its import's preparation handed over, which `reset_storage` reads.
        let received = match &*self.core.prepared.lock() {
            Some((hash, crate::prepare::Handoff::Received(completed))) => {
                Some((*hash, Arc::clone(completed)))
            }
            Some((_, crate::prepare::Handoff::Prepared { result: _, successor: _ })) | None => None,
        };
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
        if engine == GRANDPA_ENGINE_ID && self.justifications(hash)?.is_some() {
            return Err(sp_blockchain::Error::BadJustification(String::from(
                "Duplicate consensus engine ID",
            )));
        }
        if engine != GRANDPA_ENGINE_ID {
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
        // reason: the lease precedes writing, which orders the pin floor against VALIDATED
        // writers. Writing holds the publication and the tree's finalized blocks still while the
        // pin resolves, so a block finality moves below the head meanwhile is checked as the
        // historical block it has become.
        let (lease, known) = self.lease_of(&hash)?;
        pin_leased();
        pin_writing();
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
    ) -> sp_blockchain::Result<BlockTrie<FlatStorage>> {
        self.observe_state(&hash);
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
        let number = self.header_metadata(hash)?.number;
        Err(absent(self, &hash, number))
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
        let info = self.info();
        let revertible = info.best_number - info.finalized_number;
        if revert_finalized && n > revertible {
            return Err(sp_blockchain::Error::from(StoreError::InvalidBlock {
                hash: info.finalized_hash,
            }));
        }
        let mut reverted = 0;
        self.write_held(&[], None, |tree, head| {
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
            return Err(sp_blockchain::Error::UnknownBlock(format!(
                "State already discarded for {hash:?}"
            )));
        }
        self.write_held(&[], None, |tree, _| {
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

    // claim(accessor-prefix): the SDK trait names this method.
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
    mod backlog;
    mod held_blocks;
    mod held_nodes;
    mod held_pages;
    mod released;
    mod transactions;
    mod values;

    const BLOCKS_PER_FILE: u32 = 32;

    pub(crate) use counters::{CLEANUP_LOOKUPS, PIN_LEASED, PIN_WRITINGS};

    mod counters {
        thread_local! {
            /// The `writing` acquisitions SDK pins on this thread made.
            #[expect(clippy::disallowed_types, reason = "one thread counts its own acquisitions")]
            pub static PIN_WRITINGS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
            /// Runs once when an SDK pin on this thread holds its lease and has not yet taken writing.
            #[expect(clippy::disallowed_types, reason = "the pinning thread takes the hook once")]
            pub static PIN_LEASED: core::cell::Cell<Option<Box<dyn FnOnce()>>> = const { core::cell::Cell::new(None) };
            /// The lookups a dropped reimport made on this thread.
            #[expect(clippy::disallowed_types, reason = "one thread counts its own lookups")]
            pub static CLEANUP_LOOKUPS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
        }
    }

    use super::*;
    use crate::chain::tests::{chain, executor};
    use crate::pruning::Pruning;
    use crate::state::backend::tests::{choice, value};
    use crate::store::drain::tests::{History, drain_frozen};
    use core::num::NonZeroU32;
    use core::sync::atomic::{AtomicBool, Ordering};
    use core::time::Duration;
    use rayon::ThreadPoolBuilder;
    // claim(imports): the file's own import of this module does not carry the name, which only the tests use.
    use sc_client_api::backend::Backend;
    use sc_consensus_grandpa::AuthoritySetHardFork;
    use shukuzo_core::merkle;
    use shukuzo_test_support::justification::justification;
    // claim(imports): the file's own import of this module does not carry the trait, which only the tests use.
    use sp_core::Pair as _;
    // claim(imports): the file's own import of this module does not carry the trait, which only the tests use.
    use sp_runtime::traits::Hash as _;
    use sp_state_machine::backend::AsTrieBackend as _;
    // claim(imports): the file's own import of this module does not carry the name, which only the tests use.
    use sp_storage::ChildInfo;
    // claim(imports): the file's own import of this module does not carry these names, which only the tests use.
    use sp_storage::well_known_keys::{CODE, DEFAULT_CHILD_STORAGE_KEY_PREFIX, HEAP_PAGES};
    // claim(imports): the file's own import of this module does not carry the name, which only the tests use.
    use std::collections::BTreeSet;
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
        assert!(!committed.published.window.as_ref().unwrap().contains(&header.number));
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

    /// A pin takes `writing` once, so it waits out at most one commit: at a historical block, at
    /// the head and at a block whose state the store no longer holds.
    #[test]
    fn pin_takes_writing_once() {
        let (_directory, _chain, store, headers) = finalized_chain(Some(2), 5);
        store.record_first_kept_test(headers[4].number).unwrap();
        let held = |header: &Header| store.have_state_at(header.hash(), header.number);
        let (head, historical, pruned) = (&headers[5], &headers[4], &headers[1]);
        assert!(held(historical) && !held(pruned), "the window holds the block below the head");
        for header in [historical, head, pruned] {
            let held = held(header);
            PIN_WRITINGS.set(0);
            assert_eq!(store.pin_block(header.hash()).is_ok(), held, "block {}", header.number);
            assert_eq!(PIN_WRITINGS.get(), 1, "block {}", header.number);
            if held {
                store.unpin_block(header.hash());
            }
        }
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
            PIN_LEASED.set(Some(Box::new(move || {
                if unfinalized {
                    let last = headers.last().unwrap();
                    finalize(&extending, &[last], finalizing.justify(last), Vec::new()).unwrap();
                }
                extend(&finalizing, &extending, &mut headers, 4);
            })));
            let case =
                format!("block {} unfinalized {unfinalized} pruning {pruning:?}", pinned.number);
            if let Err(error) = store.pin_block(pinned.hash()) {
                panic!("{case}: {error}");
            }
            assert!(
                store.core.published.load().published.finalized.unwrap().0 > pinned.number,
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
        let pins = store.core.pins.lock();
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

    /// A block and `b"k"`'s value in its state.
    type ValueRead = (H256, Vec<u8>);

    /// A drained block and the head over three finalized blocks, and `b"k"`'s value at each.
    fn value_reads() -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, [ValueRead; 2]) {
        let (directory, _, store, headers) = finalized_chain(None, 3);
        crate::store::tests::drain(&store);
        let reads = [&headers[1], &headers[3]].map(|header| {
            (
                header.hash(),
                store
                    .state_at(header.hash(), TrieCacheContext::Untrusted)
                    .unwrap()
                    .storage(b"k")
                    .unwrap()
                    .unwrap(),
            )
        });
        (directory, store, reads)
    }

    /// A value read at a drained block and at the head answers the state's value with no `BlockTrie`
    /// constructed and no code identity read.
    #[test]
    fn a_value_read_constructs_no_state() {
        let (_directory, store, reads) = value_reads();
        for (hash, expected) in reads {
            let states = store.states(&hash);
            crate::code::history::tests::IDENTITY_READS.set(0);
            assert_eq!(store.value(&hash, b"k").unwrap(), Some(expected));
            assert_eq!(store.value(&hash, b"absent").unwrap(), None);
            assert_eq!(
                (store.states(&hash) - states, crate::code::history::tests::IDENTITY_READS.get()),
                (0, 0)
            );
        }
    }

    /// A value read answers an unfinalized block's state, and refuses an unknown block and a pruned
    /// state with the error `state_at` refuses them with.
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

    /// Refused state and value reads choose the same error from the published
    /// requested bound, without calculating a window for each read.
    #[test]
    fn refused_state_reads_calculate_no_window() {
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
            crate::prune::tests::FIRST_CALLS.set(0);
            let state =
                store.state_at(hash, TrieCacheContext::Untrusted).err().unwrap().to_string();
            let value =
                sp_blockchain::Error::from(store.value(&hash, b"k").unwrap_err()).to_string();
            let held = store.have_state_at(hash, block.number);
            let calculations = crate::prune::tests::FIRST_CALLS.replace(0);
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
            assert_eq!(calculations, 0, "block {}", block.number);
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
        let budget = Arc::new(shukuzo_core::memory::Budget::new(64 << 20).unwrap());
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
        let path = store.core.directory.join("store.redb");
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
                .mark_finalized(header.hash(), Some((GRANDPA_ENGINE_ID, justification)))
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
            answered.send((finalized, published.published.finalized)).unwrap();
        });
        let entered = entering.recv_timeout(Duration::from_secs(5));
        let committed = finalize(&store, &[&header], signed.justify(&header), Vec::new());
        resume.send(()).unwrap();
        committed.unwrap();
        entered.unwrap();
        let (finalized, published) = answer.recv_timeout(Duration::from_secs(5)).unwrap();
        let parent = &signed.headers[0];
        assert_eq!(published, Some((parent.number, parent.hash())));
        assert_eq!(finalized, (parent.number, parent.hash().0));
        assert_eq!(
            store.core.published.load().published.finalized,
            Some((header.number, header.hash()))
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
            let _lock = preparing.lock();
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
            let _published = prepared.map(|result| preparing.publish(&header.hash(), result));
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
            operation.update_db_storage(transaction).unwrap();
            operation.update_storage(main, children).unwrap();
            operation.update_transaction_index(transaction_index).unwrap();
            operation
                .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
                .unwrap();
            let updates = store.root_updates();
            let result = store.commit_operation(operation);
            assert_eq!(store.root_updates() - updates, u64::from(!prepared_input));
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

    #[test]
    fn held_captures_do_not_materialize_merkle_inventories() {
        let signed = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = signed.open(directory.path(), None);
        let mut parent = signed.headers[0].clone();
        let mut captured = Vec::new();
        crate::state::tests::MERKLE_VIEWS.with(|views| views.set(0));
        for index in 0..crate::unfinalized::UNFINALIZED_BLOCKS {
            let (header, changes) = signed.child(
                &store,
                &parent,
                (b"written", (index as u32).to_le_bytes().to_vec()),
                &[],
            );
            import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
            captured.push(store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap());
            parent = header;
        }
        for (index, state) in captured.iter().enumerate() {
            assert_eq!(
                state.storage(b"written").unwrap(),
                Some((index as u32).to_le_bytes().to_vec())
            );
        }
        crate::state::tests::MERKLE_VIEWS.with(|views| {
            assert_eq!(views.get(), 0, "held imports and captures must keep deltas only")
        });
        assert_eq!(captured.last().unwrap().merkle().unwrap().root(), parent.state_root);
    }

    #[test]
    fn import_root_handoff_is_owned_across_concurrent_rpc() {
        root_handoff(false);
    }

    /// SDK execution and storage-change extraction can request the same root twice.
    #[test]
    fn repeated_sdk_root_requests_share_one_update() {
        root_handoff(true);
    }

    #[expect(clippy::disallowed_methods, reason = "the test owns and joins its RPC thread")]
    fn root_handoff(repeated: bool) {
        let chain = Signed::bootstrapped(vec![(None, vec![(b"key".to_vec(), Some(vec![1; 64]))])]);
        let mut counts = Vec::new();
        for rpc in [false, true] {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let parent = chain.headers[0].hash();
            let preparing = crate::prepare::Backend::new(Arc::clone(&store));
            let _lock = preparing.lock();
            let scope = preparing.scope();
            let state = preparing.state_at(parent, TrieCacheContext::Untrusted).unwrap();
            let delta = vec![(b"key".to_vec(), Some(vec![2; 64]))];
            let before = store.core.root_updates[0].load(Ordering::Relaxed);
            let (root, transaction) = state.full_storage_root(
                delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
                StateVersion::V1,
            );
            if repeated {
                let (again, mut records) = state.full_storage_root(
                    delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
                    StateVersion::V1,
                );
                let mut original = transaction.clone();
                assert_eq!(again, root);
                assert_eq!(records.drain(), original.drain());
            }
            if rpc {
                let entered = Arc::new(std::sync::Barrier::new(2));
                let complete = Arc::clone(&entered);
                let other = Arc::clone(&store);
                let rpc = std::thread::spawn(move || {
                    let state = other.state_at(parent, TrieCacheContext::Untrusted).unwrap();
                    let _ = complete.wait();
                    let _ =
                        state.full_storage_root(
                            [(b"rpc".as_slice(), Some(b"other".as_slice()))].into_iter(),
                            core::iter::empty::<(
                                &ChildInfo,
                                core::iter::Empty<(&[u8], Option<&[u8]>)>,
                            )>(),
                            StateVersion::V1,
                        );
                    let _ = complete.wait();
                });
                let _ = entered.wait();
                let _ = entered.wait();
                rpc.join().unwrap();
            }
            let header = Header {
                number: chain.headers[0].number + 1,
                parent_hash: parent,
                state_root: root,
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                digest: Default::default(),
            };
            let result = scope.finish().unwrap();
            let _published = preparing.publish(&header.hash(), result);
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, parent).unwrap();
            operation.update_db_storage(transaction).unwrap();
            operation.update_storage(delta, Vec::new()).unwrap();
            operation
                .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
                .unwrap();
            store.commit_operation(operation).unwrap();
            assert_eq!(store.info().best_hash, header.hash());
            counts.push((rpc, store.core.root_updates[0].load(Ordering::Relaxed) - before));
        }
        assert_eq!(
            counts,
            vec![(false, 1), (true, 2)],
            "one checked block update, plus the independent RPC update"
        );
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
        state: InMemoryBackend<BlakeTwo256>,
    }

    impl Signed {
        pub(crate) fn new() -> Self {
            static SIGNED: std::sync::LazyLock<Signed> =
                std::sync::LazyLock::new(|| Signed::bootstrapped(Vec::new()));
            SIGNED.clone()
        }

        /// The chain whose bootstrap state holds `:code` and `writes`.
        pub(crate) fn bootstrapped(writes: Vec<(Option<ChildInfo>, StorageCollection)>) -> Self {
            let mut state = sp_state_machine::new_in_mem::<BlakeTwo256>();
            state.insert(
                core::iter::once((
                    None,
                    vec![(
                        CODE.to_vec(),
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
                number: crate::store::SEGMENT_BLOCKS - 3,
                parent_hash: H256::zero(),
                state_root: *state.root(),
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                digest: Default::default(),
            };
            Self {
                blocks_per_file: crate::store::SEGMENT_BLOCKS,
                key: sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]),
                headers: vec![header],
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

        /// The chain whose authority set starts at the first block.
        pub(crate) fn chain(&self) -> crate::chain::Request {
            crate::chain::tests::chain_with_blocks_per_file(
                &[AuthoritySetHardFork {
                    set_id: 0,
                    block: (self.headers[0].hash(), self.headers[0].number),
                    authorities: vec![(self.key.public(), 1)],
                    last_finalized: None,
                }],
                self.blocks_per_file,
            )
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
            self.reopen_within(path, pruning, 64 << 20)
        }

        /// Opens an archive store within a cache budget of `cache_bytes` and bootstraps it at
        /// the first block.
        pub(crate) fn open_within(&self, path: &Path, cache_bytes: u64) -> Arc<Store> {
            let store =
                self.reopen_within(path, Pruning { states: None, blocks: None }, cache_bytes);
            self.bootstrap(&store);
            store
        }

        fn reopen_within(&self, path: &Path, pruning: Pruning, cache_bytes: u64) -> Arc<Store> {
            Store::open(
                path,
                self.chain(),
                Vec::new(),
                Some(pruning),
                Self::resources(cache_bytes, crate::SeedableRandomState::fixed()),
                None,
                &crate::testing::RANDOMNESS,
            )
            .unwrap()
        }

        fn resources(cache_bytes: u64, hasher: crate::SeedableRandomState) -> crate::Resources {
            crate::Resources {
                hasher,
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets { cache_bytes },
            }
        }

        fn reopen_seeded(&self, path: &Path, hasher: crate::SeedableRandomState) -> Arc<Store> {
            Store::open_existing(path, self.chain(), Vec::new(), Self::resources(64 << 20, hasher))
                .unwrap()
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
                        .strip_prefix(DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                        .map(ChildInfo::new_default)
                })
                .collect();
            let rows = shukuzo_test_support::rows!(crate, &self.state, &children, StateVersion::V1);
            let _import = store.import_lock().write();
            let _ = store.bootstrap(rows.into_iter(), &finalized, None)?;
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
            let state =
                Backend::state_at(store, parent.hash(), TrieCacheContext::Untrusted).unwrap();
            let root = state
                .storage_root(
                    changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    StateVersion::V1,
                )
                .0;
            let header = Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                state_root: root,
                extrinsics_root: BlakeTwo256::ordered_trie_root(
                    body.iter().map(parity_scale_codec::Encode::encode).collect(),
                    StateVersion::V0,
                ),
                digest: Default::default(),
            };
            (header, changes)
        }

        /// A GRANDPA justification of `header` by the chain's authority.
        pub(crate) fn justify(&self, header: &Header) -> Vec<u8> {
            justification(header, core::slice::from_ref(&self.key), 1, 0).encode()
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
                    let _ = store
                        .commit(
                            crate::Candidate {
                                changes: Unfinalized::new(
                                    header.clone(),
                                    Vec::new(),
                                    Vec::new(),
                                    StateVersion::V1,
                                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                                ),
                                body: shukuzo_test_support::history::empty_body(),
                                version: StateVersion::V0,
                            },
                            &finalized,
                        )
                        .unwrap();
                }
                store.close_all().unwrap();
                parent = header;
            }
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
        operation.mark_finalized(last.hash(), Some((GRANDPA_ENGINE_ID, justification)))?;
        operation.insert_aux(aux)?;
        Ok(store.commit_operation(operation)?)
    }

    #[test]
    fn import_batches_flush_once_unless_finality_already_flushed() {
        for blocks in [1u32, 128] {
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

    fn value_shards(store: &Store) -> Vec<usize> {
        (0..64_u32).map(|key| store.core.values.shard_for(None, &key.to_le_bytes())).collect()
    }

    #[test]
    fn stores_reopened_with_the_same_state_choose_the_same_value_shards() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        drop(chain.open(directory.path(), None));
        let store = chain.reopen_seeded(directory.path(), crate::SeedableRandomState::fixed());
        let first = value_shards(&store);
        drop(store);
        let store = chain.reopen_seeded(directory.path(), crate::SeedableRandomState::fixed());
        assert_eq!(value_shards(&store), first);
    }

    #[test]
    fn stores_opened_with_different_states_can_choose_different_shards() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        drop(chain.open(directory.path(), None));
        let store = chain.reopen_seeded(directory.path(), crate::SeedableRandomState::fixed());
        let first = value_shards(&store);
        drop(store);
        let hasher = crate::SeedableRandomState::with_seed(7, foldhash::SharedSeed::global_fixed());
        let store = chain.reopen_seeded(directory.path(), hasher);
        assert_ne!(value_shards(&store), first);
    }

    #[test]
    fn stores_reopened_with_the_same_state_repeat_read_allocations() {
        let rows: StorageCollection = (0..256_u32)
            .map(|index| {
                (
                    [&[0x41; 32][..], &index.to_be_bytes()].concat(),
                    Some(vec![7; (index % 31 + 4) as usize]),
                )
            })
            .collect();
        let chain = Signed::bootstrapped(vec![(None, rows.clone())]);
        let directory = shukuzo_test_utils::directory::scratch();
        let block = chain.headers[0].hash();
        let read = |store: &Store| {
            let ((), counts) = shukuzo_test_utils::allocations::counted(|| {
                for (key, expected) in &rows {
                    assert_eq!(store.value(&block, key).unwrap().as_ref(), expected.as_ref());
                }
            });
            counts
        };
        drop(chain.open(directory.path(), None));
        let store = chain.reopen_seeded(directory.path(), crate::SeedableRandomState::fixed());
        let first = read(&store);
        drop(store);
        let store = chain.reopen_seeded(directory.path(), crate::SeedableRandomState::fixed());
        let reopened = read(&store);
        assert_eq!((reopened.allocations, reopened.bytes), (first.allocations, first.bytes));
    }

    /// A below-head open state uses the same flat point-read route as the head without deriving
    /// trie nodes, even when reads alternate entries and include each block's changed key.
    #[test]
    fn open_block_reads_cost_what_head_reads_cost() {
        let rows = [0x41u8, 0x42]
            .into_iter()
            .flat_map(|prefix| {
                (0..64u32).map(move |index| {
                    (
                        [&[prefix; 32][..], &index.to_be_bytes()].concat(),
                        Some(index.to_le_bytes().repeat(2)),
                    )
                })
            })
            .collect();
        let chain = Signed::bootstrapped(vec![(None, rows)]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let first_key = [&[0x41u8; 32][..], &0u32.to_be_bytes()].concat();
        let (first, changes) =
            chain.child(&store, &chain.headers[0], (&first_key, vec![11; 8]), &[]);
        import(&store, &first, changes, Vec::new(), NewBlockState::Best).unwrap();
        let second_key = [&[0x42u8; 32][..], &0u32.to_be_bytes()].concat();
        let (second, changes) = chain.child(&store, &first, (&second_key, vec![22; 8]), &[]);
        import(&store, &second, changes, Vec::new(), NewBlockState::Best).unwrap();
        finalize(&store, &[&first, &second], chain.justify(&second), Vec::new()).unwrap();
        for (header, changed) in [(&first, [11u8, 0]), (&second, [11u8, 22])] {
            let state =
                Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted).unwrap();
            assert_eq!(
                state.flat().position().unwrap(),
                crate::block::Key { number: header.number, hash: header.hash().into() }
            );
            assert_eq!(state.merkle().unwrap().root(), header.state_root);
            crate::nodes::tests::clear(&store.nodes);
            for _ in 0..4 {
                for index in 0..64u32 {
                    for (entry, prefix) in [0x41u8, 0x42].into_iter().enumerate() {
                        let key = [&[prefix; 32][..], &index.to_be_bytes()].concat();
                        let expected = if index == 0 && changed[entry] != 0 {
                            vec![changed[entry]; 8]
                        } else {
                            index.to_le_bytes().repeat(2)
                        };
                        assert_eq!(state.storage(&key).unwrap(), Some(expected));
                    }
                }
            }
            assert!(!state.flat().holds_unfinalized());
            let (shared, charge) = crate::nodes::tests::snapshot(&store.nodes);
            assert!(shared.keys().is_empty());
            assert_eq!(charge, 0);
        }
    }

    #[test]
    fn state_openings_defer_code_identity() {
        let blocks = crate::store::SEGMENT_BLOCKS;
        let mut history = History::new(blocks, Vec::new());
        for _ in blocks..2 * blocks {
            let _ = history.commit(Vec::new(), Vec::new());
            drain_frozen(&history.store);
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
            crate::code::history::tests::IDENTITY_READS.set(0);
            crate::store::tests::FINALIZED_HEADER_DECODES.set(0);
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
            let decodes = usize::from(header.number == closed.number);
            assert_eq!(crate::store::tests::FINALIZED_HEADER_DECODES.get(), decodes);
            let second = store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
            assert_eq!(crate::store::tests::FINALIZED_HEADER_DECODES.get(), decodes);
            assert_eq!(
                crate::code::history::tests::IDENTITY_READS.get(),
                0,
                "opening block {} reads no code identity",
                header.number
            );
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
                let reads = crate::code::history::tests::IDENTITY_READS.get();
                assert_eq!(state.flat().code_hash().unwrap(), expected);
                let resolved = crate::code::history::tests::IDENTITY_READS.get();
                if header.number == closed.number {
                    assert_eq!(resolved - reads, 1);
                } else {
                    assert_eq!(resolved, 0, "the head identity comes from its publication");
                }
                assert_eq!(state.flat().code_hash().unwrap(), expected);
                assert_eq!(crate::code::history::tests::IDENTITY_READS.get(), resolved);
            }
        }
    }

    #[test]
    fn state_code_identity_matches_sdk_across_an_upgrade_and_reopen() {
        let mut history = History::new(crate::store::SEGMENT_BLOCKS, Vec::new());
        let original = history.states[0].0.clone();
        let captured =
            history.store.state_at(original.hash(), TrieCacheContext::Untrusted).unwrap();
        let upgrade = shukuzo_test_support::runtime::metadata_code(
            1,
            2,
            shukuzo_test_support::runtime::empty_metadata(),
        );
        assert_ne!(BlakeTwo256::hash(&upgrade), H256(history.store.chain().code().hash()));
        let _ = history.commit(vec![(CODE.to_vec(), Some(upgrade))], Vec::new());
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
                let code = sdk.storage(CODE).unwrap().unwrap();
                let expected = BlakeTwo256::hash(&code);
                assert_eq!(state.flat().code_hash().unwrap(), Some(expected));
                assert_eq!(state.storage(CODE).unwrap(), Some(code));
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
        use sp_core::traits::CallContext;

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
        let (chain, _) = crate::chain::Request::new(
            &serde_json::to_vec(&document).unwrap(),
            &executor(),
            NonZeroU32::new(32),
        )
        .unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    sync: crate::sync::testing::observed,
                },
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        assert!(matches!(
            store.state().unwrap().flat().position(),
            Err(error) if error.kind() == crate::ErrorKind::Unavailable
        ));
        let finalized = store.authority_set().advance(&signed.headers, None).unwrap().unwrap();
        let rows = shukuzo_test_support::rows!(crate, &signed.state, &[], StateVersion::V1);
        {
            let _import = store.import_lock().write();
            let _ = store.bootstrap(rows.into_iter(), &finalized, None).unwrap();
        }
        settle(&store).unwrap();
        let (first, changes) = signed.child(&store, &signed.headers[0], (b"first", vec![1]), &[]);
        import(&store, &first, changes, Vec::new(), NewBlockState::Best).unwrap();
        let (second, changes) = signed.child(&store, &first, (b"second", vec![2]), &[]);
        import(&store, &second, changes, Vec::new(), NewBlockState::Best).unwrap();
        let check = |state: &BlockTrie<FlatStorage>, header: &Header, substitute, hash| {
            for context in [CallContext::Onchain, CallContext::Offchain] {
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
        for count in [0u32, 512] {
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
            let budget = Arc::new(shukuzo_core::memory::Budget::new(bytes).unwrap());
            let captured = store
                .code_history(
                    &head,
                    number..=number,
                    sp_core::traits::CallContext::Offchain,
                    Some(&budget),
                )
                .expect("code history copies only its requested entry");
            assert_eq!(
                captured.hashes().collect::<Vec<_>>(),
                [(number..=number, Some(H256(store.chain().code().hash())))],
            );
        }
    }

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
        let (header, changes) = signed.child(&store, &signed.headers[0], (CODE, code), &[]);
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        {
            type Journal = (
                u32,
                StateVersion,
                StorageCollection,
                ChildStorageCollection,
                Vec<(merkle::Key<Box<[u8]>>, Option<(bool, Vec<u8>)>)>,
            );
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
            assert!(journal.2.iter().any(|(key, _)| key.as_slice() == CODE));
            assert!(journal.4.is_empty(), "a row keeps no merkle rows");
        }
        drop(store);
        let store = Store::open(
            directory.path(),
            signed.chain(),
            Vec::new(),
            Some(Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        crate::code::history::tests::HASHED_BYTES.set(0);
        let state = Backend::state_at(&*store, header.hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(state.flat().code_hash().unwrap(), Some(expected));
        finalize(&store, &[&header], signed.justify(&header), Vec::new()).unwrap();
        assert_eq!(store.state().unwrap().flat().code_hash().unwrap(), Some(expected));
        assert_eq!(crate::code::history::tests::HASHED_BYTES.get(), 0);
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
                digest: Default::default(),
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
                    let probe = store.progress.probe();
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

    /// Pruning takes closing before files and completes while the SDK import lock is held.
    /// Finality of a block ending a file range listens for the preceding closing while holding
    /// import alone; that closing, pruning and finality then all complete.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "detached threads let the timeout fail the test where joined threads would hang on the deadlock under test"
    )]
    fn client_finality_waits_for_the_closing_task() {
        type Work = Box<dyn FnOnce(&Store) -> Result<(), String> + Send>;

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
            let probe = store.progress.probe();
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

    fn reopen(chain: &Signed, directory: &shukuzo_test_utils::directory::Scratch) -> Arc<Store> {
        reopen_within(chain, directory, 64 << 20)
    }

    /// Opens the store in `directory` again within a cache budget of `cache_bytes`.
    fn reopen_within(
        chain: &Signed,
        directory: &shukuzo_test_utils::directory::Scratch,
        cache_bytes: u64,
    ) -> Arc<Store> {
        Store::open_existing(
            directory.path(),
            chain.chain(),
            Vec::new(),
            crate::Resources {
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    sync: crate::sync::testing::observed,
                },
                budgets: crate::Budgets { cache_bytes },
                hasher: crate::SeedableRandomState::fixed(),
            },
        )
        .unwrap()
    }

    /// An earlier binary's staged table goes at open: an empty one alone, and one naming a held
    /// block with every held block, reverted to the finalized head as the SDK reverts.
    #[test]
    fn open_drops_an_earlier_binarys_staged_table() {
        for named in [false, true] {
            let chain = Signed::new();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let headers = held_chain(&chain, &store, 3);
            let last = headers.last().unwrap();
            let write = store.core().db.begin_write().unwrap();
            {
                let mut staged = write.open_table(crate::unfinalized::STAGED).unwrap();
                if named {
                    let _ = staged.insert((last.number, last.hash().0), ()).unwrap();
                }
            }
            write.commit().unwrap();
            drop(store);
            let store = reopen(&chain, &directory);
            let read = redb::ReadableDatabase::begin_read(&*store.core().db).unwrap();
            let staged = redb::TableHandle::name(&crate::unfinalized::STAGED);
            assert!(
                read.list_tables().unwrap().all(|table| redb::TableHandle::name(&table) != staged)
            );
            let best = if named { &chain.headers[0] } else { last };
            let info = store.info();
            assert_eq!((info.best_number, info.best_hash), (best.number, best.hash()));
            assert_eq!(info.finalized_hash, chain.headers[0].hash());
        }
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
        let store = reopen(&chain, &directory);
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
        for index in 0..3_u8 {
            let (header, changes) =
                chain.child(&store, &parent, (&[b'f', index], vec![index; 40]), &[]);
            import(&store, &header, changes, Vec::new(), NewBlockState::Normal).unwrap();
            fork.push(header.clone());
            parent = header;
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
        for index in 0..3_u8 {
            let (key, value) = cursor.next().unwrap().unwrap();
            assert_eq!(key, [b'f', index]);
            assert_eq!(value.bytes, vec![index; 40]);
        }
        assert!(cursor.next().is_none());
        assert_eq!(pinned.storage(&[b'f', 0]).unwrap(), Some(vec![0; 40]));
        drop((pinned, cursor));
        assert!(store.tree.read().get(&fork[0].hash()).is_none());
    }

    #[test]
    fn committed_trie_journal_has_no_inert_zero_reference_rows() {
        let rows: StorageCollection =
            (0..64_u8).map(|index| (vec![0x10, index], Some(vec![index; 64]))).collect();
        let chain = Signed::bootstrapped(vec![(None, rows.clone())]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let mut changes = rows;
        changes.last_mut().unwrap().1 = Some(vec![0xFF; 64]);
        let parent = store.state_at(chain.headers[0].hash(), TrieCacheContext::Untrusted).unwrap();
        let (root, mut transaction) = parent.full_storage_root(
            changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
            StateVersion::V1,
        );
        assert!(transaction.clone().drain().values().any(|(_, count)| *count == 0));
        transaction.purge();
        let expected = transaction.drain().into_iter().collect::<BTreeMap<_, _>>();
        drop(parent);
        let header = Header {
            number: chain.headers[0].number + 1,
            parent_hash: chain.headers[0].hash(),
            state_root: root,
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
            digest: Default::default(),
        };
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        let check = |store: &Store| {
            let journal = crate::store::tests::journal(
                store,
                &crate::block::Key { number: header.number, hash: header.hash().0 },
            )
            .unwrap();
            let mut native = BTreeMap::new();
            for node in journal.nodes() {
                let (count, branch) = journal.counts(&node);
                if count != 0 {
                    assert!(
                        native.insert(node.key().to_vec(), (node.node().to_vec(), count)).is_none()
                    );
                }
                assert!(
                    count != 0 || branch != 0,
                    "inert SDK node entered the committed journal: {:?}",
                    node.key()
                );
            }
            for (key, count, branch) in journal.references() {
                if count != 0 {
                    assert!(native.insert(key.to_vec(), (Vec::new(), count)).is_none());
                }
                assert_ne!(
                    (count, branch),
                    (0, 0),
                    "inert SDK reference entered the committed journal"
                );
            }
            assert_eq!(native, expected, "committed native projection equals the SDK after purge");
            assert_eq!(
                store
                    .state_at(header.hash(), TrieCacheContext::Untrusted)
                    .unwrap()
                    .storage(&[0x10, 63])
                    .unwrap(),
                Some(vec![0xFF; 64])
            );
        };
        check(&store);
        drop(store);
        let store = reopen(&chain, &directory);
        check(&store);
    }

    /// Reopening charges each held block's changes and index to their accounts exactly as import did.
    #[test]
    fn sdk_record_aliases_keep_the_child_branch_through_drain() {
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
        let record_key = sp_trie::prefixed_key::<BlakeTwo256>(&root, (&namespace, None));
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
            assert_eq!(
                transaction.raw(&root, (&namespace, None)).unwrap().1,
                if raw_value { 0 } else { -1 }
            );
            let header = Header {
                number: chain.headers[0].number + 1,
                parent_hash: chain.headers[0].hash(),
                state_root,
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                digest: Default::default(),
            };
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
                let journal = crate::store::tests::journal(
                    &store,
                    &crate::block::Key { number: header.number, hash: header.hash().0 },
                )
                .unwrap();
                if raw_value {
                    let node =
                        journal.nodes().find(|node| node.key() == record_key.as_slice()).unwrap();
                    assert_eq!(
                        journal.counts(&node),
                        (0, 1),
                        "one raw-value reference becomes a branch reference"
                    );
                } else {
                    let reference = journal
                        .references()
                        .find(|(key, ..)| *key == record_key.as_slice())
                        .map(|(_, count, branch)| (count, branch))
                        .unwrap();
                    assert_eq!(reference, (-1, -1), "one of two branch contexts is removed");
                }
                let tree = store.tree.read();
                let (block, _) = tree.get(&header.hash()).unwrap().state.as_ref().unwrap();
                Arc::downgrade(&block.changes)
            };
            drop(check(&store));
            drop(store);
            assert!(changes.upgrade().is_none());
            let store = reopen(&chain, &directory);
            let pinned = check(&store);
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
            drop(check(&store));
            crate::store::tests::drain(&store);
            let branches = |store: &Store| {
                let read = store.core.state.begin_read().unwrap();
                let table = read.open_table(crate::nodes::branches::BRANCHES).unwrap();
                table.get(record_key.as_slice()).unwrap().map(|row| {
                    let (count, node) = row.value();
                    (count, node.to_vec())
                })
            };
            assert_eq!(
                branches(&store),
                (!raw_value).then(|| (2, branch.clone())),
                "the drain leaves the branch rows to the range's close"
            );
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
                branches(&store),
                Some((1, branch.clone())),
                "the range's close applies the branch reference"
            );
        }
    }

    /// `changes` with the first byte of its first written main value changed: a valid encoding
    /// whose root differs.
    fn damaged(changes: &crate::changes::Changes) -> crate::changes::Changes {
        let (mut main, children, merkle) = changes.parts();
        let (_, value) = main.iter_mut().find(|(_, value)| value.is_some()).unwrap();
        value.as_mut().unwrap()[0] ^= 1;
        crate::changes::Changes::new(changes.number(), changes.version(), main, children, merkle)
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
            Vec::new(),
            crate::Resources {
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    sync: crate::sync::testing::observed,
                },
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
                    Vec::new(),
                    crate::Resources {
                        pools: crate::Pools {
                            state: Arc::new(
                                ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                            ),
                            closing: Arc::new(
                                ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                            ),
                            sync: crate::sync::testing::observed,
                        },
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
    /// merkle rows in the changes of finalized blocks above DRAINED and of a held block, as rows
    /// written before they were left out held them, reach neither the head's merkle values nor
    /// the held block's.
    #[test]
    fn reopened_merkle_values_are_their_headers_whatever_merkle_rows_are_recorded() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let headers = held_chain(&chain, &store, 3);
        finalize(&store, &[&headers[0], &headers[1]], chain.justify(&headers[1]), Vec::new())
            .unwrap();
        assert!(store.core.published.load().published.drained() < headers[0].number);
        let write = store.core.db.begin_write().unwrap();
        {
            let mut table = write.open_table(crate::changes::CHANGES).unwrap();
            for header in &headers {
                let key = crate::block::Key { number: header.number, hash: header.hash().0 };
                let row = table.get(key).unwrap().unwrap().value().unwrap().to_vec();
                let (version, recorded) = crate::changes::Changes::read(&row).unwrap();
                let (main, children, merkle) = recorded.parts();
                assert!(merkle.is_empty(), "a row keeps no merkle rows");
                let altered = crate::changes::Changes::new(
                    recorded.number(),
                    recorded.version(),
                    main,
                    children,
                    vec![(
                        merkle::Entry::of(b"altered").into_owned(),
                        Some(StorageBytes::inline(vec![1])),
                    )],
                )
                .unwrap();
                let row = crate::changes::tests::earlier_row(version, &altered);
                let _ = table.insert(key, Some(row.as_slice())).unwrap();
            }
        }
        store.commit_flushed(write, store.core.facts()).unwrap();
        drop(store);
        let store = reopen(&chain, &directory);
        assert_eq!(store.core.published.load().published.merkle.root(), headers[1].state_root);
        let held = store.state_of(&headers[2].hash()).unwrap().unwrap();
        assert_eq!(held.merkle().unwrap().root(), headers[2].state_root);
    }

    /// Open compares the root of the merkle values it publishes with the finalized header's
    /// state root: a well-formed altered value in the merkle table of a store drained through
    /// its finalized head, which no replay covers, refuses the open.
    #[test]
    fn an_open_refuses_merkle_values_whose_root_is_not_the_finalized_header() {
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
            let database = redb::Database::open(directory.path().join("store.redb")).unwrap();
            let (key, hashed, mut value) = {
                let read = database.begin_read().unwrap();
                let table = read.open_table(crate::store::MERKLE).unwrap();
                let (key, value) = table.iter().unwrap().next().unwrap().unwrap();
                let StorageBytes { hashed, bytes: value } = value.value();
                (key.value().to_vec(), hashed, value.to_vec())
            };
            value[0] ^= 1;
            let write = database.begin_write().unwrap();
            let _ = write
                .open_table(crate::store::MERKLE)
                .unwrap()
                .insert(key.as_slice(), StorageBytes { hashed, bytes: value.as_slice() })
                .unwrap();
            write.commit().unwrap();
        }
        let Err(refused) = Store::open_existing(
            directory.path(),
            chain.chain(),
            Vec::new(),
            crate::Resources {
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    sync: crate::sync::testing::observed,
                },
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
                hasher: crate::SeedableRandomState::fixed(),
            },
        ) else {
            panic!("an open over altered merkle values succeeded");
        };
        assert_eq!(refused.kind(), crate::ErrorKind::Backend, "{refused}");
        assert!(matches!(refused, StoreError::RecordMismatch), "{refused}");
    }

    /// Each frozen generation records in its own transaction and releases before the next one.
    #[test]
    fn frozen_generations_drain_one_transaction_each() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let headers = held_chain(&chain, &store, 2);
        for header in &headers {
            finalize(&store, &[header], chain.justify(header), Vec::new()).unwrap();
            crate::store::tests::freeze(&store);
        }
        assert_eq!(store.overlay.read().generations.len(), 2);
        let commit = store.core.published.load().commit;
        let closing = store.closing.lock();
        for (index, header) in headers.iter().enumerate() {
            assert!(store.drain(&closing, None).unwrap());
            let published = store.core.published.load();
            assert_eq!(published.published.drained(), header.number);
            assert_eq!(store.overlay.read().generations.len(), headers.len() - index - 1);
            assert_eq!(published.commit, commit + index as u64 + 1);
        }
        assert!(!store.drain(&closing, None).unwrap());
        assert_eq!(store.core.published.load().commit, commit + 2);
    }

    /// One finality batch ending two or three file ranges commits once; closing then drains
    /// each segment through a range's end in its own transaction and closes that range before
    /// it drains past it, and the generation above the last end stays active.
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
            assert_eq!(store.overlay.read().frozen_generations().count(), 0);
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
        for number in 30..=34u32 {
            let changes = vec![(key.clone(), Some(number.to_le_bytes().repeat(10)))];
            sdk.insert(vec![(None, changes.clone())], StateVersion::V1);
            let header = Header {
                number,
                parent_hash: parent.hash(),
                state_root: *sdk.root(),
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                digest: Default::default(),
            };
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
            crate::history::tests::POINT_GETS.set(0);
            let actual = state
                .storage_changes(None, &key, 30..=34, || false)
                .unwrap()
                .continue_value()
                .unwrap()
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            assert!(
                (1..=2).contains(&crate::history::tests::POINT_GETS.get()),
                "one history lookup per native interval, not per block"
            );
            assert_eq!(
                actual, oracle,
                "range candidates agree with every SDK state before drain, after closing and after reopen"
            );
            let missing = state
                .storage_changes(None, &[key.as_slice(), &[255]].concat(), 30..=34, || false)
                .unwrap()
                .continue_value()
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
            Vec::new(),
            crate::Resources {
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    sync: crate::sync::testing::observed,
                },
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
                hasher: crate::SeedableRandomState::fixed(),
            },
        )
        .unwrap();
        check_versions(&store);
        let row =
            |number: u32| (number, Some(StorageBytes::hashed(number.to_le_bytes().repeat(10))));

        let mut input = crate::import::cursor::Rows::new(
            store.core.clone(),
            &store.chain().genesis_hash(),
            crate::file::Kind::Storage(crate::file::Storage::Changes(merkle::Entry::Main(
                merkle::Entry::of(&key).into_owned(),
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
        let entry = merkle::Entry::Main(merkle::Entry::of(&key).into_owned());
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
                let entry = merkle::Entry::Child(child.storage_key().into());
                let chain = store.chain().genesis_hash();
                for range in &sources[..2] {
                    let empty = crate::inventory::absent_ranges(
                        &chain,
                        &published.published.catalogue,
                        &entry,
                        *range.end(),
                    );
                    assert!(!empty.map(Result::unwrap).any(|range_proof| {
                        range_proof.continue_value().unwrap().contains(range.end())
                    }));
                }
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
        assert_eq!(window.head, published.published.finalized.map(|(head, _)| head));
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
                .storage_changes(None, b"a", header.number..=header.number, || false)
                .unwrap()
                .continue_value()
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
                            entries: Some(BTreeSet::from([merkle::Entry::Main(
                                merkle::Entry::of(b"a").into_owned(),
                            )])),
                            blocks: 32..=header.number,
                        }],
                        None,
                    )
                };
                // reason: a publication reads each segment's inventory once, on first use.
                drop(capture().unwrap());
                store.core.cache.clear();
                store.core.checked.lock().clear();
                store.core.pins.lock().clear();
                let mut hidden = Vec::new();
                for file in files {
                    let path = store.core.directory.join(file.name());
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
                        Some(Justifications::from((GRANDPA_ENGINE_ID, chain.justify(header)))),
                        NewBlockState::Normal,
                    )
                    .unwrap();
                operation.insert_aux(vec![(b"one-transaction".to_vec(), Some(vec![1]))]).unwrap();
                if finalize_child {
                    operation
                        .mark_finalized(
                            next.hash(),
                            Some((GRANDPA_ENGINE_ID, chain.justify(&next))),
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
        let mut recording = store
            .prepare_finalized_reimport(
                header.clone(),
                None,
                Some(&Justifications::from((GRANDPA_ENGINE_ID, chain.justify(header)))),
            )
            .unwrap();
        let closing = store.closing.lock();
        recording.prepare(&store).unwrap();
        let files = store.core.files.write();
        let writing = store.core.writing.lock();
        let write = store.core.db.begin_write().unwrap();
        let mut next = store.core.facts();
        recording.write(&store, &write, &mut next).unwrap();
        let replacements = recording.persisted.clone();
        assert_ne!(replacements, []);
        // Apply the transaction, then report an error without installing next, as redb may do.
        let result = (|| -> Result<(), StoreError> {
            write.commit()?;
            Err(StoreError::Write(std::io::Error::other("injected error after application")))
        })();
        assert!(result.is_err());
        drop((next, writing, files, closing));
        drop(recording);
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
        drop(reopen(&chain, &directory));
        assert!(
            !directory.path().join(old.name()).exists(),
            "opening consults the applied catalogue, which no longer names the source"
        );
    }

    /// A rolled-back operation may have persisted both a body and a justification file; each
    /// costs one keyed catalogue read.
    #[test]
    fn finalized_reimport_rollback_reads_one_catalogue_key_per_file() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let header = &chain.headers[0];
        assert!(crate::close::gap::blocks(&store, header.number..=header.number).unwrap());
        let mut recording = store
            .prepare_finalized_reimport(
                header.clone(),
                Some(shukuzo_test_support::history::empty_body()),
                Some(&Justifications::from((GRANDPA_ENGINE_ID, chain.justify(header)))),
            )
            .unwrap();
        let closing = store.closing.lock();
        recording.prepare(&store).unwrap();
        let files = store.core.files.write();
        let writing = store.core.writing.lock();
        let write = store.core.db.begin_write().unwrap();
        let mut next = store.core.facts();
        recording.write(&store, &write, &mut next).unwrap();
        assert!(recording.persisted.len() >= 2);
        let uninstalled = recording.persisted.clone();
        drop((next, write, writing, files, closing));
        CLEANUP_LOOKUPS.set(0);
        drop(recording);
        assert_eq!(CLEANUP_LOOKUPS.get(), uninstalled.len());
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
            let mut recording = store
                .prepare_finalized_reimport(
                    header.clone(),
                    Some(shukuzo_test_support::history::empty_body()),
                    None,
                )
                .unwrap();
            let _closing = store.closing.lock();
            recording.prepare(&store).unwrap();
            if recorded {
                let write = store.core.db.begin_write().unwrap();
                let mut next = store.core.facts();
                recording.write(&store, &write, &mut next).unwrap();
                // Roll back an operation after its files and catalogue rows were prepared.
                drop(write);
            }
            drop(recording);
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
            let mut recording = store
                .prepare_finalized_reimport(
                    header.clone(),
                    Some(shukuzo_test_support::history::empty_body()),
                    None,
                )
                .unwrap();
            let closing = store.closing.lock();
            recording.prepare(&store).unwrap();
            let files = recording
                .preparation
                .iter()
                .flat_map(|(_, written, _)| written)
                .map(|written| written.record.file)
                .collect::<Vec<_>>();
            assert_ne!(files, []);
            if recorded {
                let write = store.core.db.begin_write().unwrap();
                let mut next = store.core.facts();
                recording.write(&store, &write, &mut next).unwrap();
                drop(write);
            }
            // Model process loss: neither the native output nor the operation gets its Drop.
            core::mem::forget(recording);
            drop(closing);
            drop(store);
            let store = reopen(&chain, &directory);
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
        let kind =
            crate::file::Kind::Storage(crate::file::Storage::Changes(merkle::Entry::Extrinsics));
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
        let store = reopen(&chain, &directory);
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
        let kind =
            crate::file::Kind::Storage(crate::file::Storage::Changes(merkle::Entry::Extrinsics));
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
                .write_held(&[], Some(recording), |tree, head| {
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
                    Some(Justifications::from((GRANDPA_ENGINE_ID, proof.clone()))),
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
                    Some(Justifications::from((GRANDPA_ENGINE_ID, proof.clone()))),
                    NewBlockState::Normal,
                )
                .unwrap();
            operation.insert_aux(vec![(b"later".to_vec(), Some(vec![1]))]).unwrap();
            store.commit_operation(operation).unwrap();
            assert_eq!(store.header(header.hash()).unwrap(), Some(header.clone()));
            assert_eq!(store.body(header.hash()).unwrap(), Some(Vec::new()), "closed={closed}");
            assert_eq!(
                store.justifications(header.hash()).unwrap(),
                Some(Justifications::from((GRANDPA_ENGINE_ID, proof))),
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
        let mut recording =
            store.prepare_finalized_reimport(header.clone(), Some(body.encode()), None).unwrap();
        let closing = store.closing.lock();
        let ((), allocations) = crate::tests::allocations_of_each(sizes, || {
            recording.prepare(&store).unwrap();
        });
        drop(closing);
        assert_eq!(allocations, [0; 3]);
        let (_, written, _) = recording.preparation.as_ref().unwrap();
        assert!(written.is_empty(), "a kept body is not written again");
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
        let mut recording =
            store.prepare_finalized_reimport(header.clone(), Some(body.encode()), None).unwrap();
        let closing = store.closing.lock();
        assert!(recording.prepare(&store).is_err());
        drop(closing);
    }

    #[test]
    fn pinned_stateless_displaced_block_keeps_its_body_until_last_unpin() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let parent = &chain.headers[0];
        let body = vec![OpaqueExtrinsic::from_bytes(&vec![5_u8; 3].encode()).unwrap()];
        let (fork, _) = chain.child(&store, parent, (b"fork", vec![1; 40]), &body);
        let mut operation = store.begin_operation().unwrap();
        operation
            .set_block_data(fork.clone(), Some(body.clone()), None, None, NewBlockState::Normal)
            .unwrap();
        store.commit_operation(operation).unwrap();
        assert!(!store.have_state_at(fork.hash(), fork.number));
        // Body pins are independent of whether the imported block has state.
        store.tree.write().pin(&fork.hash(), fork.number, store.core.lease(fork.number));
        store.tree.write().pin(&fork.hash(), fork.number, store.core.lease(fork.number));
        let (best, changes) = chain.child(&store, parent, (b"best", vec![2; 40]), &[]);
        import(&store, &best, changes, Vec::new(), NewBlockState::Best).unwrap();
        finalize(&store, &[&best], chain.justify(&best), Vec::new()).unwrap();
        assert_eq!(store.body(fork.hash()).unwrap(), Some(body.clone()));
        store.unpin_block(fork.hash());
        assert_eq!(store.body(fork.hash()).unwrap(), Some(body));
        store.unpin_block(fork.hash());
        assert_eq!(store.body(fork.hash()).unwrap(), None);
        assert_eq!(store.header(fork.hash()).unwrap(), Some(fork));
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
        let bodies = BTreeSet::from([merkle::Entry::Extrinsics]);
        let entry = merkle::Entry::Main(merkle::Entry::of(b"a").into_owned());
        let requested = BTreeSet::from([merkle::Entry::Extrinsics, entry.clone()]);
        let history = store
            .history(
                &head,
                &[crate::import::Requested {
                    entries: Some(requested),
                    blocks: pruned.number..=kept.number,
                }],
                None,
            )
            .unwrap();
        let rows: Vec<_> = history
            .rows(&bodies, pruned.number..=kept.number, None)
            .unwrap()
            .into_iter()
            .map(|crate::availability::Row { at, available, .. }| {
                (*at, available.contains(&merkle::Entry::Extrinsics))
            })
            .collect();
        assert_eq!(rows, [(pruned.number, false), (kept.number - 1, true)]);
        assert!(matches!(
            history.scan(
                &crate::file::Kind::Storage(crate::file::Storage::Changes(
                    merkle::Entry::Extrinsics
                )),
                pruned.number..=pruned.number
            ),
            Err(StoreError::MissingHistory { block: 34 })
        ));
        let _ = history
            .scan(
                &crate::file::Kind::Storage(crate::file::Storage::Changes(
                    merkle::Entry::Extrinsics,
                )),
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
        let top: Vec<_> =
            crate::state::backend::tests::top().into_iter().filter(|key| key != CODE).collect();
        let child_keys = crate::state::backend::tests::child_keys(&child);
        let written = |keys: &[Vec<u8>]| -> StorageCollection {
            keys.iter().map(|key| (key.clone(), Some(value(key, b"W")))).collect()
        };
        let chain = Signed::bootstrapped(vec![
            (None, written(&top)),
            (Some(child.clone()), written(&child_keys)),
        ]);
        let keys = BTreeMap::from([
            (None, top.iter().cloned().chain([CODE.to_vec()]).collect::<BTreeSet<_>>()),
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
        for index in 0..6u8 {
            let salt = [index];
            let main: StorageCollection = top
                .iter()
                .filter(|key| choice(key, &salt, 3) == 0)
                .map(|key| match choice(key, &salt, 4) {
                    0 => (key.clone(), None),
                    _ => (key.clone(), Some(value(key, &salt))),
                })
                .collect();
            let children: StorageCollection = child_keys
                .iter()
                .filter(|key| choice(key, &salt, 2) == 0)
                .map(|key| match choice(key, &salt, 3) {
                    0 => (key.clone(), None),
                    _ => (key.clone(), Some(value(key, &salt))),
                })
                .collect();
            sdk.insert(
                vec![(None, main.clone()), (Some(child.clone()), children.clone())],
                StateVersion::V1,
            );
            let header = Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                state_root: *sdk.root(),
                extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                digest: Default::default(),
            };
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

    /// A storage query's walk over consecutive closed blocks reads their headers through one
    /// reader: it opens one Block file per file range the blocks cross and decodes each block's
    /// header once, and each State's root is its block's.
    #[test]
    fn a_walk_opens_one_block_file_per_range_it_crosses() {
        let blocks = crate::store::SEGMENT_BLOCKS;
        let mut history = History::new(blocks, Vec::new());
        for _ in blocks..4 * blocks {
            let header = history.commit(Vec::new(), Vec::new());
            drain_frozen(&history.store);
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
        crate::finality::tests::HEADER_READS.set((0, 0));
        let mut reader = store.headers();
        let states: Vec<_> =
            headers.iter().map(|header| reader.state(&header.hash()).unwrap()).collect();
        assert_eq!(
            crate::finality::tests::HEADER_READS.get(),
            (2, 17),
            "files opened, headers decoded"
        );
        for (state, header) in states.iter().zip(&headers) {
            assert_eq!(
                state.storage_root(core::iter::empty(), StateVersion::V1).0,
                header.state_root,
                "block {}",
                header.number
            );
        }
    }

    /// A header reader answers one store: each store's reader of a closed block in the same file
    /// range gives a State with its own store's header root.
    #[test]
    fn a_header_reader_answers_its_own_store() {
        let blocks = crate::store::SEGMENT_BLOCKS;
        let closed = |value: u8| {
            let mut history = History::new(blocks, Vec::new());
            for _ in blocks..3 * blocks {
                let header = history.commit(vec![(b"k".to_vec(), Some(vec![value]))], Vec::new());
                drain_frozen(&history.store);
                if (header.number + 1).is_multiple_of(blocks) {
                    history.store.close_all().unwrap();
                }
            }
            history
        };
        let (first, second) = (closed(1), closed(2));
        let header = |history: &History| history.states[blocks as usize].0.clone();
        assert_ne!(header(&first).state_root, header(&second).state_root);
        for history in [&first, &second] {
            let state = history.store.headers().state(&header(history).hash()).unwrap();
            assert_eq!(
                state.storage_root(core::iter::empty(), StateVersion::V1).0,
                header(history).state_root
            );
        }
    }

    #[test]
    fn babe_epoch_writes_follow_the_post_state_api_table() {
        use shukuzo_test_support::runtime;

        for declares_babe in [false, true] {
            let mut apis = vec![("Core", 4), ("Metadata", 1), ("AuraApi", 1)];
            if declares_babe {
                apis.push(("BabeApi", 2));
            }
            let code = runtime::module(&[
                ("Core_version", runtime::version("handoff", 1, 1, &apis).encode()),
                ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
            ]);
            let chain = Signed::bootstrapped(vec![(None, vec![(CODE.to_vec(), Some(code))])]);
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
    /// answers, and none is prepared under the executor's own. A `:heappages` no instance holds
    /// is refused at the state's import.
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
        let ordinary = produced(&chain(vec![(CODE, shukuzo_test_support::generated::code())]))
            .expect("both BABE epochs derive successfully");
        assert!(epochs(&ordinary));

        // reason: code no other test runs, so the executor's count of the modules made from it
        // is this test's.
        let code = shukuzo_test_support::generated::versioned(6318, &[]);
        let made = |heap_pages| shukuzo_executor::testing::made(&code, heap_pages);
        let pages = 2 * sc_executor::DEFAULT_HEAP_ALLOC_PAGES;
        let bounded =
            produced(&chain(vec![(CODE, code.clone()), (HEAP_PAGES, u64::from(pages).encode())]))
                .expect("both BABE epochs derive under the state's heap pages");
        assert!(epochs(&bounded));
        // reason: the process's executor keeps few runtimes, so another test may evict this one
        // and the state's import or the call prepare it again.
        assert!(made(pages) >= 1);
        assert_eq!(made(sc_executor::DEFAULT_HEAP_ALLOC_PAGES), 0);

        let unbounded = chain(vec![
            (CODE, shukuzo_test_support::generated::code()),
            (HEAP_PAGES, (1_u64 << 20).encode()),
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
        use std::thread;

        let signed = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = signed.open(directory.path(), Some(1));
        let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(merkle::Entry::Main(
            merkle::Entry::of(b"a").into_owned(),
        )));
        let obsolete = crate::prune::tests::file(&store, &kind, 1..=1);
        let (child, changes) = signed.child(&store, &signed.headers[0], (b"new", vec![7]), &[]);
        {
            let _import = store.import_lock().write();
            import(&store, &child, changes, Vec::new(), NewBlockState::Best).unwrap();
        }
        let before = store.core.published.load_full();
        let (entered, entering) = std::sync::mpsc::sync_channel(1);
        let (proceed, proceeding) = std::sync::mpsc::sync_channel(1);
        let (pruned, pruning) = std::sync::mpsc::sync_channel(1);
        let pruning_store = Arc::clone(&store);
        let pruner = thread::spawn(move || {
            crate::prune::tests::PUBLICATION_ENTRY.set(Some((entered, proceeding)));
            pruned.send(pruning_store.prune()).unwrap();
        });
        entering.recv_timeout(Duration::from_secs(10)).unwrap();
        let (committed, committing) = std::sync::mpsc::sync_channel(1);
        let finalizing_store = Arc::clone(&store);
        let finalized = child.clone();
        let proof = signed.justify(&child);
        let finalizer = thread::spawn(move || {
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

        assert_eq!(latest.published.finalized, Some((child.number, child.hash())));
        assert_ne!(latest.published.merkle, before.published.merkle);
        assert!(!latest.published.generations.is_empty());
        let after = store.core.published.load_full();
        assert_eq!(after.published.finalized, latest.published.finalized);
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
        assert!(!after.published.catalogue.contains_key(&(kind.clone(), 4000)));
        assert!(
            store
                .core
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::store::FILES)
                .unwrap()
                .get((kind.clone(), 4000))
                .unwrap()
                .is_none()
        );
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
            Store::open(
                directory.path(),
                signed.chain(),
                Vec::new(),
                None,
                crate::Resources {
                    hasher: crate::SeedableRandomState::fixed(),
                    pools: crate::Pools {
                        state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                        closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                        sync: crate::sync::testing::observed,
                    },
                    budgets: crate::Budgets { cache_bytes: 64 << 20 },
                },
                None,
                &crate::testing::RANDOMNESS,
            )
            .unwrap()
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
        let store = reopen(&chain, &directory);
        check(&store);
    }

    #[test]
    fn finality_keeps_shared_sdk_records() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let (header, changes) =
            chain.child(&store, &chain.headers[0], (b"owned", vec![7; 1024]), &[]);
        let parent =
            Backend::state_at(&*store, header.parent_hash, TrieCacheContext::Untrusted).unwrap();
        let held = Materialized::new(
            &parent,
            Unfinalized::new(
                header.clone(),
                changes,
                Vec::new(),
                StateVersion::V1,
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            ),
        )
        .unwrap();
        drop(parent);
        let expected = held
            .overlay
            .journal()
            .unwrap()
            .nodes()
            .map(|node| (node.key().to_vec(), node.node().to_vec()))
            .collect::<Vec<_>>();
        assert_ne!(expected, []);
        let mut authorities = store.authority_set();
        let finalized = authorities
            .follow(
                &header,
                Some(&chain.justify(&header)),
                authorities.set_id(),
                &authorities.voters(),
            )
            .unwrap();
        crate::nodes::tests::clear(&store.nodes);
        store
            .write_blocks(
                &crate::store::Finalization {
                    disposition: FinalityDisposition::Head,
                    last: Finalizing {
                        held: Arc::new(held),
                        body: Some((Arc::new(Vec::new()), StateVersion::V0)),
                        blob: Some(StateVersion::V0),
                        finalized,
                    },
                    prefix: Vec::new(),
                },
                &[],
                None,
                None,
                crate::store::AuthorityRecords {
                    authorities,
                    step: crate::store::Step::Client,
                    recorded: &[],
                },
                None,
            )
            .unwrap();
        for (key, bytes) in expected {
            assert_eq!(crate::store::tests::journal_node(&store, &key), Some(bytes));
        }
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
        let block = Unfinalized::new(
            header.clone(),
            changes,
            Vec::new(),
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        );
        let encoded = body.encode();
        let (result, counts) = crate::tests::allocations_of_each(sizes, || {
            let _import = store.import_lock().write();
            store.commit(
                crate::Candidate { changes: block, body: encoded, version: StateVersion::V0 },
                &finalized,
            )
        });
        let _ = result.unwrap();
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
            let held = Materialized::new(
                &parent,
                Unfinalized::new(
                    header.clone(),
                    changes.clone(),
                    Vec::new(),
                    StateVersion::V1,
                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                ),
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
        let proof = Justifications::from((GRANDPA_ENGINE_ID, chain.justify(&second)));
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
        println!(
            "operation blob_bytes exact_size_allocations written_bytes expected_allocations expected_writes"
        );
        for (index, (size, calls, written)) in imports.iter().enumerate() {
            println!("import_{index} {size} {calls} {written} 1 >=blob");
        }
        println!("identical_reimport {} {} {} 0 <blob", identical.0, identical.1, identical.2);
        println!("justification_revision {} {} {} 0 <blob", revision.0, revision.1, revision.2);
        for (index, (size, calls, written)) in finalities.iter().enumerate() {
            println!("finality_{index} {size} {calls} {written} 0 <blob");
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

        let store = reopen(&chain, &directory);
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
            let crate::block::Row { body, proofs, revision, .. } = row.value();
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
            let crate::block::Row { body, revision, .. } = row.value();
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

    #[test]
    fn commit_wakes_waiters_after_installing_the_best_block() {
        use core::future::Future as _;
        use core::task::{Context, Poll, Waker};
        use std::task::Wake;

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
}
