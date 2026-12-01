//! The committed slice of recorded Finney blocks (`vectors/slice/`), or the
//! slice over a deeper state, in a store of 64 blocks per file: its first state bootstrapped under
//! the slice's test authority and closed, and each later block ready to import as the node
//! imports it.

use crate::generated;
use core::num::NonZeroU32;
use parity_scale_codec::Encode as _;
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::Finalized;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Staged, Store, Unfinalized, prepare};
use shukuzo_test_support::recorded::Changes;
use shukuzo_test_support::slice;
use shukuzo_test_support::slice::Slice;
use shukuzo_test_utils::directory::Scratch;
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_runtime::OpaqueExtrinsic;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, ChildStorageCollection, StorageChanges, StorageCollection};
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, StateVersion};
use std::sync::Arc;

pub(crate) const CACHE_BYTES: u64 = 256 << 20;

/// A store holding the slice's first state, and the state and extrinsics root versions of the
/// slice's runtime.
pub(crate) struct Bootstrapped {
    pub store: Arc<Store>,
    state_version: StateVersion,
    extrinsics_version: StateVersion,
    _directory: Scratch,
}

/// One block above the slice's first: its finality, recorded body and changes.
pub(crate) struct Block {
    pub finalized: Finalized,
    body: Vec<OpaqueExtrinsic>,
    changes: Changes,
}

/// A block as the archive command stages it: its changes over its parent, its encoded body with
/// its extrinsics root's state version, and its finality.
pub(crate) struct Archived {
    block: shukuzo_store::Candidate,
    finalized: Finalized,
}

/// A block as a following node imports it: its header, recorded body and changes, and the
/// justification the slice records for it, if any.
pub(crate) struct Followed {
    header: Header,
    body: Vec<OpaqueExtrinsic>,
    main: StorageCollection,
    children: ChildStorageCollection,
    justification: Option<Vec<u8>>,
}

/// The slice over a deeper state, whose blocks rewrite branch nodes under each storage prefix
/// nearly as wide as over Finney's state, regenerated under its runtime's state version.
pub(crate) fn deep() -> Slice {
    let slice = slice::slice();
    let executor = shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let code = shukuzo_store::runtime::Code::new(&slice.state[&None][CODE], &executor).unwrap();
    slice.deep(code.version().state_version())
}

/// `slice`'s store after its bootstrap and the slice's later blocks, oldest first. The store's
/// state pool is one thread of its own and its closing pool the calling thread.
pub(crate) fn bootstrapped(slice: &Slice) -> (Bootstrapped, Vec<Block>) {
    bootstrapped_with(slice, CACHE_BYTES)
}

pub(crate) fn bootstrapped_with(slice: &Slice, cache_bytes: u64) -> (Bootstrapped, Vec<Block>) {
    let executor = shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let code = shukuzo_store::runtime::Code::new(&slice.state[&None][CODE], &executor).unwrap();
    let version = code.version();
    let (state_version, extrinsics_version) =
        (version.state_version(), version.extrinsics_root_state_version());
    let document =
        slice.document(&shukuzo_test_utils::vectors::protected("chain/finney/source.json"));
    let chain = Request::new(&document, &executor, NonZeroU32::new(64));
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain.unwrap().0,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: generated::pools(),
            budgets: shukuzo_store::Budgets { cache_bytes, open_files: crate::OPEN_FILES },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let mut authorities = store.authority_set();
    let (first, proof) = &slice.first;
    let finalized =
        authorities.advance(core::slice::from_ref(first), Some(proof)).unwrap().unwrap();
    let threshold = state_version.state_value_threshold();
    let rows = slice.state.iter().flat_map(|(child, trie)| {
        trie.iter().map(move |(key, value)| {
            let hashed = threshold.is_some_and(|threshold| value.len() >= threshold as usize);
            Ok(shukuzo_store::Row {
                child: child.as_deref().map(ChildInfo::new_default),
                key: key.clone(),
                value: StorageBytes { hashed, bytes: value.clone() },
            })
        })
    });
    {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows, &finalized, None).unwrap();
    }
    store.close_each(|| (), |(), _| {}).unwrap();
    // A justification finalizes its block and every unjustified block below it.
    let (mut finalized, mut unjustified) = (Vec::new(), Vec::new());
    for block in &slice.blocks {
        unjustified.push(block.header.clone());
        let Some(last) = authorities.advance(&unjustified, block.justification.as_deref()).unwrap()
        else {
            continue;
        };
        let mut route = vec![last];
        for header in unjustified.drain(..).rev().skip(1) {
            let parent = route.last().unwrap().parent(header).unwrap();
            route.push(parent);
        }
        finalized.extend(route.into_iter().rev());
    }
    let blocks = finalized
        .into_iter()
        .zip(&slice.blocks)
        .zip(&slice.changes)
        .map(|((finalized, block), changes)| Block {
            finalized,
            body: block.body.clone(),
            changes: changes.clone(),
        })
        .collect();
    let bootstrapped =
        Bootstrapped { store, state_version, extrinsics_version, _directory: directory };
    (bootstrapped, blocks)
}

impl Block {
    /// The main and child changes of `changes`, a block's.
    fn split(mut changes: Changes) -> (StorageCollection, ChildStorageCollection) {
        let main = changes.remove(&None).into_iter().flatten().collect();
        // The main trie's rows were removed, so every remaining trie is a child.
        let children = changes.into_iter().map(|(child, rows)| (child.unwrap(), rows)).collect();
        (main, children)
    }

    /// This block as a following node imports it.
    pub(crate) fn followed(self) -> Followed {
        let (main, children) = Self::split(self.changes);
        Followed {
            header: self.finalized.header().clone(),
            justification: self.finalized.justification().map(<[u8]>::to_vec),
            body: self.body,
            main,
            children,
        }
    }
}

impl Archived {
    /// The block's number.
    pub(crate) fn number(&self) -> u32 {
        self.finalized.header().number
    }
}

impl Bootstrapped {
    /// Commits `block`'s header, body and changes, whose root and body the store verifies, as one
    /// finality batch of its own.
    pub(crate) fn commit(&self, block: Block) {
        let Archived { block: changes, finalized } = self.archived(block);
        let _import = self.store.import_lock().write();
        let _ = self.store.commit(changes, &finalized).unwrap();
    }

    /// `block` as the archive command stages it.
    pub(crate) fn archived(&self, block: Block) -> Archived {
        let (main, children) = Block::split(block.changes);
        let header = block.finalized.header().clone();
        Archived {
            block: shukuzo_store::Candidate {
                changes: Unfinalized::new(
                    header,
                    main,
                    children,
                    self.state_version,
                    shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                ),
                body: block.body.encode(),
                version: self.extrinsics_version,
            },
            finalized: block.finalized,
        }
    }

    /// Checks `archived`'s root and body and holds it over its parent without finality, as the
    /// archive command stages each block.
    pub(crate) fn stage(&self, archived: Archived) -> Staged {
        let _import = self.store.import_lock().write();
        self.store.stage(archived.block, &archived.finalized).unwrap()
    }

    /// Finalizes the staged `batch` in one operation, as the archive command finalizes a batch.
    pub(crate) fn finalize(&self, batch: &[Staged]) {
        let _import = self.store.import_lock().write();
        self.store.finalize(batch).unwrap();
    }

    /// Imports `block` as a following node imports it. The block's execution asks `preparation`
    /// for the root of its changes over its parent, which the store keeps for the block's import;
    /// the SDK client then imports the block as the best block through the store's backend.
    /// GRANDPA then finalizes it in an operation of its own, with the justification the slice
    /// records for it, if any. GRANDPA's auxiliary write of its best justification in that
    /// operation is left out: the slice records a justification for only some blocks.
    pub(crate) fn follow(&self, preparation: &prepare::Backend, block: Followed) {
        let Followed { header, body, main, children, justification } = block;
        let (hash, parent) = (header.hash(), header.parent_hash);
        let version = self.state_version;
        let preparing = preparation.lock();
        let scope = preparation.scope();
        let state = preparation.state_at(parent, TrieCacheContext::Untrusted).unwrap();
        let tries: Vec<_> =
            children.iter().map(|(child, _)| ChildInfo::new_default(child)).collect();
        let (root, transaction) = state.full_storage_root(
            borrowed(&main),
            tries.iter().zip(&children).map(|(child, (_, changes))| (child, borrowed(changes))),
            version,
        );
        assert_eq!(root, header.state_root);
        let changes = StorageChanges {
            main_storage_changes: main,
            child_storage_changes: children,
            offchain_storage_changes: Default::default(),
            transaction,
            transaction_storage_root: root,
            transaction_index_changes: Vec::new(),
        };
        let prepared = scope.finish(state.as_trie_backend().root(), &changes, version).unwrap();
        drop(state);
        let published = preparation.publish(&hash, prepared);
        {
            let _import = self.store.import_lock().write();
            let mut operation = self.store.begin_operation().unwrap();
            self.store.begin_state_operation(&mut operation, parent).unwrap();
            operation.update_db_storage(changes.transaction).unwrap();
            operation
                .update_storage(changes.main_storage_changes, changes.child_storage_changes)
                .unwrap();
            operation.set_block_data(header, Some(body), None, None, NewBlockState::Best).unwrap();
            self.store.commit_operation(operation).unwrap();
        }
        drop((published, preparing));
        let _import = self.store.import_lock().write();
        let mut operation = self.store.begin_operation().unwrap();
        operation
            .mark_finalized(hash, justification.map(|proof| (GRANDPA_ENGINE_ID, proof)))
            .unwrap();
        self.store.commit_operation(operation).unwrap();
    }
}

/// Each of `rows` as the SDK's storage root reads a change.
fn borrowed(rows: &StorageCollection) -> impl Iterator<Item = (&[u8], Option<&[u8]>)> {
    rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref()))
}
