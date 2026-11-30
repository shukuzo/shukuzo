use crate::support::chain::chain;
use parity_scale_codec::Encode;
use parking_lot::RwLock;
use rayon::ThreadPoolBuilder;
use sc_client_api::backend::{AuxStore, Backend as _, BlockImportOperation as _, NewBlockState};
use sc_client_api::in_mem;
use sc_consensus_grandpa::AuthoritySetHardFork;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::{Store, StoreError, Unfinalized};
const BLOCKS_PER_FILE: u32 = 32;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::finality::Finalized;
use shukuzo_test_support::justification::justification;
use sp_blockchain::{Backend as _, BlockStatus, HeaderBackend as _, HeaderMetadata, Info};
use sp_consensus_grandpa::{AuthorityPair, GRANDPA_ENGINE_ID};
use sp_core::{H256, Pair as _};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{Justifications, OpaqueExtrinsic};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

/// Five finalized blocks, from `BLOCKS_PER_FILE - 3` in `new`, crossing a file boundary: the bootstrap block
/// and two justified blocks, one with a body and one with an empty body, which a block file holds,
/// then a block finalized through its child's justification and that child, which the open rows
/// hold.
pub struct History {
    pub key: AuthorityPair,
    pub headers: Vec<Header>,
    pub states: Vec<BTreeMap<Vec<u8>, Vec<u8>>>,
    pub bodies: Vec<Option<Vec<OpaqueExtrinsic>>>,
    pub justified: Vec<bool>,
}

impl History {
    pub(crate) fn new() -> Self {
        let extrinsic = |byte: u8, length: usize| {
            OpaqueExtrinsic::from_bytes(&vec![byte; length].encode()).unwrap()
        };
        Self::with(
            BLOCKS_PER_FILE - 3,
            [
                vec![extrinsic(1, 64), extrinsic(2, 5)],
                Vec::new(),
                vec![extrinsic(3, 80)],
                vec![extrinsic(4, 16)],
            ],
        )
    }

    /// The five blocks from `first`, the blocks after the bootstrap block with `bodies`.
    pub(crate) fn with(first: u32, bodies: [Vec<OpaqueExtrinsic>; 4]) -> Self {
        let code = chain(&[shukuzo_test_support::spec::small_genesis()]).code().blob().to_vec();
        let states: Vec<_> = (0..5_u8)
            .map(|index| {
                BTreeMap::from([(CODE.to_vec(), code.clone()), (b"a".to_vec(), vec![index; 8])])
            })
            .collect();
        let bodies: Vec<_> = [None].into_iter().chain(bodies.map(Some)).collect();
        let headers = shukuzo_test_support::history::headers(
            first,
            H256::zero(),
            states.iter().enumerate().map(|(index, state)| {
                (
                    LayoutV1::<BlakeTwo256>::trie_root(state),
                    BlakeTwo256::ordered_trie_root(
                        bodies[index].iter().flatten().map(Encode::encode).collect(),
                        StateVersion::V0,
                    ),
                )
            }),
        );
        Self {
            key: AuthorityPair::from_seed(&[1; 32]),
            headers,
            states,
            bodies,
            justified: vec![false, true, true, false, true],
        }
    }

    pub(crate) fn hard_forks(&self) -> [AuthoritySetHardFork<Block>; 1] {
        [AuthoritySetHardFork {
            set_id: 0,
            block: (self.headers[0].hash(), self.headers[0].number),
            authorities: vec![(self.key.public(), 1)],
            last_finalized: None,
        }]
    }

    pub(crate) fn open(&self, path: &Path) -> Arc<Store> {
        self.open_with_blocks_per_file(path, 32)
    }

    pub(crate) fn open_with_blocks_per_file(
        &self,
        path: &Path,
        blocks_per_file: u32,
    ) -> Arc<Store> {
        self.open_with(path, blocks_per_file, &self.hard_forks())
    }

    /// A store over this history's chain with the hard forks `forks`.
    pub(crate) fn open_with(
        &self,
        path: &Path,
        blocks_per_file: u32,
        forks: &[AuthoritySetHardFork<Block>],
    ) -> Arc<Store> {
        Store::open(
            path,
            shukuzo_store::chain::Request::new(
                &shukuzo_test_support::spec::small(forks),
                &crate::executor(),
                Some(core::num::NonZeroU32::new(blocks_per_file).unwrap()),
            )
            .unwrap()
            .0,
            Vec::new(),
            Some(shukuzo_store::pruning::Pruning::default()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: shukuzo_store::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    sync: shukuzo_store::sync::testing::observed,
                },
                budgets: shukuzo_store::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::OPEN_FILES,
                },
            },
            None,
            &crate::RANDOMNESS,
        )
        .unwrap()
    }

    /// The encoded justification of block `index`, signed by the one authority of set 0.
    pub(crate) fn justification(&self, index: usize) -> Option<Vec<u8>> {
        let header = &self.headers[index];
        if self.justified[index] {
            Some(justification(header, core::slice::from_ref(&self.key), 1, 0).encode())
        } else {
            None
        }
    }

    /// Each block's finalized header, a block without a justification as its justified child's
    /// parent.
    pub(crate) fn finalized(&self, store: &Store) -> Vec<Finalized> {
        let mut authorities = store.authority_set();
        let mut finalized = vec![authorities.advance(&self.headers[..1], None).unwrap().unwrap()];
        let mut path = Vec::new();
        for index in 1..self.headers.len() {
            path.push(self.headers[index].clone());
            if let Some(head) =
                authorities.advance(&path, self.justification(index).as_deref()).unwrap()
            {
                for header in &path[..path.len() - 1] {
                    finalized.push(head.parent(header.clone()).unwrap());
                }
                finalized.push(head);
                path.clear();
            }
        }
        finalized
    }

    /// Bootstraps at the first block and commits the rest, closing as an import does.
    pub(crate) fn import(&self, store: &Store) {
        let finalized = self.finalized(store);
        {
            let _import = store.import_lock().write();
            let _ = store
                .bootstrap(
                    self.states[0].iter().map(|(key, value)| {
                        Ok(shukuzo_store::Row {
                            child: None,
                            key: key.clone(),
                            value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                        })
                    }),
                    &finalized[0],
                    None,
                )
                .unwrap();
        }
        settle(store);
        for (index, finalized) in finalized.iter().enumerate().skip(1) {
            self.commit(store, index, finalized);
            settle(store);
        }
    }

    /// Commits and flushes the finalized block `index`.
    pub(crate) fn commit(&self, store: &Store, index: usize, finalized: &Finalized) {
        let changes = vec![(b"a".to_vec(), self.states[index].get(&b"a"[..]).cloned())];
        let _import = store.import_lock().write();
        let _ = store
            .commit(
                shukuzo_store::Candidate {
                    changes: Unfinalized::new(
                        self.headers[index].clone(),
                        changes,
                        Vec::new(),
                        StateVersion::V1,
                        shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                    ),
                    body: self.bodies[index].as_ref().unwrap().encode(),
                    version: StateVersion::V0,
                },
                finalized,
            )
            .unwrap();
    }

    /// The SDK's in-memory blockchain holding the same finalized blocks.
    pub(crate) fn reference(&self) -> in_mem::Blockchain<Block> {
        let reference = in_mem::Blockchain::new();
        for (index, header) in self.headers.iter().enumerate() {
            reference
                .insert(
                    header.hash(),
                    header.clone(),
                    self.justification(index)
                        .map(|proof| Justifications::from((GRANDPA_ENGINE_ID, proof))),
                    self.bodies[index].clone().filter(|_| index > 0),
                    NewBlockState::Final,
                )
                .unwrap();
        }
        reference
    }
}

pub(crate) fn settle(store: &Store) {
    while {
        let _closing = store.import_lock().upgradable_read();
        store.close().unwrap()
    }
    .is_some()
    {}
}

/// What a header-metadata answer carries, comparable across backends.
fn metadata(
    backend: &impl HeaderMetadata<Block, Error = sp_blockchain::Error>,
    hash: H256,
) -> Result<(H256, u32, H256, H256), StoreError> {
    let metadata = backend.header_metadata(hash)?;
    Ok((metadata.hash, metadata.number, metadata.parent, metadata.state_root))
}

/// An error by its variant: the store's carries `sc-client-db`'s words, the in-memory backend's
/// its own.
fn variant(error: StoreError) -> core::mem::Discriminant<sp_blockchain::Error> {
    core::mem::discriminant(&sp_blockchain::Error::from(error))
}

#[test]
fn blockchain_matches_sdk_contract() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let genesis = store.chain().genesis().clone();

    // An empty store answers as the SDK's empty blockchain does, so the SDK client writes genesis
    // as its finalized block.
    let empty = in_mem::Blockchain::<Block>::new();
    assert_eq!(store.info(), empty.info());
    assert_eq!(store.leaves().unwrap(), empty.leaves().unwrap());
    assert_eq!(store.last_finalized().unwrap(), empty.last_finalized().unwrap());
    for hash in [genesis.hash(), H256::zero()] {
        assert_eq!(store.header(hash).unwrap(), empty.header(hash).unwrap());
        assert_eq!(store.status(hash).unwrap(), empty.status(hash).unwrap());
        assert_eq!(store.number(hash).unwrap(), empty.number(hash).unwrap());
        // reason: an unknown block's error has `sc-client-db`'s words, not the in-memory
        // backend's (`header_metadata_is_cached`).
        assert_eq!(
            metadata(&*store, hash).map_err(variant),
            metadata(&empty, hash).map_err(variant)
        );
        assert_eq!(store.body(hash).unwrap(), empty.body(hash).unwrap());
        assert_eq!(store.justifications(hash).unwrap(), empty.justifications(hash).unwrap());
    }
    for number in 0..=1 {
        assert_eq!(store.hash(number).unwrap(), empty.hash(number).unwrap());
    }

    history.import(&store);
    let reference = history.reference();
    let head = history.headers.last().unwrap();
    // Closed bodies are read from the Extrinsics changes file, open ones from the open rows.
    assert!(store.files(None, 0, u32::MAX).unwrap().iter().any(
        |shukuzo_store::testing::KeptFile { kind, from, file: _ }| {
            *kind == Kind::Storage(file::Storage::Changes(Entry::Extrinsics))
                && *from == history.headers[1].number
        }
    ));

    // The SDK's genesis is the inserted block 0; the store's is the chain's, which it holds by
    // construction.
    assert_eq!(store.info(), Info { genesis_hash: genesis.hash(), ..reference.info() });
    assert_eq!(store.info().finalized_state, Some((head.hash(), head.number)));
    assert_eq!(store.leaves().unwrap(), reference.leaves().unwrap());
    assert_eq!(store.last_finalized().unwrap(), reference.last_finalized().unwrap());

    let fork = Header {
        number: history.headers[2].number,
        parent_hash: history.headers[1].hash(),
        state_root: history.headers[1].state_root,
        extrinsics_root: history.headers[1].extrinsics_root,
        digest: Default::default(),
    };
    let hashes: Vec<_> = history
        .headers
        .iter()
        .map(Header::hash)
        .chain([fork.hash(), H256::repeat_byte(7)])
        .collect();
    let import_lock = RwLock::new(());
    for hash in &hashes {
        let hash = *hash;
        assert_eq!(store.header(hash).unwrap(), reference.header(hash).unwrap());
        assert_eq!(store.status(hash).unwrap(), reference.status(hash).unwrap());
        assert_eq!(store.number(hash).unwrap(), reference.number(hash).unwrap());
        assert_eq!(
            metadata(&*store, hash).map_err(variant),
            metadata(&reference, hash).map_err(variant)
        );
        assert_eq!(store.body(hash).unwrap(), reference.body(hash).unwrap(), "{hash:?}");
        assert_eq!(
            store.justifications(hash).unwrap(),
            reference.justifications(hash).unwrap(),
            "{hash:?}"
        );
        assert_eq!(
            store.longest_containing(hash, &import_lock).unwrap(),
            reference.longest_containing(hash, &import_lock).unwrap()
        );
        assert_eq!(store.indexed_transaction(hash).unwrap(), None);
        assert_eq!(store.block_indexed_body(hash).unwrap(), None);
    }
    for number in history.headers[0].number - 1..=head.number + 1 {
        assert_eq!(store.hash(number).unwrap(), reference.hash(number).unwrap());
    }
    for from in &history.headers {
        for to in &history.headers {
            let route = |backend: &dyn HeaderMetadata<Block, Error = sp_blockchain::Error>| {
                let route = sp_blockchain::tree_route(backend, from.hash(), to.hash()).unwrap();
                (
                    route.common_block().hash,
                    route.retracted().iter().map(|block| block.hash).collect::<Vec<_>>(),
                    route.enacted().iter().map(|block| block.hash).collect::<Vec<_>>(),
                )
            };
            assert_eq!(route(&*store), route(&reference));
        }
    }
    let displaced = store.displaced_leaves_after_finalizing(head.hash(), head.number).unwrap();
    assert!(displaced.displaced_leaves.is_empty() && displaced.displaced_blocks.is_empty());

    // The in-memory backend leaves `children` unimplemented; the finalized chain is the only
    // chain the store holds, so a held block's child is the next held block.
    for pair in history.headers.windows(2) {
        assert_eq!(store.children(pair[0].hash()).unwrap(), [pair[1].hash()]);
    }
    assert_eq!(store.children(head.hash()).unwrap(), []);
    assert_eq!(store.children(fork.hash()).unwrap(), []);

    // Genesis and the blocks before the bootstrap block: only the chain's genesis header.
    assert_eq!(store.header(genesis.hash()).unwrap(), Some(genesis.clone()));
    assert_eq!(store.status(genesis.hash()).unwrap(), BlockStatus::InChain);
    assert_eq!(store.number(genesis.hash()).unwrap(), Some(0));
    assert_eq!(store.hash(0).unwrap(), Some(genesis.hash()));
    // The SDK's genesis block builder gives genesis an empty body.
    assert_eq!(store.body(genesis.hash()).unwrap(), Some(Vec::new()));
    assert_eq!(store.justifications(genesis.hash()).unwrap(), None);
    assert_eq!(store.children(genesis.hash()).unwrap(), []);
    assert_eq!(store.hash(1).unwrap(), None);
}

/// One `insert_aux` call: its insertions, then its deletions.
type Aux<'a> = (&'a [(&'a [u8], &'a [u8])], &'a [&'a [u8]]);

/// A closed body is read whole across canonical pages, including an empty body after a
/// two-page body and small bodies around a body that needs another page. Reading from the
/// last block backward returns the SDK in-memory blockchain's complete bodies.
#[test]
fn closed_bodies_read_whole_across_pages() {
    let extrinsics = |count: usize| -> Vec<_> {
        (0..count)
            .map(|index| OpaqueExtrinsic::from_bytes(&(index as u32).encode().encode()).unwrap())
            .collect()
    };
    let pages = file::PAGE_ROWS as usize;
    for history in [
        History::with(
            BLOCKS_PER_FILE - 3,
            [extrinsics(2 * pages), Vec::new(), extrinsics(1), extrinsics(1)],
        ),
        History::with(
            BLOCKS_PER_FILE - 4,
            [extrinsics(1), extrinsics(1), extrinsics(pages + 1), extrinsics(1)],
        ),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = history.open(directory.path());
        history.import(&store);
        let reference = history.reference();
        for header in history.headers[1..].iter().rev() {
            let hash = header.hash();
            assert_eq!(
                store.body(hash).unwrap(),
                reference.body(hash).unwrap(),
                "{}",
                header.number
            );
        }
    }
}

#[test]
fn aux_round_trips_with_commit() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let reference = in_mem::Blockchain::<Block>::new();
    let keys: [&[u8]; 4] = [b"set", b"votes", b"pending", b""];
    let steps: [Aux<'_>; 3] = [
        (&[(b"set", b"one"), (b"votes", b"two"), (b"", b"empty key")], &[]),
        // Deletions follow insertions, so a key both inserted and deleted is absent.
        (&[(b"pending", b"three"), (b"votes", b"four")], &[b"votes", b"absent"]),
        (&[(b"set", b"")], &[]),
    ];
    let expected =
        |reference: &in_mem::Blockchain<Block>| keys.map(|key| reference.get_aux(key).unwrap());
    {
        let store = history.open(directory.path());
        for (index, (insert, delete)) in steps.iter().enumerate() {
            AuxStore::insert_aux(&*store, insert.iter(), delete.iter()).unwrap();
            reference.insert_aux(insert.iter(), delete.iter()).unwrap();
            assert_eq!(
                keys.map(|key| AuxStore::get_aux(&*store, key).unwrap()),
                expected(&reference)
            );
            if index == 0 {
                history.import(&store);
                assert_eq!(
                    keys.map(|key| AuxStore::get_aux(&*store, key).unwrap()),
                    expected(&reference)
                );
            }
        }
    }
    assert_eq!(
        expected(&reference),
        [Some(Vec::new()), None, Some(b"three".to_vec()), Some(b"empty key".to_vec())]
    );
    let store = history.open(directory.path());
    assert_eq!(keys.map(|key| AuxStore::get_aux(&*store, key).unwrap()), expected(&reference));
    assert_eq!(store.info().finalized_hash, history.headers.last().unwrap().hash());
}

/// Header metadata the SDK client inserts answers until it removes it, as `sc-client-db`'s
/// `HeaderMetadataCache` does, including for a block the store does not hold; an unknown block is
/// refused in `sc-client-db`'s words.
#[test]
fn header_metadata_is_cached() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    history.import(&store);
    let fork = Header {
        number: history.headers[2].number,
        parent_hash: history.headers[1].hash(),
        state_root: H256::repeat_byte(3),
        extrinsics_root: H256::repeat_byte(4),
        digest: Default::default(),
    };
    let inserted = sp_blockchain::CachedHeaderMetadata::from(&fork);
    store.insert_header_metadata(fork.hash(), inserted.clone());
    assert_eq!(
        metadata(&*store, fork.hash())
            .map_err(|error| sp_blockchain::Error::from(error).to_string()),
        Ok((fork.hash(), fork.number, fork.parent_hash, fork.state_root))
    );
    store.remove_header_metadata(fork.hash());
    assert_eq!(
        metadata(&*store, fork.hash())
            .map_err(|error| sp_blockchain::Error::from(error).to_string()),
        Err(format!("UnknownBlock: Header was not found in the database: {:?}", fork.hash()))
    );
}

/// A store failure reaches the SDK with its cause, so an SDK log names why an operation failed.
#[test]
fn store_failure_names_its_cause() {
    let error =
        sp_blockchain::Error::from(StoreError::Read(std::io::Error::other("file is missing")));
    assert_eq!(error.to_string(), "Backend error: file read failed: file is missing");
}

/// A crash keeps auxiliary data with the blocks of the same flushed commit: aux written before
/// the last flushed commit survives, and aux and blocks after it are lost together.
#[test]
fn finalized_aux_survives_kill() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let finalized = history.finalized(&store);
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                history.states[0].iter().map(|(key, value)| {
                    Ok(shukuzo_store::Row {
                        child: None,
                        key: key.clone(),
                        value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                    })
                }),
                &finalized[0],
                None,
            )
            .unwrap();
    }
    settle(&store);
    let aux = |key: &'static [u8]| [(key, b"value".as_slice())];
    AuxStore::insert_aux(&*store, &aux(b"before"), &[]).unwrap();
    // Each finality batch includes preceding auxiliary writes.
    history.commit(&store, 1, &finalized[1]);
    settle(&store);
    AuxStore::insert_aux(&*store, &aux(b"between"), &[]).unwrap();
    history.commit(&store, 2, &finalized[2]);
    AuxStore::insert_aux(&*store, &aux(b"after"), &[]).unwrap();
    let head = |store: &Store| store.info().finalized_state.map(|(_, number)| number);
    assert_eq!(head(&store), Some(history.headers[2].number));
    let image = shukuzo_test_utils::directory::scratch();
    let image = image.path().join("store");
    shukuzo_test_utils::directory::copy(directory.path(), &image);
    let recovered = history.open(&image);
    assert_eq!(head(&recovered), Some(history.headers[2].number));
    assert_eq!(
        [b"before".as_slice(), b"between", b"after"]
            .map(|key| AuxStore::get_aux(&*recovered, key).unwrap()),
        [Some(b"value".to_vec()), Some(b"value".to_vec()), None]
    );
    assert_eq!(
        recovered.header(history.headers[2].hash()).unwrap(),
        Some(history.headers[2].clone())
    );
}

/// The store's own finality refuses to keep a block the live node imported above the head it
/// finalizes, below a block it staged too, since it writes GRANDPA's and BABE's live state at
/// that head.
#[test]
fn own_finality_refuses_a_live_block_above_it() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let finalized = history.finalized(&store);
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                history.states[0].iter().map(|(key, value)| {
                    Ok(shukuzo_store::Row {
                        child: None,
                        key: key.clone(),
                        value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                    })
                }),
                &finalized[0],
                None,
            )
            .unwrap();
    }
    settle(&store);
    for index in 1..3 {
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, history.headers[index - 1].hash()).unwrap();
        operation
            .update_storage(
                vec![(b"a".to_vec(), history.states[index].get(&b"a"[..]).cloned())],
                Vec::new(),
            )
            .unwrap();
        operation
            .set_block_data(
                history.headers[index].clone(),
                history.bodies[index].clone(),
                None,
                None,
                NewBlockState::Best,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
    }
    let _import = store.import_lock().write();
    // A staged block above them proves nothing about the blocks below it.
    let _ = store
        .stage(
            shukuzo_store::Candidate {
                changes: Unfinalized::new(
                    history.headers[3].clone(),
                    vec![(b"a".to_vec(), history.states[3].get(&b"a"[..]).cloned())],
                    Vec::new(),
                    StateVersion::V1,
                    shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                ),
                body: history.bodies[3].as_ref().unwrap().encode(),
                version: StateVersion::V0,
            },
            &finalized[3],
        )
        .unwrap();
    let refused = store.commit(
        shukuzo_store::Candidate {
            changes: Unfinalized::new(
                history.headers[1].clone(),
                vec![(b"a".to_vec(), history.states[1].get(&b"a"[..]).cloned())],
                Vec::new(),
                StateVersion::V1,
                shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
            ),
            body: history.bodies[1].as_ref().unwrap().encode(),
            version: StateVersion::V0,
        },
        &finalized[1],
    );
    assert_eq!(
        refused.map(drop).map_err(|error| shukuzo_core::error::report(&error)),
        Err(shukuzo_core::error::report(&StoreError::InvalidBlock {
            hash: history.headers[2].hash()
        }))
    );
    assert_eq!(store.info().finalized_number, history.headers[0].number);
}

/// The SDK's import of `history`'s block `index` with its state over its parent's, or only its
/// header and body.
fn import(store: &Store, history: &History, index: usize, state: bool) -> Result<(), StoreError> {
    let mut operation = store.begin_operation()?;
    if state {
        store.begin_state_operation(&mut operation, history.headers[index - 1].hash())?;
        operation.update_storage(
            vec![(b"a".to_vec(), history.states[index].get(&b"a"[..]).cloned())],
            Vec::new(),
        )?;
    }
    operation.set_block_data(
        history.headers[index].clone(),
        history.bodies[index].clone(),
        None,
        None,
        NewBlockState::Best,
    )?;
    Ok(store.commit_operation(operation)?)
}

/// A store over `history` bootstrapped at its first block whose chain input declares, at block
/// `history.headers[2]`, set 7 of another authority than the one finalizing the blocks before it.
fn declared_at_second(history: &History, path: &Path) -> Arc<Store> {
    let [origin] = history.hard_forks();
    let declared = AuthoritySetHardFork {
        set_id: 7,
        block: (history.headers[2].hash(), history.headers[2].number),
        authorities: vec![(AuthorityPair::from_seed(&[7; 32]).public(), 1)],
        last_finalized: None,
    };
    let store = history.open_with(path, 32, &[origin, declared]);
    let first = store.authority_set().advance(&history.headers[..1], None).unwrap().unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                history.states[0].iter().map(|(key, value)| {
                    Ok(shukuzo_store::Row {
                        child: None,
                        key: key.clone(),
                        value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                    })
                }),
                &first,
                None,
            )
            .unwrap();
    }
    settle(&store);
    store
}

/// Import holds the configured fork without changing the finalized set. Once the importer
/// has stopped, crossing records the fork and its declared set.
#[test]
fn a_declared_hard_fork_is_crossed_after_import_stops() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = declared_at_second(&history, directory.path());
    let _import = store.import_lock().write();
    import(&store, &history, 1, true).unwrap();
    assert_eq!(store.info().finalized_number, history.headers[0].number);
    import(&store, &history, 2, true).unwrap();
    assert_eq!(store.info().finalized_number, history.headers[0].number);
    assert_eq!(store.authority_set().set_id(), 0);
    store.cross().unwrap();
    assert_eq!(store.info().finalized_hash, history.headers[2].hash());
    let record = AuxStore::get_aux(&*store, shukuzo_store::finality::record::GRANDPA_AUTHORITY_SET)
        .unwrap()
        .unwrap();
    assert_eq!(
        shukuzo_store::finality::record::grandpa_set(&record).unwrap(),
        (7, vec![(AuthorityPair::from_seed(&[7; 32]).public(), 1)])
    );
}

/// The crossing of a hard fork's block is refused, naming the block, where a block the SDK
/// imported sits above it: the store writes GRANDPA's record at the fork only where no SDK
/// verifier holds state above it.
#[test]
fn crossing_refuses_a_live_block_above_the_fork() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = declared_at_second(&history, directory.path());
    let _import = store.import_lock().write();
    import(&store, &history, 1, true).unwrap();
    import(&store, &history, 2, false).unwrap();
    import(&store, &history, 3, false).unwrap();
    assert_eq!(store.info().finalized_number, history.headers[0].number);
    import(&store, &history, 2, true).unwrap();
    let error = store.cross().unwrap_err();
    assert_eq!(error.kind(), shukuzo_store::ErrorKind::Request);
    assert!(
        matches!(error, StoreError::InvalidBlock { hash } if hash == history.headers[3].hash()),
        "{error:?}"
    );
    assert_eq!(store.info().finalized_number, history.headers[0].number);
}
