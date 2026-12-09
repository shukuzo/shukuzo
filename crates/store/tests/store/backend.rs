use crate::blockchain::{History, settle};
use core::assert_matches;
use core::num::NonZeroU32;
use parity_scale_codec::{DecodeAll as _, Encode};
use sc_client_api::backend::{Backend, BlockImportOperation as _, NewBlockState, TrieCacheContext};
use sc_client_api::in_mem;
use sc_client_api::leaves::LeafSet;
use sc_consensus_grandpa::AuthoritySetHardFork;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::{Store, StoreError, UNFINALIZED_BLOCKS};
use shukuzo_test_support::justification::justification;
use sp_blockchain::{Backend as _, HeaderBackend as _, HeaderMetadata, Info};
use sp_consensus_grandpa::{AuthorityPair, GRANDPA_ENGINE_ID};
use sp_core::traits::{CallContext, CodeExecutor as _, RuntimeCode, WrappedRuntimeCode};
use sp_core::{H256, Pair as _};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{Justifications, OpaqueExtrinsic};
use sp_state_machine::{Backend as _, Ext, OverlayedChanges};
use sp_storage::{ChildInfo, StateVersion, Storage};
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::BTreeMap;
use std::sync::Arc;

type Entries = BTreeMap<Vec<u8>, Vec<u8>>;

/// The child of `parent` reaching `state`, with `body`.
fn child(parent: &Header, state: &Entries, body: &[OpaqueExtrinsic]) -> Header {
    Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root: LayoutV1::<BlakeTwo256>::trie_root(state),
        extrinsics_root: BlakeTwo256::ordered_trie_root(
            body.iter().map(Encode::encode).collect(),
            StateVersion::V0,
        ),
        digest: Default::default(),
    }
}

/// Bootstraps `backend` at `header` with `state`, as the SDK client imports a state.
fn bootstrap<B: Backend<Block>>(backend: &B, header: &Header, state: &Entries) -> H256 {
    let mut operation = backend.begin_operation().unwrap();
    let root = operation
        .reset_storage(
            Storage { top: state.clone(), children_default: Default::default() },
            StateVersion::V1,
        )
        .unwrap();
    operation.set_block_data(header.clone(), None, None, None, NewBlockState::Final).unwrap();
    backend.commit_operation(operation).unwrap();
    root
}

/// Imports `header` over its parent with the writes reaching `state` from `parent`, as
/// `Client::execute_and_import_block` imports an executed block, and `aux` with it.
fn import<B: Backend<Block>>(
    backend: &B,
    header: &Header,
    body: &[OpaqueExtrinsic],
    parent: &Entries,
    state: &Entries,
    leaf: NewBlockState,
    aux: &[(&[u8], &[u8])],
) -> Result<(), StoreError> {
    let changes: Vec<_> = state
        .iter()
        .filter(|(key, value)| parent.get(*key) != Some(value))
        .map(|(key, value)| (key.clone(), Some(value.clone())))
        .chain(parent.keys().filter(|key| !state.contains_key(*key)).map(|key| (key.clone(), None)))
        .collect();
    let mut operation = backend.begin_operation()?;
    backend.begin_state_operation(&mut operation, header.parent_hash)?;
    // reason: the SDK client computes the root over the parent state and hands its transaction on.
    let (root, transaction) = operation.state()?.unwrap().storage_root(
        changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    assert_eq!(root, header.state_root);
    operation.update_db_storage(transaction)?;
    operation.update_storage(changes, Vec::new())?;
    operation.update_transaction_index(Vec::new())?;
    operation.set_block_data(header.clone(), Some(body.to_vec()), None, None, leaf)?;
    operation.insert_aux(aux.iter().map(|(key, value)| (key.to_vec(), Some(value.to_vec()))))?;
    Ok(backend.commit_operation(operation)?)
}

/// Marks `blocks` finalized in one operation, the last with its justification, as
/// `Client::apply_finality` marks a route, with `aux`.
fn finalize<B: Backend<Block>>(
    backend: &B,
    blocks: &[H256],
    justification: Vec<u8>,
    aux: &[(&[u8], &[u8])],
) -> Result<(), StoreError> {
    let mut operation = backend.begin_operation()?;
    let (last, route) = blocks.split_last().unwrap();
    for hash in route {
        operation.mark_finalized(*hash, None)?;
    }
    operation.mark_finalized(*last, Some((GRANDPA_ENGINE_ID, justification)))?;
    operation.insert_aux(aux.iter().map(|(key, value)| (key.to_vec(), Some(value.to_vec()))))?;
    Ok(backend.commit_operation(operation)?)
}

#[test]
fn committed_best_heads_report_forks_and_lag() {
    use tokio::sync::broadcast::error::TryRecvError;

    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let (root, state) = (&history.headers[0], &history.states[0]);
    let (empty, mut updates) = store.subscribe_best_heads();
    assert_eq!(empty, (0, H256::zero()));
    let _ = bootstrap(&*store, root, state);
    let tip = |header: &Header| (header.number, header.hash());
    assert_eq!(updates.try_recv(), Ok(tip(root)));

    let (original, original_state) = (&history.headers[1], &history.states[1]);
    let body = history.bodies[1].as_deref().unwrap();
    import(&*store, original, body, state, original_state, NewBlockState::Best, &[]).unwrap();
    assert_eq!(updates.try_recv(), Ok(tip(original)));
    let mut fork_state = state.clone();
    let _ = fork_state.insert(b"a".to_vec(), vec![99; 8]);
    let fork = child(root, &fork_state, &[]);
    import(&*store, &fork, &[], state, &fork_state, NewBlockState::Normal, &[]).unwrap();
    assert_eq!(updates.try_recv(), Err(TryRecvError::Empty));

    let set_head = |hash| {
        let mut operation = store.begin_operation().unwrap();
        operation.mark_head(hash).unwrap();
        store.commit_operation(operation).map_err(Box::new)
    };
    assert!(set_head(H256::repeat_byte(99)).is_err());
    assert_eq!(updates.try_recv(), Err(TryRecvError::Empty));
    set_head(fork.hash()).unwrap();
    assert_eq!(updates.try_recv(), Ok(tip(&fork)));
    set_head(root.hash()).unwrap();
    assert_eq!(updates.try_recv(), Ok(tip(root)));
    set_head(root.hash()).unwrap();
    assert_eq!(updates.try_recv(), Err(TryRecvError::Empty));

    for _ in 0..9 {
        set_head(original.hash()).unwrap();
        set_head(fork.hash()).unwrap();
    }
    assert_eq!(updates.try_recv(), Err(TryRecvError::Lagged(2)));
    assert_eq!(updates.try_recv(), Ok(tip(original)));
    drop(updates);

    let (current, mut fresh) = store.subscribe_best_heads();
    assert_eq!(current, tip(&fork));
    assert_eq!(fresh.try_recv(), Err(TryRecvError::Empty));
    set_head(original.hash()).unwrap();
    assert_eq!(fresh.try_recv(), Ok(tip(original)));
    finalize(&*store, &[original.hash()], history.justification(1).unwrap(), &[]).unwrap();
    assert_eq!(fresh.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn reverting_the_best_block_publishes_its_parent() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let (root, head) = (&history.headers[0], &history.headers[1]);
    let (root_state, head_state) = (&history.states[0], &history.states[1]);
    let _ = bootstrap(&*store, root, root_state);
    import(
        &*store,
        head,
        history.bodies[1].as_deref().unwrap(),
        root_state,
        head_state,
        NewBlockState::Best,
        &[],
    )
    .unwrap();
    let (initial, mut updates) = store.subscribe_best_heads();
    assert_eq!(initial, (head.number, head.hash()));

    assert_eq!(store.revert(1, false).unwrap().0, 1);

    assert_eq!(updates.try_recv(), Ok((root.number, root.hash())));
    assert_eq!(store.info().best_hash, root.hash());
}

#[test]
fn a_registration_racing_a_commit_observes_the_new_head_once() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let (root, head) = (&history.headers[0], &history.headers[1]);
    let (root_state, head_state) = (&history.states[0], &history.states[1]);
    let _ = bootstrap(&*store, root, root_state);
    let start = std::sync::Barrier::new(2);
    let (initial, mut updates) = std::thread::scope(|scope| {
        let registration = scope.spawn(|| {
            let _ = start.wait();
            store.subscribe_best_heads()
        });
        let _ = start.wait();
        import(
            &*store,
            head,
            history.bodies[1].as_deref().unwrap(),
            root_state,
            head_state,
            NewBlockState::Best,
            &[],
        )
        .unwrap();
        registration.join().unwrap()
    });

    let committed = (head.number, head.hash());
    if initial == (root.number, root.hash()) {
        assert_eq!(updates.try_recv(), Ok(committed));
    } else {
        assert_eq!(initial, committed);
    }
    assert_eq!(updates.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty));
}

/// What a header-metadata answer carries, comparable across backends: an error by its variant,
/// since the store's carries `sc-client-db`'s words and the in-memory backend's its own.
fn metadata(
    backend: &impl HeaderMetadata<Block, Error = sp_blockchain::Error>,
    hash: H256,
) -> Result<(H256, u32, H256, H256), core::mem::Discriminant<sp_blockchain::Error>> {
    backend
        .header_metadata(hash)
        .map(|metadata| (metadata.hash, metadata.number, metadata.parent, metadata.state_root))
        .map_err(|error| core::mem::discriminant(&error))
}

/// The answers the SDK client reads of one block, comparable across backends.
type Answers = (
    Option<Header>,
    Option<u32>,
    Option<Vec<OpaqueExtrinsic>>,
    Option<Justifications>,
    Result<(H256, u32, H256, H256), core::mem::Discriminant<sp_blockchain::Error>>,
    Option<(Option<Vec<u8>>, H256)>,
);

fn answers<B: Backend<Block>>(backend: &B, hash: H256, number: u32) -> Answers
where
    B::Blockchain: HeaderMetadata<Block, Error = sp_blockchain::Error>,
{
    let chain = backend.blockchain();
    let header = chain.header(hash).unwrap();
    let state = (if backend.have_state_at(hash, number) {
        Some(backend.state_at(hash, TrieCacheContext::Untrusted).unwrap())
    } else {
        None
    })
    .map(|state| {
        (state.storage(b"a").unwrap(), state.storage_root(core::iter::empty(), StateVersion::V1).0)
    });
    (
        header,
        chain.number(hash).unwrap(),
        chain.body(hash).unwrap(),
        chain.justifications(hash).unwrap(),
        metadata(chain, hash),
        state,
    )
}

/// Info without the genesis hash: the SDK's is the inserted block 0, the store's the chain's.
fn info(info: Info<Block>) -> Info<Block> {
    Info { genesis_hash: H256::zero(), ..info }
}

/// The in-memory backend's info and leaves as `sc-client-db` reports them: finality displaces
/// the leaves it displaces, and the finalized number is the finalized block's, which the
/// in-memory backend leaves at its first finalized block in its info.
fn reported(reference: &in_mem::Backend<Block>, displaced: &[H256]) -> (Info<Block>, Vec<H256>) {
    let chain = reference.blockchain();
    let leaves: Vec<_> =
        chain.leaves().unwrap().into_iter().filter(|leaf| !displaced.contains(leaf)).collect();
    let reported = chain.info();
    let finalized_number = chain.number(reported.finalized_hash).unwrap().unwrap();
    (
        Info {
            finalized_number,
            finalized_state: reported.finalized_state.map(|(hash, _)| (hash, finalized_number)),
            number_leaves: leaves.len(),
            ..info(reported)
        },
        leaves,
    )
}

/// The store answers the SDK client as the SDK's in-memory backend does over the same operations:
/// a state import, executed blocks on two forks, finality marked along a route with one
/// justification, and the auxiliary writes they carry. Where the in-memory backend leaves a
/// behaviour undefined, the store answers as `sc-client-db` does: finality removes the leaves it
/// displaced, a displaced block keeps its header and loses its body and state, a removed block is
/// gone though pinned, only unfinalized blocks revert, and each refusal carries `sc-client-db`'s
/// error.
#[test]
fn backend_matches_sdk_contract() {
    let history = History::new();

    // `Client::new` writes the chain's genesis as final to an empty store. A store whose first
    // hard fork is later holds it without state, so the client writes it again at its next start.
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let genesis = store.chain().genesis().clone();
    let reference = in_mem::Backend::<Block>::new();
    let stored: &dyn WriteGenesis = &*store;
    for backend in [stored, &reference] {
        backend.write_genesis(&genesis);
    }
    assert_eq!(store.info(), Info { finalized_state: None, ..reference.blockchain().info() });
    assert_eq!(store.leaves().unwrap(), reference.blockchain().leaves().unwrap());
    assert_eq!(store.hash(0).unwrap(), Some(genesis.hash()));
    assert_eq!(store.header(genesis.hash()).unwrap(), Some(genesis.clone()));
    assert_eq!(store.body(genesis.hash()).unwrap(), Some(Vec::new()));
    assert!(!store.have_state_at(genesis.hash(), 0));
    drop(store);
    let store = history.open(directory.path());
    assert_eq!(store.info().finalized_state, None);
    assert_eq!(store.info().number_leaves, 0);
    drop(store);

    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let reference = in_mem::Backend::<Block>::new();
    let (headers, states) = (&history.headers, &history.states);

    assert_eq!(
        bootstrap(&*store, &headers[0], &states[0]),
        bootstrap(&reference, &headers[0], &states[0])
    );
    assert_eq!(
        store
            .state_at(headers[0].hash(), TrieCacheContext::Trusted)
            .unwrap()
            .storage_root(core::iter::empty(), StateVersion::V1)
            .0,
        headers[0].state_root
    );
    let mut fork_state = states[1].clone();
    let _ = fork_state.insert(b"a".to_vec(), vec![9; 8]);
    let fork = child(&headers[1], &fork_state, &[]);
    let mut hashes: Vec<_> = headers.iter().map(|header| (header.hash(), header.number)).collect();
    hashes.extend([(fork.hash(), fork.number), (H256::repeat_byte(7), fork.number)]);
    let compare = |stage: &str, hashes: &[(H256, u32)], displaced: &[H256]| {
        let (expected, leaves) = reported(&reference, displaced);
        assert_eq!(info(store.info()), expected, "{stage}");
        assert_eq!(store.leaves().unwrap(), leaves, "{stage}");
        for (hash, number) in hashes {
            assert_eq!(
                answers(&*store, *hash, *number),
                answers(&reference, *hash, *number),
                "{stage}: {hash:?}"
            );
        }
        for number in headers[0].number - 1..=headers[4].number + 1 {
            assert_eq!(
                store.hash(number).unwrap(),
                reference.blockchain().hash(number).unwrap(),
                "{stage}: {number}"
            );
        }
    };
    compare("bootstrap", &hashes, &[]);

    let stored: &dyn ImportAll = &*store;
    for backend in [stored, &reference] {
        backend.import_all(&history, &fork, &fork_state);
    }
    compare("unfinalized", &hashes, &[]);
    for from in [headers[4].hash(), fork.hash()] {
        for to in [headers[3].hash(), fork.hash(), headers[0].hash()] {
            let route = |backend: &dyn HeaderMetadata<Block, Error = sp_blockchain::Error>| {
                let route = sp_blockchain::tree_route(backend, from, to).unwrap();
                (
                    route.common_block().hash,
                    route.retracted().iter().map(|block| block.hash).collect::<Vec<_>>(),
                    route.enacted().iter().map(|block| block.hash).collect::<Vec<_>>(),
                )
            };
            assert_eq!(route(&*store), route(reference.blockchain()));
        }
    }
    assert_eq!(store.children(headers[1].hash()).unwrap(), [fork.hash(), headers[2].hash()]);
    assert_eq!(store.get_aux(b"imported").unwrap(), reference.get_aux(b"imported").unwrap());

    // A route finalized by its last block's justification, which the authority fold verifies.
    let justification = history.justification(2).unwrap();
    let stored: &dyn FinalizeAll = &*store;
    for backend in [stored, &reference] {
        backend.finalize_all(&[headers[1].hash(), headers[2].hash()], justification.clone());
    }
    assert_eq!(store.info().finalized_state, Some((headers[2].hash(), headers[2].number)));
    hashes.retain(|(hash, _)| *hash != fork.hash());
    compare("finalized", &hashes, &[fork.hash()]);
    assert_eq!(store.header(fork.hash()).unwrap(), Some(fork.clone()));
    assert_eq!(store.number(fork.hash()).unwrap(), Some(fork.number));
    assert_eq!(store.body(fork.hash()).unwrap(), None);
    assert_eq!(store.justifications(fork.hash()).unwrap(), None);
    assert!(!store.have_state_at(fork.hash(), fork.number));
    assert_eq!(store.get_aux(b"finalized").unwrap(), Some(b"route".to_vec()));
    assert_eq!(
        store
            .state_at(fork.hash(), TrieCacheContext::Untrusted)
            .err()
            .map(|error| error.to_string()),
        Some(format!("UnknownBlock: State already discarded for {:?}", fork.hash()))
    );

    // Each finalized block extends the last, its own block imported final included, and an
    // unknown one is refused, as `sc-client-db` refuses them.
    let refused = |result: sp_blockchain::Result<()>| match result {
        Err(sp_blockchain::Error::NonSequentialFinalization(message)) => message,
        other => format!("{other:?}"),
    };
    let unknown = H256::repeat_byte(7);
    assert_eq!(
        refused(store.finalize_block(headers[4].hash(), None)),
        format!("Last finalized {:?} not parent of {:?}", headers[2].hash(), headers[4].hash())
    );
    assert_eq!(
        refused(store.finalize_block(headers[1].hash(), None)),
        format!("Last finalized {:?} not parent of {:?}", headers[2].hash(), headers[1].hash())
    );
    assert_eq!(
        store.finalize_block(unknown, None).map_err(|error| error.to_string()),
        Err(format!("UnknownBlock: Expect header: {unknown}"))
    );
    let mut final_state = states[3].clone();
    let _ = final_state.insert(b"b".to_vec(), vec![3]);
    let final_block = child(&headers[3], &final_state, &[]);
    assert_eq!(
        refused(
            import(&*store, &final_block, &[], &states[3], &final_state, NewBlockState::Final, &[])
                .map_err(sp_blockchain::Error::from)
        ),
        format!("Last finalized {:?} not parent of {:?}", headers[2].hash(), final_block.hash())
    );
    assert_eq!(store.info().finalized_hash, headers[2].hash());
    // A justification is appended only to a known block of the finalized chain.
    assert_eq!(
        store
            .append_justification(unknown, (GRANDPA_ENGINE_ID, vec![1]))
            .map_err(|error| error.to_string()),
        Err(format!("UnknownBlock: Expect header: {unknown}"))
    );
    assert!(matches!(
        store.append_justification(headers[3].hash(), (GRANDPA_ENGINE_ID, vec![1])),
        Err(sp_blockchain::Error::NotInFinalizedChain)
    ));
    assert_eq!(
        store.state_at(unknown, TrieCacheContext::Untrusted).err().map(|error| error.to_string()),
        Some(format!("UnknownBlock: Header was not found in the database: {unknown:?}"))
    );

    // Only unfinalized blocks revert or are removed, and the best block is never removed.
    let mut extra_state = states[3].clone();
    let _ = extra_state.insert(b"b".to_vec(), vec![1]);
    let extra = child(&headers[3], &extra_state, &[]);
    import(&*store, &extra, &[], &states[3], &extra_state, NewBlockState::Normal, &[]).unwrap();
    // An unknown head is refused, and the best block stays.
    let mut operation = store.begin_operation().unwrap();
    operation.mark_head(H256::repeat_byte(7)).unwrap();
    assert_eq!(
        store.commit_operation(operation).err().map(|error| error.to_string()),
        Some(format!("UnknownBlock: Cannot set head {:?}", H256::repeat_byte(7)))
    );
    assert_eq!(store.info().best_hash, headers[4].hash());
    // A known head that would retract the finalized head, a displaced fork block or a finalized
    // block below the head, is refused as `sc-client-db` refuses it, and the best block stays.
    for head in [fork.hash(), headers[1].hash()] {
        let mut operation = store.begin_operation().unwrap();
        operation.mark_head(head).unwrap();
        assert!(matches!(
            store.commit_operation(operation),
            Err(sp_blockchain::Error::NotInFinalizedChain)
        ));
        assert_eq!(store.info().best_hash, headers[4].hash());
    }

    // A head the operation marks wins over its own block's best state, as `sc-client-db` sets it.
    let mut marked_state = states[3].clone();
    let _ = marked_state.insert(b"b".to_vec(), vec![2]);
    let marked = child(&headers[3], &marked_state, &[]);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, headers[3].hash()).unwrap();
    let (_, transaction) = operation
        .state()
        .unwrap()
        .unwrap()
        .storage_root(core::iter::once((b"b".as_slice(), Some(&[2][..]))), StateVersion::V1);
    operation.update_db_storage(transaction).unwrap();
    operation.update_storage(vec![(b"b".to_vec(), Some(vec![2]))], Vec::new()).unwrap();
    operation
        .set_block_data(marked.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    operation.mark_head(headers[4].hash()).unwrap();
    store.commit_operation(operation).unwrap();
    assert_eq!(store.info().best_hash, headers[4].hash());
    store.remove_leaf_block(marked.hash()).unwrap();
    let refused = |hash: H256| store.remove_leaf_block(hash).map_err(|error| error.to_string());
    assert_eq!(
        refused(headers[4].hash()),
        Err(format!("Backend error: Can't remove best block {:?}", headers[4].hash()))
    );
    for hash in [headers[3].hash(), headers[2].hash()] {
        assert_eq!(
            refused(hash),
            Err(format!("Backend error: Can't remove non-leaf block {hash:?}"))
        );
    }
    assert_eq!(
        refused(fork.hash()),
        Err(format!("UnknownBlock: State already discarded for {:?}", fork.hash()))
    );
    assert_eq!(
        refused(unknown),
        Err(format!("UnknownBlock: Header was not found in the database: {unknown:?}"))
    );
    // A removed block is gone, pinned or not, as `sc-client-db` deletes its lookup key.
    store.pin_block(extra.hash()).unwrap();
    store.remove_leaf_block(extra.hash()).unwrap();
    assert_eq!(
        answers(&*store, extra.hash(), extra.number),
        (
            None,
            None,
            None,
            None,
            Err(core::mem::discriminant(&sp_blockchain::Error::UnknownBlock(String::new()))),
            None
        )
    );
    assert_eq!(
        store.pin_block(extra.hash()).map_err(|error| error.to_string()),
        Err(format!(
            "UnknownBlock: Can not pin block with hash `{:?}`. Block not found.",
            extra.hash()
        ))
    );
    store.unpin_block(extra.hash());
    assert_eq!(store.revert(1, false).unwrap(), (1, Default::default()));
    assert_eq!(store.info().best_hash, headers[3].hash());
    assert_matches!(store.revert(2, true), Err(sp_blockchain::Error::Backend(_)));
    assert_eq!(store.info().best_hash, headers[3].hash());
    assert_eq!(store.revert(1, false).unwrap(), (1, Default::default()));
    assert_eq!(store.info().best_hash, headers[2].hash());
    assert_eq!(store.revert(1, false).unwrap(), (0, Default::default()));
    assert_eq!(store.leaves().unwrap(), [headers[2].hash()]);

    // The store keeps the GRANDPA justification its fold verified and accepts no other.
    assert_eq!(
        store
            .append_justification(headers[2].hash(), (GRANDPA_ENGINE_ID, vec![1]))
            .err()
            .map(|error| error.to_string()),
        reference
            .append_justification(headers[2].hash(), (GRANDPA_ENGINE_ID, vec![1]))
            .err()
            .map(|error| error.to_string()),
    );
    assert!(store.append_justification(headers[1].hash(), (*b"BEEF", vec![1])).is_err());
    assert!(store.usage_info().is_none() && reference.usage_info().is_none());
    assert!(store.offchain_storage().is_none() && reference.offchain_storage().is_none());
    assert_eq!(store.requires_full_sync(), reference.requires_full_sync());
    assert_eq!(store.info().block_gap, None);

    // A non-empty transaction index is refused before anything is held.
    let mut operation = store.begin_operation().unwrap();
    assert!(
        operation
            .update_transaction_index(vec![sp_state_machine::IndexOperation::Renew {
                extrinsic: 0,
                hash: vec![0; 32],
            }])
            .is_err()
    );

    // A second block or head in one operation is refused, as `sc-client-db` asserts.
    operation.set_block_data(headers[2].clone(), None, None, None, NewBlockState::Normal).unwrap();
    assert_eq!(
        operation
            .set_block_data(headers[1].clone(), None, None, None, NewBlockState::Best)
            .map_err(|error| error.to_string()),
        Err("Backend error: Only one block per operation is allowed".to_owned())
    );
    operation.mark_head(headers[2].hash()).unwrap();
    assert_eq!(
        operation.mark_head(headers[1].hash()).map_err(|error| error.to_string()),
        Err("Backend error: Only one set head per operation is allowed".to_owned())
    );
}

/// The genesis operation of `GenesisBlockBuilder`, without committing its state, as a warp-syncing
/// client builds it.
trait WriteGenesis {
    fn write_genesis(&self, genesis: &Header);
}

impl<B: Backend<Block>> WriteGenesis for B {
    fn write_genesis(&self, genesis: &Header) {
        let mut operation = self.begin_operation().unwrap();
        let _ = operation.set_genesis_state(Storage::default(), false, StateVersion::V1).unwrap();
        operation
            .set_block_data(genesis.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        self.commit_operation(operation).unwrap();
    }
}

/// The two operation sequences the contract test runs on each backend.
trait ImportAll {
    fn import_all(&self, history: &History, fork: &Header, fork_state: &Entries);
}

impl<B: Backend<Block>> ImportAll for B {
    fn import_all(&self, history: &History, fork: &Header, fork_state: &Entries) {
        let (headers, states, bodies) = (&history.headers, &history.states, &history.bodies);
        for index in 1..headers.len() {
            import(
                self,
                &headers[index],
                bodies[index].as_deref().unwrap(),
                &states[index - 1],
                &states[index],
                NewBlockState::Best,
                &[(b"imported", &[index as u8])],
            )
            .unwrap();
            if index == 1 {
                import(self, fork, &[], &states[1], fork_state, NewBlockState::Normal, &[])
                    .unwrap();
            }
        }
    }
}

trait FinalizeAll {
    fn finalize_all(&self, blocks: &[H256], justification: Vec<u8>);
}

impl<B: Backend<Block>> FinalizeAll for B {
    fn finalize_all(&self, blocks: &[H256], justification: Vec<u8>) {
        finalize(self, blocks, justification, &[(b"finalized", b"route")]).unwrap();
    }
}

/// A block finalized by its child's justification has none of its own. Appending its proof
/// replaces the immutable file and preserves a reader that captured the prior revision.
#[test]
fn append_justification_revises_a_closed_block_without_a_justification() {
    let mut history = History::new();
    history.justified[1] = false;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    history.import(&store);
    let header = &history.headers[1];
    let hash = header.hash();
    assert!(header.number < store.info().finalized_number);
    assert!(store.has_block_file(header.number..=header.number).unwrap());
    assert_eq!(store.header(hash).unwrap(), Some(header.clone()));
    assert_eq!(store.justifications(hash).unwrap(), None);
    let old = store
        .blocks(&store.authority_set().head().unwrap().clone(), header.number..=header.number, None)
        .unwrap();
    let proof = justification(header, core::slice::from_ref(&history.key), 1, 0).encode();
    store.append_justification(hash, (GRANDPA_ENGINE_ID, proof.clone())).unwrap();
    assert_eq!(
        store.justifications(hash).unwrap(),
        Some(Justifications::from((GRANDPA_ENGINE_ID, proof)))
    );
    assert!(
        old.headers(
            header.number..=header.number,
            shukuzo_store::import::Direction::Forward,
            &mut shukuzo_core::memory::Charge::default(),
            None
        )
        .next()
        .unwrap()
        .unwrap()
        .proof
        .is_none()
    );
    assert_eq!(store.body(hash).unwrap(), history.bodies[1]);
}

/// The client's finality commits as SDK GRANDPA finalized it, as `sc-client-db` commits it: a
/// block finalized without a justification, as GRANDPA's voter finalizes all but every
/// `justification_generation_period`th block, and one whose justification GRANDPA verified
/// before the client, kept as received; untrusted inputs keep the store's own verification.
#[test]
fn client_finality_trusts_sdk_grandpa() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let (headers, states, bodies) = (&history.headers, &history.states, &history.bodies);
    let store = history.open(directory.path());
    let _ = bootstrap(&*store, &headers[0], &states[0]);
    for index in 1..=2 {
        import(
            &*store,
            &headers[index],
            bodies[index].as_deref().unwrap(),
            &states[index - 1],
            &states[index],
            NewBlockState::Best,
            &[],
        )
        .unwrap();
    }
    store.finalize_block(headers[1].hash(), None).unwrap();
    assert_eq!(store.info().finalized_hash, headers[1].hash());
    assert_eq!(store.justifications(headers[1].hash()).unwrap(), None);
    let received = justification(&headers[2], &[AuthorityPair::from_seed(&[2; 32])], 1, 0).encode();
    store.finalize_block(headers[2].hash(), Some((GRANDPA_ENGINE_ID, received.clone()))).unwrap();
    assert_eq!(store.info().finalized_hash, headers[2].hash());
    assert_eq!(
        store.justifications(headers[2].hash()).unwrap(),
        Some(Justifications::from((GRANDPA_ENGINE_ID, received)))
    );
}

/// A finality stall holds the best chain at most `UNFINALIZED_BLOCKS` above the committed head:
/// past that depth, import commits the held best chain through its first segment end without
/// finality, and refuses another block held without state, which it cannot commit. GRANDPA then finalizes below the committed head and
/// past it, and import continues.
#[test]
fn finality_stall_is_bounded() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open_with_blocks_per_file(directory.path(), 2048);
    assert!(store.chain().blocks_per_file() as usize > UNFINALIZED_BLOCKS + 32);
    let _ = bootstrap(&*store, &history.headers[0], &history.states[0]);
    let mut states = vec![history.states[0].clone()];
    let mut headers = vec![history.headers[0].clone()];
    let next = |headers: &mut Vec<Header>, states: &mut Vec<Entries>| {
        let mut state = states[states.len() - 1].clone();
        let _ = state.insert(b"a".to_vec(), (headers.len() as u64).to_le_bytes().to_vec());
        headers.push(child(&headers[headers.len() - 1], &state, &[]));
        states.push(state);
    };
    let executed = |headers: &mut Vec<Header>, states: &mut Vec<Entries>| {
        next(headers, states);
        let index = headers.len() - 1;
        import(
            &*store,
            &headers[index],
            &[],
            &states[index - 1],
            &states[index],
            NewBlockState::Best,
            &[],
        )
    };
    let at = |header: &Header| Some((header.number, header.hash()));
    for _ in 0..UNFINALIZED_BLOCKS {
        executed(&mut headers, &mut states).unwrap();
    }
    assert_eq!(store.head(), at(&headers[0]));

    executed(&mut headers, &mut states).unwrap();
    let end = 2;
    assert_eq!(headers[end].number, shukuzo_store::SEGMENT_BLOCKS - 1);
    assert_eq!((store.head(), store.finalized_head()), (at(&headers[end]), at(&headers[0])));
    assert_eq!(store.info().finalized_hash, headers[0].hash());
    assert_eq!(store.info().best_hash, headers[UNFINALIZED_BLOCKS + 1].hash());
    for _ in 1..end {
        executed(&mut headers, &mut states).unwrap();
    }
    assert_eq!(store.head(), at(&headers[end]), "the held blocks are back at their bound");

    next(&mut headers, &mut states);
    let index = headers.len() - 1;
    let unexecuted = || -> Result<(), StoreError> {
        let mut operation = store.begin_operation()?;
        operation.set_block_data(
            headers[index].clone(),
            Some(Vec::new()),
            None,
            None,
            NewBlockState::Best,
        )?;
        Ok(store.commit_operation(operation)?)
    };
    let refused = sp_blockchain::Error::from(unexecuted().unwrap_err()).to_string();
    assert!(refused.contains(&StoreError::TooManyUnfinalizedBlocks.to_string()), "{refused}");
    assert_eq!(store.info().best_number, headers[index - 1].number);
    assert_eq!(store.leaves().unwrap(), [headers[index - 1].hash()]);
    assert_eq!(store.head(), at(&headers[end]));

    let below = &headers[end - 1];
    finalize(
        &*store,
        &[below.hash()],
        justification(below, core::slice::from_ref(&history.key), 1, 0).encode(),
        &[],
    )
    .unwrap();
    assert_eq!((store.head(), store.finalized_head()), (at(&headers[end]), at(below)));
    let finalized = headers[index - 1].clone();
    finalize(
        &*store,
        &headers[end..index].iter().map(Header::hash).collect::<Vec<_>>(),
        justification(&finalized, core::slice::from_ref(&history.key), 1, 0).encode(),
        &[],
    )
    .unwrap();
    assert_eq!((store.head(), store.finalized_head()), (at(&finalized), at(&finalized)));
    unexecuted().unwrap();
    assert_eq!(store.info().best_hash, headers[index].hash());
    assert_eq!(
        store
            .state_at(finalized.hash(), TrieCacheContext::Untrusted)
            .unwrap()
            .storage(b"a")
            .unwrap(),
        states[index - 1].get(&b"a"[..]).cloned()
    );
    settle(&store);
}

/// A block's import operation commits the block with the auxiliary writes it carries, as
/// `sc-client-db` commits them, so a restart while a GRANDPA set change is pending keeps both the
/// block signalling it and GRANDPA's record of it. Nothing is imported again, which GRANDPA would
/// refuse as a duplicate change, and the held blocks finalize after the restart, the change
/// enacted.
#[test]
fn restart_keeps_pending_change() {
    use shukuzo_store::finality::record::GRANDPA_AUTHORITY_SET;

    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let (headers, states) = (&history.headers, &history.states);
    let store = history.open(directory.path());
    let _ = bootstrap(&*store, &headers[0], &states[0]);
    let next = AuthorityPair::from_seed(&[3; 32]);
    let mut change = child(&headers[0], &states[1], &[]);
    change.digest.push(sp_runtime::generic::DigestItem::Consensus(
        GRANDPA_ENGINE_ID,
        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
            sp_consensus_grandpa::ScheduledChange {
                next_authorities: vec![(next.public(), 1)],
                delay: 1,
            },
        )
        .encode(),
    ));
    let enacted = child(&change, &states[2], &[]);
    let pending = {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = history.open_with(
            directory.path(),
            32,
            &[AuthoritySetHardFork {
                set_id: 0,
                block: (change.hash(), change.number),
                authorities: vec![(history.key.public(), 1)],
                last_finalized: None,
            }],
        );
        let finalized =
            store.authority_set().advance(core::slice::from_ref(&change), None).unwrap().unwrap();
        {
            let _import = store.import_lock().write();
            let _ = store
                .bootstrap(
                    states[1].iter().map(|(key, value)| {
                        Ok(shukuzo_store::Row {
                            child: None,
                            key: key.clone(),
                            value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                        })
                    }),
                    &finalized,
                    None,
                )
                .unwrap();
        }
        store.get_aux(GRANDPA_AUTHORITY_SET).unwrap().unwrap()
    };
    let recorded =
        sc_consensus_grandpa::AuthoritySet::<H256, u32>::decode_all(&mut pending.as_slice())
            .unwrap();
    assert_eq!(
        recorded
            .enacts_standard_change(enacted.hash(), enacted.number, &|base, target| {
                Ok::<_, StoreError>(*base == change.hash() && *target == enacted.hash())
            })
            .unwrap(),
        Some(true)
    );
    let settled = shukuzo_store::finality::record::grandpa(
        1,
        vec![(next.public(), 1)],
        vec![(0, enacted.number)],
    );
    import(
        &*store,
        &change,
        &[],
        &states[0],
        &states[1],
        NewBlockState::Best,
        &[(GRANDPA_AUTHORITY_SET, &pending)],
    )
    .unwrap();
    import(
        &*store,
        &enacted,
        &[],
        &states[1],
        &states[2],
        NewBlockState::Best,
        &[(b"imported", b"2")],
    )
    .unwrap();
    drop(store);

    let store = history.open(directory.path());
    assert_eq!(store.header(change.hash()).unwrap(), Some(change.clone()));
    assert_eq!(store.header(enacted.hash()).unwrap(), Some(enacted.clone()));
    assert_eq!(store.info().best_hash, enacted.hash());
    assert_eq!(store.leaves().unwrap(), [enacted.hash()]);
    assert!(store.have_state_at(enacted.hash(), enacted.number));
    assert_eq!(store.get_aux(GRANDPA_AUTHORITY_SET).unwrap(), Some(pending));
    assert_eq!(store.get_aux(b"imported").unwrap(), Some(b"2".to_vec()));
    finalize(
        &*store,
        &[change.hash()],
        justification(&change, core::slice::from_ref(&history.key), 1, 0).encode(),
        &[],
    )
    .unwrap();
    finalize(
        &*store,
        &[enacted.hash()],
        justification(&enacted, core::slice::from_ref(&history.key), 1, 0).encode(),
        &[(GRANDPA_AUTHORITY_SET, &settled)],
    )
    .unwrap();
    drop(store);
    let store = history.open(directory.path());
    assert_eq!(store.info().finalized_hash, enacted.hash());
    assert_eq!(
        store.state_at(enacted.hash(), TrieCacheContext::Untrusted).unwrap().storage(b"a").unwrap(),
        states[2].get(&b"a"[..]).cloned()
    );
    assert_eq!(store.get_aux(GRANDPA_AUTHORITY_SET).unwrap(), Some(settled));
    assert_eq!(store.authority_set().set_id(), 1);
}

/// An idle closing pass without new commits writes nothing.
#[test]
fn idle_closing_writes_nothing() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let (headers, states, bodies) = (&history.headers, &history.states, &history.bodies);
    let store = history.open(directory.path());
    let _ = bootstrap(&*store, &headers[0], &states[0]);
    import(
        &*store,
        &headers[1],
        bodies[1].as_deref().unwrap(),
        &states[0],
        &states[1],
        NewBlockState::Best,
        &[],
    )
    .unwrap();
    let written = || {
        let mut files = std::fs::read_dir(directory.path())
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let metadata = entry.metadata().unwrap();
                (entry.path(), metadata.len(), metadata.modified().unwrap())
            })
            .collect::<Vec<_>>();
        files.sort();
        files
    };
    store.close_all().unwrap();
    let before = written();
    store.close_all().unwrap();
    assert_eq!(written(), before);
}

/// A crash recovers each client operation's blocks and auxiliary writes together: those before
/// the last finality batch survive with
/// the held blocks, and an import after it loses its block and its writes together.
#[test]
fn operations_recover_with_their_aux() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let (headers, states, bodies) = (&history.headers, &history.states, &history.bodies);
    let store = history.open(directory.path());
    let _ = bootstrap(&*store, &headers[0], &states[0]);
    let keys: [&[u8]; 5] = [b"0", b"1", b"2", b"3", b"4"];
    let block = |index: usize| {
        import(
            &*store,
            &headers[index],
            bodies[index].as_deref().unwrap(),
            &states[index - 1],
            &states[index],
            NewBlockState::Best,
            &[(keys[index], b"imported")],
        )
        .unwrap();
    };
    block(1);
    block(2);
    finalize(
        &*store,
        &[headers[1].hash()],
        history.justification(1).unwrap(),
        &[(b"finalized", b"1")],
    )
    .unwrap();
    block(3);
    let image = shukuzo_test_utils::directory::scratch();
    let image = image.path().join("store");
    shukuzo_test_utils::directory::copy(directory.path(), &image);
    drop(store);
    let recovered = history.open(&image);
    let info = recovered.info();
    assert_eq!((info.finalized_hash, info.best_hash), (headers[1].hash(), headers[2].hash()));
    assert_eq!(
        [1, 2, 3].map(|index| (
            recovered.header(headers[index].hash()).unwrap().is_some(),
            recovered.get_aux(keys[index]).unwrap().is_some()
        )),
        [(true, true), (true, true), (false, false)]
    );
    assert_eq!(recovered.get_aux(b"finalized").unwrap(), Some(b"1".to_vec()));
    assert_eq!(recovered.body(headers[2].hash()).unwrap(), bodies[2].clone());
}

/// `sc-client-db` keeps the headers of blocks finality displaces, so fork-tree pruning
/// (BABE's `prune_finalized`, GRANDPA's) can ask whether such a block descends from the
/// finalized block. The SDK reference answers `false`, and so does the store, after reopening too.
#[test]
fn displaced_block_ancestry_is_answerable() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let reference = in_mem::Backend::<Block>::new();
    let fork = displace_fork(&*store, &history);
    let _ = displace_fork(&reference, &history);
    let finalized = history.headers[1].hash();
    let expected =
        sc_client_api::utils::is_descendent_of(reference.blockchain(), None)(&fork, &finalized)
            .map_err(|error| error.to_string());
    assert_eq!(expected, Ok(false));
    let answered = sc_client_api::utils::is_descendent_of(&*store, None)(&fork, &finalized)
        .map_err(|error| error.to_string());
    assert_eq!(answered, expected);
    drop(store);
    let store = history.open(directory.path());
    let answered = sc_client_api::utils::is_descendent_of(&*store, None)(&fork, &finalized)
        .map_err(|error| error.to_string());
    assert_eq!(answered, expected);
}

fn displace_fork<B: Backend<Block>>(backend: &B, history: &History) -> H256 {
    let (headers, states, bodies) = (&history.headers, &history.states, &history.bodies);
    let _ = bootstrap(backend, &headers[0], &states[0]);
    let mut fork_state = states[0].clone();
    let _ = fork_state.insert(b"a".to_vec(), vec![9; 8]);
    let fork = child(&headers[0], &fork_state, &[]);
    import(
        backend,
        &headers[1],
        bodies[1].as_deref().unwrap(),
        &states[0],
        &states[1],
        NewBlockState::Best,
        &[],
    )
    .unwrap();
    import(backend, &fork, &[], &states[0], &fork_state, NewBlockState::Normal, &[]).unwrap();
    finalize(backend, &[headers[1].hash()], history.justification(1).unwrap(), &[]).unwrap();
    fork.hash()
}

/// Leaves of one height are listed in import order, as the SDK's leaf set lists them, whichever
/// way their hashes order; a block that becomes a leaf again, when its last child is removed or
/// reverted, is appended to its height, as `sc-client-db` updates the leaf set; and the leaves keep
/// their order across reopening.
#[test]
fn leaves_follow_the_sdk_leaf_set() {
    let history = History::new();
    let (headers, states) = (&history.headers, &history.states);
    let forks: Vec<_> = (0..2_u8)
        .map(|index| {
            let mut state = states[0].clone();
            let _ = state.insert(b"a".to_vec(), vec![20 + index; 8]);
            (child(&headers[0], &state, &[]), state)
        })
        .collect();
    for order in [[0, 1], [1, 0]] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = history.open(directory.path());
        let reference = in_mem::Backend::<Block>::new();
        let stored: &dyn Fork = &*store;
        for backend in [stored, &reference] {
            backend.bootstrap_at(&headers[0], &states[0]);
            for index in order {
                let (header, state) = &forks[index];
                backend.fork(header, state, &states[0]);
            }
        }
        let expected = reference.blockchain().leaves().unwrap();
        assert_eq!(expected, order.map(|index| forks[index].0.hash()));
        assert_eq!(store.leaves().unwrap(), expected);
        drop(store);
        let store = history.open(directory.path());
        assert_eq!(store.leaves().unwrap(), expected);
    }

    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let mut reference = LeafSet::<H256, u32>::new();
    let root = (headers[0].clone(), states[0].clone());
    let _ = bootstrap(&*store, &root.0, &root.1);
    let _ = reference.import(root.0.hash(), root.0.number, root.0.parent_hash);
    let mut value = 0;
    let mut block = |store: &Store, parent: &(Header, Entries), leaf: NewBlockState| {
        value += 1;
        let mut state = parent.1.clone();
        let _ = state.insert(b"a".to_vec(), vec![value; 8]);
        let header = child(&parent.0, &state, &[]);
        import(store, &header, &[], &parent.1, &state, leaf, &[]).unwrap();
        (header, state)
    };
    let a1 = block(&store, &root, NewBlockState::Normal);
    let b1 = block(&store, &root, NewBlockState::Normal);
    let a2 = block(&store, &a1, NewBlockState::Normal);
    let c1 = block(&store, &root, NewBlockState::Normal);
    for (header, _) in [&a1, &b1, &a2, &c1] {
        let _ = reference.import(header.hash(), header.number, header.parent_hash);
    }
    store.remove_leaf_block(a2.0.hash()).unwrap();
    let _ = reference.remove(a2.0.hash(), a2.0.number, Some(a1.0.hash()));
    let b2 = block(&store, &b1, NewBlockState::Best);
    let b3 = block(&store, &b2, NewBlockState::Best);
    for (header, _) in [&b2, &b3] {
        let _ = reference.import(header.hash(), header.number, header.parent_hash);
    }
    let reopened = |store: Arc<Store>, reference: &LeafSet<H256, u32>| {
        assert_eq!(store.leaves().unwrap(), reference.hashes());
        drop(store);
        let store = history.open(directory.path());
        assert_eq!(store.leaves().unwrap(), reference.hashes());
        store
    };
    let store = reopened(store, &reference);
    assert_eq!(store.revert(2, false).unwrap().0, 2);
    reference.revert(b1.0.hash(), b1.0.number);
    assert_eq!(store.info().best_hash, b1.0.hash());
    let _ = reopened(store, &reference);
    assert_eq!(reference.hashes(), [c1.0.hash(), a1.0.hash(), b1.0.hash()]);
}

/// The import of one fork block of the leaf-order test, on each backend.
trait Fork {
    fn bootstrap_at(&self, header: &Header, state: &Entries);
    fn fork(&self, header: &Header, state: &Entries, parent: &Entries);
}

impl<B: Backend<Block>> Fork for B {
    fn bootstrap_at(&self, header: &Header, state: &Entries) {
        let _ = bootstrap(self, header, state);
    }

    fn fork(&self, header: &Header, state: &Entries, parent: &Entries) {
        import(self, header, &[], parent, state, NewBlockState::Normal, &[]).unwrap();
    }
}

/// A block imported without state, as `ExecuteIfPossible` imports one over pruned state or a
/// block without a body, has no state: `have_state_at` and `state_at` say so, and finality
/// refuses it, because the store keeps every finalized block's state.
#[test]
fn stateless_block_has_no_state() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let (headers, states) = (&history.headers, &history.states);
    let store = history.open(directory.path());
    let _ = bootstrap(&*store, &headers[0], &states[0]);
    for body in [None, history.bodies[1].clone()] {
        let mut operation = store.begin_operation().unwrap();
        operation
            .set_block_data(headers[1].clone(), body, None, None, NewBlockState::Best)
            .unwrap();
        store.commit_operation(operation).unwrap();
        assert_eq!(store.info().best_hash, headers[1].hash());
        assert!(!store.have_state_at(headers[1].hash(), headers[1].number));
        assert_eq!(
            store
                .state_at(headers[1].hash(), TrieCacheContext::Untrusted)
                .err()
                .map(|error| error.to_string()),
            Some(format!("UnknownBlock: State already discarded for {:?}", headers[1].hash()))
        );
        let refused = sp_blockchain::Error::from(
            finalize(&*store, &[headers[1].hash()], history.justification(1).unwrap(), &[])
                .unwrap_err(),
        )
        .to_string();
        assert!(
            refused.contains(&StoreError::InvalidBlock { hash: headers[1].hash() }.to_string()),
            "{refused}"
        );
        assert_eq!(store.info().finalized_hash, headers[0].hash());
    }
    // A leaf without state is not removed, as `sc-client-db` refuses it.
    let stateless = Header {
        number: headers[1].number,
        parent_hash: headers[0].hash(),
        state_root: H256::repeat_byte(3),
        extrinsics_root: H256::repeat_byte(4),
        digest: Default::default(),
    };
    let mut operation = store.begin_operation().unwrap();
    operation.set_block_data(stateless.clone(), None, None, None, NewBlockState::Normal).unwrap();
    store.commit_operation(operation).unwrap();
    assert_eq!(
        store.remove_leaf_block(stateless.hash()).map_err(|error| error.to_string()),
        Err(format!("UnknownBlock: State already discarded for {:?}", stateless.hash()))
    );
    assert!(store.leaves().unwrap().contains(&stateless.hash()));
}

/// A revert counts the blocks above the best block it removes, as `sc-client-db` counts them from
/// the last highest leaf, stepping from that leaf's branch to the best block at the best block's
/// number, and leaves no leaf above the new best block: their blocks keep only their headers.
#[test]
fn revert_counts_blocks_above_best() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let (headers, states, bodies) = (&history.headers, &history.states, &history.bodies);
    let store = history.open(directory.path());
    let _ = bootstrap(&*store, &headers[0], &states[0]);
    import(
        &*store,
        &headers[1],
        bodies[1].as_deref().unwrap(),
        &states[0],
        &states[1],
        NewBlockState::Best,
        &[],
    )
    .unwrap();
    let fork = |store: &Store, parent: &Header, parent_state: &Entries, value: u8, leaf| {
        let mut state = parent_state.clone();
        let _ = state.insert(b"a".to_vec(), vec![value; 8]);
        let header = child(parent, &state, &[]);
        import(store, &header, &[], parent_state, &state, leaf, &[]).unwrap();
        (header, state)
    };
    let (high, high_state) = fork(&store, &headers[1], &states[1], 30, NewBlockState::Normal);
    let (highest, _) = fork(&store, &high, &high_state, 31, NewBlockState::Normal);
    let (low, low_state) = fork(&store, &headers[0], &states[0], 40, NewBlockState::Normal);
    let (lower, lower_state) = fork(&store, &low, &low_state, 41, NewBlockState::Normal);
    let (lowest, _) = fork(&store, &lower, &lower_state, 42, NewBlockState::Normal);
    assert_eq!(store.info().best_hash, headers[1].hash());
    assert_eq!(store.revert(1, false).unwrap(), (3, Default::default()));
    assert_eq!(store.info().best_hash, headers[0].hash());
    assert_eq!(store.leaves().unwrap(), [headers[0].hash()]);
    for removed in [&lowest, &lower, &headers[1]] {
        assert_eq!(store.header(removed.hash()).unwrap(), None);
    }
    for displaced in [&low, &high, &highest] {
        assert_eq!(store.header(displaced.hash()).unwrap(), Some(displaced.clone()));
        assert!(!store.have_state_at(displaced.hash(), displaced.number));
    }
    drop(store);
    let store = history.open(directory.path());
    assert_eq!(store.leaves().unwrap(), [headers[0].hash()]);
    assert_eq!(store.header(low.hash()).unwrap(), Some(low.clone()));

    // reason: SDK client/db/src/lib.rs:1439 canonicalizes best minus delay;
    // keep the one sibling level noncanonical until the explicit revert.
    let reference = sc_client_db::Backend::<Block>::new_test(8, 1);
    let _ = bootstrap(&reference, &headers[0], &states[0]);
    let siblings = [50, 51].map(|value| {
        let mut state = states[0].clone();
        let _ = state.insert(b"a".to_vec(), vec![value; 8]);
        (child(&headers[0], &state, &[]), state)
    });
    for (index, (header, state)) in siblings.iter().enumerate() {
        let leaf = if index == 0 { NewBlockState::Best } else { NewBlockState::Normal };
        import(&*store, header, &[], &states[0], state, leaf, &[]).unwrap();
        import(&reference, header, &[], &states[0], state, leaf, &[]).unwrap();
        store.pin_block(header.hash()).unwrap();
        reference.pin_block(header.hash()).unwrap();
        assert_eq!(
            store.header(header.hash()).unwrap(),
            reference.blockchain().header(header.hash()).unwrap()
        );
    }
    assert_eq!(store.revert(1, false).unwrap(), reference.revert(1, false).unwrap());
    for (header, _) in &siblings {
        let hash = header.hash();
        // reason: SDK db/lib.rs:2324 reads/caches the header (:671-683) before deleting only
        // KEY_LOOKUP (:2384); the store's caches stay as its reads left them, and it answers the
        // SDK's durable answer, not that stale cache.
        reference.blockchain().remove_header_metadata(hash);
        assert_eq!(store.header(hash).unwrap(), reference.blockchain().header(hash).unwrap());
        assert_eq!(
            store.have_state_at(hash, header.number),
            reference.have_state_at(hash, header.number)
        );
        assert_matches!(
            store.state_at(hash, TrieCacheContext::Untrusted),
            Err(sp_blockchain::Error::UnknownBlock(_))
        );
        assert_matches!(
            reference.state_at(hash, TrieCacheContext::Untrusted),
            Err(sp_blockchain::Error::UnknownBlock(_))
        );
        store.unpin_block(hash);
        reference.unpin_block(hash);
    }

    // reason: both fork levels must remain noncanonical until revert pops the highest one.
    let reference = sc_client_db::Backend::<Block>::new_test(8, 2);
    let _ = bootstrap(&reference, &headers[0], &states[0]);
    let (a1, a1_state) = fork(&store, &headers[0], &states[0], 60, NewBlockState::Normal);
    let (a2, a2_state) = fork(&store, &a1, &a1_state, 61, NewBlockState::Best);
    let (b1, b1_state) = fork(&store, &headers[0], &states[0], 62, NewBlockState::Normal);
    let (b2, b2_state) = fork(&store, &b1, &b1_state, 63, NewBlockState::Normal);
    for (header, parent_state, state, leaf) in [
        (&a1, &states[0], &a1_state, NewBlockState::Normal),
        (&a2, &a1_state, &a2_state, NewBlockState::Best),
        (&b1, &states[0], &b1_state, NewBlockState::Normal),
        (&b2, &b1_state, &b2_state, NewBlockState::Normal),
    ] {
        import(&reference, header, &[], parent_state, state, leaf, &[]).unwrap();
    }
    store.pin_block(a1.hash()).unwrap();
    reference.pin_block(a1.hash()).unwrap();
    assert_eq!(store.revert(1, false).unwrap(), reference.revert(1, false).unwrap());
    for header in [&a1, &b1, &a2, &b2] {
        let hash = header.hash();
        reference.blockchain().remove_header_metadata(hash);
        store.remove_header_metadata(hash);
        let ours = answers(&*store, hash, header.number);
        let expected = answers(&reference, hash, header.number);
        assert_eq!((ours.0, ours.5), (expected.0, expected.5));
        assert_eq!(
            store.have_state_at(hash, header.number),
            reference.have_state_at(hash, header.number)
        );
        assert_eq!(store.have_state_at(hash, header.number), header.number == a1.number);
    }
    store.unpin_block(a1.hash());
    reference.unpin_block(a1.hash());
    assert_eq!(answers(&*store, a1.hash(), a1.number), answers(&reference, a1.hash(), a1.number));
    assert!(store.have_state_at(a1.hash(), a1.number));
}

/// A block imported again, as the SDK client does for `import_existing`, takes its held block's
/// place in import order, so reopening materializes it before its children, and an import
/// without state keeps the state the held block has, as `sc-client-db` keeps it.
#[test]
fn reimported_block_keeps_its_place() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let (headers, states, bodies) = (&history.headers, &history.states, &history.bodies);
    let store = history.open(directory.path());
    let _ = bootstrap(&*store, &headers[0], &states[0]);
    for index in [1, 2, 1] {
        import(
            &*store,
            &headers[index],
            bodies[index].as_deref().unwrap(),
            &states[index - 1],
            &states[index],
            NewBlockState::Normal,
            &[],
        )
        .unwrap();
    }
    let mut operation = store.begin_operation().unwrap();
    operation
        .set_block_data(headers[1].clone(), bodies[1].clone(), None, None, NewBlockState::Normal)
        .unwrap();
    store.commit_operation(operation).unwrap();
    assert!(store.have_state_at(headers[2].hash(), headers[2].number));
    drop(store);
    let store = history.open(directory.path());
    assert!(store.have_state_at(headers[2].hash(), headers[2].number));
    assert_eq!(store.leaves().unwrap(), [headers[2].hash()]);
    finalize(
        &*store,
        &[headers[1].hash(), headers[2].hash()],
        history.justification(2).unwrap(),
        &[],
    )
    .unwrap();
    drop(store);
    let store = history.open(directory.path());
    assert_eq!(store.info().finalized_hash, headers[2].hash());
    assert_eq!(store.leaves().unwrap(), [headers[2].hash()]);
}

/// A state import makes its block the finalized head and displaces every held block that does not
/// descend from it, as finality does, so no leaf or best block lies beside or below the head.
#[test]
fn state_import_displaces_held_blocks() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let genesis = store.chain().genesis().clone();
    store.write_genesis(&genesis);
    let stateless = Header {
        number: 1,
        parent_hash: genesis.hash(),
        state_root: H256::repeat_byte(1),
        extrinsics_root: H256::repeat_byte(2),
        digest: Default::default(),
    };
    let mut operation = store.begin_operation().unwrap();
    operation.set_block_data(stateless.clone(), None, None, None, NewBlockState::Best).unwrap();
    store.commit_operation(operation).unwrap();
    let _ = bootstrap(&*store, &history.headers[0], &history.states[0]);
    let expected = (history.headers[0].hash(), vec![history.headers[0].hash()]);
    assert_eq!((store.info().best_hash, store.leaves().unwrap()), expected);
    drop(store);
    let store = history.open(directory.path());
    assert_eq!((store.info().best_hash, store.leaves().unwrap()), expected);
    assert_eq!(store.header(stateless.hash()).unwrap(), Some(stateless));

    drop(store);
    let mut descendants = History::with(1, core::array::from_fn(|_| Vec::new()));
    descendants.headers[0] = child(&genesis, &descendants.states[0], &[]);
    for index in 1..descendants.headers.len() {
        descendants.headers[index] = child(
            &descendants.headers[index - 1],
            &descendants.states[index],
            descendants.bodies[index].as_deref().unwrap(),
        );
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let store = descendants.open(directory.path());
    assert_eq!(store.chain().genesis(), &genesis);
    store.write_genesis(&genesis);
    for header in descendants.headers.iter().take(3) {
        let mut operation = store.begin_operation().unwrap();
        operation.set_block_data(header.clone(), None, None, None, NewBlockState::Best).unwrap();
        store.commit_operation(operation).unwrap();
        assert_eq!(store.header(header.hash()).unwrap(), Some(header.clone()));
        assert!(!store.have_state_at(header.hash(), header.number));
    }
    assert_eq!(store.leaves().unwrap(), [descendants.headers[2].hash()]);
    let target = &descendants.headers[0];
    let _ = bootstrap(&*store, target, &descendants.states[0]);
    let retained = |store: &Store| {
        assert_eq!(store.info().finalized_hash, target.hash());
        assert_eq!(store.info().best_hash, target.hash());
        assert_eq!(
            store.leaves().unwrap(),
            [descendants.headers[2].hash()],
            "only the terminal descendant is a leaf after the first state import"
        );
        for header in &descendants.headers[1..=2] {
            assert_eq!(store.header(header.hash()).unwrap(), Some(header.clone()));
            assert!(!store.have_state_at(header.hash(), header.number));
        }
        let state = store.state_at(target.hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(*state.root(), target.state_root);
        assert_eq!(
            state
                .pairs(Default::default())
                .unwrap()
                .map(Result::unwrap)
                .collect::<BTreeMap<_, _>>(),
            descendants.states[0]
        );
    };
    retained(&store);
    drop(store);
    let store = descendants.open(directory.path());
    retained(&store);

    drop(store);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = descendants.open(directory.path());
    store.write_genesis(&genesis);
    let sibling = Header { state_root: H256::repeat_byte(99), ..descendants.headers[2].clone() };
    for header in [target, &descendants.headers[1], &sibling, &descendants.headers[2]] {
        let mut operation = store.begin_operation().unwrap();
        operation.set_block_data(header.clone(), None, None, None, NewBlockState::Normal).unwrap();
        store.commit_operation(operation).unwrap();
    }
    let expected = [sibling.hash(), descendants.headers[2].hash()];
    assert_eq!(store.leaves().unwrap(), expected);
    let _ = bootstrap(&*store, target, &descendants.states[0]);
    assert_eq!(store.leaves().unwrap(), expected);
    drop(store);
    let store = descendants.open(directory.path());
    assert_eq!(store.leaves().unwrap(), expected);
}

/// A state import closes the imported state's snapshot before it returns, so the SDK client
/// imports no block while it closes; the first history point's snapshot, due once the block
/// after it is final, is left to the closing thread.
#[test]
fn bootstrap_snapshots_close_in_their_operations() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    let _ = bootstrap(&*store, &history.headers[0], &history.states[0]);
    assert_eq!(store.boundary().unwrap(), None);
    import(
        &*store,
        &history.headers[1],
        history.bodies[1].as_deref().unwrap(),
        &history.states[0],
        &history.states[1],
        NewBlockState::Best,
        &[],
    )
    .unwrap();
    finalize(&*store, &[history.headers[1].hash()], history.justification(1).unwrap(), &[])
        .unwrap();
    let point = history.headers[1].number;
    assert_eq!(store.boundary().unwrap(), Some(point..=point));
    assert_eq!(store.close().unwrap(), Some(point..=point));
    assert_eq!(store.boundary().unwrap(), None);
}

/// A state import carries each child trie without its root in the top state, as the SDK client's
/// `Storage` from warp sync carries it; the store keeps the child's root as the trie state holds
/// it, so the imported state answers its header's root and the child's values across a reopen.
#[test]
fn state_import_keeps_child_roots() {
    let history = History::new();
    let child = ChildInfo::new_default(b"child");
    let storage = shukuzo_test_support::generated::storage(
        history.states[0].clone(),
        [(child.clone(), BTreeMap::from([(b"k".to_vec(), b"v".to_vec())]))],
    );
    let header = Header {
        state_root: sp_state_machine::new_in_mem::<BlakeTwo256>()
            .full_storage_root(
                storage.top.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
                storage.children_default.values().map(|child| {
                    (
                        &child.child_info,
                        child
                            .data
                            .iter()
                            .map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
                    )
                }),
                StateVersion::V1,
            )
            .0,
        ..history.headers[0].clone()
    };
    let open = |path: &std::path::Path| {
        Store::open(
            path,
            crate::support::chain::chain(&[AuthoritySetHardFork {
                set_id: 0,
                block: (header.hash(), header.number),
                authorities: vec![(history.key.public(), 1)],
                last_finalized: None,
            }]),
            Vec::new(),
            Some(shukuzo_store::pruning::Pruning::default()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: shukuzo_store::Pools {
                    state: Arc::new(
                        rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                    ),
                    closing: Arc::new(
                        rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                    ),
                    effects: shukuzo_store::sync::testing::observed,
                },
                budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::RANDOMNESS,
        )
        .unwrap()
    };
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path());
    let mut operation = store.begin_operation().unwrap();
    assert_eq!(operation.reset_storage(storage, StateVersion::V1).unwrap(), header.state_root);
    operation.set_block_data(header.clone(), None, None, None, NewBlockState::Final).unwrap();
    store.commit_operation(operation).unwrap();
    drop(store);
    let store = open(directory.path());
    let state = store.state_at(header.hash(), TrieCacheContext::Trusted).unwrap();
    assert_eq!(state.child_storage(&child, b"k").unwrap(), Some(b"v".to_vec()));
    assert_eq!(state.storage_root(core::iter::empty(), StateVersion::V1).0, header.state_root);
}

#[test]
fn concurrent_runtime_reads_exceed_the_read_cache() {
    // reason: caller completion is the event; the enclosing process bounds a genuinely stuck call.
    shukuzo_test_utils::process::alone(|| {
        const CALLERS: u32 = 4;

        let mut history = History::new();
        let mut parent = H256::zero();
        for (state, header) in history.states.iter_mut().zip(&mut history.headers) {
            let _ = state.insert(b"a".to_vec(), vec![7; 4 << 20]);
            header.parent_hash = parent;
            header.state_root = LayoutV1::<BlakeTwo256>::trie_root(state);
            parent = header.hash();
        }
        let directory = shukuzo_test_utils::directory::scratch();
        let store = history.open(directory.path());
        history.import(&store);
        store.close_all().unwrap();
        drop(store);
        let store = Store::open_existing(
            directory.path(),
            crate::support::chain::chain(&history.hard_forks()),
            Vec::new(),
            shukuzo_store::Resources {
                pools: crate::pools(),
                // reason: eight descriptors in all beside the four threads of `crate::pools`.
                budgets: shukuzo_store::Budgets { cache_bytes: 2 << 20 },
                hasher: shukuzo_store::SeedableRandomState::fixed(),
            },
        )
        .unwrap();
        let wasm = wat::parse_str(
            r#"(module
        (import "env" "ext_storage_read_version_1" (func $read (param i64 i64 i32) (result i64)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 8) "a")
        (func $read_value (export "read") (param i32 i32) (result i64) (local $value i32)
            i64.const 4294967304 i64.const 4294967296 i32.const 0 call $read
            i32.wrap_i64 local.tee $value i32.load8_u
            i32.const 1 i32.ne if unreachable end
            local.get $value i32.load offset=1 i32.const 4194304
            i32.ne if unreachable end
            i64.const 4294967296)
        (func (export "read_then_fail") (param i32 i32) (result i64)
            local.get 0 local.get 1 call $read_value drop
            i64.const -1))"#,
        )
        .unwrap();
        let wasm = Arc::new(wasm);
        let executor = shukuzo_executor::Executor::<shukuzo_store::runtime::HostFunctions>::new(
            sc_executor::DEFAULT_HEAP_ALLOC_PAGES,
            NonZeroU32::new(CALLERS).unwrap(),
            NonZeroU32::new(1).unwrap(),
            Some(&shukuzo_test_support::runtime::executor_cache()),
        )
        .unwrap();
        for fail in [false, true] {
            let states: Vec<_> = (0..CALLERS)
                .map(|_| {
                    [0, 4].map(|index| {
                        store
                            .state_at(history.headers[index].hash(), TrieCacheContext::Untrusted)
                            .unwrap()
                    })
                })
                .collect();
            let barrier = Arc::new(std::sync::Barrier::new(CALLERS as usize));
            let mut workers = Vec::new();
            for states in states {
                let (executor, wasm, barrier) =
                    (executor.clone(), Arc::clone(&wasm), Arc::clone(&barrier));
                #[expect(
                    clippy::disallowed_methods,
                    reason = "runtime callers own their inputs and are joined inside the bounded test process"
                )]
                let worker = std::thread::spawn(move || {
                    let code = RuntimeCode {
                        code_fetcher: &WrappedRuntimeCode(wasm.as_slice().into()),
                        hash: BlakeTwo256::hash(wasm.as_slice()).as_bytes().to_vec(),
                        heap_pages: None,
                    };
                    let call = |state: &shukuzo_store::BlockTrie<shukuzo_store::FlatStorage>,
                                method| {
                        let mut overlay = OverlayedChanges::<BlakeTwo256>::default();
                        let mut ext = Ext::new(&mut overlay, state, None);
                        executor
                            .call(&mut ext, &code, method, &[], CallContext::Offchain)
                            .0
                            .map_err(StoreError::from)
                    };
                    let _ = barrier.wait();
                    let failed = if fail { Some(call(&states[0], "read_then_fail")) } else { None };
                    if fail {
                        let _ = barrier.wait();
                    }
                    let result = states
                        .iter()
                        .map(|state| call(state, "read"))
                        .collect::<Result<Vec<_>, _>>();
                    (failed, result)
                });
                workers.push(worker);
            }
            for (caller, worker) in workers.into_iter().enumerate() {
                eprintln!(
                    "waiting until runtime caller {}/{CALLERS} completes; failing read: {fail}",
                    caller + 1,
                );
                let (failed, result) = match worker.join() {
                    Ok(result) => result,
                    Err(panic) => std::panic::resume_unwind(panic),
                };
                if let Some(failed) = failed {
                    let error = failed.unwrap_err();
                    assert!(
                        matches!(
                            error,
                            StoreError::CallRuntime(ref source)
                                if matches!(**source, sc_executor::error::Error::OutputExceedsBounds)
                        ),
                        "{error:?}"
                    );
                }
                assert_eq!(result.unwrap(), [vec![7], vec![7]]);
            }
        }
    });
}

/// A header read before its block is imported answers after the import and after its
/// finality, before and after the store reopens.
#[test]
fn header_read_before_import_answers_after() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let mut store = history.open(directory.path());
    let (headers, states, bodies) = (&history.headers, &history.states, &history.bodies);
    let _ = bootstrap(&*store, &headers[0], &states[0]);
    let hash = headers[1].hash();
    assert_eq!(store.header(hash).unwrap(), None);
    assert_eq!(store.number(hash).unwrap(), None);
    import(
        &*store,
        &headers[1],
        bodies[1].as_deref().unwrap(),
        &states[0],
        &states[1],
        NewBlockState::Best,
        &[],
    )
    .unwrap();
    assert_eq!(store.header(hash).unwrap().as_ref(), Some(&headers[1]));
    finalize(&*store, &[hash], history.justification(1).unwrap(), &[]).unwrap();
    for reopened in [false, true] {
        if reopened {
            drop(store);
            store = history.open(directory.path());
        }
        assert_eq!(store.header(hash).unwrap().as_ref(), Some(&headers[1]));
        assert_eq!(store.number(hash).unwrap(), Some(headers[1].number));
    }
}

/// A fork read while it was a leaf, then displaced and unpinned by finality advancing past its
/// height, answers its header from the displaced rows as the SDK answers it and has no state; the
/// canonical block at its height answers its own header and root, before and after the store
/// reopens.
#[test]
fn displaced_fork_read_before_finality_answers_after() {
    let history = History::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let mut store = history.open(directory.path());
    let reference = in_mem::Backend::<Block>::new();
    let (headers, states) = (&history.headers, &history.states);
    let mut fork_state = states[0].clone();
    let _ = fork_state.insert(b"a".to_vec(), vec![9; 8]);
    let fork = child(&headers[0], &fork_state, &[]);
    advance(&*store, &history, &fork, &fork_state);
    advance(&reference, &history, &fork, &fork_state);
    for reopened in [false, true] {
        if reopened {
            drop(store);
            store = history.open(directory.path());
        }
        assert_eq!(
            store.header(fork.hash()).unwrap(),
            reference.blockchain().header(fork.hash()).unwrap()
        );
        assert!(!store.have_state_at(fork.hash(), fork.number));
        assert!(matches!(
            store.state_at(fork.hash(), TrieCacheContext::Untrusted),
            Err(sp_blockchain::Error::UnknownBlock(reason))
                if reason == format!("State already discarded for {:?}", fork.hash())
        ));
        assert!(matches!(
            store.pin_block(fork.hash()),
            Err(sp_blockchain::Error::UnknownBlock(reason))
                if reason == format!("Unable to pin: state already discarded for `{:?}`", fork.hash())
        ));
        for header in &headers[1..] {
            assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
        }
        let canonical = &headers[1];
        assert!(store.have_state_at(canonical.hash(), canonical.number));
        let state = store.state_at(canonical.hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(
            state.storage_root(core::iter::empty(), StateVersion::V1).0,
            canonical.state_root
        );
        assert_eq!(state.storage(b"a").unwrap().as_ref(), history.states[1].get(&b"a"[..]));
        store.pin_block(canonical.hash()).unwrap();
        store.unpin_block(canonical.hash());
    }
}

/// Imports block 1 and `fork` beside it, reads the fork as a leaf, then finalizes the rest of
/// `history` past the fork's height.
fn advance<B: Backend<Block>>(backend: &B, history: &History, fork: &Header, fork_state: &Entries)
where
    B::Blockchain: HeaderMetadata<Block, Error = sp_blockchain::Error>,
{
    let (headers, states, bodies) = (&history.headers, &history.states, &history.bodies);
    let _ = bootstrap(backend, &headers[0], &states[0]);
    import(
        backend,
        &headers[1],
        bodies[1].as_deref().unwrap(),
        &states[0],
        &states[1],
        NewBlockState::Best,
        &[],
    )
    .unwrap();
    import(backend, fork, &[], &states[0], fork_state, NewBlockState::Normal, &[]).unwrap();
    assert_eq!(backend.blockchain().header(fork.hash()).unwrap().as_ref(), Some(fork));
    assert_eq!(metadata(backend.blockchain(), fork.hash()).map(|(hash, ..)| hash), Ok(fork.hash()));
    finalize(backend, &[headers[1].hash()], history.justification(1).unwrap(), &[]).unwrap();
    for index in 2..headers.len() {
        import(
            backend,
            &headers[index],
            bodies[index].as_deref().unwrap(),
            &states[index - 1],
            &states[index],
            NewBlockState::Best,
            &[],
        )
        .unwrap();
    }
    finalize(
        backend,
        &[headers[2].hash(), headers[3].hash(), headers[4].hash()],
        history.justification(4).unwrap(),
        &[],
    )
    .unwrap();
}

/// Imports the child of `parent` whose writes are `changes`, under the root the backend's state
/// computes for them, as `Client::execute_and_import_block` imports an executed block.
fn apply<B: Backend<Block>>(
    backend: &B,
    parent: &Header,
    changes: Rows,
    children: Children,
) -> Header {
    let mut operation = backend.begin_operation().unwrap();
    backend.begin_state_operation(&mut operation, parent.hash()).unwrap();
    let infos: Vec<_> = children.iter().map(|(name, _)| ChildInfo::new_default(name)).collect();
    let (root, transaction) = operation.state().unwrap().unwrap().full_storage_root(
        changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        infos.iter().zip(&children).map(|(info, (_, rows))| {
            (info, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
        }),
        StateVersion::V1,
    );
    let header = Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root: root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: Default::default(),
    };
    operation.update_db_storage(transaction).unwrap();
    operation.update_storage(changes, children).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    backend.commit_operation(operation).unwrap();
    header
}

type Rows = Vec<(Vec<u8>, Option<Vec<u8>>)>;
type Children = Vec<(Vec<u8>, Rows)>;

/// Each of `keys`' values, every pair in the state of `hash` and every pair of each of
/// `children` there.
type Read = (Vec<Option<Vec<u8>>>, Vec<(Vec<u8>, Vec<u8>)>, Vec<Vec<(Vec<u8>, Vec<u8>)>>);

fn read<B: Backend<Block>>(
    backend: &B,
    hash: H256,
    keys: &[Vec<u8>],
    children: &[Vec<u8>],
) -> Read {
    let state = backend.state_at(hash, TrieCacheContext::Untrusted).unwrap();
    let pairs = |child: Option<ChildInfo>| {
        let mut args = sp_state_machine::IterArgs::default();
        args.child_info = child;
        state.pairs(args).unwrap().map(Result::unwrap).collect()
    };
    (
        keys.iter().map(|key| state.storage(key).unwrap()).collect(),
        pairs(None),
        children.iter().map(|name| pairs(Some(ChildInfo::new_default(name)))).collect(),
    )
}

/// Bootstraps `history`'s first block, writes `held` and `children` in its child and removes
/// `removed` in the next; returns both blocks.
fn remove_after<B: Backend<Block>>(
    backend: &B,
    history: &History,
    held: &Rows,
    children: &Children,
    removed: &[u8],
) -> [Header; 2] {
    let _ = bootstrap(backend, &history.headers[0], &history.states[0]);
    let first = apply(backend, &history.headers[0], held.clone(), children.clone());
    let second = apply(backend, &first, vec![(removed.to_vec(), None)], Vec::new());
    [first, second]
}

/// The store answers the state after `held` and `children`, then `removed`, as the SDK's
/// backend, which reads through the SDK's trie: before finality, after a restart that reloads the
/// held blocks, after finality and after a restart. Returns the SDK's answers.
fn removes_as_the_sdk(held: Rows, children: Children, removed: &[u8], keys: &[Vec<u8>]) -> Read {
    let history = History::new();
    let names: Vec<_> = children.iter().map(|(name, _)| name.clone()).collect();
    let reference = in_mem::Backend::<Block>::new();
    let blocks = remove_after(&reference, &history, &held, &children, removed);
    let expected = read(&reference, blocks[1].hash(), keys, &names);

    let directory = shukuzo_test_utils::directory::scratch();
    let store = history.open(directory.path());
    assert_eq!(remove_after(&*store, &history, &held, &children, removed), blocks);
    let answers = |store: &Store| read(store, blocks[1].hash(), keys, &names);
    assert_eq!(answers(&store), expected, "before finality");
    drop(store);
    let store = history.open(directory.path());
    assert_eq!(answers(&store), expected, "after a restart before finality");
    finalize(
        &*store,
        &[blocks[0].hash(), blocks[1].hash()],
        justification(&blocks[1], core::slice::from_ref(&history.key), 1, 0).encode(),
        &[],
    )
    .unwrap();
    assert_eq!(answers(&store), expected, "after finality");
    drop(store);
    let store = history.open(directory.path());
    assert_eq!(answers(&store), expected, "after a restart");
    expected
}

/// trie-db 0.30, removing an absent key that ends at the slot of a branch with a non-empty
/// partial, a value and two children, removes that branch's value (`remove_inspector`,
/// triedbmut.rs:1372-1375). The block's root commits the state without it.
#[test]
fn removing_an_absent_key_answers_as_the_sdk_trie() {
    let key = |suffix: &[u8]| [&[0x42; 32][..], suffix].concat();
    // The branch's value is hashed under V1, so the removal also drops a value node.
    let held = vec![
        (key(&[0x12, 0x34]), Some(vec![1; 40])),
        (key(&[0x12, 0x34, 0x56]), Some(vec![2; 4])),
        (key(&[0x12, 0x34, 0x78]), Some(vec![3; 4])),
        (key(&[0x15, 0x00]), Some(vec![4; 4])),
    ];
    let removed = key(&[0x12]);
    let keys: Vec<_> = held.iter().map(|(key, _)| key.clone()).chain([removed.clone()]).collect();
    let expected = removes_as_the_sdk(held, Vec::new(), &removed, &keys);
    assert_eq!(
        expected.0,
        [None, Some(vec![2; 4]), Some(vec![3; 4]), Some(vec![4; 4]), None],
        "the SDK's trie keeps the branch's value"
    );
}

/// Removing an absent main key that ends at the slot of a child's root row takes that root, so
/// the SDK's state holds no row of the child from that block on, though none of its nodes
/// changed; the store answers the child empty as well.
#[test]
fn removing_an_absent_key_that_takes_a_child_root_empties_the_child() {
    let child = |name: &[u8], value: u8| {
        (
            name.to_vec(),
            vec![
                (b"key".to_vec(), Some(vec![value; 4])),
                (b"other".to_vec(), Some(vec![value; 40])),
            ],
        )
    };
    let children = vec![child(b"a", 1), child(b"a0", 2), child(b"ap", 3)];
    let roots: Vec<_> = children
        .iter()
        .map(|(name, _)| ChildInfo::new_default(name).prefixed_storage_key().into_inner())
        .collect();
    let removed = b":ch".to_vec();
    let keys: Vec<_> = roots.iter().cloned().chain([removed.clone()]).collect();
    let expected = removes_as_the_sdk(Vec::new(), children, &removed, &keys);
    assert_eq!(expected.0[0], None, "the SDK's trie keeps the child's root");
    assert!(expected.0[1].is_some() && expected.0[2].is_some());
    assert_eq!(expected.2[0], Vec::new(), "the SDK's state keeps the child's rows");
    assert_eq!(expected.2[1].len(), 2);
}
