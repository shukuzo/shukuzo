//! The committed head above the finalized one: the bound commits held blocks GRANDPA has not
//! finalized, readers stay at the finalized head, a reopen restores both heads, GRANDPA then
//! finalizes at or below the committed head, a block branching below it is refused, a forced
//! change the chain lacks ends the store at the finality that crosses it, and a configured hard
//! fork among the committed blocks keeps GRANDPA's changes above it.

use crate::store::backend::tests::{Signed, finalize, import};
use crate::unfinalized::UNFINALIZED_BLOCKS;
use crate::{BelowCommitted, End, ImportHold, Store, StoreError};
use parity_scale_codec::Encode as _;
use sc_client_api::backend::NewBlockState;
use shukuzo_core::block::Header;
use sp_core::H256;
use sp_runtime::DigestItem;
use sp_runtime::generic::BlockId;
use std::sync::Arc;

/// `store`, opened over `chain`, and its headers from its first: one block past the held bound
/// imported over it, none finalized, the first imported carrying `digest`.
fn past_the_bound(
    chain: &Signed,
    store: Arc<Store>,
    digest: &[DigestItem],
) -> (Arc<Store>, Vec<Header>) {
    let mut headers = vec![chain.headers[0].clone()];
    for index in 0..=UNFINALIZED_BLOCKS {
        let parent = headers.last().unwrap();
        let (mut header, changes) = chain.child(
            &store,
            parent,
            (b"committed", Vec::from(parent.number.to_le_bytes())),
            &[],
        );
        if index == 0 {
            header.digest.logs.extend_from_slice(digest);
        }
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        headers.push(header);
    }
    (store, headers)
}

/// Whether `error`, as the client returned it, is the store's `refusal`.
fn through_client(error: &StoreError, refusal: &StoreError) -> bool {
    let StoreError::CallClient(client) = error else { return false };
    matches!(&**client, sp_blockchain::Error::Backend(text) if *text == format!("{refusal}"))
}

/// The head `header` names.
fn at(header: &Header) -> (u32, H256) {
    (header.number, header.hash())
}

/// The bound commits through the first segment end, and readers stay at the finalized head
/// below it. A reopen restores both heads and the held blocks; GRANDPA then finalizes below the
/// committed head, which stays, and at a block above it, which both heads follow.
#[test]
fn heads_apart_survive_reopen_and_finality_below_the_committed_head() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = past_the_bound(&chain, chain.open(directory.path(), None), &[]);
    let committed = Some(at(&headers[2]));
    assert_eq!(headers[2].number, crate::store::SEGMENT_BLOCKS - 1);
    assert_eq!((store.head(), store.finalized_head()), (committed, Some(at(&headers[0]))));
    let view = store.read_view();
    assert_eq!(view.head(), Some(at(&headers[0])));
    assert_eq!(view.finalized(None).unwrap().unwrap().hash(), headers[0].hash());
    let above = view.finalized(Some(&BlockId::Number(headers[2].number)));
    assert!(
        matches!(above, Err(StoreError::MissingHistory { block }) if block == headers[2].number),
        "{above:?}"
    );
    drop((view, store));

    let reopened = chain.reopen_pruned(directory.path(), crate::pruning::Pruning::default());
    assert_eq!((reopened.head(), reopened.finalized_head()), (committed, Some(at(&headers[0]))));
    assert_eq!(reopened.tree.read().len(), UNFINALIZED_BLOCKS - 1);
    assert_eq!(
        sp_blockchain::HeaderBackend::info(&*reopened).best_hash,
        headers.last().unwrap().hash()
    );
    finalize(&reopened, &[&headers[1]], chain.justify(&headers[1]), Vec::new()).unwrap();
    assert_eq!((reopened.head(), reopened.finalized_head()), (committed, Some(at(&headers[1]))));
    finalize(&reopened, &[&headers[2], &headers[3]], chain.justify(&headers[3]), Vec::new())
        .unwrap();
    let last = Some(at(&headers[3]));
    assert_eq!((reopened.head(), reopened.finalized_head()), (last, last));
}

/// A block whose parent is a committed block from the finalized head up to below the committed
/// head is refused before anything is written, and holds import with the branch until a block
/// imports. A block branching below the finalized head is displaced, as the SDK leaves a fork
/// that cannot become final.
#[test]
fn a_block_branching_below_the_committed_head_is_refused() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, mut headers) = past_the_bound(&chain, chain.open(directory.path(), None), &[]);
    let holding = store.holding().watch();
    let (branch, changes) = chain.child(&store, &headers[1], (b"branch", vec![1]), &[]);
    let refused = BelowCommitted {
        block: branch.number,
        branch: headers[1].number,
        committed: headers[2].number,
    };
    assert_eq!(store.below_committed(&branch.parent_hash, branch.number).unwrap(), Some(refused));
    let error = import(&store, &branch, changes, Vec::new(), NewBlockState::Normal).unwrap_err();
    assert!(through_client(&error, &StoreError::BranchBelowCommitted(refused)), "{error:?}");
    assert!(
        matches!(holding.borrow().as_ref(), Some(ImportHold::Branch(held)) if *held == refused)
    );
    assert!(sp_blockchain::HeaderBackend::header(&*store, branch.hash()).unwrap().is_none());
    let parent = headers.last().unwrap();
    let (header, extending) =
        chain.child(&store, parent, (b"committed", Vec::from(parent.number.to_le_bytes())), &[]);
    import(&store, &header, extending, Vec::new(), NewBlockState::Best).unwrap();
    headers.push(header);
    assert!(holding.borrow().is_none());

    finalize(&store, &[&headers[1]], chain.justify(&headers[1]), Vec::new()).unwrap();
    assert_eq!(
        (store.head(), store.finalized_head()),
        (Some(at(&headers[2])), Some(at(&headers[1])))
    );
    let (displaced, beside) = chain.child(&store, &headers[0], (b"branch", vec![2]), &[]);
    import(&store, &displaced, beside, Vec::new(), NewBlockState::Normal).unwrap();
    assert!(store.tree.read().unfinalized(&displaced.hash()).is_none());
    assert!(holding.borrow().is_none());

    let (_, again) = chain.child(&store, &headers[1], (b"branch", vec![1]), &[]);
    let at_finalized =
        import(&store, &branch, again, Vec::new(), NewBlockState::Normal).unwrap_err();
    assert!(
        through_client(&at_finalized, &StoreError::BranchBelowCommitted(refused)),
        "{at_finalized:?}"
    );
}

/// A bound commit cuts a fork branching below its committed head: the fork leaves the held
/// blocks but keeps its leaf and header, and the finality that displaces it, at or below the
/// committed head, reports and removes the leaf, as `sc-client-db` keeps a leaf until finality.
#[test]
fn a_fork_the_bound_commit_cuts_keeps_its_leaf_until_finality() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let mut headers = vec![chain.headers[0].clone()];
    let mut fork = None;
    for index in 0..=UNFINALIZED_BLOCKS {
        let parent = headers.last().unwrap();
        let (header, changes) = chain.child(
            &store,
            parent,
            (b"committed", Vec::from(parent.number.to_le_bytes())),
            &[],
        );
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        headers.push(header);
        if index == 0 {
            let (header, changes) = chain.child(&store, &headers[1], (b"fork", vec![1]), &[]);
            import(&store, &header, changes, Vec::new(), NewBlockState::Normal).unwrap();
            fork = Some(header);
        }
    }
    let fork = fork.unwrap();
    assert_eq!(store.head(), Some(at(&headers[2])));
    assert!(store.tree.read().unfinalized(&fork.hash()).is_none());
    assert!(sp_blockchain::Backend::leaves(&*store).unwrap().contains(&fork.hash()));
    assert_eq!(
        sp_blockchain::HeaderBackend::header(&*store, fork.hash()).unwrap().as_ref(),
        Some(&fork)
    );

    finalize(&store, &[&headers[1]], chain.justify(&headers[1]), Vec::new()).unwrap();
    assert!(sp_blockchain::Backend::leaves(&*store).unwrap().contains(&fork.hash()));
    let displaced = sp_blockchain::Backend::displaced_leaves_after_finalizing(
        &*store,
        headers[2].hash(),
        headers[2].number,
    )
    .unwrap();
    assert_eq!(displaced.displaced_leaves, [(fork.number, fork.hash())]);
    finalize(&store, &[&headers[2]], chain.justify(&headers[2]), Vec::new()).unwrap();
    assert!(!sp_blockchain::Backend::leaves(&*store).unwrap().contains(&fork.hash()));
    assert_eq!(store.finalized_head(), Some(at(&headers[2])));
}

/// A forced change in the committed blocks that the chain does not declare ends the store when
/// GRANDPA finalizes across it, naming the block, and leaves both heads where they were.
#[test]
fn an_undeclared_forced_change_ends_the_store_at_finality() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let forced = sp_consensus_grandpa::ConsensusLog::<u32>::ForcedChange(
        0,
        sp_consensus_grandpa::ScheduledChange {
            next_authorities: vec![(sp_core::Pair::public(&chain.key), 1)],
            delay: 0,
        },
    );
    let signal = DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, forced.encode());
    let (store, headers) = past_the_bound(&chain, chain.open(directory.path(), None), &[signal]);
    let heads = (store.head(), store.finalized_head());
    let error =
        finalize(&store, &[&headers[1], &headers[2]], chain.justify(&headers[2]), Vec::new())
            .unwrap_err();
    let missing = StoreError::MissingHardFork { block: headers[1].number };
    assert!(through_client(&error, &missing), "{error:?}");
    let Some(End::Failed(ended)) = store.ended() else {
        panic!("the store ended otherwise: {:?}", store.ended().map(|end| format!("{end:?}")));
    };
    assert_eq!(
        format!("{ended}"),
        format!(
            "#{} forces a GRANDPA authority change, which this Shukuzo lacks; a newer Shukuzo declares it",
            headers[1].number
        )
    );
    assert_eq!((store.head(), store.finalized_head()), heads);
}

/// A configured hard fork among the committed blocks whose hash is not the committed block's
/// refuses the crossing that would record it: the store committed another chain than the one
/// its chain names, which only a new base path leaves.
#[test]
fn a_configured_fork_off_the_committed_blocks_refuses_its_crossing() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let first = &chain.headers[0];
    let configured = (H256::repeat_byte(7), first.number + 1);
    let request = crate::chain::tests::chain_with_blocks_per_file(
        &[fork(&chain, 0, &(first.hash(), first.number)), fork(&chain, 1, &configured)],
        chain.blocks_per_file,
    );
    let store = Store::open(
        directory.path(),
        request,
        Vec::new(),
        Some(crate::pruning::Pruning::default()),
        Signed::resources(64 << 20, crate::SeedableRandomState::fixed()),
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    chain.bootstrap(&store);
    let (store, headers) = past_the_bound(&chain, store, &[]);
    assert_eq!(store.head().map(|(number, _)| number), Some(headers[2].number));
    let crossing = store.crossing();
    assert!(
        matches!(
            crossing,
            Err(StoreError::BlockHashMismatch { block, found })
                if (block, found) == (configured.1, headers[1].hash())
        ),
        "{crossing:?}"
    );
    assert_eq!(
        format!("{}", crossing.unwrap_err()),
        format!(
            "block {} has hash {:#x}, not the one the configured hard fork names; correct the hard fork, or sync this chain into a new base path",
            configured.1,
            headers[1].hash()
        )
    );
}

/// A configured hard fork among the committed blocks above the finalized head finalizes no
/// block and writes its set as GRANDPA's record, keeping the changes GRANDPA holds above the
/// fork as GRANDPA keeps its pending changes over a hard fork (`sc-consensus-grandpa`
/// `import.rs:771-809`): the scheduled change GRANDPA's own set still enacts at finality and the
/// forced change, while those at or below the fork are the fold's.
#[test]
fn a_committed_hard_fork_keeps_the_changes_above_it() {
    use crate::finality::record::{DelayKind, Node, PendingChange, Record};
    use sc_client_api::backend::AuxStore as _;
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let unforked = shukuzo_test_utils::directory::scratch();
    let (_, headers) = past_the_bound(&chain, chain.open(unforked.path(), None), &[]);
    let first = &chain.headers[0];
    let request = crate::chain::tests::chain_with_blocks_per_file(
        &[fork(&chain, 0, &(first.hash(), first.number)), fork(&chain, 1, &at_hash(&headers[2]))],
        chain.blocks_per_file,
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        request,
        Vec::new(),
        Some(crate::pruning::Pruning::default()),
        Signed::resources(64 << 20, crate::SeedableRandomState::fixed()),
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    chain.bootstrap(&store);
    let (store, held) = past_the_bound(&chain, store, &[]);
    assert_eq!(held, headers);
    assert_eq!(store.finalized_head(), Some(at(first)));
    let authorities = vec![(sp_core::Pair::public(&chain.key), 1)];
    let change = |header: &Header, delay_kind| PendingChange {
        next_authorities: authorities.clone(),
        delay: 0,
        canon_height: header.number,
        canon_hash: header.hash(),
        delay_kind,
    };
    let node = |header: &Header, children| Node {
        hash: header.hash(),
        number: header.number,
        data: change(header, DelayKind::Finalized),
        children,
    };
    let forced = |header| change(header, DelayKind::Best { median_last_finalized: first.number });
    let key = crate::finality::record::GRANDPA_AUTHORITY_SET;
    let mut record = Record::read(&store.get_aux(key).unwrap().unwrap()).unwrap();
    assert_eq!(record.set_id, 0);
    record.pending_standard_changes.roots =
        vec![node(&headers[1], vec![node(&headers[5], Vec::new())])];
    record.pending_forced_changes = vec![forced(&headers[1]), forced(&headers[6])];
    store.insert_aux(&[(key, record.encode().as_slice())], &[]).unwrap();
    {
        let _import = store.import_lock().write();
        store.cross().unwrap();
    }
    assert_eq!(store.finalized_head(), Some(at(first)));
    let bytes = store.get_aux(key).unwrap().unwrap();
    let crossed = Record::read(&bytes).unwrap();
    assert_eq!((crossed.set_id, &crossed.current_authorities), (1, &authorities));
    assert_eq!(crossed.pending_standard_changes.roots, vec![node(&headers[5], Vec::new())]);
    assert_eq!(crossed.pending_forced_changes, vec![forced(&headers[6])]);
    let sdk = <sc_consensus_grandpa::AuthoritySet<H256, u32> as parity_scale_codec::Decode>::decode(
        &mut bytes.as_slice(),
    )
    .unwrap();
    let descends = |_: &H256, _: &H256| Ok::<_, std::convert::Infallible>(true);
    assert_eq!(
        sdk.enacts_standard_change(headers[5].hash(), headers[5].number, &descends).unwrap(),
        Some(true)
    );
}

/// The hash and number `header` names, as a hard fork configures its block.
fn at_hash(header: &Header) -> (H256, u32) {
    (header.hash(), header.number)
}

/// A configured hard fork of `chain`'s one authority: set `set_id` from `block`.
fn fork(
    chain: &Signed,
    set_id: u64,
    block: &(H256, u32),
) -> sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block> {
    sc_consensus_grandpa::AuthoritySetHardFork {
        set_id,
        block: *block,
        authorities: vec![(sp_core::Pair::public(&chain.key), 1)],
        last_finalized: None,
    }
}
