//! The committed head above the finalized one: the bound commits held blocks GRANDPA has not
//! finalized, readers stay at the finalized head, a reopen restores both heads, GRANDPA then
//! finalizes at or below the committed head, a block branching below it is refused, a forced
//! change must match GRANDPA's persisted set, and a configured hard
//! fork among the committed blocks keeps GRANDPA's changes above it. Held forks bound by depth
//! alone; reads, proofs, kept bodies and a reopen's inputs and pruning count from the finalized
//! head; a revert stops at the committed head.

use core::num::NonZeroU32;
use core::ops::ControlFlow;
use std::collections::BTreeSet;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sc_client_api::backend::{AuxStore as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::Entry;
use sp_consensus_grandpa::AuthorityList;
use sp_core::H256;
use sp_runtime::DigestItem;
use sp_runtime::generic::BlockId;

use crate::finality::record::{DelayKind, Node, PendingChange, Record};
use crate::store::backend::tests::{self, Signed};
use crate::{BelowCommitted, ImportHold, Store, StoreError, limits};

/// `store`, opened over `chain`, and its headers from its first: one block past the held bound
/// imported over it, none finalized, the first imported carrying `digest`.
pub(crate) fn past_the_bound(
    chain: &Signed,
    store: Arc<Store>,
    digest: &[DigestItem],
) -> (Arc<Store>, Vec<Header>) {
    let mut headers = vec![chain.headers[0].clone()];
    for index in 0..=limits::UNFINALIZED_BLOCKS {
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
        tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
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

/// The block `read` refused as missing history, or `None` where it served.
fn refused_at<T>(read: Result<T, StoreError>) -> Option<u32> {
    match read {
        Ok(_) => None,
        Err(StoreError::MissingHistory { block }) => Some(block),
        Err(error) => panic!("refused otherwise: {error:?}"),
    }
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
    assert_eq!(headers[2].number, limits::SEGMENT_BLOCKS - 1);
    assert_eq!((store.head(), store.read_view().head()), (committed, Some(at(&headers[0]))));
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
    assert_eq!((reopened.head(), reopened.read_view().head()), (committed, Some(at(&headers[0]))));
    assert_eq!(reopened.tree.read().len(), limits::UNFINALIZED_BLOCKS - 1);
    assert_eq!(
        sp_blockchain::HeaderBackend::info(&*reopened).best_hash,
        headers.last().unwrap().hash()
    );
    tests::finalize(&reopened, &[&headers[1]], chain.justify(&headers[1]), Vec::new()).unwrap();
    assert_eq!((reopened.head(), reopened.read_view().head()), (committed, Some(at(&headers[1]))));
    tests::finalize(&reopened, &[&headers[2], &headers[3]], chain.justify(&headers[3]), Vec::new())
        .unwrap();
    let last = Some(at(&headers[3]));
    assert_eq!((reopened.head(), reopened.read_view().head()), (last, last));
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
    let error =
        tests::import(&store, &branch, changes, Vec::new(), NewBlockState::Normal).unwrap_err();
    assert!(through_client(&error, &StoreError::BranchBelowCommitted(refused)), "{error:?}");
    assert!(
        matches!(holding.borrow().as_ref(), Some(ImportHold::Branch(held)) if *held == refused)
    );
    assert!(sp_blockchain::HeaderBackend::header(&*store, branch.hash()).unwrap().is_none());
    let parent = headers.last().unwrap();
    let (header, extending) =
        chain.child(&store, parent, (b"committed", Vec::from(parent.number.to_le_bytes())), &[]);
    tests::import(&store, &header, extending, Vec::new(), NewBlockState::Best).unwrap();
    headers.push(header);
    assert!(holding.borrow().is_none());

    tests::finalize(&store, &[&headers[1]], chain.justify(&headers[1]), Vec::new()).unwrap();
    assert_eq!(
        (store.head(), store.read_view().head()),
        (Some(at(&headers[2])), Some(at(&headers[1])))
    );
    let (displaced, beside) = chain.child(&store, &headers[0], (b"branch", vec![2]), &[]);
    tests::import(&store, &displaced, beside, Vec::new(), NewBlockState::Normal).unwrap();
    assert!(store.tree.read().unfinalized(&displaced.hash()).is_none());
    assert!(holding.borrow().is_none());

    let (_, again) = chain.child(&store, &headers[1], (b"branch", vec![1]), &[]);
    let at_finalized =
        tests::import(&store, &branch, again, Vec::new(), NewBlockState::Normal).unwrap_err();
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
    for index in 0..=limits::UNFINALIZED_BLOCKS {
        let parent = headers.last().unwrap();
        let (header, changes) = chain.child(
            &store,
            parent,
            (b"committed", Vec::from(parent.number.to_le_bytes())),
            &[],
        );
        tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        headers.push(header);
        if index == 0 {
            let (branch, branch_changes) =
                chain.child(&store, &headers[1], (b"fork", vec![1]), &[]);
            tests::import(&store, &branch, branch_changes, Vec::new(), NewBlockState::Normal)
                .unwrap();
            fork = Some(branch);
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

    tests::finalize(&store, &[&headers[1]], chain.justify(&headers[1]), Vec::new()).unwrap();
    assert!(sp_blockchain::Backend::leaves(&*store).unwrap().contains(&fork.hash()));
    let displaced = sp_blockchain::Backend::displaced_leaves_after_finalizing(
        &*store,
        headers[2].hash(),
        headers[2].number,
    )
    .unwrap();
    assert_eq!(displaced.displaced_leaves, [(fork.number, fork.hash())]);
    tests::finalize(&store, &[&headers[2]], chain.justify(&headers[2]), Vec::new()).unwrap();
    assert!(!sp_blockchain::Backend::leaves(&*store).unwrap().contains(&fork.hash()));
    assert_eq!(store.read_view().head(), Some(at(&headers[2])));
}

#[test]
fn a_committed_forced_change_requires_grandpas_persisted_successor() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let median = chain.headers[0].number;
    let key = sp_consensus_grandpa::AuthorityId::from(sp_core::Pair::public(&chain.key));
    let forced = sp_consensus_grandpa::ConsensusLog::<u32>::ForcedChange(
        median,
        sp_consensus_grandpa::ScheduledChange {
            next_authorities: vec![(key.clone(), 2)],
            delay: 0,
        },
    );
    let signal = DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, forced.encode());
    for (id, weight) in [(0, 2), (1, 1), (1, 2)] {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, headers) = past_the_bound(
            &chain,
            chain.open(directory.path(), None),
            core::slice::from_ref(&signal),
        );
        let heads = (store.head(), store.read_view().head());
        let voters = vec![(key.clone(), weight)];
        let record = crate::finality::record::grandpa(id, voters, vec![(0, median)]);
        store
            .insert_aux(&[(crate::finality::record::GRANDPA_AUTHORITY_SET, record.as_slice())], &[])
            .unwrap();
        let proof = shukuzo_test_support::justification::justification(
            &headers[2],
            core::slice::from_ref(&chain.key),
            1,
            1,
        );
        let result =
            tests::finalize(&store, &[&headers[1], &headers[2]], proof.encode(), Vec::new());
        if (id, weight) != (1, 2) {
            let error = result.unwrap_err();
            let mismatch = StoreError::AuthoritySetMismatch { block: headers[1].number };
            assert!(through_client(&error, &mismatch), "{error:?}");
            let Some(crate::End::Failed(reason)) = store.ended() else {
                panic!("the store did not end on the mismatched set");
            };
            assert!(matches!(
                reason.downcast_ref::<StoreError>(),
                Some(StoreError::AuthoritySetMismatch { block }) if *block == headers[1].number
            ));
            assert_eq!((store.head(), store.read_view().head()), heads);
        } else {
            result.unwrap();
            assert!(store.ended().is_none());
            assert_eq!(store.read_view().head(), Some(at(&headers[2])));
            assert_eq!(store.authority_set().set_id(), 1);
            assert_eq!(store.set_changes().unwrap(), [(0, median)]);
        }
    }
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
    let store = crate::testing::open(
        directory.path(),
        request,
        Some(crate::pruning::Pruning::default()),
        crate::sync::testing::observed,
    );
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

/// A configured hard fork among the committed blocks above the finalized head is finalized and
/// writes its set as GRANDPA's record, keeping the changes GRANDPA holds above the
/// fork as GRANDPA keeps its pending changes over a hard fork (`sc-consensus-grandpa`
/// `import.rs:771-809`): the scheduled change GRANDPA's own set still enacts at finality and the
/// forced changes in GRANDPA's order, while those at or below the fork are the fold's and those
/// signalled on another fork are gone with it.
#[test]
fn a_committed_hard_fork_keeps_the_changes_above_it() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = forked_past_the_bound(&chain, directory.path(), 2, &[]);
    let first = &chain.headers[0];
    assert_eq!(store.read_view().head(), Some(at(first)));
    let authorities =
        vec![(sp_consensus_grandpa::AuthorityId::from(sp_core::Pair::public(&chain.key)), 1)];
    let key = crate::finality::record::GRANDPA_AUTHORITY_SET;
    let mut record = Record::read(&store.get_aux(key).unwrap().unwrap()).unwrap();
    assert_eq!(record.set_id, 0);
    let above = signal(&authorities, &headers[5], vec![elsewhere(&authorities, &headers[6], 6)]);
    let mut cut = elsewhere(&authorities, &headers[1], 1);
    cut.children = vec![elsewhere(&authorities, &headers[4], 4)];
    record.pending_standard_changes.roots = vec![
        signal(
            &authorities,
            &headers[1],
            vec![
                signal(&authorities, &headers[2], vec![above]),
                elsewhere(&authorities, &headers[3], 3),
            ],
        ),
        cut,
    ];
    let mut late = forced(&authorities, &headers[3], first);
    late.delay = 8;
    let mut other = forced(&authorities, &headers[4], first);
    other.canon_hash = H256::repeat_byte(4);
    record.pending_forced_changes = vec![
        forced(&authorities, &headers[1], first),
        other,
        forced(&authorities, &headers[6], first),
        late.clone(),
    ];
    store.insert_aux(&[(key, record.stored().as_slice())], &[]).unwrap();
    {
        let _import_guard = store.import_lock().write();
        store.cross().unwrap();
    }
    assert_eq!(store.read_view().head(), Some(at(&headers[2])));
    let bytes = store.get_aux(key).unwrap().unwrap();
    let crossed = Record::read(&bytes).unwrap();
    assert_eq!((crossed.set_id, &crossed.current_authorities), (1, &authorities));
    assert_eq!(
        crossed.pending_standard_changes.roots,
        vec![signal(&authorities, &headers[5], Vec::new())]
    );
    assert_eq!(
        crossed.pending_forced_changes,
        vec![forced(&authorities, &headers[6], first), late]
    );
    let sdk =
        <sc_consensus_grandpa::AuthoritySet<H256, u32> as parity_scale_codec::Decode>::decode(
            &mut crossed.encode().as_slice(),
        )
        .unwrap();
    assert_eq!(
        sdk.enacts_standard_change(headers[5].hash(), headers[5].number, &|_: &H256, _: &H256| {
            Ok::<_, core::convert::Infallible>(true)
        })
        .unwrap(),
        Some(true)
    );
}

/// A configured hard fork among the committed blocks that schedules a change of its own keeps the
/// changes GRANDPA holds above it as that change's children, which descend from the fork as a
/// child in GRANDPA's tree of pending changes descends from its parent.
#[test]
fn a_committed_hard_fork_signal_parents_the_changes_above_it() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let authorities =
        vec![(sp_consensus_grandpa::AuthorityId::from(sp_core::Pair::public(&chain.key)), 1)];
    let scheduled = sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
        sp_consensus_grandpa::ScheduledChange { next_authorities: authorities.clone(), delay: 16 },
    );
    let digest =
        [DigestItem::Consensus(sp_consensus_grandpa::GRANDPA_ENGINE_ID, scheduled.encode())];
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = forked_past_the_bound(&chain, directory.path(), 1, &digest);
    let key = crate::finality::record::GRANDPA_AUTHORITY_SET;
    let mut record = Record::read(&store.get_aux(key).unwrap().unwrap()).unwrap();
    record.pending_standard_changes.roots = vec![
        signal(&authorities, &headers[3], Vec::new()),
        elsewhere(&authorities, &headers[4], 4),
    ];
    store.insert_aux(&[(key, record.stored().as_slice())], &[]).unwrap();
    {
        let _import_guard = store.import_lock().write();
        store.cross().unwrap();
    }
    assert_eq!(store.read_view().head(), Some(at(&headers[1])));
    let crossed = Record::read(&store.get_aux(key).unwrap().unwrap()).unwrap();
    let mut fork_signal =
        signal(&authorities, &headers[1], vec![signal(&authorities, &headers[3], Vec::new())]);
    fork_signal.data.delay = 16;
    assert_eq!(crossed.pending_standard_changes.roots, vec![fork_signal]);
}

/// Two branches from the committed head hold more blocks than the bound, each within it by
/// depth along best, and commit nothing; GRANDPA then finalizes the branch that is not best, which
/// becomes best, and import goes on over it.
#[test]
fn held_branches_past_the_bound_in_count_commit_nothing() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let first = Some(at(&chain.headers[0]));
    let length = limits::UNFINALIZED_BLOCKS / 2 + 3;
    let mut branches = Vec::new();
    for (key, leaf) in [(&b"best"[..], NewBlockState::Best), (&b"other"[..], NewBlockState::Normal)]
    {
        let mut branch = vec![chain.headers[0].clone()];
        for _ in 0..length {
            let parent = branch.last().unwrap();
            let (header, changes) =
                chain.child(&store, parent, (key, Vec::from(parent.number.to_le_bytes())), &[]);
            tests::import(&store, &header, changes, Vec::new(), leaf).unwrap();
            branch.push(header);
        }
        branches.push(branch);
    }
    assert_eq!(store.tree.read().len(), 2 * length);
    assert_eq!((store.head(), store.read_view().head()), (first, first));

    let other = &branches[1];
    let (tip, route) = other[1..].split_last().unwrap();
    // reason: finality off the best chain marks its block best, as the client's `apply_finality`
    // does.
    let mut operation = sc_client_api::backend::Backend::begin_operation(&*store).unwrap();
    for header in route {
        operation.mark_finalized(header.hash(), None).unwrap();
    }
    operation
        .mark_finalized(
            tip.hash(),
            Some((sp_consensus_grandpa::GRANDPA_ENGINE_ID, chain.justify(tip))),
        )
        .unwrap();
    operation.mark_head(tip.hash()).unwrap();
    sc_client_api::backend::Backend::commit_operation(&*store, operation).unwrap();
    assert_eq!((store.head(), store.read_view().head()), (Some(at(tip)), Some(at(tip))));
    let (header, changes) =
        chain.child(&store, tip, (b"other", Vec::from(tip.number.to_le_bytes())), &[]);
    tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
    assert_eq!(sp_blockchain::HeaderBackend::info(&*store).best_hash, header.hash());
}

/// A stall longer than the count of kept bodies keeps GRANDPA's head its body: a read by hash
/// serves it after the bound commits a file past that count, and so does a prune pass.
#[test]
fn a_stall_past_blocks_pruning_keeps_the_finalized_body() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = crate::pruning::Pruning { states: None, blocks: Some(NonZeroU32::MIN) };
    let (store, mut headers) =
        past_the_bound(&chain, chain.open_pruned(directory.path(), pruning), &[]);
    tests::finalize(&store, &[&headers[1]], chain.justify(&headers[1]), Vec::new()).unwrap();
    tests::settle(&store).unwrap();
    for _ in 0_u32..2 {
        let parent = headers.last().unwrap();
        let (header, changes) = chain.child(
            &store,
            parent,
            (b"committed", Vec::from(parent.number.to_le_bytes())),
            &[],
        );
        tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        headers.push(header);
    }
    tests::settle(&store).unwrap();
    assert_eq!(store.head().map(|(number, _)| number), Some(2 * chain.blocks_per_file - 1));
    assert_eq!(store.read_view().head(), Some(at(&headers[1])));
    let finalized = headers[1].hash();
    assert_eq!(sp_blockchain::Backend::body(&*store, finalized).unwrap(), Some(Vec::new()));
    let _ = store.prune().unwrap();
    assert_eq!(sp_blockchain::Backend::body(&*store, finalized).unwrap(), Some(Vec::new()));
}

/// Where the bound commit closes a file above GRANDPA's head, a captured history, its states and
/// the point and interval proofs serve the finalized head and refuse the committed block above
/// it as missing history.
#[test]
fn a_file_the_bound_commit_closes_serves_reads_through_the_finalized_head() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = past_the_bound(&chain, chain.open(directory.path(), None), &[]);
    tests::finalize(&store, &[&headers[1]], chain.justify(&headers[1]), Vec::new()).unwrap();
    tests::settle(&store).unwrap();
    let (finalized, committed) = (headers[1].number, headers[2].number);
    assert_eq!(committed, chain.blocks_per_file - 1);
    assert_eq!(store.head(), Some(at(&headers[2])));
    let entries =
        BTreeSet::from([Entry::Main(Entry::of(sp_storage::well_known_keys::CODE).into_owned())]);
    let keys = BTreeSet::from([Vec::from(sp_storage::well_known_keys::CODE)]);
    let view = store.read_view();
    let head = view.finalized(None).unwrap().unwrap();
    assert_eq!(head.header(), &headers[1]);
    for (blocks, refused) in
        [(finalized..=finalized, None), (finalized..=committed, Some(committed))]
    {
        let requested =
            crate::import::Requested { entries: entries.clone(), blocks: blocks.clone() };
        // reason: a capture clamps its blocks at the head it reads at, and the reads it serves
        // refuse what lies above.
        let history = view.history(&head, &[requested], None).unwrap();
        assert_eq!(
            refused_at(history.require(&entries, blocks.clone(), None)),
            refused,
            "{blocks:?}"
        );
        assert_eq!(refused_at(view.require_state_range(&head, &blocks)), refused, "{blocks:?}");
        let point = crate::proof::produce::point(&store, *blocks.end(), None, &keys, None);
        assert_eq!(refused_at(point), refused, "{blocks:?}");
        let interval = crate::proof::produce::interval(&store, blocks.clone(), &entries, None);
        assert_eq!(refused_at(interval), refused, "{blocks:?}");
    }
}

/// A reopen declaring a hard fork among the committed blocks above GRANDPA's head opens, as the
/// chain's inputs bind at the finalized head, and crosses the fork.
#[test]
fn a_reopen_declaring_a_fork_above_the_finalized_head_crosses_it() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = past_the_bound(&chain, chain.open(directory.path(), None), &[]);
    drop(store);
    let first = &chain.headers[0];
    let request = crate::chain::tests::chain_with_blocks_per_file(
        &[fork(&chain, 0, &at_hash(first)), fork(&chain, 1, &at_hash(&headers[2]))],
        chain.blocks_per_file,
    );
    let reopened = crate::testing::open(
        directory.path(),
        request,
        Some(crate::pruning::Pruning::default()),
        crate::sync::testing::observed,
    );
    assert_eq!(reopened.read_view().head(), Some(at(first)));
    assert_eq!(reopened.crossing().unwrap(), Some(ControlFlow::Continue((1, headers[2].number))));
    {
        let _import_guard = reopened.import_lock().write();
        reopened.cross().unwrap();
    }
    let crossed = Some(at(&headers[2]));
    assert_eq!((reopened.head(), reopened.read_view().head()), (crossed, crossed));
}

/// A reopen narrowing state pruning while the committed head stands above GRANDPA's keeps the
/// finalized head's state, as the window counts from it.
#[test]
fn a_reopen_narrowing_state_pruning_keeps_the_finalized_state() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = past_the_bound(&chain, chain.open(directory.path(), Some(4)), &[]);
    drop(store);
    let narrowed =
        crate::pruning::Pruning { states: Some(NonZeroU32::MIN), blocks: NonZeroU32::new(4) };
    let reopened = chain.reopen_pruned(directory.path(), narrowed);
    assert_eq!(reopened.head(), Some(at(&headers[2])));
    let view = reopened.read_view();
    let head = view.finalized(None).unwrap().unwrap();
    assert_eq!(head.header(), &headers[0]);
    view.require_state_range(&head, &(headers[0].number..=headers[0].number)).unwrap();
}

/// A revert reaches down to the committed head and no further: reverting finalized blocks past
/// it is refused before anything changes, and otherwise the revert stops at it and counts the
/// blocks it reverted.
#[test]
fn a_revert_stops_at_the_committed_head() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 4096;
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = past_the_bound(&chain, chain.open(directory.path(), None), &[]);
    let best = headers.last().unwrap();
    let held = best.number - headers[2].number;
    let _ = sc_client_api::backend::Backend::revert(&*store, held + 1, true).unwrap_err();
    assert_eq!(sp_blockchain::HeaderBackend::info(&*store).best_hash, best.hash());
    let (reverted, _) = sc_client_api::backend::Backend::revert(&*store, held + 2, false).unwrap();
    assert_eq!(reverted, held);
    assert_eq!(sp_blockchain::HeaderBackend::info(&*store).best_hash, headers[2].hash());
    assert_eq!(store.head(), Some(at(&headers[2])));
}

/// GRANDPA's pending change to `authorities` that `header` signals with no delay.
fn change(authorities: &AuthorityList, header: &Header, delay_kind: DelayKind) -> PendingChange {
    PendingChange {
        next_authorities: authorities.clone(),
        delay: 0,
        canon_height: header.number,
        canon_hash: header.hash(),
        delay_kind,
    }
}

/// GRANDPA's pending standard change `header` signals, with the ones its descendants signal.
fn signal(authorities: &AuthorityList, header: &Header, children: Vec<Node>) -> Node {
    Node {
        hash: header.hash(),
        number: header.number,
        data: change(authorities, header, DelayKind::Finalized),
        children,
    }
}

/// GRANDPA's pending standard change signalled at `header`'s number on a block of another fork,
/// named by `byte`.
fn elsewhere(authorities: &AuthorityList, header: &Header, byte: u8) -> Node {
    let hash = H256::repeat_byte(byte);
    let mut data = change(authorities, header, DelayKind::Finalized);
    data.canon_hash = hash;
    Node { hash, number: header.number, data, children: Vec::new() }
}

/// A store at `path` over `chain` with a hard fork to set 1 at the block `fork_at` of its headers
/// from its first, which it holds past the bound with `digest` on the first imported.
fn forked_past_the_bound(
    chain: &Signed,
    path: &std::path::Path,
    fork_at: usize,
    digest: &[DigestItem],
) -> (Arc<Store>, Vec<Header>) {
    let unforked = shukuzo_test_utils::directory::scratch();
    let (_, headers) = past_the_bound(chain, chain.open(unforked.path(), None), digest);
    let first = &chain.headers[0];
    let request = crate::chain::tests::chain_with_blocks_per_file(
        &[
            fork(chain, 0, &(first.hash(), first.number)),
            fork(chain, 1, &at_hash(&headers[fork_at])),
        ],
        chain.blocks_per_file,
    );
    let store = crate::testing::open(
        path,
        request,
        Some(crate::pruning::Pruning::default()),
        crate::sync::testing::observed,
    );
    chain.bootstrap(&store);
    let (store, held) = past_the_bound(chain, store, digest);
    assert_eq!(held, headers);
    (store, held)
}

/// GRANDPA's forced change `header` signals while `finalized` is the last finalized block.
fn forced(authorities: &AuthorityList, header: &Header, finalized: &Header) -> PendingChange {
    change(authorities, header, DelayKind::Best { median_last_finalized: finalized.number })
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
        authorities: vec![(
            sp_consensus_grandpa::AuthorityId::from(sp_core::Pair::public(&chain.key)),
            1,
        )],
        last_finalized: None,
    }
}
