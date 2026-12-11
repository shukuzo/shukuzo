//! Which warp proof each kind of serving peer answers to each request, and whether the requester
//! verifies it from its trusted input: the pinned SDK's generator with the declared checkpoint,
//! the same generator without it, and the rule of releases before checkpoints, each synced from
//! genesis or itself warp-synced, whose record of set changes starts at its own warp target.

use std::io::Write as _;
use std::sync::Arc;

use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_client_api::in_mem;
use sc_consensus_grandpa::warp_proof::{
    HardForks, NetworkProvider, WarpSyncFragment, WarpSyncProof,
};
use sc_consensus_grandpa::{
    AuthoritySet, AuthoritySetChanges, GrandpaJustification, SharedAuthoritySet,
};
use sc_network_sync::strategy::warp::{EncodedProof, VerificationResult, WarpSyncProvider as _};
use shukuzo_core::block::{Block, Header};
use shukuzo_store::chain::AuthoritySetHardFork;
use shukuzo_test_utils::allocations;
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_consensus_grandpa::{AuthorityList, GRANDPA_ENGINE_ID};
use sp_core::{H256, Pair as _};
use tracing_subscriber::layer::SubscriberExt as _;

use crate::service::proof::tests::{Counted, best, changed, changing, sdk_provider};
use crate::service::proof::{Ending, MAX_WARP_PROOF_BYTES, WARP_PROOF_BYTES, WarpProvider, encode};
use crate::service::tests::{authority, justify, open};

fn empty_fragment() -> WarpSyncFragment<Block> {
    let header = shukuzo_test_support::generated::genesis();
    let mut justification = justify(&header, 0);
    justification.commit.precommits.clear();
    WarpSyncFragment { header, justification: justification.into() }
}

fn repeated_fragments(fragment: &WarpSyncFragment<Block>, count: u32) -> Vec<u8> {
    let fragment = fragment.encode();
    let mut proof = parity_scale_codec::Compact(count).encode();
    for _ in 0..count {
        proof.extend_from_slice(&fragment);
    }
    proof.push(1);
    proof
}

#[test]
fn warp_proof_sdk_decode_allocation_counts() {
    let measured = |shape, bytes: &[u8], complete| {
        let before = allocations::thread().unwrap();
        let peak = allocations::peak(0);
        let decoded = WarpSyncProof::<Block>::decode_all(&mut &*bytes);
        let high_water = peak.bytes();
        drop(peak);
        let calls = allocations::thread().unwrap().since(before);
        assert_eq!(decoded.is_ok(), complete, "{shape}");
        writeln!(
            std::io::stderr(),
            "SDK warp decode {shape}: encoded {} allocations {} allocated {} peak {}",
            bytes.len(),
            calls.allocations,
            calls.bytes,
            high_water,
        )
        .unwrap();
        assert!(
            calls.bytes <= u64::try_from(64 * bytes.len() + 64 * 1024).unwrap(),
            "{shape}: {calls:?} for {} encoded bytes",
            bytes.len(),
        );
        assert!(
            high_water <= 32 * bytes.len() + 64 * 1024,
            "{shape}: peak {high_water} for {} encoded bytes",
            bytes.len(),
        );
    };
    measured(
        "fragment length without payload",
        &parity_scale_codec::Compact(u32::MAX).encode(),
        false,
    );
    let mut fragment = empty_fragment();
    let mut length_heavy = parity_scale_codec::Compact(1_u32).encode();
    fragment.header.encode_to(&mut length_heavy);
    0_u64.encode_to(&mut length_heavy);
    H256::zero().encode_to(&mut length_heavy);
    0_u32.encode_to(&mut length_heavy);
    parity_scale_codec::Compact(u32::MAX).encode_to(&mut length_heavy);
    measured("precommit length without payload", &length_heavy, false);
    let maximum = (sc_network::MAX_RESPONSE_SIZE as usize - 6) / fragment.encoded_size();
    for count in [1, 4096, u32::try_from(maximum).unwrap()] {
        measured("fragments", &repeated_fragments(&fragment, count), true);
    }
    let signed = justify(&fragment.header, 0).commit.precommits[0].clone();
    fragment.justification.justification.commit.precommits = vec![signed; 65_536];
    measured("precommits", &repeated_fragments(&fragment, 1), true);
    fragment.justification.justification.commit.precommits.clear();
    let mut ancestor = fragment.header.clone();
    ancestor.digest =
        sp_runtime::Digest { logs: vec![sp_runtime::DigestItem::Other(Vec::new()); 4096] };
    fragment.justification.justification.votes_ancestries = vec![ancestor; 128];
    measured("ancestry digest vectors", &repeated_fragments(&fragment, 1), true);
    for header in &mut fragment.justification.justification.votes_ancestries {
        header.digest.logs.fill(sp_runtime::DigestItem::RuntimeEnvironmentUpdated);
    }
    measured("ancestry digest tags", &repeated_fragments(&fragment, 1), true);
    let ancestor = fragment.justification.justification.votes_ancestries[0].encode();
    let empty = empty_fragment().encode();
    let count = (sc_network::MAX_RESPONSE_SIZE as usize - empty.len() - 8) / ancestor.len();
    let mut largest = parity_scale_codec::Compact(1_u32).encode();
    largest.extend_from_slice(&empty[..empty.len() - 1]);
    parity_scale_codec::Compact(u32::try_from(count).unwrap()).encode_to(&mut largest);
    for _ in 0..count {
        largest.extend_from_slice(&ancestor);
    }
    largest.push(1);
    assert!(largest.len() <= sc_network::MAX_RESPONSE_SIZE as usize);
    measured("ancestry digest tags at wire limit", &largest, true);
}

#[test]
fn warp_proof_byte_ranges_match_sdk_without_allocating() {
    let mut fragment = empty_fragment();
    fragment.header.digest.logs = vec![
        sp_runtime::DigestItem::Other(vec![1; 65]),
        sp_runtime::DigestItem::Consensus(*b"TEST", vec![2; 64]),
        sp_runtime::DigestItem::Seal(*b"TEST", vec![3; 63]),
        sp_runtime::DigestItem::PreRuntime(*b"TEST", Vec::new()),
        sp_runtime::DigestItem::RuntimeEnvironmentUpdated,
    ];
    fragment.justification.justification = justify(&fragment.header, 0);
    fragment.justification.justification.votes_ancestries = vec![fragment.header.clone()];
    let encoded = repeated_fragments(&fragment, 65);
    let _ = WarpSyncProof::<Block>::decode_all(&mut encoded.as_slice()).unwrap();
    let header = fragment.header.encode();
    let proof = fragment.justification.encode();
    let before = allocations::thread().unwrap();
    let mut ranges = shukuzo_store::finality::WarpSyncProof::new(&encoded).unwrap();
    assert_eq!(ranges.first_number().unwrap(), fragment.header.number);
    for _ in 0..65 {
        let (actual_header, actual_proof) = ranges.next().unwrap().unwrap();
        assert_eq!(actual_header, header);
        assert_eq!(actual_proof, proof);
    }
    assert!(ranges.next().is_none());
    let calls = allocations::thread().unwrap().since(before);
    assert_eq!(calls.allocations, 0);
    assert_eq!(calls.bytes, 0);
    let mut trailing = encoded;
    trailing.push(0);
    assert!(
        shukuzo_store::finality::WarpSyncProof::new(&trailing)
            .unwrap()
            .any(|fragment| fragment.is_err())
    );
}

#[test]
fn warp_proof_encoded_handoff_keeps_delayed_finalizing_sets() {
    for delay in [0, 2] {
        let directory = shukuzo_test_utils::directory::scratch();
        let genesis = shukuzo_test_support::generated::genesis();
        let document = shukuzo_test_support::generated::document(&[(genesis.hash(), 0)]);
        let store = store(directory.path(), &document);
        let serving = provider(&store);
        let mut signal = shukuzo_test_support::history::child(&genesis, genesis.state_root);
        signal.digest.push(sp_runtime::DigestItem::Consensus(
            GRANDPA_ENGINE_ID,
            sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
                sp_consensus_grandpa::ScheduledChange { next_authorities: voters(1), delay },
            )
            .encode(),
        ));
        let target = shukuzo_test_support::history::child(&signal, signal.state_root);
        let fragments =
            [(signal, 0), (target, 1)].map(|(header, set_id)| WarpSyncFragment::<Block> {
                justification: justify(&header, set_id).into(),
                header,
            });
        let proof = EncodedProof((fragments.as_slice(), true).encode());
        let _ = serving.grandpa.verify(&proof, 0, voters(0)).unwrap();
        let accepted = serving.verify(&proof, 0, voters(0));
        assert_eq!(accepted.is_ok(), delay == 0);
        assert!(store.head().is_none());
        assert_eq!(shukuzo_store::sync::testing::counts(&store).root_updates, 0);
        if delay != 0 {
            let prefix = EncodedProof((&fragments[..1], false).encode());
            let _ = serving.verify(&prefix, 0, voters(0)).unwrap();
            assert!(serving.verify(&proof, 0, voters(0)).is_err());
        }
    }
}

#[test]
fn warp_proof_oversized_refusal_allocates_only_its_error() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = changed(directory.path(), &[3, 6]);
    let serving = provider(&store);
    let fragment = empty_fragment();
    let count = sc_network::MAX_RESPONSE_SIZE as usize / fragment.encoded_size() + 1;
    let proof = EncodedProof(repeated_fragments(&fragment, u32::try_from(count).unwrap()));
    assert!(proof.0.len() > sc_network::MAX_RESPONSE_SIZE as usize);
    let voters = voters(0);
    let before = (
        store.head(),
        store.authority_set().set_id(),
        shukuzo_store::sync::testing::counts(&store).root_updates,
    );
    let allocated = allocations::thread().unwrap();
    let refused = serving.verify(&proof, 0, voters);
    let calls = allocations::thread().unwrap().since(allocated);
    assert!(refused.is_err());
    assert_eq!(
        (
            store.head(),
            store.authority_set().set_id(),
            shukuzo_store::sync::testing::counts(&store).root_updates,
        ),
        before,
    );
    assert!(calls.bytes <= 1024, "only the fixed error: {calls:?}");
}

#[test]
fn warp_proof_success_has_zero_product_proof_decodes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = changed(&directory.path().join("receiving"), &[3, 6]);
    let (persisting, _) = changed(&directory.path().join("persisting"), &[3, 6]);
    let serving = provider(&store);
    let proof = serving.generate(headers[0].hash()).unwrap();
    let (warming, _) = changed(&directory.path().join("warming"), &[3, 6]);
    let _ = provider(&warming).verify(&proof, 0, voters(0)).unwrap();
    let _ = serving.grandpa.verify(&proof, 0, voters(0)).unwrap();
    let voters = voters(0);
    let native_voters = voters.clone();
    let before = allocations::thread().unwrap();
    let _ = serving.grandpa.verify(&proof, 0, native_voters).unwrap();
    let sdk = allocations::thread().unwrap().since(before);
    let before = allocations::thread().unwrap();
    persisting
        .warp_encoded(shukuzo_store::finality::WarpSyncProof::new(&proof.0).unwrap(), 0)
        .unwrap();
    let retained = allocations::thread().unwrap().since(before);
    let before = allocations::thread().unwrap();
    let _ = serving.verify(&proof, 0, voters).unwrap();
    let product = allocations::thread().unwrap().since(before);
    assert_eq!(product.allocations, sdk.allocations + retained.allocations);
    assert_eq!(product.bytes, sdk.bytes + retained.bytes);

    let mut counts = Vec::new();
    for votes in [0, 1024] {
        let (retaining, _) = changed(&directory.path().join(votes.to_string()), &[3, 6]);
        let header = &headers[3];
        let mut proof = justify(header, 0);
        let vote = proof.commit.precommits[0].clone();
        proof.commit.precommits.resize(votes, vote);
        let proof = proof.encode();
        let mut encoded = parity_scale_codec::Compact(1_u32).encode();
        header.encode_to(&mut encoded);
        encoded.extend_from_slice(&proof);
        encoded.push(1);
        let fragments = shukuzo_store::finality::WarpSyncProof::new(&encoded).unwrap();
        let before = allocations::thread().unwrap();
        retaining.warp_encoded(fragments, 0).unwrap();
        let calls = allocations::thread().unwrap().since(before);
        counts.push((calls, proof.len()));
    }
    assert_eq!(counts[0].0.allocations, counts[1].0.allocations);
    assert!(
        counts[1].0.bytes
            <= counts[0].0.bytes + (counts[1].1 - counts[0].1 + align_of::<usize>() - 1) as u64,
        "retention copies encoded bytes without materializing precommits: {counts:?}"
    );
}

#[test]
fn warp_proof_refusal_has_zero_product_proof_decodes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = changed(directory.path(), &[3, 6]);
    let serving = provider(&store);
    let mut proof = serving.generate(headers[0].hash()).unwrap();
    proof.0.push(0);
    let before = (
        store.head(),
        store.authority_set().set_id(),
        shukuzo_store::sync::testing::counts(&store).root_updates,
    );
    let subscriber =
        tracing_subscriber::registry().with(tracing::level_filters::LevelFilter::DEBUG);
    shukuzo_test_support::capture::scope(subscriber, || {
        assert!(serving.verify(&proof, 0, voters(0)).is_err());
        let voters = voters(0);
        let native_voters = voters.clone();
        let before = allocations::thread().unwrap();
        let native = serving.grandpa.verify(&proof, 0, native_voters);
        let sdk = allocations::thread().unwrap().since(before);
        let before = allocations::thread().unwrap();
        let product = serving.verify(&proof, 0, voters);
        let decoded = allocations::thread().unwrap().since(before);
        assert!(native.is_err());
        assert!(product.is_err());
        assert_eq!(decoded.allocations, sdk.allocations);
        assert_eq!(decoded.bytes, sdk.bytes);
    });
    assert_eq!(
        (
            store.head(),
            store.authority_set().set_id(),
            shukuzo_store::sync::testing::counts(&store).root_updates,
        ),
        before,
    );
}

#[test]
fn warp_proof_serving_reencodes_the_sdk_proof_bytes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = changed(directory.path(), &[3, 6]);
    best(&store, &headers[10], 2);
    let serving = provider(&store);
    let product = serving.generate(headers[0].hash()).unwrap();
    let (counted, _) = Counted::new(&store);
    let sdk = sdk_provider(&store, &counted, 2, &[(0, 3), (1, 6)]);
    assert_eq!(product.0, sdk.generate(headers[0].hash()).unwrap().0);
    let (fragments, finished) =
        <(Vec<WarpSyncFragment<Block>>, bool)>::decode_all(&mut product.0.as_slice()).unwrap();
    let fragments: Vec<_> = fragments
        .into_iter()
        .map(|fragment| (fragment.header, fragment.justification.encode()))
        .collect();
    let bytes = fragments.iter().map(|(header, proof)| header.encoded_size() + proof.len()).sum();
    let encoded = encode(fragments, bytes, Ending::from(finished)).unwrap();
    assert_eq!(encoded.0, product.0);
}

#[test]
fn warp_proof_encoding_preserves_opaque_justification_bytes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let genesis = shukuzo_test_support::generated::genesis();
    let header = shukuzo_test_support::history::child(&genesis, genesis.state_root);
    let document = shukuzo_test_support::generated::document(&[(header.hash(), header.number)]);
    let (store, storage) = opened(directory.path(), &document);
    let finalized =
        store.authority_set().advance(core::slice::from_ref(&header), None).unwrap().unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                shukuzo_store::genesis::rows(storage, sp_storage::StateVersion::V1).map(Ok),
                &finalized,
                None,
            )
            .unwrap();
    }
    let proof =
        (0_u64, header.hash(), header.number, parity_scale_codec::Compact(u32::MAX)).encode();
    let _ = GrandpaJustification::<Block>::decode_all(&mut proof.as_slice()).unwrap_err();
    store.append_justification(header.hash(), (GRANDPA_ENGINE_ID, proof.clone())).unwrap();
    let mut expected = parity_scale_codec::Compact(1_u32).encode();
    header.encode_to(&mut expected);
    expected.extend_from_slice(&proof);
    expected.push(1);
    let serving = provider(&store);
    let before = allocations::thread().unwrap();
    let generated = serving.generate(genesis.hash()).unwrap();
    let generation = allocations::thread().unwrap().since(before);
    assert_eq!(generated.0, expected);
    writeln!(std::io::stderr(), "warp proof generation: {generation:?}").unwrap();

    let bytes = header.encoded_size() + proof.len();
    let fragments = vec![(header, proof)];
    let encoded = encode(fragments, bytes, Ending::Target).unwrap();
    assert_eq!(encoded.0, expected);
}

#[test]
fn warp_proof_packing_matches_sdk_at_its_size_limit() {
    for room in [1, 0] {
        let directory = shukuzo_test_utils::directory::scratch();
        let genesis = shukuzo_test_support::generated::genesis();
        let mut first = changing(&genesis, 1, false);
        first.digest.push(sp_runtime::DigestItem::Other(vec![0; 65_536]));
        let mut second = changing(&first, 2, false);
        second.digest.push(sp_runtime::DigestItem::Other(vec![0; 65_536]));
        let size = |header: &Header, set_id| {
            header.encoded_size() + justify(header, set_id).encoded_size()
        };
        let padding = WARP_PROOF_BYTES - room - size(&first, 0) - (size(&second, 1) - 65_536);
        let Some(sp_runtime::DigestItem::Other(data)) = second.digest.logs.last_mut() else {
            panic!("the second header ends with its padding");
        };
        data.resize(padding, 0);
        assert_eq!(size(&first, 0) + size(&second, 1), WARP_PROOF_BYTES - room,);
        let last = shukuzo_test_support::history::child(&second, second.state_root);
        let fragments = [(first, 0), (second, 1), (last.clone(), 2)].map(|(header, set_id)| {
            shukuzo_store::finality::WarpSyncFragment {
                justification: justify(&header, set_id),
                header,
            }
        });
        let (store, storage) = open(directory.path());
        {
            let _import = store.import_lock().write();
            store.warp(&fragments).unwrap();
            let mut operation = store.begin_operation().unwrap();
            let _ = operation.reset_storage(storage, sp_storage::StateVersion::V1).unwrap();
            operation
                .set_block_data(last.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
                .unwrap();
            store.commit_operation(operation).unwrap();
        }
        best(&store, &last, 2);
        let serving = provider(&store);
        let (counted, _) = Counted::new(&store);
        let sdk = sdk_provider(&store, &counted, 2, &[(0, 1), (1, 2)]);
        let product = serving.generate(genesis.hash()).unwrap();
        assert_eq!(product.0, sdk.generate(genesis.hash()).unwrap().0);
        let (first_response, finished) =
            <(Vec<WarpSyncFragment<Block>>, bool)>::decode_all(&mut product.0.as_slice()).unwrap();
        assert!(!finished);
        assert_eq!(first_response.len(), if room == 1 { 2 } else { 1 });
        assert!(product.0.len() <= MAX_WARP_PROOF_BYTES);
        let verified = sdk.verify(&product, 0, voters(0)).unwrap();
        let VerificationResult::Partial(set_id, authorities, from) = verified else {
            panic!("the first proof stops at the packing limit");
        };
        let continuation = serving.generate(from).unwrap();
        assert_eq!(continuation.0, sdk.generate(from).unwrap().0);
        assert!(matches!(
            sdk.verify(&continuation, set_id, authorities).unwrap(),
            VerificationResult::Complete(2, _, header) if header == last
        ));
    }
}

/// Blocks 0 to 12: set 0 from genesis; block 2 schedules set 1; block 4 forces set 2, so set 1's
/// recorded end, block 3, schedules nothing; block 6 is the declared checkpoint, which set 2
/// finalizes and whose scheduled change starts set 3; block 9 schedules set 4, whose
/// justification of block 12 is the best.
fn chain() -> Vec<Header> {
    let mut headers = vec![shukuzo_test_support::generated::genesis()];
    for number in 1..=12 {
        let parent = &headers[number - 1];
        headers.push(match number {
            2 => changing(parent, 1, false),
            4 => changing(parent, 2, true),
            6 => changing(parent, 3, false),
            9 => changing(parent, 4, false),
            _ => shukuzo_test_support::history::child(parent, parent.state_root),
        });
    }
    headers
}

/// The set that finalizes block `number` of `chain`.
fn signer(number: u32) -> u64 {
    match number {
        0..=2 => 0,
        3 => 1,
        4..=6 => 2,
        7..=9 => 3,
        _ => 4,
    }
}

fn voters(set_id: u64) -> AuthorityList {
    vec![(authority(set_id).public(), 1)]
}

/// The hard fork declaring set `set_id` at `header`, the set that finalized it.
fn fork(set_id: u64, header: &Header) -> AuthoritySetHardFork {
    AuthoritySetHardFork {
        set_id,
        block: (header.hash(), header.number),
        authorities: voters(set_id),
        last_finalized: None,
    }
}

fn hard_forks(forks: &[AuthoritySetHardFork]) -> HardForks<Block> {
    HardForks::new_hard_forked_authorities(
        forks
            .iter()
            .map(|fork| sc_consensus_grandpa::AuthoritySetHardFork {
                set_id: fork.set_id,
                block: fork.block,
                authorities: fork.authorities.clone(),
                last_finalized: fork.last_finalized,
            })
            .collect(),
    )
}

/// GRANDPA's shared set whose record of set changes is `changes`.
fn recorded(changes: &[(u64, u32)]) -> SharedAuthoritySet<H256, u32> {
    // reason: the SDK exposes its persisted set's codec, but its constructors are private.
    let encoded =
        (voters(0), 0_u64, Vec::<u8>::new(), None::<u32>, Vec::<u8>::new(), changes.to_vec())
            .encode();
    AuthoritySet::decode_all(&mut encoded.as_slice()).unwrap().into()
}

/// A serving peer's blocks: every header, finalized, its justifications at `justified`, and
/// block 12's as GRANDPA's best.
fn blocks(headers: &[Header], justified: &[u32]) -> Arc<in_mem::Backend<Block>> {
    let backend = Arc::new(in_mem::Backend::new());
    for header in headers {
        let justifications = justified.contains(&header.number).then(|| {
            sp_runtime::Justifications::from((
                GRANDPA_ENGINE_ID,
                justify(header, signer(header.number)).encode(),
            ))
        });
        backend
            .blockchain()
            .insert(header.hash(), header.clone(), justifications, None, NewBlockState::Final)
            .unwrap();
    }
    sc_client_api::AuxStore::insert_aux(
        &*backend,
        &[(&b"grandpa_best_justification"[..], &justify(&headers[12], 4).encode()[..])],
        &[],
    )
    .unwrap();
    backend
}

/// The warp proof generator a serving peer runs.
#[derive(Clone, Copy)]
enum Generator {
    /// The pinned SDK's, given the declared checkpoint, as Subtensor's node is with a chain spec
    /// holding `grandpaWarpSyncCheckpoint`.
    Checkpoint,
    /// The pinned SDK's without a checkpoint, as Subtensor's node is without one
    /// (`HardForks::new_initial_set_id`).
    Unconfigured,
    /// The rule of releases before checkpoints, `old_rule`.
    OldRule,
}

/// The proof a peer whose generator knows no checkpoint serves, as sc-consensus-grandpa's
/// `WarpSyncProof::generate` before checkpoints: from the recorded set ends after `begin`, each
/// one's header and justification up to the first header that schedules no change, where a
/// forced change ended the set, then the best justification above the last; `None` where the
/// peer refuses, holding no `begin` or no complete record from it.
fn old_rule(
    backend: &in_mem::Backend<Block>,
    record: &[(u64, u32)],
    begin: H256,
) -> Option<Vec<u8>> {
    let chain = backend.blockchain();
    let begin = chain.number(begin).unwrap()?;
    let record = AuthoritySetChanges::from(record.to_vec());
    let mut fragments = Vec::new();
    for (_, end) in record.iter_from(begin)? {
        let header = chain.header(chain.hash(*end).unwrap().unwrap()).unwrap().unwrap();
        if sc_consensus_grandpa::find_scheduled_change::<Block>(&header).is_none() {
            break;
        }
        let justification = chain
            .justifications(header.hash())
            .unwrap()
            .and_then(|proofs| proofs.into_justification(GRANDPA_ENGINE_ID))?;
        fragments.push(WarpSyncFragment::<Block> {
            header,
            justification: GrandpaJustification::decode_all(&mut justification.as_slice()).unwrap(),
        });
    }
    let above = match fragments.last() {
        Some(fragment) => fragment.justification.target().0 + 1,
        None => begin,
    };
    if let Some(best) = sc_consensus_grandpa::best_justification::<_, Block>(backend)
        .unwrap()
        .filter(|best| best.target().0 >= above)
    {
        fragments.push(WarpSyncFragment {
            header: chain.header(best.target().1).unwrap().unwrap(),
            justification: best,
        });
    }
    Some((fragments, true).encode())
}

/// A serving peer: its generator, its record of set changes and the blocks whose justification it
/// holds.
struct Peer {
    generator: Generator,
    record: &'static [(u64, u32)],
    justified: &'static [u32],
}

impl Peer {
    /// The proof the peer answers a request from `begin` with, or `None` where it refuses.
    fn serve(
        &self,
        headers: &[Header],
        checkpoint: &AuthoritySetHardFork,
        begin: H256,
    ) -> Option<Vec<u8>> {
        let backend = blocks(headers, self.justified);
        let forks = match self.generator {
            Generator::Checkpoint => hard_forks(core::slice::from_ref(checkpoint)),
            Generator::Unconfigured => HardForks::new_initial_set_id(0),
            Generator::OldRule => return old_rule(&backend, self.record, begin),
        };
        match NetworkProvider::new(backend, recorded(self.record), forks).generate(begin) {
            Ok(EncodedProof(proof)) => Some(proof),
            Err(_) => None,
        }
    }
}

/// A serving peer's name, generator, record of set changes and justified blocks.
type Row = (&'static str, Generator, &'static [(u64, u32)], &'static [u32]);

/// What the requester makes of a peer's answer.
#[derive(Debug, PartialEq)]
enum Answer {
    /// A proof it verifies to its end, of the fragments at these blocks.
    Verified(Vec<u32>),
    /// The peer's refusal, as `MissingData` or a start block it does not hold.
    Refused,
    /// A proof of the fragments at these blocks that it cannot verify.
    Unverifiable(Vec<u32>),
}

/// For every serving peer and request (`begin` at genesis as the SDK's `WarpSync` asks, at the
/// declared checkpoint, at the checkpoint's parent, and at the end of set 3 as the SDK continues
/// a warp past it), whether the requester verifies the answer from the set it holds for that
/// request with the declared hard forks, genesis and the checkpoint, as Shukuzo's warp verifies.
#[test]
fn warp_proofs_by_serving_peer_and_request() {
    const FULL: &[(u64, u32)] = &[(0, 2), (1, 3), (2, 6), (3, 9)];
    let headers = chain();
    let checkpoint = fork(2, &headers[6]);
    let declared = [fork(0, &headers[0]), checkpoint.clone()];
    let requester = NetworkProvider::new(
        Arc::new(in_mem::Backend::<Block>::new()),
        recorded(&[]),
        hard_forks(&declared),
    );
    let requests = [(0, 0), (6, 3), (5, 2), (9, 4)];
    let peers: [Row; 9] = [
        ("checkpoint, from genesis", Generator::Checkpoint, FULL, &[2, 6, 9]),
        ("no checkpoint, from genesis", Generator::Unconfigured, FULL, &[2, 6, 9]),
        ("old rule, from genesis", Generator::OldRule, FULL, &[2, 6, 9]),
        ("checkpoint, warped to 7, checkpoint kept", Generator::Checkpoint, &[(3, 9)], &[6, 9]),
        ("checkpoint, warped to 7", Generator::Checkpoint, &[(3, 9)], &[9]),
        ("old rule, warped to 7", Generator::OldRule, &[(3, 9)], &[9]),
        ("checkpoint, warped to 10, checkpoint kept", Generator::Checkpoint, &[], &[6]),
        ("checkpoint, warped to 10", Generator::Checkpoint, &[], &[]),
        ("old rule, warped to 10", Generator::OldRule, &[], &[]),
    ];
    let answers = peers
        .into_iter()
        .map(|(name, generator, record, justified)| {
            let peer = Peer { generator, record, justified };
            let answers = requests.map(|(begin, set_id)| {
                let Some(proof) = peer.serve(&headers, &checkpoint, headers[begin].hash()) else {
                    return Answer::Refused;
                };
                let (fragments, _) =
                    <(Vec<WarpSyncFragment<Block>>, bool)>::decode_all(&mut proof.as_slice())
                        .unwrap();
                let numbers = fragments.iter().map(|fragment| fragment.header.number).collect();
                match requester.verify(&EncodedProof(proof), set_id, voters(set_id)) {
                    Ok(VerificationResult::Complete(..)) => Answer::Verified(numbers),
                    Ok(VerificationResult::Partial(..)) => {
                        panic!("{name}: no proof here reaches the size bound")
                    }
                    Err(_) => Answer::Unverifiable(numbers),
                }
            });
            (name, answers)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        answers,
        [
            (
                "checkpoint, from genesis",
                [
                    Answer::Verified(vec![6, 9, 12]),
                    Answer::Verified(vec![9, 12]),
                    Answer::Verified(vec![6, 9, 12]),
                    Answer::Verified(vec![12]),
                ],
            ),
            (
                "no checkpoint, from genesis",
                [
                    Answer::Unverifiable(vec![2, 12]),
                    Answer::Verified(vec![9, 12]),
                    Answer::Verified(vec![6, 9, 12]),
                    Answer::Verified(vec![12]),
                ],
            ),
            (
                "old rule, from genesis",
                [
                    Answer::Unverifiable(vec![2, 12]),
                    Answer::Verified(vec![9, 12]),
                    Answer::Verified(vec![6, 9, 12]),
                    Answer::Verified(vec![12]),
                ],
            ),
            (
                "checkpoint, warped to 7, checkpoint kept",
                [
                    Answer::Verified(vec![6, 9, 12]),
                    Answer::Refused,
                    Answer::Verified(vec![6, 9, 12]),
                    Answer::Verified(vec![12]),
                ],
            ),
            (
                "checkpoint, warped to 7",
                [Answer::Refused, Answer::Refused, Answer::Refused, Answer::Verified(vec![12])],
            ),
            (
                "old rule, warped to 7",
                [Answer::Refused, Answer::Refused, Answer::Refused, Answer::Verified(vec![12])],
            ),
            (
                "checkpoint, warped to 10, checkpoint kept",
                [
                    Answer::Unverifiable(vec![6, 12]),
                    Answer::Unverifiable(vec![12]),
                    Answer::Unverifiable(vec![6, 12]),
                    Answer::Verified(vec![12]),
                ],
            ),
            (
                "checkpoint, warped to 10",
                [
                    Answer::Refused,
                    Answer::Unverifiable(vec![12]),
                    Answer::Refused,
                    Answer::Verified(vec![12]),
                ],
            ),
            (
                "old rule, warped to 10",
                [
                    Answer::Unverifiable(vec![12]),
                    Answer::Unverifiable(vec![12]),
                    Answer::Unverifiable(vec![12]),
                    Answer::Verified(vec![12]),
                ],
            ),
        ]
    );
}

/// The chain input over `chain()`: genesis at set 0, `forks` from Shukuzo's extension, and the
/// declared checkpoint, block 6, which set 2 finalized; or no checkpoint where `checkpoint` is
/// false.
fn document(headers: &[Header], forks: &[AuthoritySetHardFork], checkpoint: bool) -> Vec<u8> {
    let mut document: serde_json::Value = serde_json::from_slice(
        &shukuzo_test_support::generated::document(&[(headers[0].hash(), 0)]),
    )
    .unwrap();
    let declared = document["shukuzo"]["hardForks"].as_array_mut().unwrap();
    for fork in forks {
        declared.push(serde_json::json!({
            "setId": fork.set_id, "block": fork.block,
            "authorities": fork.authorities, "lastFinalized": fork.last_finalized
        }));
    }
    if checkpoint {
        document["grandpaWarpSyncCheckpoint"] = serde_json::json!({
            "finalizedBlockHeader": format!("0x{}", hex::encode(headers[6].encode())),
            "grandpaAuthoritySet": format!("0x{}", hex::encode((2_u64, voters(2)).encode())),
        });
    }
    serde_json::to_vec(&document).unwrap()
}

/// A store over `document`, with nothing imported.
fn store(directory: &std::path::Path, document: &[u8]) -> Arc<shukuzo_store::Store> {
    opened(directory, document).0
}

/// A store over `document`, with nothing imported, and the chain input's genesis storage.
fn opened(
    directory: &std::path::Path,
    document: &[u8],
) -> (Arc<shukuzo_store::Store>, sp_storage::Storage) {
    let (chain, storage) = shukuzo_store::chain::Request::new(
        document,
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let store = shukuzo_store::Store::open(
        directory,
        chain,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::tests::pools(),
            budgets: shukuzo_store::Budgets { cache_bytes: crate::service::CACHE_BYTES },
        },
        None,
        &crate::tests::RANDOMNESS,
    )
    .unwrap();
    (store, storage)
}

/// The node's warp proof provider over `store`, whose GRANDPA set is the genesis set.
fn provider(store: &Arc<shukuzo_store::Store>) -> WarpProvider {
    #[expect(clippy::disallowed_methods, reason = "the test constructs the node-owned warp clock")]
    let started = std::time::Instant::now();
    WarpProvider::new(Arc::clone(store), recorded(&[]), started)
}

/// What the node's warp makes of `proof`, asked from its declared start: the store over
/// `document` verifies it with the SDK's verifier and folds it onto its authority set.
fn verify(document: &[u8], proof: Vec<u8>) -> Answer {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = store(directory.path(), document);
    let (_, checkpoint) = store.chain().warp_start();
    let checkpoint = checkpoint.unwrap();
    let (fragments, _) =
        <(Vec<WarpSyncFragment<Block>>, bool)>::decode_all(&mut proof.as_slice()).unwrap();
    let numbers = fragments.iter().map(|fragment| fragment.header.number).collect();
    match provider(&store).verify(
        &EncodedProof(proof),
        checkpoint.set_id,
        checkpoint.authorities.clone(),
    ) {
        Ok(VerificationResult::Complete(..)) => Answer::Verified(numbers),
        Ok(VerificationResult::Partial(..)) => panic!("no proof here reaches the size bound"),
        Err(_) => Answer::Unverifiable(numbers),
    }
}

/// The node asks every peer from the declared checkpoint's parent and verifies from the set that
/// finalized the checkpoint: each peer that holds the parent answers with the checkpoint's
/// fragment first, whichever rule it serves by, and the node verifies it; every other honest peer
/// refuses or answers a proof the node refuses, which costs one request. Of those, the one peer
/// a request from genesis could use is a node whose own warp target is the checkpoint and whose
/// backfill has not reached its parent: it refuses. The same holds with a second declared hard
/// fork, at the forced change.
#[test]
fn the_declared_start_uses_every_peer_holding_the_checkpoints_parent() {
    const FULL: &[(u64, u32)] = &[(0, 2), (1, 3), (2, 6), (3, 9)];
    let headers = chain();
    let checkpoint = fork(2, &headers[6]);
    let peers: [Row; 9] = [
        ("checkpoint, from genesis", Generator::Checkpoint, FULL, &[2, 6, 9]),
        ("no checkpoint, from genesis", Generator::Unconfigured, FULL, &[2, 6, 9]),
        ("old rule, from genesis", Generator::OldRule, FULL, &[2, 6, 9]),
        ("checkpoint, warped to 7, kept", Generator::Checkpoint, &[(3, 9)], &[6, 9]),
        ("checkpoint, warped to 7", Generator::Checkpoint, &[(3, 9)], &[9]),
        ("old rule, warped to 7", Generator::OldRule, &[(3, 9)], &[9]),
        ("checkpoint, warped to 10, kept", Generator::Checkpoint, &[], &[6]),
        ("checkpoint, warped to 10", Generator::Checkpoint, &[], &[]),
        ("old rule, warped to 10", Generator::OldRule, &[], &[]),
    ];
    for forks in [Vec::new(), vec![fork(2, &headers[4])]] {
        let document = document(&headers, &forks, true);
        let directory = shukuzo_test_utils::directory::scratch();
        let opened = store(directory.path(), &document);
        let (begin, declared) = opened.chain().warp_start();
        assert_eq!(
            (begin, declared.map(|fork| (fork.set_id, fork.block))),
            (headers[5].hash(), Some((2, checkpoint.block)))
        );
        let answers = peers
            .iter()
            .map(|(name, generator, record, justified)| {
                let peer = Peer { generator: *generator, record, justified };
                let answer = match peer.serve(&headers, &checkpoint, begin) {
                    Some(proof) => verify(&document, proof),
                    None => Answer::Refused,
                };
                (*name, answer)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            answers,
            [
                ("checkpoint, from genesis", Answer::Verified(vec![6, 9, 12])),
                ("no checkpoint, from genesis", Answer::Verified(vec![6, 9, 12])),
                ("old rule, from genesis", Answer::Verified(vec![6, 9, 12])),
                ("checkpoint, warped to 7, kept", Answer::Verified(vec![6, 9, 12])),
                ("checkpoint, warped to 7", Answer::Refused),
                ("old rule, warped to 7", Answer::Refused),
                ("checkpoint, warped to 10, kept", Answer::Unverifiable(vec![6, 12])),
                ("checkpoint, warped to 10", Answer::Refused),
                ("old rule, warped to 10", Answer::Unverifiable(vec![12])),
            ],
            "{forks:?}"
        );
    }
    // A node warp-synced to the checkpoint itself, before its gap sync reaches the parent, holds
    // genesis and the blocks from the checkpoint on, without block 5. The pinned generator looks
    // the start up before anything else (`warp_proof.rs:125-127`), so it refuses for the missing
    // parent alone; the blocks are inserted unfinalized because the in-memory backend cannot
    // make a block above a gap its best or finalized block, so nothing here models that node's
    // finality or what it answers once its gap sync holds block 5.
    let warped = Arc::new(in_mem::Backend::<Block>::new());
    for header in headers.iter().filter(|header| header.number != 5) {
        let state = match header.number {
            0 => NewBlockState::Final,
            _ => NewBlockState::Normal,
        };
        warped.blockchain().insert(header.hash(), header.clone(), None, None, state).unwrap();
    }
    let serving = NetworkProvider::new(
        warped,
        recorded(&[(3, 9)]),
        hard_forks(core::slice::from_ref(&checkpoint)),
    );
    let Err(refusal) = serving.generate(headers[5].hash()) else {
        panic!("a node without the checkpoint's parent refuses a request from it");
    };
    assert_eq!(refusal.to_string(), "Missing start block");
}

/// No proof that fails to link the declared set to the target's signer is accepted from the
/// declared start: without the checkpoint's fragment, with the latest justification alone, with
/// the hand-over to set 4 removed, or opening at a block other than the checkpoint, even one the
/// declared set itself signed or one a hard fork declared below the checkpoint.
#[test]
fn the_declared_start_refuses_every_unlinked_proof() {
    let headers = chain();
    let document = document(&headers, &[], true);
    let fragment = |number: usize| WarpSyncFragment::<Block> {
        header: headers[number].clone(),
        justification: justify(&headers[number], signer(number as u32)).into(),
    };
    let proof = |numbers: &[usize]| {
        (numbers.iter().map(|number| fragment(*number)).collect::<Vec<_>>(), true).encode()
    };
    assert_eq!(verify(&document, proof(&[6, 9, 12])), Answer::Verified(vec![6, 9, 12]));
    for numbers in [&[9, 12][..], &[12], &[6, 12], &[4], &[5], &[5, 6, 9, 12]] {
        assert!(
            matches!(verify(&document, proof(numbers)), Answer::Unverifiable(_)),
            "{numbers:?}"
        );
    }
    // A hard fork declared below the checkpoint verifies its own block, which the SDK's verifier
    // and the store's fold both accept as a start; the warp still refuses to open there.
    let forked = self::document(&headers, &[fork(2, &headers[4])], true);
    assert_eq!(verify(&forked, proof(&[6, 9, 12])), Answer::Verified(vec![6, 9, 12]));
    for numbers in [&[4][..], &[4, 6, 9, 12]] {
        assert!(matches!(verify(&forked, proof(numbers)), Answer::Unverifiable(_)), "{numbers:?}");
    }
}

/// A restart drops the proof pages a warp verified: the restarted store refuses the page after
/// them and verifies a proof from the declared start again.
#[test]
fn a_restarted_warp_proves_again_from_the_declared_start() {
    let headers = chain();
    let document = document(&headers, &[], true);
    let page = |numbers: &[usize], finished: bool| {
        EncodedProof(
            (
                numbers
                    .iter()
                    .map(|number| WarpSyncFragment::<Block> {
                        header: headers[*number].clone(),
                        justification: justify(&headers[*number], signer(*number as u32)).into(),
                    })
                    .collect::<Vec<_>>(),
                finished,
            )
                .encode(),
        )
    };
    let directory = shukuzo_test_utils::directory::scratch();
    let (set_id, authorities) = {
        let store = store(directory.path(), &document);
        let (_, checkpoint) = store.chain().warp_start();
        let checkpoint = checkpoint.unwrap();
        let first = provider(&store)
            .verify(&page(&[6], false), checkpoint.set_id, checkpoint.authorities.clone())
            .unwrap();
        let VerificationResult::Partial(set_id, authorities, last) = first else {
            panic!("an unfinished page is partial");
        };
        assert_eq!((set_id, last), (3, headers[6].hash()));
        (set_id, authorities)
    };
    let store = store(directory.path(), &document);
    let provider = provider(&store);
    assert!(provider.verify(&page(&[9, 12], true), set_id, authorities).is_err());
    let (_, checkpoint) = store.chain().warp_start();
    let checkpoint = checkpoint.unwrap();
    assert!(matches!(
        provider.verify(
            &page(&[6, 9, 12], true),
            checkpoint.set_id,
            checkpoint.authorities.clone()
        ),
        Ok(VerificationResult::Complete(..))
    ));
}

/// A chain input without a checkpoint asks from genesis, as SDK warp sync does, whatever hard
/// forks its extension declares.
#[test]
fn a_chain_without_a_checkpoint_asks_from_genesis() {
    let headers = chain();
    for forks in [Vec::new(), vec![fork(2, &headers[4])]] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = store(directory.path(), &document(&headers, &forks, false));
        let (begin, checkpoint) = store.chain().warp_start();
        assert_eq!((begin, checkpoint.is_none()), (headers[0].hash(), true));
    }
}

/// A Shukuzo store warp-synced from the declared start to the checkpoint itself, or past it to
/// block 12, holds no block below its target, so not the checkpoint's parent. It still answers a
/// request from that parent with the checkpoint's fragment first, which the node verifies from
/// the declared set, and an SDK node asking from genesis with the same proof, which the SDK's
/// verifier given the checkpoint verifies from the genesis set.
#[test]
fn a_store_warped_to_the_checkpoint_answers_from_its_parent_and_from_genesis() {
    let headers = chain();
    let document = document(&headers, &[], true);
    let checkpoint = fork(2, &headers[6]);
    for proven in [&[6_usize][..], &[6, 9, 12]] {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, storage) = opened(directory.path(), &document);
        let proof = EncodedProof(
            (
                proven
                    .iter()
                    .map(|number| WarpSyncFragment::<Block> {
                        header: headers[*number].clone(),
                        justification: justify(&headers[*number], signer(*number as u32)).into(),
                    })
                    .collect::<Vec<_>>(),
                true,
            )
                .encode(),
        );
        let target = headers[proven[proven.len() - 1]].clone();
        let import = store.import_lock().write();
        assert!(matches!(
            provider(&store).verify(&proof, checkpoint.set_id, checkpoint.authorities.clone()),
            Ok(VerificationResult::Complete(..))
        ));
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage, sp_storage::StateVersion::V1).unwrap();
        operation
            .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        drop(import);
        assert_eq!(store.hash(5).unwrap(), None, "{proven:?}");
        let numbers = proven.iter().map(|number| *number as u32).collect::<Vec<_>>();
        let serving = provider(&store);
        let EncodedProof(from_parent) = serving.generate(headers[5].hash()).unwrap();
        assert_eq!(verify(&document, from_parent), Answer::Verified(numbers.clone()), "{proven:?}");
        let from_genesis = serving.generate(headers[0].hash()).unwrap();
        let sdk = NetworkProvider::new(
            blocks(&headers, &[]),
            recorded(&[]),
            hard_forks(core::slice::from_ref(&checkpoint)),
        );
        match sdk.verify(&from_genesis, 0, voters(0)) {
            Ok(VerificationResult::Complete(_, _, header)) => {
                assert_eq!(header, target, "{proven:?}");
            }
            _ => panic!("an SDK node asking from genesis verifies the proof, {proven:?}"),
        }
    }
}
