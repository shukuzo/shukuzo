use core::ops::RangeInclusive;
use std::sync::Arc;

use finality_grandpa::voter_set::VoterSet;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use redb::{ReadableDatabase as _, ReadableTable as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_consensus_grandpa::GrandpaJustification;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::Entry;
use sp_blockchain::HeaderBackend as _;
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::Pair as _;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;

use crate::Store;
use crate::close::{Revisions, gap};
use crate::file::{self, Kind};
use crate::finality::WarpSyncFragment;
use crate::store::tests::{Signed, finalize, import};

fn proof_source()
-> (shukuzo_test_utils::directory::Scratch, Arc<Store>, [Header; 2], crate::import::Blocks, Vec<u8>)
{
    let (directory, store, _, from, [first, last], proof) = finalized_rows();
    assert!(crate::testing::close_gap_blocks(&store, from..=last.number).unwrap());
    let head = store.authority_set().head().unwrap().clone();
    let captured = store.blocks(&head, first.number..=last.number, None).unwrap();
    (directory, store, [first, last], captured, proof)
}

/// Two finalized blocks still in their open rows, the chain that signs them, the first block of
/// their backfilled range, and a verified proof the first block does not keep.
fn finalized_rows()
-> (shukuzo_test_utils::directory::Scratch, Arc<Store>, Signed, u32, [Header; 2], Vec<u8>) {
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(CODE.to_vec(), Some(crate::import::tests::kept::runtime(false)))],
    )]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let first =
        shukuzo_test_support::history::child(&chain.headers[0], chain.headers[0].state_root);
    let last = shukuzo_test_support::history::child(&first, first.state_root);
    for header in [&first, &last] {
        import(&store, header, Vec::new(), Vec::new(), NewBlockState::Best).unwrap();
    }
    finalize(&store, &[&first, &last], chain.justify(&last), Vec::new()).unwrap();
    let proof = chain.justify(&first);
    let _ = GrandpaJustification::<Block>::decode_and_verify_finalizes(
        &proof,
        (first.hash(), first.number),
        0,
        &VoterSet::new([(chain.key.public(), 1)]).unwrap(),
    )
    .unwrap();
    let from = chain.headers[0].number;
    (directory, store, chain, from, [first, last], proof)
}

/// The appended count each proof in a kept block's proof bytes records.
fn proof_counts(proofs: &[u8]) -> Vec<u64> {
    Vec::<(u64, sp_runtime::Justification)>::decode_all(&mut &proofs[..])
        .unwrap()
        .into_iter()
        .map(|(appended, _)| appended)
        .collect()
}

/// The proof bytes the open row of `header` keeps.
fn row_proofs(store: &Store, header: &Header) -> Vec<u8> {
    let read = store.core().db.begin_read().unwrap();
    let rows = read.open_table(crate::block::BLOCKS).unwrap();
    let row = rows
        .get(crate::block::Key { number: header.number, hash: header.hash().0 })
        .unwrap()
        .unwrap();
    row.value().proofs.unwrap().to_vec()
}

/// The proof bytes the block file holding `number` keeps for it.
fn file_proofs(store: &Arc<Store>, number: u32) -> Vec<u8> {
    let (range, _) = block_file(store, number);
    let pin = store.pin(&Kind::Chain(file::Chain::Block), *range.start()).unwrap();
    let mut input = pin.raw(pin.read_bytes().unwrap()).unwrap();
    let (_, payload) = input.point_at(&number.to_be_bytes(), number, |_| Ok(())).unwrap().unwrap();
    let (_, proofs) = file::block_payload(&payload).unwrap();
    proofs.unwrap().to_vec()
}

/// A proof appended to a finalized block records the appended count its commit publishes, above
/// the count of every capture taken before it: in the block's open row, in the block
/// file closing writes from that row, and in a block file that replaces the one holding it.
/// Captures taken before omit it and later captures read it.
#[test]
fn appended_proofs_record_their_appended_count() {
    let (_directory, store, _, from, headers, proof) = finalized_rows();
    let head = store.authority_set().head().unwrap().clone();
    let captured = store.blocks(&head, headers[0].number..=headers[1].number, None).unwrap();
    let held = u64::from(store.core().published.load().published.appended);
    store.append_justification(headers[0].hash(), (GRANDPA_ENGINE_ID, proof.clone())).unwrap();
    let appended = u64::from(store.core().published.load().published.appended);
    assert!(appended > held, "a proof appended to a finalized row advances the appended count");
    let read = store.core().db.begin_read().unwrap();
    let row = read
        .open_table(crate::block::BLOCKS)
        .unwrap()
        .get(crate::block::Key { number: headers[0].number, hash: headers[0].hash().0 })
        .unwrap()
        .unwrap();
    assert_eq!(proof_counts(row.value().proofs.unwrap()), [appended]);
    drop((row, read));
    kept(&store, &headers, Some(&captured), &proof);
    assert!(crate::testing::close_gap_blocks(&store, from..=headers[1].number).unwrap());
    assert_eq!(
        proof_counts(&file_proofs(&store, headers[0].number)),
        [appended],
        "closing keeps the count a row's proof records"
    );
    kept(&store, &headers, Some(&captured), &proof);

    let (_directory, store, headers, captured, proof) = proof_source();
    let held = u64::from(store.core().published.load().published.appended);
    store.append_justification(headers[0].hash(), (GRANDPA_ENGINE_ID, proof.clone())).unwrap();
    let appended = u64::from(store.core().published.load().published.appended);
    assert!(appended > held);
    assert_eq!(
        proof_counts(&file_proofs(&store, headers[0].number)),
        [appended],
        "a replacement block file records the count of the commit that installs it"
    );
    kept(&store, &headers, Some(&captured), &proof);
}

/// A proof an SDK operation reimports beside finality is prepared under closing, which the
/// operation holds through its commit: an append queued meanwhile commits after it, so each proof
/// records the appended count of the commit that added it, in an open row and in a replacement
/// block file.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "detached threads and bounded completion values let a deadlock fail without an unbounded join"
)]
fn reimported_proofs_beside_finality_record_their_commit_count() {
    use core::sync::atomic::{AtomicBool, Ordering};
    use core::time::Duration;
    use std::sync::mpsc::sync_channel;

    let timeout = Duration::from_secs(10);
    for closed in [false, true] {
        let (_directory, store, chain, from, [first, last], proof) = finalized_rows();
        // reason: the appended block opens the next file range, so its open row lies apart from
        // the block file the reimport replaces.
        let next = shukuzo_test_support::history::child(&last, last.state_root);
        let after = shukuzo_test_support::history::child(&next, next.state_root);
        let beyond = shukuzo_test_support::history::child(&after, after.state_root);
        for header in [&next, &after, &beyond] {
            import(&store, header, Vec::new(), Vec::new(), NewBlockState::Best).unwrap();
        }
        finalize(&store, &[&next, &after], chain.justify(&after), Vec::new()).unwrap();
        if closed {
            assert!(crate::testing::close_gap_blocks(&store, from..=last.number).unwrap());
        }
        let held = u64::from(store.core().published.load().published.appended);
        let (entered, entering) = sync_channel(1);
        let (resume, resumed) = sync_channel(1);
        let resumed = parking_lot::Mutex::new(resumed);
        let observed = AtomicBool::new(false);
        let writer = Arc::clone(&store);
        let path = store.core().directory.join("store.redb");
        let observer: crate::sync::testing::Observer = Arc::new(move |_, syncing, _| {
            if syncing == path && !observed.swap(true, Ordering::SeqCst) {
                entered.send(writer.closing().try_lock().is_none()).unwrap();
                resumed.lock().recv_timeout(timeout).unwrap();
            }
        });
        let observing = crate::sync::testing::observe(&store.core().directory, observer);
        let (reimported, reimport) = sync_channel(1);
        let writer = Arc::clone(&store);
        let reimported_header = first.clone();
        let finality = chain.justify(&beyond);
        let _ = std::thread::spawn(move || {
            let result = (|| -> Result<(), crate::StoreError> {
                let mut operation = writer.begin_operation()?;
                operation.set_block_data(
                    reimported_header,
                    None,
                    None,
                    Some(sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, proof))),
                    NewBlockState::Normal,
                )?;
                operation.mark_finalized(beyond.hash(), Some((GRANDPA_ENGINE_ID, finality)))?;
                Ok(writer.commit_operation(operation)?)
            })();
            reimported.send(result).unwrap();
        });
        let closing_held = entering.recv_timeout(timeout);
        let (appended, append) = sync_channel(1);
        let writer = Arc::clone(&store);
        let hash = next.hash();
        let proof = chain.justify(&next);
        let _ = std::thread::spawn(move || {
            appended.send(writer.append_justification(hash, (GRANDPA_ENGINE_ID, proof))).unwrap();
        });
        resume.send(()).unwrap();
        reimport.recv_timeout(timeout).unwrap().unwrap();
        append.recv_timeout(timeout).unwrap().unwrap();
        drop(observing);
        assert!(
            closing_held.unwrap(),
            "closed={closed}: reimport holds closing through its database flush"
        );
        let reimported =
            if closed { file_proofs(&store, first.number) } else { row_proofs(&store, &first) };
        assert_eq!(
            proof_counts(&reimported),
            [held + 1],
            "closed={closed}: the reimport commits first, at the count its proof records"
        );
        assert_eq!(
            proof_counts(&row_proofs(&store, &next)),
            [held + 2],
            "closed={closed}: the append waits for the reimport's commit"
        );
        assert_eq!(u64::from(store.core().published.load().published.appended), held + 2);
    }
}

/// Headers keep their file identity and proof count through concurrent replacement.
#[test]
fn sql_capture_preserves_its_header_identity() {
    let (_directory, store, headers, _, proof) = proof_source();
    let range = headers[0].number..=headers[1].number;
    let head = store.authority_set().head().unwrap().clone();
    let (_, old) = block_file(&store, headers[0].number);
    let identity = store.core().pins.lock().get(&old.hash()).unwrap().clone();
    let owners = identity.strong_count();
    let before_capture = store.identity_clones();
    let captured = store.blocks(&head, range.clone(), None).unwrap();
    assert_eq!(identity.strong_count(), owners, "the capture shares the existing owner");
    assert_eq!(store.identity_clones(), before_capture);
    let old_path = store.core().directory.join(old.name());
    store.append_justification(headers[0].hash(), (GRANDPA_ENGINE_ID, proof.clone())).unwrap();
    assert_ne!(block_file(&store, headers[0].number).1, old);
    assert_eq!(identity.strong_count(), 1, "the capture alone holds the old file");
    crate::prune::retired(&store, &store.core().files.write()).unwrap();
    assert!(old_path.exists());
    let publications = || Arc::strong_count(&store.core().published.load_full());
    let unread = publications();

    let clones = store.identity_clones();
    let mut charge = shukuzo_core::memory::Charge::default();
    let mut reading = captured.headers(range, crate::import::Direction::Forward, &mut charge, None);
    let crate::finality::Row { header, proof: justification, .. } =
        reading.next().unwrap().unwrap();
    assert_eq!(publications(), unread, "an iterator parked between rows holds no publication");
    assert_eq!(header, headers[0]);
    assert!(justification.is_none(), "the capture omits the proof added after it");
    assert_eq!(reading.next().unwrap().unwrap().header, headers[1]);
    assert!(reading.next().is_none());
    assert_eq!(store.identity_clones(), clones, "reads clone no identity");
    assert_eq!(identity.strong_count(), 1, "reads keep only the captured owner");
    kept(&store, &headers, Some(&captured), &proof);
    drop(captured);
    crate::prune::retired(&store, &store.core().files.write()).unwrap();
    assert_eq!(identity.strong_count(), 0);
    assert!(!old_path.exists());
}

fn later_proof()
-> (shukuzo_test_utils::directory::Scratch, Arc<Store>, [Header; 2], crate::import::Blocks, Vec<u8>)
{
    let (directory, store, headers, captured, proof) = proof_source();
    store.append_justification(headers[0].hash(), (GRANDPA_ENGINE_ID, proof.clone())).unwrap();
    (directory, store, headers, captured, proof)
}

fn block_file(store: &Store, number: u32) -> (RangeInclusive<u32>, file::File) {
    let published = store.core().published.load();
    let kind = Kind::Chain(file::Chain::Block);
    let (_, record) = published
        .published
        .catalogue
        .range((kind.clone(), 0)..=(kind, number))
        .next_back()
        .unwrap();
    let blocks = record.record().range.blocks();
    assert!(blocks.contains(&number));
    (blocks, record.record().file)
}

fn kept(
    store: &Arc<Store>,
    headers: &[Header; 2],
    captured: Option<&crate::import::Blocks>,
    proof: &[u8],
) {
    let range = headers[0].number..=headers[1].number;

    let head = store.authority_set().head().unwrap().clone();
    let fresh = store.blocks(&head, range.clone(), None).unwrap();
    let current = fresh
        .headers(
            range,
            crate::import::Direction::Forward,
            &mut shukuzo_core::memory::Charge::default(),
            None,
        )
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(current[0].header, headers[0]);
    assert_eq!(current[1].header, headers[1]);
    assert_eq!(current[0].proof.as_deref(), Some(proof));
    if let Some(captured) = captured {
        let old = captured
            .headers(
                headers[0].number..=headers[1].number,
                crate::import::Direction::Forward,
                &mut shukuzo_core::memory::Charge::default(),
                None,
            )
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(old[0].header, headers[0]);
        assert_eq!(old[1].header, headers[1]);
        assert!(old[0].proof.is_none());
        assert_eq!(current[1].proof, old[1].proof);
    }
}

#[test]
fn bodies_refresh_later_proofs_before_removing_rows() {
    let (_directory, store, headers, captured, proof) = proof_source();
    let (blocks, before) = block_file(&store, headers[0].number);
    let pin = store.pin(&Kind::Chain(file::Chain::Block), *blocks.start()).unwrap();
    let mut input = pin.raw(pin.read_bytes().unwrap()).unwrap();
    let (_, payload) = input
        .point_at(&headers[0].number.to_be_bytes(), headers[0].number, |_| Ok(()))
        .unwrap()
        .unwrap();
    assert!(file::block_payload(&payload).unwrap().1.is_none());
    drop(input);
    drop(pin);

    let published = store.core().facts();
    let appended = published.appended + 1;
    let expected = vec![(u64::from(appended), (GRANDPA_ENGINE_ID, proof.clone()))].encode();
    let write = store.core().db.begin_write().unwrap();
    crate::block::insert(
        &mut write.open_table(crate::block::BLOCKS).unwrap(),
        &mut write.open_table(crate::block::BODIES).unwrap(),
        &headers[0].hash(),
        &headers[0],
        None,
        [(GRANDPA_ENGINE_ID, proof.as_slice())],
        u64::from(appended),
    )
    .unwrap();
    let _ = write
        .open_table(crate::store::METADATA)
        .unwrap()
        .insert(crate::store::APPENDED, appended)
        .unwrap();
    store.commit_flushed(write, published).unwrap();
    assert_eq!(row_proofs(&store, &headers[0]), expected);
    assert_eq!(block_file(&store, headers[0].number).1, before);
    let read = store.core().db.begin_read().unwrap();
    assert!(
        crate::close::holds(
            &read.open_table(crate::store::FILES).unwrap(),
            &Kind::Storage(file::Storage::Changes(Entry::Extrinsics)),
            &file::Range::Changes(headers[0].number..=headers[1].number),
        )
        .unwrap()
    );
    drop(read);

    gap::bodies(&store, blocks).unwrap();
    assert_ne!(block_file(&store, headers[0].number).1, before);
    assert_eq!(file_proofs(&store, headers[0].number), expected);
    let read = store.core().db.begin_read().unwrap();
    for header in &headers {
        assert!(
            crate::block::at(
                &read.open_table(crate::block::BLOCKS).unwrap(),
                header.number,
                crate::store::resume(&read).unwrap().map(|(number, _)| number)
            )
            .unwrap()
            .is_none()
        );
    }
    drop(read);
    kept(&store, &headers, Some(&captured), &proof);
}

#[test]
fn body_refresh_preserves_a_broader_header_file() {
    let (_directory, store, chain, from, headers, proof) = finalized_rows();
    assert!(crate::testing::close_gap_blocks(&store, from..=headers[1].number).unwrap());
    let (blocks, before) = block_file(&store, headers[0].number);
    assert_eq!(blocks, 29..=31);
    let bootstrap = store.header(headers[0].parent_hash).unwrap();
    assert_eq!(bootstrap, Some(chain.headers[0].clone()));
    let head = store.authority_set().head().unwrap().clone();
    let captured = store.blocks(&head, headers[0].number..=headers[1].number, None).unwrap();
    let read = || {
        let pin = store.pin(&Kind::Chain(file::Chain::Block), *blocks.start()).unwrap();
        let mut input = pin.raw(pin.read_bytes().unwrap()).unwrap();
        [&chain.headers[0], &headers[0], &headers[1]]
            .into_iter()
            .map(|header| {
                let (_, payload) = input
                    .point_at(&header.number.to_be_bytes(), header.number, |_| Ok(()))
                    .unwrap()
                    .unwrap();
                let (encoded, proofs) = file::block_payload(&payload).unwrap();
                (
                    shukuzo_core::scale::decode_all::<Header>(encoded).unwrap(),
                    crate::block::tests::justification(proofs, store.appended()).unwrap(),
                )
            })
            .collect::<Vec<_>>()
    };
    let mut expected = vec![
        (chain.headers[0].clone(), None),
        (headers[0].clone(), None),
        (headers[1].clone(), Some(chain.justify(&headers[1]))),
    ];
    assert_eq!(read(), expected);

    let published = store.core().facts();
    let appended = published.appended + 1;
    let facts = vec![(u64::from(appended), (GRANDPA_ENGINE_ID, proof.clone()))].encode();
    let write = store.core().db.begin_write().unwrap();
    crate::block::insert(
        &mut write.open_table(crate::block::BLOCKS).unwrap(),
        &mut write.open_table(crate::block::BODIES).unwrap(),
        &headers[0].hash(),
        &headers[0],
        None,
        [(GRANDPA_ENGINE_ID, proof.as_slice())],
        u64::from(appended),
    )
    .unwrap();
    let _ = write
        .open_table(crate::store::METADATA)
        .unwrap()
        .insert(crate::store::APPENDED, appended)
        .unwrap();
    store.commit_flushed(write, published).unwrap();
    assert_eq!(row_proofs(&store, &headers[0]), facts);
    assert_eq!(block_file(&store, headers[0].number).1, before);

    gap::bodies(&store, headers[0].number..=headers[1].number).unwrap();
    assert_ne!(block_file(&store, headers[0].number).1, before);
    assert_eq!(block_file(&store, headers[0].number).0, blocks);
    assert_eq!(file_proofs(&store, headers[0].number), facts);
    expected[1].1 = Some(proof.clone());
    assert_eq!(read(), expected);
    kept(&store, &headers, Some(&captured), &proof);
    gap::bodies(&store, blocks.clone()).unwrap();
    let kind = Kind::Chain(file::Chain::Block);
    let published = store.core().published.load();
    let ranges: Vec<_> = published
        .published
        .catalogue
        .range((kind.clone(), 0)..=(kind, u32::MAX))
        .map(|(_, record)| record.record().range.blocks())
        .collect();
    assert_eq!(ranges.as_slice(), core::slice::from_ref(&blocks));
    assert_eq!(store.header(headers[0].parent_hash).unwrap(), bootstrap);
    assert_eq!(read(), expected);
    kept(&store, &headers, Some(&captured), &proof);
}

#[test]
fn captured_header_rows_remove_only_the_selected_range() {
    let (_directory, store, headers, _, _) = later_proof();
    let staging = store.core().db.begin_write().unwrap();
    for header in &headers {
        crate::block::insert(
            &mut staging.open_table(crate::block::BLOCKS).unwrap(),
            &mut staging.open_table(crate::block::BODIES).unwrap(),
            &header.hash(),
            header,
            None,
            [],
            0,
        )
        .unwrap();
    }
    staging.commit().unwrap();
    let read = store.core().db.begin_read().unwrap();
    let revisions = Revisions::capture(
        &read.open_table(crate::block::BLOCKS).unwrap(),
        headers[0].number..=headers[1].number,
        Some(headers[1].number),
    )
    .unwrap();
    drop(read);
    let write = store.core().db.begin_write().unwrap();
    let mut rows = write.open_table(crate::block::BLOCKS).unwrap();
    revisions
        .remove(
            &write.open_table(crate::store::FILES).unwrap(),
            &mut rows,
            headers[1].number..=headers[1].number,
            &mut write.open_table(crate::block::BODIES).unwrap(),
        )
        .unwrap();
    for (header, present) in [(&headers[0], true), (&headers[1], false)] {
        assert_eq!(
            rows.get(crate::block::Key { number: header.number, hash: header.hash().0 })
                .unwrap()
                .is_some(),
            present,
            "header {} removal escaped selected range",
            header.number,
        );
    }
}

#[test]
fn pruning_preserves_closed_proofs_without_header_rows() {
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(CODE.to_vec(), Some(crate::import::tests::kept::runtime(false)))],
    )]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(2));
    let first =
        shukuzo_test_support::history::child(&chain.headers[0], chain.headers[0].state_root);
    let last = shukuzo_test_support::history::child(&first, first.state_root);
    for header in [&first, &last] {
        import(&store, header, Vec::new(), Vec::new(), NewBlockState::Best).unwrap();
    }
    finalize(&store, &[&first, &last], chain.justify(&last), Vec::new()).unwrap();
    assert!(
        crate::testing::close_gap_blocks(&store, chain.headers[0].number..=last.number).unwrap()
    );
    let head = store.authority_set().head().unwrap().clone();
    let captured = store.blocks(&head, first.number..=last.number, None).unwrap();
    let proof = chain.justify(&first);
    store.append_justification(first.hash(), (GRANDPA_ENGINE_ID, proof.clone())).unwrap();
    let headers = [first, last];
    let (_, file) = block_file(&store, headers[0].number);
    let kind = Kind::Storage(file::Storage::Changes(Entry::Child(b"old".as_slice().into())));
    let removed = crate::prune::tests::file(&store, &kind, 1..=1);
    let bytes = std::fs::read(store.core().directory.join(file.name())).unwrap();
    assert!(store.core().published.load().published.catalogue.contains_key(&(kind.clone(), 1)));
    assert!(store.core().directory.join(removed.name()).is_file());
    store.pin_block(headers[0].hash()).unwrap();
    for pinned in [true, false] {
        if !pinned {
            store.unpin_block(headers[0].hash());
        }
        assert_eq!(crate::prune::prune(&store).unwrap(), Some(headers[0].number));
        let read = store.core().db.begin_read().unwrap();
        let rows = read.open_table(crate::block::BLOCKS).unwrap();
        let head = crate::store::resume(&read).unwrap().map(|(number, _)| number);
        for header in &headers {
            assert!(crate::block::at(&rows, header.number, head).unwrap().is_none());
        }
        drop((rows, read));
        assert_eq!(block_file(&store, headers[0].number).1, file);
        kept(&store, &headers, Some(&captured), &proof);
    }
    drop(captured);
    let _ = crate::prune::prune(&store).unwrap();
    assert!(store.core().directory.join(file.name()).exists());
    kept(&store, &headers, None, &proof);

    assert!(!store.core().published.load().published.catalogue.contains_key(&(kind, 1)));
    assert!(!store.core().directory.join(removed.name()).exists());
    assert_eq!(block_file(&store, headers[0].number).1, file);
    assert_eq!(std::fs::read(store.core().directory.join(file.name())).unwrap(), bytes);
    kept(&store, &headers, None, &proof);
}

pub(crate) fn warped_later_proof()
-> (shukuzo_test_utils::directory::Scratch, Arc<Store>, [Header; 2], Vec<u8>) {
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(CODE.to_vec(), Some(crate::import::tests::kept::runtime(false)))],
    )]);
    let root = &chain.headers[0];
    let first = shukuzo_test_support::history::child(root, root.state_root);
    let last = shukuzo_test_support::history::child(&first, first.state_root);
    let target = shukuzo_test_support::history::child(&last, last.state_root);
    assert_eq!((root.number, first.number, last.number, target.number), (29, 30, 31, 32));
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain.chain(),
        Vec::new(),
        Some(crate::pruning::Pruning { states: None, blocks: None }),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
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
    let fragment = |header: &Header| WarpSyncFragment {
        header: header.clone(),
        justification: sp_consensus_grandpa::GrandpaJustification::<Header>::decode_all(
            &mut chain.justify(header).as_slice(),
        )
        .unwrap(),
    };
    store.warp(&[fragment(root), fragment(&target)]).unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(chain.storage(), StateVersion::V1).unwrap();
    operation
        .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = crate::testing::record_ancestry(
        &store,
        [&last, &first, root].into_iter().map(|header| (header.clone(), Vec::new())).collect(),
    )
    .unwrap();
    assert_eq!(store.lowest_block().unwrap().unwrap(), *root);
    assert_eq!(store.justification_floor().unwrap(), Some(root.number));
    assert_eq!(store.justified().unwrap(), Some(target.number));
    assert_eq!(
        store
            .settle_justifications(
                last.number,
                &[(
                    last.hash(),
                    Some(sp_runtime::Justifications::from((
                        GRANDPA_ENGINE_ID,
                        chain.justify(&last),
                    ))),
                )]
            )
            .unwrap(),
        crate::Settlement::Settled(last.number)
    );
    assert_eq!(store.justified().unwrap(), Some(last.number));
    assert_eq!(store.window().start, 0);
    assert!(crate::testing::close_gap_blocks(&store, first.number..=last.number).unwrap());
    assert_eq!(block_file(&store, last.number).0, root.number..=last.number);
    {
        let _closing = store.closing().lock();
        gap::bodies(&store, first.number..=last.number).unwrap();
    }
    {
        let read = store.core().db.begin_read().unwrap();
        let rows = read.open_table(crate::block::BLOCKS).unwrap();
        let finalized = crate::store::resume(&read).unwrap().map(|(number, _)| number);
        assert!(
            crate::block::at(&rows, first.number, finalized).unwrap().is_none(),
            "unsettled ancestors have only their file record"
        );
        assert!(
            crate::block::at(&rows, last.number, finalized).unwrap().is_none(),
            "settled historical target must read its closed Block file"
        );
        assert!(
            crate::block::at(&rows, target.number, finalized).unwrap().is_some(),
            "the live bootstrap target keeps its pending snapshot row"
        );
    }
    assert_eq!(
        sp_blockchain::HeaderBackend::hash(&*store, root.number).unwrap(),
        Some(root.hash())
    );
    assert!(store.tree().read().get(&last.hash()).is_none());
    let proof = chain.justify(&first);
    assert_eq!(
        store
            .settle_justifications(
                first.number,
                &[(
                    first.hash(),
                    Some(sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, proof.clone())))
                )]
            )
            .unwrap(),
        crate::Settlement::Settled(first.number)
    );
    assert_eq!(store.justified().unwrap(), Some(first.number));
    {
        let read = store.core().db.begin_read().unwrap();
        let rows = read.open_table(crate::block::BLOCKS).unwrap();
        let finalized = crate::store::resume(&read).unwrap().map(|(number, _)| number);
        assert!(crate::block::at(&rows, first.number, finalized).unwrap().is_none());
        assert_eq!(
            sp_blockchain::Backend::justifications(&*store, first.hash())
                .unwrap()
                .unwrap()
                .into_justification(GRANDPA_ENGINE_ID)
                .as_deref(),
            Some(proof.as_slice())
        );
        assert!(crate::block::at(&rows, last.number, finalized).unwrap().is_none());
    }
    (directory, store, [first, last], proof)
}

#[test]
fn header_capture_excludes_replacement_before_pinning() {
    let (_directory, store, headers, captured, proof) = proof_source();
    let (blocks, old) = block_file(&store, headers[0].number);
    let old_path = store.core().directory.join(old.name());
    let pin = store.pin(&Kind::Chain(file::Chain::Block), *blocks.start()).unwrap();
    store.append_justification(headers[0].hash(), (GRANDPA_ENGINE_ID, proof.clone())).unwrap();
    assert_ne!(block_file(&store, headers[0].number).1, old);
    assert!(old_path.is_file(), "the captured identity is still owned");
    kept(&store, &headers, Some(&captured), &proof);
    drop((captured, pin));
    crate::prune::retired(&store, &store.core().files.write()).unwrap();
    assert!(!old_path.exists());
    assert_eq!(store.header(headers[1].hash()).unwrap(), Some(headers[1].clone()));
}

/// A pruning window that starts between genesis and a later hard fork bounds history, while the
/// hard fork bounds only GRANDPA verification: no set derives below that hard fork, so once
/// backfill has kept the window the rows below it are settled with their justifications
/// unavailable, whether or not headers for file proofs reach genesis below it, and across a reopen.
/// Pruning then retires those below the window and closing retires the window's own, as it does
/// settled rows.
#[test]
fn window_below_a_later_hard_fork_retires_its_rows() {
    use shukuzo_test_support::generated;
    const FORK: usize = 9;
    const LAST: usize = 12;
    const START: u32 = 5;
    let genesis_key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let next = sp_consensus_grandpa::AuthorityPair::from_seed(&[11; 32]);
    let mut headers = vec![generated::genesis()];
    while headers.len() <= LAST {
        let parent = &headers[headers.len() - 1];
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    let fork = |set_id, number: usize, pair: &sp_consensus_grandpa::AuthorityPair| {
        sc_consensus_grandpa::AuthoritySetHardFork {
            set_id,
            block: (headers[number].hash(), number as u32),
            authorities: vec![(pair.public(), 1)],
            last_finalized: None,
        }
    };
    let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
        "generated",
        [(CODE.to_vec(), generated::code())],
        &[fork(0, 0, &genesis_key), fork(1, FORK, &next)],
    ))
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let open = || {
        let (chain, storage) = crate::chain::Request::new(
            &document,
            &crate::chain::tests::executor(),
            core::num::NonZeroU32::new(32),
        )
        .unwrap();
        let store = Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(crate::pruning::Pruning {
                states: Some(core::num::NonZeroU32::new(LAST as u32 - START + 1).unwrap()),
                blocks: Some(core::num::NonZeroU32::new(LAST as u32 - START + 1).unwrap()),
            }),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets {
                    cache_bytes: 1 << 20,
                    open_files: crate::store::tests::OPEN_FILES,
                },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        (store, storage)
    };
    let (store, storage) = open();
    let justify = |number: usize| {
        shukuzo_test_support::justification::justification(
            &headers[number],
            core::slice::from_ref(&next),
            1,
            1,
        )
    };
    let import = store.import_lock().write();
    store
        .warp(&[
            WarpSyncFragment { header: headers[FORK].clone(), justification: justify(FORK) },
            WarpSyncFragment { header: headers[LAST].clone(), justification: justify(LAST) },
        ])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(headers[LAST].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    drop(import);
    let response = |top: usize, bottom: usize| {
        (bottom..=top).rev().map(|number| (headers[number].clone(), Vec::new())).collect::<Vec<_>>()
    };
    file::raw::tests::WRITTEN_LOGICAL_COUNTS.store(0, core::sync::atomic::Ordering::SeqCst);
    let _ = crate::testing::record_ancestry(&store, response(LAST - 1, FORK)).unwrap();
    assert_eq!(
        store.settle_justifications(FORK as u32, &[]).unwrap(),
        crate::Settlement::Settled(FORK as u32)
    );
    let _ = crate::testing::record_ancestry(&store, response(FORK - 1, START as usize)).unwrap();
    assert_eq!(store.window().start, START);
    assert_eq!(store.justification_floor().unwrap(), Some(FORK as u32));
    assert_eq!(store.justified().unwrap(), Some(FORK as u32));
    // reason: checked bodies below the window are discarded while their headers remain.
    let _ = crate::testing::record_ancestry(&store, response(START as usize - 1, 1)).unwrap();
    assert_eq!(store.lowest_block().unwrap().map(|lowest| lowest.number), Some(0));
    assert_eq!(
        file::raw::tests::WRITTEN_LOGICAL_COUNTS.load(core::sync::atomic::Ordering::SeqCst),
        0,
        "the gap writer counted a file it had just written"
    );
    drop(store);
    let (store, _) = open();
    assert_eq!(store.window().start, START);
    assert_eq!(store.justification_floor().unwrap(), Some(FORK as u32));
    let row = |number: u32| {
        let read = store.core().db.begin_read().unwrap();
        crate::block::at(
            &read.open_table(crate::block::BLOCKS).unwrap(),
            number,
            crate::store::resume(&read).unwrap().map(|(number, _)| number),
        )
        .unwrap()
        .is_some()
    };
    let blocks = START..=LAST as u32;
    assert!(gap::blocks(&store, 0..=LAST as u32).unwrap());
    for number in blocks.clone() {
        assert!(!row(number), "closed block {number} has no row before pruning");
    }
    let write = store.core().db.begin_write().unwrap();
    for number in START..=START + 3 {
        let header = &headers[number as usize];
        crate::block::insert(
            &mut write.open_table(crate::block::BLOCKS).unwrap(),
            &mut write.open_table(crate::block::BODIES).unwrap(),
            &header.hash(),
            header,
            Some(&(StateVersion::V1, &[0])),
            [],
            crate::block::FINALIZED,
        )
        .unwrap();
    }
    store.commit_flushed(write, store.core().facts()).unwrap();
    let body = |number: u32| {
        let read = store.core().db.begin_read().unwrap();
        crate::block::tests::body(
            &read.open_table(crate::block::BODIES).unwrap(),
            &crate::block::Key { number, hash: headers[number as usize].hash().0 },
        )
        .unwrap()
    };
    assert!(store.settled_from().unwrap().unwrap() <= START);
    for number in START..=START + 3 {
        assert!(row(number), "block {number} is present before pruning");
        assert_eq!(body(number), Some(Vec::new()));
    }
    gap::prune(&store, START + 2).unwrap();
    for number in blocks.clone() {
        let retained = (START + 2..=START + 3).contains(&number);
        assert_eq!(row(number), retained, "block {number} after pruning");
        assert_eq!(body(number), retained.then(Vec::new), "body {number} after pruning");
    }
    gap::bodies(&store, START + 2..=START + 2).unwrap();
    assert!(!row(START + 2));
    assert_eq!(body(START + 2), None);
    assert!(row(START + 3));
    assert_eq!(body(START + 3), Some(Vec::new()));
    gap::bodies(&store, blocks.clone()).unwrap();
    for number in START..FORK as u32 {
        assert!(!row(number), "closed, block {number}");
        assert_eq!(body(number), None, "closed, body {number}");
    }
}

#[test]
fn closed_block_lives_only_in_its_file() {
    let (_directory, store, headers, _captured, _proof) = later_proof();
    let read = store.core().db.begin_read().unwrap();
    let rows = read.open_table(crate::block::BLOCKS).unwrap();
    let bodies = read.open_table(crate::block::BODIES).unwrap();
    for header in headers {
        let key = crate::block::Key { number: header.number, hash: header.hash().0 };
        assert!(
            rows.get(key).unwrap().is_none(),
            "closed block {} has no row beside its file",
            header.number
        );
        assert!(
            bodies.get(key).unwrap().is_none(),
            "closed block {} has no body rows beside its file",
            header.number
        );
    }
}

#[test]
fn late_justification_is_a_new_file_revision() {
    let (_directory, store, headers, captured, proof) = later_proof();
    let (range, _) = block_file(&store, headers[0].number);
    let pin = store.pin(&Kind::Chain(file::Chain::Block), *range.start()).unwrap();
    let mut input = pin.raw(pin.read_bytes().unwrap()).unwrap();
    let (_, payload) = input
        .point_at(&headers[0].number.to_be_bytes(), headers[0].number, |_| Ok(()))
        .unwrap()
        .unwrap();
    let appended = store.appended();
    let (encoded, facts) = file::block_payload(&payload).unwrap();
    assert_eq!(shukuzo_core::scale::decode_all::<Header>(encoded).unwrap(), headers[0]);
    assert_eq!(
        crate::block::tests::justification(facts, appended).unwrap().as_deref(),
        Some(proof.as_slice()),
        "the file itself holds the new proof"
    );
    assert_eq!(
        proof_counts(facts.unwrap()),
        [appended],
        "the file records the appended count its commit advanced to"
    );
    kept(&store, &headers, Some(&captured), &proof);
}

/// The first full post-warp close still types the first indexed block from the warp
/// state after historical recording advances the global first history point.
#[test]
fn index_closes_after_backfill_without_pre_warp_metadata() {
    use sp_runtime::traits::BlakeTwo256;
    use sp_trie::{LayoutV1, TrieConfiguration as _};

    let mut chain = Signed::bootstrapped(vec![(
        None,
        vec![(CODE.to_vec(), Some(crate::import::tests::kept::runtime_for(false, &[])))],
    )]);
    chain.headers[0].number = 3;
    let before = &chain.headers[0];
    let mut warped = chain.storage();
    let _ = warped.top.insert(CODE.to_vec(), crate::import::tests::kept::runtime(false));
    let warp = shukuzo_test_support::history::child(
        before,
        LayoutV1::<BlakeTwo256>::trie_root(&warped.top),
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.reopen_pruned(
        directory.path(),
        crate::pruning::Pruning {
            states: core::num::NonZeroU32::new(chain.blocks_per_file - before.number),
            blocks: None,
        },
    );
    let fragment = |header: &Header| WarpSyncFragment {
        header: header.clone(),
        justification: sp_consensus_grandpa::GrandpaJustification::<Header>::decode_all(
            &mut chain.justify(header).as_slice(),
        )
        .unwrap(),
    };
    store.warp(&[fragment(before), fragment(&warp)]).unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(warped, StateVersion::V1).unwrap();
    operation
        .set_block_data(warp.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = crate::testing::record_ancestry(&store, vec![(before.clone(), Vec::new())]).unwrap();
    assert_eq!(store.lowest_number(), Some(before.number));
    assert_eq!(store.first_complete_block(), Some(warp.number));

    let mut headers = vec![warp.clone()];
    while headers.last().unwrap().number < chain.blocks_per_file - 1 {
        let parent = headers.last().unwrap();
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    for header in headers.iter().skip(1) {
        import(&store, header, Vec::new(), Vec::new(), NewBlockState::Best).unwrap();
    }
    let first = &headers[1];
    finalize(&store, &[first], chain.justify(first), Vec::new()).unwrap();
    assert_eq!(store.close().unwrap(), Some(first.number..=first.number));

    let last = headers.last().unwrap();
    let finalized: Vec<_> = headers.iter().skip(2).collect();
    finalize(&store, &finalized, chain.justify(last), Vec::new()).unwrap();
    let historical = crate::execution::tests::seeded_execution(&store, &chain.storage(), before);
    let _run = crate::execution::Run::new(historical, 1 << 20).unwrap();
    assert_eq!(store.validated().unwrap(), Some(before.number));
    let read = store.core().db.begin_read().unwrap();
    let metadata = read.open_table(crate::store::METADATA).unwrap();
    assert_eq!(crate::import::index::first_point(&metadata).unwrap(), warp.number);
    drop((metadata, read));

    let mut closed = Vec::new();
    store.close_each(|| (), |(), blocks| closed.push(blocks)).unwrap();
    assert!(closed.iter().any(|range| range.contains(&last.number)));
    let logical = crate::close::tests::kept_account_index();
    let kind = |occurrence| {
        let entry = store.core().interpretation.entry(occurrence, &logical).unwrap();
        Kind::Storage(file::Storage::Changes(entry))
    };
    let signers = kind(crate::import::Occurrence::Signers);
    assert_eq!(store.pin(&signers, first.number).unwrap().range(), first.number..=last.number);
    let keys = kind(crate::import::Occurrence::Keys);
    assert!(matches!(
        store.pin(&keys, first.number),
        Err(crate::StoreError::MissingHistory { .. })
    ));
    assert_eq!(store.pin(&keys, first.number + 1).unwrap().range(), first.number + 1..=last.number);
    assert!(store.ended().is_none());
    assert_eq!(store.head(), Some((last.number, last.hash())));
    assert_eq!(sp_blockchain::Backend::body(&*store, before.hash()).unwrap(), Some(Vec::new()));
}

/// A store keeping every entry keeps W's snapshots when history below W is recorded while
/// validation has not reached W: the files below hold every entry only once execution has
/// root-checked them. That they stay once validation reaches W is
/// `execution::tests::pruning_window_reads_its_executed_prefix`.
#[test]
fn warp_range_snapshots_wait_for_validation() {
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(CODE.to_vec(), Some(crate::import::tests::kept::runtime(false)))],
    )]);
    let root = &chain.headers[0];
    let warp = shukuzo_test_support::history::child(root, root.state_root);
    let last = shukuzo_test_support::history::child(&warp, warp.state_root);
    let directory = shukuzo_test_utils::directory::scratch();
    let source = chain.open(&directory.path().join("source"), None);
    for header in [&warp, &last] {
        import(&source, header, Vec::new(), Vec::new(), NewBlockState::Best).unwrap();
    }
    finalize(&source, &[&warp, &last], chain.justify(&last), Vec::new()).unwrap();
    source.close_all().unwrap();
    let target = Store::open(
        &directory.path().join("target"),
        chain.chain(),
        Vec::new(),
        None,
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let fragment = |header: &Header| WarpSyncFragment {
        header: header.clone(),
        justification: sp_consensus_grandpa::GrandpaJustification::<Header>::decode_all(
            &mut chain.justify(header).as_slice(),
        )
        .unwrap(),
    };
    target.warp(&[fragment(root), fragment(&warp)]).unwrap();
    let mut operation = target.begin_operation().unwrap();
    let _ = operation.reset_storage(chain.storage(), StateVersion::V1).unwrap();
    operation
        .set_block_data(warp.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    target.commit_operation(operation).unwrap();
    import(&target, &last, Vec::new(), Vec::new(), NewBlockState::Best).unwrap();
    finalize(&target, &[&last], chain.justify(&last), Vec::new()).unwrap();
    let _ = crate::testing::record_ancestry(&target, vec![(root.clone(), Vec::new())]).unwrap();
    target.close_all().unwrap();
    let merkle = Kind::Chain(file::Chain::Merkle);
    assert_eq!(source.pin(&merkle, warp.number).unwrap().range(), warp.number..=last.number);
    let _ = crate::close::testing::copy_test(
        &source,
        &target,
        &merkle,
        warp.number,
        &crate::store::tests::budget(),
    )
    .unwrap();
    let entry = Entry::Main(Entry::of(CODE).into_owned());
    let kind = Kind::Storage(file::Storage::Snapshot(entry.clone()));
    let written = crate::import::tests::written(
        &source,
        &target,
        file::Storage::Snapshot(entry),
        file::Range::Snapshot(root.number),
    );
    let before = target.core().db.begin_read().unwrap();
    let snapshots = before.open_table(crate::store::FILES).unwrap();
    for at in [warp.number, warp.number + 1] {
        assert!(
            snapshots.get((kind.clone(), at)).unwrap().is_some(),
            "warp snapshot {at} exists before replacement"
        );
    }
    let kept = [warp.number, warp.number + 1]
        .map(|at| (at, snapshots.get((kind.clone(), at)).unwrap().unwrap().value().file));
    assert_eq!(target.first_complete_block(), Some(warp.number));
    assert_eq!(
        crate::store::metadata_row(
            &before.open_table(crate::store::METADATA).unwrap(),
            crate::store::COMPLETE
        )
        .unwrap(),
        Some(warp.number)
    );
    let revision = before
        .open_table(crate::store::CATALOGUE_REVISION)
        .unwrap()
        .get(())
        .unwrap()
        .unwrap()
        .value();
    let imported = written.record().unwrap().unwrap();
    let after = target.core().db.begin_read().unwrap();
    let recorded = after.open_table(crate::store::FILES).unwrap();
    assert_eq!(
        recorded.get((kind.clone(), root.number)).unwrap().map(|row| row.value().file),
        Some(imported.file())
    );
    assert_eq!(target.validated().unwrap(), None);
    assert_eq!(target.first_complete_block(), Some(warp.number));
    assert_eq!(
        crate::store::metadata_row(
            &after.open_table(crate::store::METADATA).unwrap(),
            crate::store::COMPLETE
        )
        .unwrap(),
        Some(warp.number)
    );
    for (at, file) in kept {
        assert_eq!(
            recorded.get((kind.clone(), at)).unwrap().map(|row| row.value().file),
            Some(file),
            "warp snapshot {at} stays while validation is below W"
        );
    }
    assert_eq!(
        after
            .open_table(crate::store::CATALOGUE_REVISION)
            .unwrap()
            .get(())
            .unwrap()
            .unwrap()
            .value(),
        revision + 1,
        "the recorded history is one catalogue transaction"
    );

    let current = target.core().published.load_full();
    let snapshots =
        gap::Snapshots::capture(&target, &current.published, &current.published, Some(warp.number));
    assert_eq!(snapshots.complete, Some(root.number));
    assert_eq!(snapshots.awaits, Some(last.number));
    for (validated, waits, complete) in [
        (None, true, warp.number),
        (Some(root.number), true, warp.number),
        (Some(warp.number), true, warp.number),
        (Some(last.number), false, root.number),
    ] {
        assert_eq!(snapshots.waits(validated), waits, "validated={validated:?}");
        let write = target.core().db.begin_write().unwrap();
        let mut metadata = write.open_table(crate::store::METADATA).unwrap();
        let _ = metadata.remove(crate::store::VALIDATED).unwrap();
        if let Some(validated) = validated {
            let _ = metadata.insert(crate::store::VALIDATED, validated).unwrap();
        }
        snapshots.record(&mut metadata).unwrap();
        assert_eq!(
            crate::store::metadata_row(&metadata, crate::store::COMPLETE).unwrap(),
            Some(complete),
            "validated={validated:?}"
        );
    }
}

/// The live store and the reopened store serve the finalized head with the proof appended to it,
/// by `append_justification` or by an SDK operation reimporting the block, whether the head's row
/// is still open or its block file closed: the appending commit installs the proof on the head,
/// and recovery restores the head at the durable appended count.
#[test]
fn live_and_reopened_stores_serve_the_proof_appended_to_the_finalized_head() {
    for (reimported, closed) in [(false, false), (false, true), (true, false), (true, true)] {
        let chain = Signed::bootstrapped(vec![(
            None,
            vec![(CODE.to_vec(), Some(crate::import::tests::kept::runtime(false)))],
        )]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let head =
            shukuzo_test_support::history::child(&chain.headers[0], chain.headers[0].state_root);
        import(&store, &head, Vec::new(), Vec::new(), NewBlockState::Best).unwrap();
        let mut operation = store.begin_operation().unwrap();
        operation.mark_finalized(head.hash(), None).unwrap();
        store.commit_operation(operation).unwrap();
        if closed {
            assert!(
                crate::testing::close_gap_blocks(&store, chain.headers[0].number..=head.number)
                    .unwrap()
            );
        }
        let proof = chain.justify(&head);
        if reimported {
            let mut operation = store.begin_operation().unwrap();
            operation
                .set_block_data(
                    head.clone(),
                    None,
                    None,
                    Some(sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, proof.clone()))),
                    NewBlockState::Normal,
                )
                .unwrap();
            store.commit_operation(operation).unwrap();
        } else {
            store.append_justification(head.hash(), (GRANDPA_ENGINE_ID, proof.clone())).unwrap();
        }
        assert_eq!(
            store.finalized(None).unwrap().unwrap().justification(),
            Some(proof.as_slice()),
            "reimported={reimported} closed={closed}: the live head holds its appended proof"
        );
        drop(store);
        let store = Store::open_existing(
            directory.path(),
            chain.chain(),
            Vec::new(),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: Arc::new(
                        rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                    ),
                    closing: Arc::new(
                        rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                    ),
                    sync: crate::sync::testing::observed,
                },
                budgets: crate::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::store::tests::OPEN_FILES,
                },
            },
        )
        .unwrap();
        let finalized = store.finalized(None).unwrap().unwrap();
        assert_eq!(finalized.header().number, head.number);
        assert_eq!(
            finalized.justification(),
            Some(proof.as_slice()),
            "reimported={reimported} closed={closed}: the reopened head keeps its appended proof"
        );
    }
}

#[test]
fn replacement_block_files_preserve_neighboring_justifications() {
    let (_directory, store, chain, from, headers, proof) = finalized_rows();
    let neighbor = chain.justify(&headers[1]);
    let original = row_proofs(&store, &headers[1]);
    assert!(crate::testing::close_gap_blocks(&store, from..=headers[1].number).unwrap());
    let head = store.authority_set().head().unwrap().clone();
    let range = headers[0].number..=headers[1].number;
    let captured = store.blocks(&head, range.clone(), None).unwrap();

    let read = |blocks: &crate::import::Blocks| {
        blocks
            .headers(
                range.clone(),
                crate::import::Direction::Forward,
                &mut shukuzo_core::memory::Charge::default(),
                None,
            )
            .map(|row| {
                let crate::finality::Row { header, proof, .. } = row.unwrap();
                (header, proof)
            })
            .collect::<Vec<_>>()
    };
    let expected = vec![(headers[0].clone(), None), (headers[1].clone(), Some(neighbor.clone()))];
    assert_eq!(read(&captured), expected);
    let (_, before) = block_file(&store, headers[0].number);
    store.append_justification(headers[0].hash(), (GRANDPA_ENGINE_ID, proof.clone())).unwrap();
    assert_ne!(block_file(&store, headers[0].number).1, before);
    assert_eq!(file_proofs(&store, headers[1].number), original);
    assert_eq!(read(&captured), expected);
    let fresh = store.blocks(&head, range.clone(), None).unwrap();
    assert_eq!(
        read(&fresh),
        vec![(headers[0].clone(), Some(proof)), (headers[1].clone(), Some(neighbor)),]
    );
}

#[test]
fn stale_gap_rows_are_not_recorded() {
    use crate::store::tests::finalization::snapshot;

    enum Mutation {
        Proof,
        Inserted,
        Removed,
        Outside,
    }

    for mutation in [Mutation::Proof, Mutation::Inserted, Mutation::Removed, Mutation::Outside] {
        let (_directory, store, _chain, _, headers, proof) = finalized_rows();
        let range = headers[0].number..=headers[1].number;
        let read = store.core().db.begin_read().unwrap();
        let revisions = Revisions::capture(
            &read.open_table(crate::block::BLOCKS).unwrap(),
            range.clone(),
            Some(headers[1].number),
        )
        .unwrap();
        drop(read);
        let state = store.state().unwrap();
        let written = gap::headers(&store, &state, range.clone()).unwrap();
        drop(state);
        let refused = !matches!(mutation, Mutation::Outside);
        let retry = matches!(mutation, Mutation::Proof);
        match mutation {
            Mutation::Proof => store
                .append_justification(headers[0].hash(), (GRANDPA_ENGINE_ID, proof.clone()))
                .unwrap(),
            Mutation::Inserted | Mutation::Outside => {
                let write = store.core().db.begin_write().unwrap();
                let mut rows = write.open_table(crate::block::BLOCKS).unwrap();
                let mut bodies = write.open_table(crate::block::BODIES).unwrap();
                let mut header = if refused {
                    headers[0].clone()
                } else {
                    shukuzo_test_support::history::child(&headers[1], headers[1].state_root)
                };
                header.digest.push(sp_runtime::DigestItem::Other(vec![1]));
                crate::block::insert(&mut rows, &mut bodies, &header.hash(), &header, None, [], 0)
                    .unwrap();
                drop((rows, bodies));
                write.commit().unwrap();
            }
            Mutation::Removed => {
                let write = store.core().db.begin_write().unwrap();
                let mut rows = write.open_table(crate::block::BLOCKS).unwrap();
                let mut bodies = write.open_table(crate::block::BODIES).unwrap();
                crate::block::remove(
                    &mut rows,
                    &mut bodies,
                    &crate::block::Key { number: headers[1].number, hash: headers[1].hash().0 },
                )
                .unwrap();
                drop((rows, bodies));
                write.commit().unwrap();
            }
        }
        let catalogue_revision = || {
            store
                .core()
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::store::CATALOGUE_REVISION)
                .unwrap()
                .get(())
                .unwrap()
                .map(|row| row.value())
        };
        let before = (snapshot(&store), catalogue_revision());
        let published = store.core().published.load_full();
        let recorded = gap::record(
            &store,
            vec![written],
            Some(&revisions),
            None,
            |transaction, _, files, rows, _, _| {
                revisions.remove(
                    files,
                    rows,
                    range.clone(),
                    &mut transaction.open_table(crate::block::BODIES)?,
                )
            },
        )
        .unwrap();
        assert_eq!(recorded, !refused);
        if refused {
            assert_eq!((snapshot(&store), catalogue_revision()), before);
            assert!(Arc::ptr_eq(&store.core().published.load_full(), &published));
        }
        if retry {
            gap::bodies(&store, range.clone()).unwrap();
            let facts = file_proofs(&store, headers[0].number);
            assert_eq!(
                crate::block::tests::justification(Some(&facts), store.appended())
                    .unwrap()
                    .as_deref(),
                Some(proof.as_slice())
            );
        }
        if !refused || retry {
            let read = store.core().db.begin_read().unwrap();
            assert!(
                read.open_table(crate::block::BLOCKS)
                    .unwrap()
                    .range(
                        crate::block::Key { number: headers[0].number, hash: [0; 32] }
                            ..=crate::block::Key { number: headers[1].number, hash: [u8::MAX; 32] },
                    )
                    .unwrap()
                    .next()
                    .is_none()
            );
        }
    }
}

/// An appended proof ends the store's progress with its failed commit, as a block commit does.
#[test]
fn failed_proof_commit_ends_store_progress_with_its_error() {
    let (_directory, store, _, _, headers, proof) = finalized_rows();
    let (store, io, _, _) = crate::store::tests::with_backend(store);
    crate::store::tests::refuse_writes(&io);
    let error =
        store.append_justification(headers[0].hash(), (GRANDPA_ENGINE_ID, proof)).unwrap_err();
    crate::store::tests::ended_with(&store, &error);
}
