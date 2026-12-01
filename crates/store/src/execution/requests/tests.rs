use std::collections::BTreeMap;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use redb::{ReadableDatabase as _, ReadableTable as _, ReadableTableMetadata as _};
use sp_core::H256;

use crate::StoreError;
use crate::execution::requests::{BLOCK, REQUESTS, RequestKey, Requests, WARP};

type OwnedKey = (Vec<u8>, Vec<u8>, Vec<u8>);

/// A cancelled send stays spent after the database closes, while a different cursor proceeds.
#[test]
fn restart_never_reserves_a_third_identical_state_request() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let peer = b"peer";
    let block = store.chain().genesis_hash().0;
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    assert!(requests.reserve(peer, 0, &block, &[]).unwrap());
    drop(requests);
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    assert_eq!(requests.count(peer, &block, &[]).unwrap(), 1);
    assert!(requests.reserve(peer, 0, &block, &[]).unwrap());
    assert!(!requests.reserve(peer, 0, &block, &[]).unwrap());
    assert!(requests.reserve(peer, 0, &block, &[b"next".to_vec()]).unwrap());
    drop(requests);
    let requests = Requests::open(store, 1 << 20).unwrap();
    assert_eq!(requests.count(peer, &block, &[]).unwrap(), 2);
    assert!(!requests.reserve(peer, 0, &block, &[]).unwrap());
}

/// The joined boundary stays counted until progress or pruning makes it unreachable.
#[test]
fn request_counts_keep_the_restart_boundary() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let counts = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    assert!(counts.reserve(b"peer", 0, b"first", &[]).unwrap());
    assert!(counts.reserve(b"peer", 10, b"later", &[]).unwrap());
    let io = store.core().writes.database("state_requests");
    let before = io.database_syncs.get();
    counts.prune_before(0).unwrap();
    assert_eq!(io.database_syncs.get(), before);
    counts.prune_before(5).unwrap();
    assert_eq!(counts.count(b"peer", b"first", &[]).unwrap(), 0);
    assert_eq!(counts.count(b"peer", b"later", &[]).unwrap(), 1);
    counts.prune_before(10).unwrap();
    drop(counts);
    let counts = Requests::open(store, 1 << 20).unwrap();
    assert_eq!(counts.count(b"peer", b"later", &[]).unwrap(), 1);
    counts.prune_before(11).unwrap();
    assert_eq!(counts.count(b"peer", b"later", &[]).unwrap(), 0);
}

#[test]
fn existing_state_request_counts_are_preserved() {
    type Key<'a> = (&'a [u8], &'a [u8], &'a [u8]);
    const COUNTS: redb::TableDefinition<'_, Key<'static>, (u32, u8)> =
        redb::TableDefinition::new("state_requests");

    let (_directory, store, _backend) = crate::execution::tests::starting();
    let directory = store.core().directory.join("executions");
    std::fs::create_dir_all(&directory).unwrap();
    let db = redb::Database::create(directory.join("requests.redb")).unwrap();
    let block = store.chain().genesis_hash().0;
    let peer: &[u8] = b"peer";
    let once = vec![b"once".to_vec()];
    let twice = vec![b"twice".to_vec()];
    let write = db.begin_write().unwrap();
    let version = redb::TableDefinition::<(), u32>::new("version");
    let _ = write.open_table(version).unwrap().insert((), 1).unwrap();
    {
        let mut rows = write.open_table(COUNTS).unwrap();
        for (cursor, count) in [(&once, 1u8), (&twice, 2u8)] {
            let cursor = cursor.encode();
            let _ = rows.insert((block.as_slice(), peer, cursor.as_slice()), (0, count)).unwrap();
        }
    }
    crate::sync::commit(write, &store.core().writes.database("state_requests")).unwrap();
    drop(db);

    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    assert_eq!(requests.count(peer, &block, &once).unwrap(), 1);
    assert_eq!(requests.count(peer, &block, &twice).unwrap(), 2);
    assert!(requests.reserve(peer, 0, &block, &once).unwrap());
    assert!(!requests.reserve(peer, 0, &block, &twice).unwrap());
    drop(requests);

    let requests = Requests::open(store, 1 << 20).unwrap();
    assert!(!requests.reserve(peer, 0, &block, &once).unwrap());
    assert!(!requests.reserve(peer, 0, &block, &twice).unwrap());
}

#[test]
fn state_progress_keeps_block_and_warp_request_counts() {
    type Key<'a> = (&'a [u8], &'a [u8], &'a [u8]);
    const COUNTS: redb::TableDefinition<'_, Key<'static>, (u32, u8)> =
        redb::TableDefinition::new("state_requests");

    let (_directory, store, _backend) = crate::execution::tests::starting();
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    assert!(requests.reserve(b"peer", 10, b"state", &[]).unwrap());
    let begin = H256::repeat_byte(7);
    for _ in 0..2 {
        assert!(requests.reserve_block(b"peer", 10, b"block request").unwrap());
        assert!(requests.reserve_warp(b"peer", 10, &begin).unwrap());
    }

    requests.prune_before(11).unwrap();
    drop(requests);
    let requests = Requests::open(store, 1 << 20).unwrap();
    assert_eq!(requests.count(b"peer", b"state", &[]).unwrap(), 0);
    let read = requests.db.begin_read().unwrap();
    let rows = read.open_table(COUNTS).unwrap();
    assert_eq!(rows.len().unwrap(), 2);
    for (protocol, request) in [(0u8, &b"block request"[..]), (1u8, begin.as_bytes())] {
        assert_eq!(
            rows.get((&[protocol][..], &b"peer"[..], request)).unwrap().unwrap().value(),
            (10, 2)
        );
    }
}

fn entries(requests: &Requests) -> BTreeMap<OwnedKey, (u32, u8)> {
    let read = requests.db.begin_read().unwrap();
    let rows = read.open_table(REQUESTS).unwrap();
    rows.iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            let RequestKey { protocol, peer, request } = key.value();
            ((protocol.to_vec(), peer.to_vec(), request.to_vec()), value.value())
        })
        .collect()
}

/// A stalled download cannot grow the ledger. Restart preserves the cap and the sends
/// already spent on the SDK's duplicate identity.
#[test]
fn stalled_progress_bounds_new_request_identities() {
    const CAPACITY: u64 = 8;
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let protocol = H256::repeat_byte(9);
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    let reserve = |requests: &Requests, identity: u64, at| {
        let encoded = identity.to_be_bytes();
        let key = RequestKey { protocol: protocol.as_bytes(), peer: b"peer", request: &encoded };
        requests.reserve_with_capacity(&key, at, CAPACITY).unwrap()
    };
    for number in 0..CAPACITY {
        assert!(reserve(&requests, number, 0));
    }
    drop(requests);

    let requests = Requests::open(store, 1 << 20).unwrap();
    for number in CAPACITY..CAPACITY * 4 {
        assert!(!reserve(&requests, number, 0));
    }
    assert!(reserve(&requests, 0, 0));
    assert!(!reserve(&requests, 0, 0));
    assert_eq!(entries(&requests).len(), CAPACITY as usize);
    requests.retire_state(&protocol).unwrap();
    assert!(reserve(&requests, CAPACITY, 1));
    assert_eq!(entries(&requests).len(), 1);
}

#[test]
fn a_durably_completed_state_retires_every_cursor_and_peer() {
    let (_directory, store, backend) = crate::execution::tests::starting();
    let block = store.chain().genesis_hash();
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    for key in 0u32..128 {
        let cursor = [key.to_be_bytes().to_vec()];
        for peer in [b"first".as_slice(), b"second".as_slice()] {
            assert!(requests.reserve(peer, 0, block.as_bytes(), &cursor).unwrap());
        }
    }
    assert_eq!(entries(&requests).len(), 256);
    let run = crate::execution::Run::new(backend, 1 << 20).unwrap();
    requests.retire_state(&block).unwrap();
    assert!(entries(&requests).is_empty());
    drop(run);
    drop(requests);

    let requests = Requests::open(store, 1 << 20).unwrap();
    assert!(entries(&requests).is_empty());
}

#[test]
fn block_and_warp_reservations_survive_lost_responses_and_restart() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let begin = H256::repeat_byte(7);
    for _ in 0..2 {
        let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
        assert!(requests.reserve_block(b"peer", 10, b"request").unwrap());
        assert!(requests.reserve_warp(b"peer", 10, &begin).unwrap());
    }

    let requests = Requests::open(store, 1 << 20).unwrap();
    assert!(!requests.reserve_block(b"peer", 10, b"request").unwrap());
    assert!(!requests.reserve_warp(b"peer", 10, &begin).unwrap());
    assert!(requests.reserve_block(b"another", 10, b"request").unwrap());
    assert!(requests.reserve_warp(b"another", 10, &begin).unwrap());
    assert!(requests.reserve_block(b"peer", 10, b"next").unwrap());
    assert!(requests.reserve_warp(b"peer", 10, &H256::repeat_byte(8)).unwrap());
}

#[test]
fn block_retirement_is_one_commit_and_preserves_failed_checks() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    let begin = H256::repeat_byte(7);
    for peer in [b"first".as_slice(), b"second".as_slice()] {
        assert!(requests.reserve(peer, 0, begin.as_bytes(), &[]).unwrap());
        assert!(requests.reserve_warp(peer, 0, &begin).unwrap());
    }
    let io = store.core().writes.database("state_requests");
    for batch in 0u32..3 {
        for number in 0u32..128 {
            let key = (batch, number).encode();
            for peer in [b"first".as_slice(), b"second".as_slice()] {
                assert!(requests.reserve_block(peer, number, &key).unwrap());
            }
        }
        assert_eq!(entries(&requests).len(), 260);
        let before = (io.flushed.get(), io.database_syncs.get());
        let mut checked = BTreeMap::<Vec<u8>, usize>::new();
        requests
            .retire_blocks(|key| {
                *checked.entry(key.to_vec()).or_default() += 1;
                Ok(true)
            })
            .unwrap();
        assert_eq!(checked.len(), 128);
        assert!(checked.values().all(|count| *count == 2));
        assert_eq!((io.flushed.get() - before.0, io.database_syncs.get() - before.1), (1, 2));
        assert_eq!(entries(&requests).len(), 4, "completed windows never accumulate history rows");
    }
    assert!(requests.reserve_block(b"first", 1, b"first").unwrap());
    assert!(requests.reserve_block(b"second", 2, b"second").unwrap());
    let before = entries(&requests);
    let syncs = io.database_syncs.get();
    let error = requests.retire_blocks(|key| {
        if key == b"second" {
            return Err(StoreError::MissingRecord);
        }
        Ok(true)
    });
    assert!(error.is_err());
    assert_eq!(
        entries(&requests),
        before,
        "a later failed check cannot partially retire earlier rows"
    );
    requests.retire_blocks(|_| Ok(false)).unwrap();
    assert_eq!(io.database_syncs.get(), syncs, "failed and empty retirement add no sync");
    drop(requests);
    let requests = Requests::open(store, 1 << 20).unwrap();
    assert_eq!(entries(&requests), before);
}

#[test]
fn retirement_removes_only_the_unreachable_request_for_every_peer() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    let begin = H256::repeat_byte(7);
    for peer in [b"first".as_slice(), b"second".as_slice()] {
        for _ in 0..2 {
            assert!(requests.reserve_block(peer, 10, b"first").unwrap());
            assert!(requests.reserve_block(peer, 9, b"second").unwrap());
            assert!(requests.reserve_warp(peer, 10, &begin).unwrap());
        }
    }
    let rows = || requests.db.begin_read().unwrap().open_table(REQUESTS).unwrap().len().unwrap();
    assert_eq!(rows(), 6);
    requests.retire_block(b"first").unwrap();
    assert_eq!(rows(), 4);
    for peer in [b"first".as_slice(), b"second".as_slice()] {
        assert!(!requests.reserve_block(peer, 9, b"second").unwrap());
        assert!(!requests.reserve_warp(peer, 10, &begin).unwrap());
    }
    requests.retire_warp(&begin).unwrap();
    assert_eq!(rows(), 2);
    requests.retire_block(b"second").unwrap();
    assert_eq!(rows(), 0);
    let io = store.core().writes.database("state_requests");
    let before = io.database_syncs.get();
    requests.retire_block(b"second").unwrap();
    requests.retire_warp(&begin).unwrap();
    assert_eq!(io.database_syncs.get(), before);
    drop(requests);

    let requests = Requests::open(store, 1 << 20).unwrap();
    assert_eq!(requests.db.begin_read().unwrap().open_table(REQUESTS).unwrap().len().unwrap(), 0);
}

#[test]
fn all_cursors_survive_restart_until_the_boundary_is_unreachable() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    let cursors = (0u32..128).map(|key| vec![key.to_be_bytes().to_vec()]).collect::<Vec<_>>();
    for cursor in &cursors {
        assert!(requests.reserve(b"peer", 10, b"block", cursor).unwrap());
        assert!(requests.reserve(b"peer", 10, b"block", cursor).unwrap());
    }
    assert_eq!(
        requests.db.begin_read().unwrap().open_table(REQUESTS).unwrap().len().unwrap(),
        cursors.len() as u64
    );
    drop(requests);

    let requests = Requests::open(store, 1 << 20).unwrap();
    requests.prune_before(10).unwrap();
    for cursor in &cursors {
        assert_eq!(requests.count(b"peer", b"block", cursor).unwrap(), 2);
        assert!(!requests.reserve(b"peer", 10, b"block", cursor).unwrap());
    }
    assert!(requests.reserve(b"another", 10, b"block", &cursors[0]).unwrap());
    requests.prune_before(11).unwrap();
    assert_eq!(requests.db.begin_read().unwrap().open_table(REQUESTS).unwrap().len().unwrap(), 0);
}

#[test]
fn persisted_request_counts_above_the_sdk_limit_are_refused_without_writes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let peer = b"peer";
    let block = H256::repeat_byte(7);
    let cursor = vec![b"cursor".to_vec()];
    let encoded = cursor.encode();
    let key = RequestKey { protocol: block.as_bytes(), peer: peer.as_slice(), request: &encoded };
    let snapshot = |requests: &Requests| entries(requests).encode();
    for count in [2_u8, 3, u8::MAX] {
        let requests = Requests::open(Arc::clone(&store), 1 << 16).unwrap();
        let write = requests.db.begin_write().unwrap();
        let _ = write.open_table(REQUESTS).unwrap().insert(key, (10, count)).unwrap();
        crate::sync::commit(write, &requests.writes).unwrap();
        drop(requests);
        let requests = Requests::open(Arc::clone(&store), 1 << 16).unwrap();
        let before = snapshot(&requests);
        let syncs = requests.writes.database_syncs.get();
        let read = requests.count(peer, block.as_bytes(), &cursor);
        let reserve = requests.reserve(peer, 11, block.as_bytes(), &cursor);
        if count == 2 {
            assert_eq!(read.unwrap(), 2);
            assert!(!reserve.unwrap());
        } else {
            for result in [read.map(|_| ()), reserve.map(|_| ())] {
                let error = result.unwrap_err();
                assert!(matches!(error, StoreError::RecordMismatch), "{error:?}");
            }
        }
        assert_eq!(snapshot(&requests), before);
        assert_eq!(requests.writes.database_syncs.get(), syncs);
    }
}

#[test]
fn request_keys_keep_the_tuple_encoding() {
    let keys = [
        RequestKey { protocol: BLOCK, peer: b"peer", request: b"block request" },
        RequestKey { protocol: WARP, peer: b"", request: &[7; 32] },
        RequestKey { protocol: &[9; 32], peer: b"other", request: b"" },
    ];
    for key in keys {
        let bytes = <RequestKey<'_> as redb::Value>::as_bytes(&key);
        let tuple = (key.protocol, key.peer, key.request);
        let written =
            <(&'static [u8], &'static [u8], &'static [u8]) as redb::Value>::as_bytes(&tuple);
        assert_eq!(bytes, written);
        assert_eq!(<RequestKey<'_> as redb::Value>::from_bytes(&bytes), key);
        for other in keys {
            let other = <RequestKey<'_> as redb::Value>::as_bytes(&other);
            assert_eq!(
                <RequestKey<'_> as redb::Key>::compare(&bytes, &other),
                <(&'static [u8], &'static [u8], &'static [u8]) as redb::Key>::compare(
                    &written, &other
                ),
            );
        }
    }
    let name = <(&'static [u8], &'static [u8], &'static [u8]) as redb::Value>::type_name();
    assert_eq!(<RequestKey<'_> as redb::Value>::type_name(), name);
}

#[track_caller]
fn refuse_future_request_ledger(recovery_required: bool) {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let block = store.chain().genesis_hash();
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    for _ in 0..2 {
        assert!(requests.reserve(b"peer", 0, block.as_bytes(), &[]).unwrap());
    }
    drop(requests);
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    assert!(!requests.reserve(b"peer", 0, block.as_bytes(), &[]).unwrap());
    drop(requests);

    let path = store.core().directory.join("executions/requests.redb");
    let db = redb::Database::open(&path).unwrap();
    let version = redb::TableDefinition::<(), u32>::new("version");
    let write = db.begin_write().unwrap();
    let _ = write.open_table(version).unwrap().insert((), 2).unwrap();
    write.commit().unwrap();
    drop(db);
    if recovery_required {
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[9] = (bytes[9] | 2) & !4;
        std::fs::write(&path, bytes).unwrap();
        assert!(matches!(
            redb::ReadOnlyDatabase::open(&path),
            Err(redb::DatabaseError::RepairAborted)
        ));
    }

    let before = std::fs::read(&path).unwrap();
    let expected = "request ledger version 2 is newer than version 1, the only one this binary opens; \
         keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it";
    let roots = if recovery_required {
        crate::store::Roots::Verified
    } else {
        crate::store::Roots::Opening
    };
    let error = crate::execution::admit_directory(&store.core().directory, roots).unwrap_err();
    let StoreError::ExecutionEntry { path: refused, cause } = error else {
        panic!("{error}");
    };
    assert_eq!(refused, path);
    assert_eq!(cause.to_string(), expected);
    let error = Requests::open(Arc::clone(&store), 1 << 20).unwrap_err();
    assert_eq!(error.to_string(), expected);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let db = redb::Database::open(&path).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write.open_table(version).unwrap().insert((), 1).unwrap();
    write.commit().unwrap();
    drop(db);
    let requests = Requests::open(store, 1 << 20).unwrap();
    assert_eq!(requests.count(b"peer", block.as_bytes(), &[]).unwrap(), 2);
    assert!(!requests.reserve(b"peer", 0, block.as_bytes(), &[]).unwrap());
}

#[test]
fn future_request_ledger_preserves_reserved_sends_and_database_bytes() {
    refuse_future_request_ledger(false);
}

#[test]
fn recovery_required_future_request_ledger_preserves_reserved_sends_and_database_bytes() {
    refuse_future_request_ledger(true);
}

#[test]
fn request_ledger_preserves_version_one_keys_and_reservations() {
    use crate::store::Stored;

    type Key = Stored<(&'static [u8], &'static [u8], &'static [u8])>;
    type Count = Stored<(u32, u8)>;

    let (_directory, store, _backend) = crate::execution::tests::starting();
    let ledger = Requests::open(store, 1 << 20).unwrap();
    let block = H256::repeat_byte(9);
    let begin = H256::repeat_byte(7);
    assert!(ledger.reserve(b"p", 7, block.as_bytes(), &[vec![b'c']]).unwrap());
    assert!(ledger.reserve_block(b"p", 8, b"q").unwrap());
    assert!(ledger.reserve_warp(b"p", 9, &begin).unwrap());
    assert!(ledger.reserve_warp(b"p", 9, &begin).unwrap());

    let read = ledger.db.begin_read().unwrap();
    let version = redb::TableDefinition::<(), Stored<u32>>::new("version");
    let version = read.open_table(version).unwrap();
    assert_eq!(version.get(()).unwrap().unwrap().value(), [1, 0, 0, 0]);

    let rows = read.open_table(redb::TableDefinition::<Key, Count>::new("state_requests")).unwrap();
    let mut rows = rows.iter().unwrap();
    for (expected_key, expected_count) in [
        (vec![1, 1, 0, b'p', b'q'], [8, 0, 0, 0, 1]),
        ([&[1, 1, 1, b'p'][..], &[7; 32]].concat(), [9, 0, 0, 0, 2]),
        ([&[32, 1][..], &[9; 32], &[b'p', 4, 4, b'c']].concat(), [7, 0, 0, 0, 1]),
    ] {
        let (key, count) = rows.next().unwrap().unwrap();
        assert_eq!(key.value(), expected_key);
        assert_eq!(count.value(), expected_count);
    }
    assert!(rows.next().is_none());
}
