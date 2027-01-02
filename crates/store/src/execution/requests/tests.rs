use std::collections::BTreeMap;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use redb::{ReadableDatabase as _, ReadableTable as _};

use crate::StoreError;
use crate::execution::requests::{self, RequestKey, Requests};
use crate::store::Stored;

type Key = Stored<(&'static [u8], &'static [u8], &'static [u8])>;
type Count = Stored<(u32, u8)>;

type OwnedKey = (Vec<u8>, Vec<u8>, Vec<u8>);

type RawKey = (&'static [u8], &'static [u8], &'static [u8]);

const COUNTS: redb::TableDefinition<'_, RawKey, (u32, u8)> =
    redb::TableDefinition::new("state_requests");

/// A cancelled send stays spent after the database closes, while another cursor or peer proceeds.
#[test]
fn restart_never_reserves_a_third_identical_state_request() {
    let (_directory, store) = crate::store::tests::history::starting();
    let peer = b"peer";
    let block = store.chain().genesis_hash().0;
    let cursors = [vec![], vec![b"next".to_vec()], vec![b"third".to_vec()]];
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    assert!(requests.reserve(peer, 0, &block, &cursors[0]).unwrap());
    assert!(requests.reserve(peer, 0, &block, &cursors[2]).unwrap());
    drop(requests);
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    assert_eq!(requests.count(peer, &block, &cursors[0]).unwrap(), 1);
    assert!(requests.reserve(peer, 0, &block, &cursors[0]).unwrap());
    assert!(!requests.reserve(peer, 0, &block, &cursors[0]).unwrap());
    assert!(requests.reserve(peer, 0, &block, &cursors[1]).unwrap());
    assert!(requests.reserve(peer, 0, &block, &cursors[2]).unwrap());
    drop(requests);
    let requests = Requests::open(store, 1 << 20).unwrap();
    assert_eq!(requests.count(peer, &block, &cursors[0]).unwrap(), 2);
    assert_eq!(requests.count(peer, &block, &cursors[2]).unwrap(), 2);
    assert!(!requests.reserve(peer, 0, &block, &cursors[0]).unwrap());
    assert!(requests.reserve(b"another", 0, &block, &cursors[0]).unwrap());
}

#[test]
fn existing_state_request_counts_are_preserved() {
    let (_directory, store) = crate::store::tests::history::starting();
    let directory = store.core().shared.directory.join("executions");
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
        for (cursor, count) in [(&once, 1_u8), (&twice, 2_u8)] {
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

fn entries(requests: &Requests) -> BTreeMap<OwnedKey, (u32, u8)> {
    let read = requests.db.begin_read().unwrap();
    let rows = read.open_table(requests::REQUESTS).unwrap();
    rows.iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            let RequestKey { protocol, peer, request } = key.value();
            ((protocol.to_vec(), peer.to_vec(), request.to_vec()), value.value())
        })
        .collect()
}

const CAPACITY: u64 = 8;

/// A stalled download cannot grow the ledger. Restart preserves the cap and the sends
/// already spent on the SDK's duplicate identity.
#[test]
fn stalled_progress_bounds_new_request_identities() {
    let (_directory, store) = crate::store::tests::history::starting();
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    let reserve = |requests: &Requests, identity: u64, at| {
        let encoded = identity.to_be_bytes();
        let key = RequestKey { protocol: requests::BLOCK, peer: b"peer", request: &encoded };
        requests.reserve_key(&key, at, Some(CAPACITY)).unwrap()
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
    requests.retire_blocks(|_, _| Ok(true)).unwrap();
    assert!(reserve(&requests, CAPACITY, 1));
    assert_eq!(entries(&requests).len(), 1);
    for state_id in 0..CAPACITY {
        let block = sp_core::H256::from_low_u64_be(state_id + 1);
        assert!(requests.reserve(b"peer", 0, block.as_bytes(), &[vec![]]).unwrap());
    }
    assert!(
        reserve(&requests, CAPACITY + 1, 1),
        "unretired state requests must not exhaust block request capacity"
    );
}

#[test]
fn block_reservations_survive_lost_responses_and_restart() {
    let (_directory, store) = crate::store::tests::history::starting();
    for _ in 0..2 {
        let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
        assert!(requests.reserve_block(b"peer", 10, b"request").unwrap());
    }

    let requests = Requests::open(store, 1 << 20).unwrap();
    assert!(!requests.reserve_block(b"peer", 10, b"request").unwrap());
    assert!(requests.reserve_block(b"another", 10, b"request").unwrap());
    assert!(requests.reserve_block(b"peer", 10, b"next").unwrap());
}

#[test]
fn block_retirement_is_one_commit_and_preserves_failed_checks() {
    let (_directory, store) = crate::store::tests::history::starting();
    let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    let zero = [0_u8; 32];
    let mut next_prefix = [0_u8; 32];
    next_prefix[1] = 1;
    for (peer, block) in [(b"first".as_slice(), zero), (b"second".as_slice(), next_prefix)] {
        assert!(requests.reserve(peer, 0, &block, &[]).unwrap());
    }
    let io = store.core().writes.database("state_requests");
    for batch in 0_u32..3 {
        for number in 0_u32..128 {
            let key = (batch, number).encode();
            for peer in [b"first".as_slice(), b"second".as_slice()] {
                assert!(requests.reserve_block(peer, number, &key).unwrap());
            }
        }
        assert_eq!(entries(&requests).len(), 258);
        let before = (io.flushed.get(), io.database_syncs.get());
        let mut checked = BTreeMap::<(Vec<u8>, u32), usize>::new();
        requests
            .retire_blocks(|key, number| {
                *checked.entry((key.to_vec(), number)).or_default() += 1;
                Ok(true)
            })
            .unwrap();
        assert_eq!(checked.len(), 128);
        assert!(checked.values().all(|count| *count == 2));
        assert_eq!((io.flushed.get() - before.0, io.database_syncs.get() - before.1), (1, 2));
        assert_eq!(entries(&requests).len(), 2, "completed windows never accumulate history rows");
    }
    assert!(requests.reserve_block(b"first", 1, b"first").unwrap());
    assert!(requests.reserve_block(b"second", 2, b"second").unwrap());
    let before = entries(&requests);
    let syncs = io.database_syncs.get();
    let error = requests.retire_blocks(|key, number| {
        if key == b"second" && number == 2 {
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
    requests.retire_blocks(|_, _| Ok(false)).unwrap();
    assert_eq!(io.database_syncs.get(), syncs, "failed and empty retirement add no sync");
    drop(requests);
    let requests = Requests::open(store, 1 << 20).unwrap();
    assert_eq!(entries(&requests), before);
}

#[test]
fn empty_and_incompatible_request_ledgers_are_refused() {
    let (_directory, store) = crate::store::tests::history::starting();
    let dir = store.core().shared.directory.join("executions");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("requests.redb");
    std::fs::write(&path, []).unwrap();
    let error = crate::execution::admit_directory(
        &store.core().shared.directory,
        crate::store::admission::Roots::Opening,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        StoreError::ExecutionEntry { cause, .. } if matches!(*cause, StoreError::DatabaseEmpty)
    ));
    assert!(matches!(Requests::open(Arc::clone(&store), 1 << 20), Err(StoreError::DatabaseEmpty)));
    std::fs::remove_file(&path).unwrap();

    for found in [None, Some(0_u32)] {
        let db = redb::Database::create(&path).unwrap();
        let write = db.begin_write().unwrap();
        if let Some(version) = found {
            let table = redb::TableDefinition::<(), u32>::new("version");
            let _ = write.open_table(table).unwrap().insert((), version).unwrap();
        }
        let _ = write.open_table(requests::REQUESTS).unwrap();
        write.commit().unwrap();
        drop(db);
        let error = Requests::open(Arc::clone(&store), 1 << 20).unwrap_err();
        assert!(matches!(
            error,
            StoreError::UnsupportedArtifactVersion {
                artifact: crate::VersionedArtifact::RequestLedger,
                found: actual,
                expected: 1,
            } if actual == found
        ));
        std::fs::remove_file(&path).unwrap();
    }
}

#[test]
fn persisted_request_counts_above_the_sdk_limit_are_refused_without_writes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let peer = b"peer";
    let block = sp_core::H256::repeat_byte(7);
    let cursor = vec![b"cursor".to_vec()];
    let encoded = cursor.encode();
    let key = RequestKey { protocol: block.as_bytes(), peer: peer.as_slice(), request: &encoded };
    let snapshot = |requests: &Requests| entries(requests).encode();
    for count in [2_u8, 3, u8::MAX] {
        let requests = Requests::open(Arc::clone(&store), 1 << 16).unwrap();
        let write = requests.db.begin_write().unwrap();
        let _ = write.open_table(requests::REQUESTS).unwrap().insert(key, (10, count)).unwrap();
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
        RequestKey { protocol: requests::BLOCK, peer: b"peer", request: b"block request" },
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

#[test]
fn recovery_required_future_request_ledger_preserves_reserved_sends_and_database_bytes() {
    for recovery_required in [false, true] {
        let (_directory, store) = crate::store::tests::history::starting();
        let block = store.chain().genesis_hash();
        let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
        for _ in 0..2 {
            assert!(requests.reserve(b"peer", 0, block.as_bytes(), &[]).unwrap());
        }
        drop(requests);
        let requests = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
        assert!(!requests.reserve(b"peer", 0, block.as_bytes(), &[]).unwrap());
        drop(requests);

        let path = store.core().shared.directory.join("executions/requests.redb");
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
        let expected = "request ledger version 2 is not version 1, the one this binary opens; \
         keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it";
        let roots = if recovery_required {
            crate::store::admission::Roots::Verified
        } else {
            crate::store::admission::Roots::Opening
        };
        let error =
            crate::execution::admit_directory(&store.core().shared.directory, roots).unwrap_err();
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
}

#[test]
fn request_ledger_preserves_version_one_keys_and_reservations() {
    let (_directory, store) = crate::store::tests::history::starting();
    let ledger = Requests::open(store, 1 << 20).unwrap();
    let block = sp_core::H256::repeat_byte(9);
    assert!(ledger.reserve(b"p", 7, block.as_bytes(), &[vec![b'c']]).unwrap());
    assert!(ledger.reserve_block(b"p", 8, b"q").unwrap());

    let read = ledger.db.begin_read().unwrap();
    let version = redb::TableDefinition::<(), Stored<u32>>::new("version");
    let version = read.open_table(version).unwrap();
    assert_eq!(version.get(()).unwrap().unwrap().value(), [1, 0, 0, 0]);

    let rows = read.open_table(redb::TableDefinition::<Key, Count>::new("state_requests")).unwrap();
    let mut rows = rows.iter().unwrap();
    for (expected_key, expected_count) in [
        (vec![1, 1, 0, b'p', b'q'], [8, 0, 0, 0, 1]),
        ([&[32, 1][..], &[9; 32], &[b'p', 4, 4, b'c']].concat(), [7, 0, 0, 0, 1]),
    ] {
        let (key, count) = rows.next().unwrap().unwrap();
        assert_eq!(key.value(), expected_key);
        assert_eq!(count.value(), expected_count);
    }
    assert!(rows.next().is_none());
}
