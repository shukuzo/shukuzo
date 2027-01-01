//! Tests for the shared status page seqlock and wakeup descriptor.
use std::fs::File;
use std::io::ErrorKind;
use std::os::fd::{AsFd as _, OwnedFd};
use std::sync::Arc;
use std::thread;

use rustix::io::Errno;
use rustix::mm::{self, MapFlags, ProtFlags};
use shukuzo_workers::shared_page::{self, SharedPageReader, SharedPageWriter, Snapshot};

fn pattern_hash(seed: u32) -> [u8; shared_page::HASH_BYTES] {
    let bytes = seed.to_le_bytes();
    let mut output = [0_u8; shared_page::HASH_BYTES];
    let (chunks, _) = output.as_chunks_mut::<4>();
    for (index, chunk) in chunks.iter_mut().enumerate() {
        let tag = u8::try_from(index).unwrap();
        *chunk = [bytes[0] ^ tag, bytes[1], bytes[2], bytes[3]];
    }
    output
}

pub(crate) fn run() {
    round_trip_and_flags();
    concurrent_seqlock_consistency();
    readonly_descriptor_rejects_write_mapping();
    wakeup_ends_with_the_writer();
}

fn wakeup_ends_with_the_writer() {
    let writer = SharedPageWriter::try_new(&Snapshot::initial(&pattern_hash(1), 0)).unwrap();
    let reader = writer.reader().unwrap();
    writer.publish_form_ready();
    drop(writer);
    reader.drain_wakeup().unwrap();
    assert_eq!(reader.drain_wakeup().unwrap_err().kind(), ErrorKind::UnexpectedEof);
}

fn round_trip_and_flags() {
    let genesis = pattern_hash(1);
    let initial = Snapshot::initial(&genesis, shared_page::SHOULD_HAVE_PEERS);
    assert_eq!(initial.genesis_hash, genesis);
    assert_eq!(initial.best_hash, genesis);
    assert_eq!(initial.finalized_hash, genesis);
    assert_eq!(initial.number_leaves, 1);
    assert!(initial.should_have_peers());
    assert!(!initial.is_babe());
    assert!(!initial.is_major_syncing());
    assert!(!initial.has_finalized_state());
    assert!(!initial.is_listening());
    assert!(!initial.has_state_floor());
    assert_eq!(initial.first_kept_state(), None);
    assert_eq!(initial.pool_maintained(), None);
    assert_eq!(initial.block_gap(), None);
    let writer = SharedPageWriter::try_new(&initial).unwrap();
    let reader = writer.reader().unwrap();
    assert_eq!(reader.snapshot(), initial);

    // Publish synchronous store state (including a block gap and state floor) and Aura -> BABE
    // chain-event metadata independently without either path clobbering the other.
    writer.publish_store_state(&shared_page::StoreStateUpdate {
        best_hash: pattern_hash(2),
        best_number: 42,
        finalized_hash: pattern_hash(3),
        finalized_number: 40,
        number_leaves: 3,
        block_gap: Some((10, 20)),
        has_finalized_state: true,
        first_kept_state: Some(8),
    });
    writer.publish_chain_event(shared_page::ChainEventUpdate { seq: 1, is_babe: true });
    writer.publish_pool(&shared_page::PoolUpdate {
        seq: 7,
        status_seq: 11,
        ready_revision: 3,
        maintained: Some((42, pattern_hash(2))),
        ready: 5,
        ready_bytes: 512,
        future: 2,
        future_bytes: 128,
    });
    writer.publish_form_ready();
    writer.publish_sync(shared_page::SyncUpdate {
        is_major_syncing: true,
        is_listening: true,
        connected_peers: 12,
    });

    let got = reader.snapshot();
    assert_eq!(got.chain_seq, 1);
    assert_eq!(got.pool_seq, 7);
    assert_eq!(got.status_seq, 11);
    assert_eq!(got.ready_revision, 3);
    assert_eq!(got.forms_seq, 1);
    assert_eq!(got.sync_seq, 1);
    assert_eq!(got.best_hash, pattern_hash(2));
    assert_eq!(got.best_number, 42);
    assert_eq!(got.finalized_hash, pattern_hash(3));
    assert_eq!(got.finalized_number, 40);
    assert_eq!(got.number_leaves, 3);
    assert_eq!(got.genesis_hash, genesis);
    assert_eq!(got.pool_maintained(), Some((42, pattern_hash(2))));
    assert_eq!(got.block_gap(), Some((10, 20)));
    assert_eq!((got.ready, got.ready_bytes, got.future, got.future_bytes), (5, 512, 2, 128));
    assert_eq!(got.connected_peers, 12);
    assert!(got.is_babe());
    assert!(got.should_have_peers());
    assert!(got.is_major_syncing());
    assert!(got.has_finalized_state());
    assert!(got.is_listening());
    assert!(got.has_state_floor());
    assert_eq!(got.first_kept_state(), Some(8));

    // Closing a block gap and raising first_kept_state via publish_store_state updates the page
    // immediately without any import/finality event (`chain_seq` stays unchanged) and wakes readers.
    reader.drain_wakeup().unwrap();
    let closed_gap = shared_page::StoreStateUpdate {
        best_hash: pattern_hash(4),
        best_number: 45,
        finalized_hash: pattern_hash(5),
        finalized_number: 44,
        number_leaves: 2,
        block_gap: None,
        has_finalized_state: true,
        first_kept_state: Some(12),
    };
    writer.publish_store_state(&closed_gap);
    let mut wakes = [0_u8; 8];
    assert_eq!(
        rustix::io::read(reader.wakeup_fd(), &mut wakes),
        Ok(1),
        "changed store state must wake readers"
    );
    let after_gap_close = reader.snapshot();
    assert_eq!(after_gap_close.chain_seq, 1);
    assert_eq!(after_gap_close.block_gap(), None);
    assert_eq!(after_gap_close.first_kept_state(), Some(12));

    // A duplicate publish_store_state must not emit a spurious wakeup.
    writer.publish_store_state(&closed_gap);
    assert_eq!(rustix::io::read(reader.wakeup_fd(), &mut wakes).unwrap_err(), Errno::AGAIN);

    // A duplicate publish_sync must not bump sync_seq or emit a spurious wakeup.
    writer.publish_sync(shared_page::SyncUpdate {
        is_major_syncing: true,
        is_listening: true,
        connected_peers: 12,
    });
    assert_eq!(reader.snapshot().sync_seq, 1);
    assert_eq!(rustix::io::read(reader.wakeup_fd(), &mut wakes).unwrap_err(), Errno::AGAIN);

    writer.publish_chain_event(shared_page::ChainEventUpdate { seq: 2, is_babe: false });
    let synced = reader.snapshot();
    assert_eq!(synced.chain_seq, 2);
    assert_eq!(synced.best_hash, pattern_hash(4));
    assert_eq!(synced.best_number, 45);
    assert_eq!(synced.finalized_hash, pattern_hash(5));
    assert_eq!(synced.finalized_number, 44);
    assert_eq!(synced.number_leaves, 2);
    assert!(synced.has_finalized_state());
    assert!(synced.has_state_floor());
    assert_eq!(synced.first_kept_state, 12);
    assert_eq!(synced.first_kept_state(), Some(12));
    assert!(!synced.is_babe());
    // Drain clears wakeup; a subsequent publish re-arms it, and flag-clear transitions stick.
    reader.drain_wakeup().unwrap();
    assert_eq!(rustix::io::read(reader.wakeup_fd(), &mut wakes).unwrap_err(), Errno::AGAIN);
    writer.publish_pool(&shared_page::PoolUpdate {
        seq: 8,
        status_seq: 12,
        ready_revision: 4,
        maintained: None,
        ready: 0,
        ready_bytes: 0,
        future: 0,
        future_bytes: 0,
    });
    assert_eq!(rustix::io::read(reader.wakeup_fd(), &mut wakes), Ok(1));
    writer.publish_store_state(&shared_page::StoreStateUpdate {
        first_kept_state: None,
        has_finalized_state: false,
        ..closed_gap
    });
    writer.publish_sync(shared_page::SyncUpdate {
        is_major_syncing: false,
        is_listening: false,
        connected_peers: 0,
    });
    let cleared = reader.snapshot();
    assert_eq!(cleared.pool_maintained(), None);
    assert_eq!(cleared.first_kept_state(), None);
    assert!(!cleared.has_state_floor());
    assert!(!cleared.has_finalized_state());
    assert!(!cleared.is_major_syncing());
    assert!(!cleared.is_listening());
    assert_eq!(cleared.connected_peers, 0);
    assert_eq!(cleared.sync_seq, 2);

    let empty = File::open("/dev/null").unwrap();
    let wakeup = OwnedFd::from(empty.try_clone().unwrap());
    let refused = SharedPageReader::try_from_fds(empty.as_fd(), wakeup).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidInput);
}
fn concurrent_seqlock_consistency() {
    let genesis = pattern_hash(99);
    let writer = SharedPageWriter::try_new(&Snapshot::initial(&genesis, 0)).unwrap();
    let reader = Arc::new(writer.reader().unwrap());
    let rounds: u32 = 20_000;

    thread::scope(|scope| {
        for _ in 0..4_usize {
            let reader = Arc::clone(&reader);
            let _ = scope.spawn(move || {
                // Bound: exits once the writer publishes round `rounds`.
                loop {
                    let snap = reader.snapshot();
                    assert_eq!(snap.genesis_hash, genesis);
                    if snap.best_number > 0 {
                        assert_eq!(snap.best_hash, pattern_hash(snap.best_number));
                        assert_eq!(snap.finalized_hash, pattern_hash(snap.finalized_number));
                        assert_eq!(snap.finalized_number, snap.best_number - 1);
                        assert_eq!(snap.first_kept_state(), Some(snap.best_number / 2));
                        assert_eq!(snap.number_leaves, (snap.best_number % 4) + 1);
                        assert!(snap.chain_seq <= u64::from(snap.best_number));
                    }
                    if snap.chain_seq == u64::from(rounds) {
                        break;
                    }
                }
            });
        }

        for step in 1..=rounds {
            writer.publish_store_state(&shared_page::StoreStateUpdate {
                best_hash: pattern_hash(step),
                best_number: step,
                finalized_hash: pattern_hash(step - 1),
                finalized_number: step - 1,
                number_leaves: (step % 4) + 1,
                block_gap: None,
                has_finalized_state: step & 1 != 0,
                first_kept_state: Some(step / 2),
            });
            writer.publish_chain_event(shared_page::ChainEventUpdate {
                seq: u64::from(step),
                is_babe: step & 2 != 0,
            });
        }
    });

    let final_snap = reader.snapshot();
    assert_eq!(final_snap.best_number, rounds);
    assert_eq!(final_snap.best_hash, pattern_hash(rounds));
    assert_eq!(final_snap.chain_seq, u64::from(rounds));
}
fn readonly_descriptor_rejects_write_mapping() {
    let writer = SharedPageWriter::try_new(&Snapshot::initial(&pattern_hash(9), 0)).unwrap();
    let (page_fd, wakeup_fd) = writer.open_readonly().unwrap();
    drop(wakeup_fd);
    // SAFETY: probing read-write mmap against a read-only descriptor expects EACCES/EPERM.
    let attempt = unsafe {
        mm::mmap(
            core::ptr::null_mut(),
            shared_page::PAGE_BYTES,
            ProtFlags::READ | ProtFlags::WRITE,
            MapFlags::SHARED,
            &page_fd,
            0,
        )
    };
    assert!(matches!(attempt.unwrap_err(), Errno::ACCESS | Errno::PERM));
    #[cfg(target_os = "linux")]
    {
        let path = format!("/proc/self/fd/{}", std::os::fd::AsRawFd::as_raw_fd(&page_fd));
        match std::fs::OpenOptions::new().read(true).write(true).open(&path) {
            Ok(reopened) => {
                // SAFETY: probing read-write mmap against a sealed memfd expects EACCES/EPERM.
                let reopened_map = unsafe {
                    mm::mmap(
                        core::ptr::null_mut(),
                        shared_page::PAGE_BYTES,
                        ProtFlags::READ | ProtFlags::WRITE,
                        MapFlags::SHARED,
                        &reopened,
                        0,
                    )
                };
                assert!(matches!(reopened_map.unwrap_err(), Errno::ACCESS | Errno::PERM));
            }
            Err(error) => {
                assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied, "{error}");
            }
        }
    }
}
