//! Tests of what a crash during a commit leaves behind, on a backend that keeps only what was synced.
//!
//! `grow()` extends the file with `set_len` and a subsequent commit writes a header that names
//! pages in the grown part. If a crash persisted that header but not the file extension, recovery
//! read those pages past the end of the file: an I/O error, not a checksum failure, so it could not
//! fall back to the previous commit, and every later open failed -- permanent data loss -- even
//! though the previous durable state was intact. The fix makes the file extension durable before
//! a header that carries it is written.
//!
//! A transaction larger than the write buffer writes pages out before its commit. Such a leaf is
//! final, so the commit reads it for its checksum and does not write it again.

#[cfg(feature = "experimental-api-5")]
use redb::ReadableTable;
use redb::backends::InMemoryBackend;
use redb::{
    Database, DatabaseError, ReadableDatabase, StorageBackend, StorageError, TableDefinition,
};
use std::collections::HashSet;
use std::io::ErrorKind;
use std::sync::{Arc, Mutex};

const TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("x");

#[derive(Debug, Default)]
struct CrashState {
    // Current file contents (every write is applied here immediately).
    live: Vec<u8>,
    // Contents made durable by a completed sync.
    durable: Vec<u8>,
    // The most recent write to offset 0 (the header), which reaches the disk page cache even when
    // the following sync does not complete.
    last_header: Vec<u8>,
    syncs: u64,
    // Once `syncs` reaches this value, syncs stop advancing `durable` (the simulated crash point).
    freeze_from: Option<u64>,
    // `live` as the sync at the crash point found it.
    unsynced: Vec<u8>,
    // The offset of every write.
    writes: Vec<u64>,
    // Total bytes read from the backend.
    read_bytes: usize,
}

impl CrashState {
    fn frozen(&self) -> bool {
        self.freeze_from.is_some_and(|f| self.syncs >= f)
    }
}

// A backend that can reconstruct the file image left by a crash in which the header write reached
// the disk but the file extension and the data written after the file grew did not.
#[derive(Clone, Debug, Default)]
struct CrashBackend {
    state: Arc<Mutex<CrashState>>,
}

impl CrashBackend {
    fn syncs(&self) -> u64 {
        self.state.lock().unwrap().syncs
    }

    fn freeze_at(&self, sync: u64) {
        self.state.lock().unwrap().freeze_from = Some(sync);
    }

    // The bytes that survive the crash: everything durable, with the header write overlaid (it
    // reached the page cache) but the file length and post-grow data left at their durable values.
    fn crash_image(&self) -> Vec<u8> {
        let state = self.state.lock().unwrap();
        let mut image = state.durable.clone();
        if !state.last_header.is_empty() && image.len() >= state.last_header.len() {
            image[..state.last_header.len()].copy_from_slice(&state.last_header);
        }
        image
    }

    // The opposite crash: every write before it reached the disk except the header's.
    fn crash_image_without_header(&self) -> Vec<u8> {
        let state = self.state.lock().unwrap();
        let mut image = state.unsynced.clone();
        image[..state.last_header.len()].copy_from_slice(&state.durable[..state.last_header.len()]);
        image
    }

    fn take_writes(&self) -> Vec<u64> {
        std::mem::take(&mut self.state.lock().unwrap().writes)
    }

    fn take_read_bytes(&self) -> usize {
        std::mem::take(&mut self.state.lock().unwrap().read_bytes)
    }
}

impl StorageBackend for CrashBackend {
    fn len(&self) -> Result<u64, std::io::Error> {
        Ok(self.state.lock().unwrap().live.len() as u64)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), std::io::Error> {
        let mut state = self.state.lock().unwrap();
        state.read_bytes += out.len();
        let offset = usize::try_from(offset).unwrap();
        if offset + out.len() > state.live.len() {
            return Err(std::io::Error::from(ErrorKind::UnexpectedEof));
        }
        out.copy_from_slice(&state.live[offset..offset + out.len()]);
        Ok(())
    }

    fn set_len(&self, len: u64) -> Result<(), std::io::Error> {
        self.state
            .lock()
            .unwrap()
            .live
            .resize(usize::try_from(len).unwrap(), 0);
        Ok(())
    }

    fn sync_data(&self) -> Result<(), std::io::Error> {
        let mut state = self.state.lock().unwrap();
        state.syncs += 1;
        if !state.frozen() {
            state.durable = state.live.clone();
        } else if state.freeze_from == Some(state.syncs) {
            state.unsynced = state.live.clone();
        }
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), std::io::Error> {
        let mut state = self.state.lock().unwrap();
        let offset = usize::try_from(offset).unwrap();
        if offset + data.len() > state.live.len() {
            state.live.resize(offset + data.len(), 0);
        }
        state.live[offset..offset + data.len()].copy_from_slice(data);
        state.writes.push(offset as u64);
        if offset == 0 && !state.frozen() {
            state.last_header = data.to_vec();
        }
        Ok(())
    }
}

// Runs a small workload that commits a baseline durably and then commits a transaction large
// enough to grow the file.
fn workload(db: &Database) {
    let txn = db.begin_write().unwrap();
    {
        let mut table = txn.open_table(TABLE).unwrap();
        table.insert(&0, [0u8; 100].as_slice()).unwrap();
    }
    txn.commit().unwrap();

    let txn = db.begin_write().unwrap();
    {
        let mut table = txn.open_table(TABLE).unwrap();
        let value = vec![0xAB; 4096];
        for k in 1..2000u64 {
            table.insert(&k, value.as_slice()).unwrap();
        }
    }
    txn.commit().unwrap();
}

fn open(image: &[u8]) -> Result<Database, DatabaseError> {
    let backend = InMemoryBackend::new();
    backend.set_len(image.len() as u64).unwrap();
    backend.write(0, image).unwrap();
    Database::builder().create_with_backend(backend)
}

fn recover(image: &[u8]) -> Database {
    open(image).expect("database must be recoverable after a crash during a commit")
}

const EVICTING_KEYS: u64 = 4000;

// Rewrites every row in one transaction, larger than the write buffer of `evicting_database`.
fn rewrite(db: &Database, fill: u8, quick_repair: bool) {
    let mut txn = db.begin_write().unwrap();
    txn.set_quick_repair(quick_repair);
    {
        let mut table = txn.open_table(TABLE).unwrap();
        for k in 0..EVICTING_KEYS {
            table.insert(&k, [fill; 1000].as_slice()).unwrap();
        }
    }
    txn.commit().unwrap();
}

fn evicting_database(backend: &CrashBackend) -> Database {
    Database::builder()
        .set_cache_size(1024 * 1024)
        .create_with_backend(backend.clone())
        .unwrap()
}

#[test]
fn crash_during_evicting_commit_is_recoverable() {
    for quick_repair in [false, true] {
        let probe = CrashBackend::default();
        let (before, after) = {
            let db = evicting_database(&probe);
            rewrite(&db, 1, quick_repair);
            let before = probe.syncs();
            rewrite(&db, 2, quick_repair);
            (before, probe.syncs())
        };
        assert!(after > before);

        for sync in before + 1..=after {
            let backend = CrashBackend::default();
            backend.freeze_at(sync);
            {
                let db = evicting_database(&backend);
                rewrite(&db, 1, quick_repair);
                rewrite(&db, 2, quick_repair);
            }
            for image in [backend.crash_image(), backend.crash_image_without_header()] {
                let mut db = recover(&image);
                {
                    let txn = db.begin_read().unwrap();
                    let table = txn.open_table(TABLE).unwrap();
                    let fill = table.get(&0).unwrap().unwrap().value()[0];
                    assert!(fill == 1 || fill == 2);
                    for k in 0..EVICTING_KEYS {
                        assert_eq!(table.get(&k).unwrap().unwrap().value(), [fill; 1000]);
                    }
                }
                assert!(db.check_integrity().unwrap());
            }
        }
    }
}

#[test]
fn evicted_leaves_are_written_once() {
    let backend = CrashBackend::default();
    let db = evicting_database(&backend);
    rewrite(&db, 1, true);
    backend.take_writes();
    rewrite(&db, 2, true);
    let writes = backend.take_writes();
    let pages = writes.iter().collect::<HashSet<_>>().len();
    // Branches and the header are written again; there is one branch for many leaves.
    assert!(pages > 1000);
    assert!(
        writes.len() < pages + pages / 10,
        "{} writes of {pages} pages",
        writes.len()
    );
}

#[test]
fn crash_during_growing_commit_is_recoverable() {
    // Pass 1: count the syncs performed through the growing commit (before the Database is dropped,
    // whose own shutdown performs additional syncs).
    let probe = CrashBackend::default();
    let total_syncs = {
        let db = Database::builder()
            .create_with_backend(probe.clone())
            .unwrap();
        workload(&db);
        probe.syncs()
    };

    // Pass 2: freeze durability at the growing commit's final flush, simulating a crash in which
    // the header reached the disk but the file extension did not.
    let backend = CrashBackend::default();
    backend.freeze_at(total_syncs);
    let image = {
        let db = Database::builder()
            .create_with_backend(backend.clone())
            .unwrap();
        workload(&db);
        backend.crash_image()
    };

    // The recovered database must open and expose a valid committed state. The baseline commit was
    // durable before the file grew, so its data must survive.
    let mut db = recover(&image);
    {
        let txn = db.begin_read().unwrap();
        let table = txn.open_table(TABLE).unwrap();
        assert_eq!(table.get(&0).unwrap().unwrap().value(), [0u8; 100]);
    }
    assert!(db.check_integrity().unwrap());
}

#[test]
fn open_reports_a_changed_system_page() {
    let backend = CrashBackend::default();
    let db = Database::builder()
        .create_with_backend(backend.clone())
        .unwrap();
    let mut txn = db.begin_write().unwrap();
    txn.set_quick_repair(true);
    txn.commit().unwrap();
    // Snapshot before clean shutdown so recovery_required remains set.
    let mut crashed = backend.state.lock().unwrap().durable.clone();
    drop(db);
    let mut clean = backend.state.lock().unwrap().durable.clone();

    let mut reported = 0;
    for page in (4096..crashed.len()).step_by(4096) {
        for offset in [0, 2, 4, 8, 64] {
            crashed[page + offset] ^= 0xff;
            match open(&crashed) {
                Ok(_) => {}
                Err(DatabaseError::Storage(StorageError::Corrupted(_))) => reported += 1,
                Err(error) => panic!("crashed page {page}+{offset}: {error}"),
            }
            crashed[page + offset] ^= 0xff;
        }
    }
    assert!(reported > 0);

    // On a clean stop, an invalid node type byte still reports corruption without full verification.
    let mut clean_reported = 0;
    for page in (4096..clean.len()).step_by(4096) {
        clean[page] ^= 0xff;
        match open(&clean) {
            Ok(_) => {}
            Err(DatabaseError::Storage(StorageError::Corrupted(_))) => clean_reported += 1,
            Err(error) => panic!("clean page {page}: {error}"),
        }
        clean[page] ^= 0xff;
    }
    assert!(clean_reported > 0);

    // Requesting checksum verification on a clean stop detects interior system page changes.
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut verified_reported = 0;
    for page in (4096..clean.len()).step_by(4096) {
        for offset in [0, 2, 4, 8, 64] {
            clean[page + offset] ^= 0xff;
            std::fs::write(file.path(), &clean).unwrap();
            match Database::builder().open_read_only_with_recovery(file.path(), true) {
                Ok(_) => {}
                Err(DatabaseError::Storage(StorageError::Corrupted(_))) => verified_reported += 1,
                Err(error) => panic!("verified page {page}+{offset}: {error}"),
            }
            clean[page + offset] ^= 0xff;
        }
    }
    assert!(verified_reported > 0);
}

#[test]
fn clean_open_does_not_scan_freed_system_tables() {
    let backend = CrashBackend::default();
    let db = Database::builder()
        .create_with_backend(backend.clone())
        .unwrap();
    let txn = db.begin_write().unwrap();
    {
        let mut table = txn.open_table(TABLE).unwrap();
        let value = [0xAB; 4096];
        for k in 0..4000u64 {
            table.insert(&k, value.as_slice()).unwrap();
        }
    }
    txn.commit().unwrap();
    // Hold a persistent savepoint so freeing the rows records ~32 KiB in DATA_FREED_TABLE.
    let txn = db.begin_write().unwrap();
    let _savepoint = txn.persistent_savepoint().unwrap();
    txn.commit().unwrap();
    let mut txn = db.begin_write().unwrap();
    txn.set_quick_repair(true);
    {
        let mut table = txn.open_table(TABLE).unwrap();
        for k in 0..4000u64 {
            table.remove(&k).unwrap();
        }
    }
    txn.commit().unwrap();
    let crashed = backend.state.lock().unwrap().durable.clone();
    drop(db);
    let clean = backend.state.lock().unwrap().durable.clone();

    let open_bytes = |image: &[u8]| {
        let probe = CrashBackend::default();
        probe.set_len(image.len() as u64).unwrap();
        probe.write(0, image).unwrap();
        let _ = probe.take_read_bytes();
        let db = Database::builder()
            .set_cache_size(0)
            .create_with_backend(probe.clone())
            .unwrap();
        let bytes = probe.take_read_bytes();
        drop(db);
        bytes
    };

    let clean_bytes = open_bytes(&clean);
    let crashed_bytes = open_bytes(&crashed);
    assert!(
        crashed_bytes >= clean_bytes + 32_768,
        "expected clean open ({clean_bytes} B) to skip DATA_FREED_TABLE scanned on recovery ({crashed_bytes} B)"
    );
}
