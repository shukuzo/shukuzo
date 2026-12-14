#[cfg(feature = "experimental-api-5")]
use redb::ReadableTable;
use redb::backends::InMemoryBackend;
use redb::{Database, ReadableDatabase, StorageBackend, TableDefinition};
use std::io::ErrorKind;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

const SLICE_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("slice");

#[derive(Clone, Debug, Default)]
struct SharedInMemoryBackend {
    inner: Arc<RwLock<Vec<u8>>>,
    released_nonzero: Arc<AtomicU64>,
    fail_release: Arc<AtomicBool>,
}

impl StorageBackend for SharedInMemoryBackend {
    fn len(&self) -> Result<u64, std::io::Error> {
        Ok(self.inner.read().unwrap().len() as u64)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), std::io::Error> {
        let offset = usize::try_from(offset).unwrap();
        let end = offset + out.len();
        let guard = self.inner.read().unwrap();
        if end > guard.len() {
            return Err(std::io::Error::from(ErrorKind::UnexpectedEof));
        }

        out.copy_from_slice(&guard[offset..end]);
        Ok(())
    }

    fn set_len(&self, len: u64) -> Result<(), std::io::Error> {
        self.inner
            .write()
            .unwrap()
            .resize(len.try_into().unwrap(), 0);
        Ok(())
    }

    fn release_unused(&self, offset: u64, len: u64) -> std::io::Result<bool> {
        if self.fail_release.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("injected release failure"));
        }
        let mut disk = self.inner.write().unwrap();
        let range = &mut disk[offset as usize..(offset + len) as usize];
        if range.iter().any(|&byte| byte != 0) {
            self.released_nonzero.fetch_add(1, Ordering::SeqCst);
        }
        range.fill(0);
        Ok(true)
    }

    fn sync_data(&self) -> Result<(), std::io::Error> {
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), std::io::Error> {
        let offset = usize::try_from(offset).unwrap();
        let end = offset + data.len();
        let mut guard = self.inner.write().unwrap();
        if end > guard.len() {
            return Err(std::io::Error::from(ErrorKind::UnexpectedEof));
        }

        guard[offset..end].copy_from_slice(data);
        Ok(())
    }
}

fn replace_release_values(db: &Database, value: u8) {
    let write = db.begin_write().unwrap();
    {
        let mut table = write.open_table(SLICE_TABLE).unwrap();
        for key in 0_u64..64 {
            table
                .insert(key.to_be_bytes().as_slice(), [value; 4096].as_slice())
                .unwrap();
        }
    }
    write.commit().unwrap();
}

#[test]
fn storage_release_preserves_snapshots_and_reopens_after_io_failure() {
    let disk = SharedInMemoryBackend::default();
    let db = Database::builder()
        .set_cache_size(64 * 1024)
        .create_with_backend(disk.clone())
        .unwrap();
    db.track_storage_releases();
    replace_release_values(&db, 1);
    let held = db.begin_read().unwrap();
    replace_release_values(&db, 2);
    assert!(matches!(
        db.release_unused_space().unwrap(),
        redb::StorageRelease::Released
    ));
    let old = held.open_table(SLICE_TABLE).unwrap();
    for key in 0_u64..64 {
        assert_eq!(
            old.get(key.to_be_bytes().as_slice())
                .unwrap()
                .unwrap()
                .value(),
            &[1; 4096]
        );
    }
    drop(old);
    drop(held);
    replace_release_values(&db, 3);
    disk.fail_release.store(true, Ordering::SeqCst);
    assert!(matches!(
        db.release_unused_space().unwrap(),
        redb::StorageRelease::Failed(_)
    ));
    disk.fail_release.store(false, Ordering::SeqCst);
    let before = disk.released_nonzero.load(Ordering::SeqCst);
    replace_release_values(&db, 4);
    assert!(matches!(
        db.release_unused_space().unwrap(),
        redb::StorageRelease::Released
    ));
    assert!(disk.released_nonzero.load(Ordering::SeqCst) > before);
    drop(db);
    let mut reopened = Database::builder().create_with_backend(disk).unwrap();
    assert!(reopened.check_integrity().unwrap());
    let read = reopened.begin_read().unwrap();
    let table = read.open_table(SLICE_TABLE).unwrap();
    for key in 0_u64..64 {
        assert_eq!(
            table
                .get(key.to_be_bytes().as_slice())
                .unwrap()
                .unwrap()
                .value(),
            &[4; 4096]
        );
    }
}

#[test]
fn storage_release_stops_on_unsupported_backend() {
    let db = Database::builder()
        .create_with_backend(InMemoryBackend::new())
        .unwrap();
    assert!(matches!(
        db.release_unused_space().unwrap(),
        redb::StorageRelease::Inactive
    ));
    db.track_storage_releases();
    replace_release_values(&db, 1);
    replace_release_values(&db, 2);
    assert!(matches!(
        db.release_unused_space().unwrap(),
        redb::StorageRelease::Unsupported
    ));
    replace_release_values(&db, 3);
    assert!(matches!(
        db.release_unused_space().unwrap(),
        redb::StorageRelease::Inactive
    ));
}
