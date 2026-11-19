use crate::rpc::local::tests::write;
use crate::rpc::local::{
    BYTES, KEY_BYTES, Local, LocalError, RECORDS, VALUE_BYTES, clear_local_storage,
    fetch_local_storage, open, read, store_local_storage,
};
use core::time::Duration;
use jsonrpsee::Extensions;
use jsonrpsee::types::{ErrorCode, ErrorObjectOwned};
use parking_lot::Mutex;
use sc_rpc_api::DenyUnsafe;
use sp_core::Bytes;
use sp_core::offchain::{OffchainStorage as _, STORAGE_PREFIX, StorageKind};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

pub(crate) fn set(local: &Arc<Local>, key: &[u8], value: &[u8]) -> Result<(), LocalError> {
    let mut ext = Extensions::new();
    let _ = ext.insert(DenyUnsafe::No);
    store_local_storage(
        local,
        &ext,
        StorageKind::PERSISTENT,
        Bytes(key.to_vec()),
        Bytes(value.to_vec()),
    )
}

pub(crate) fn clear(local: &Arc<Local>, key: &[u8]) -> Result<(), LocalError> {
    let mut ext = Extensions::new();
    let _ = ext.insert(DenyUnsafe::No);
    clear_local_storage(local, &ext, StorageKind::PERSISTENT, Bytes(key.to_vec()))
}

fn recorded(local: &Local) -> (Arc<Mutex<Vec<PathBuf>>>, shukuzo_store::sync::testing::Observing) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let observer: shukuzo_store::sync::testing::Observer = Arc::new({
        let calls = Arc::clone(&calls);
        let directory = local.directory.clone();
        move |_, path, _| calls.lock().push(path.strip_prefix(&directory).unwrap().to_path_buf())
    });
    let observing = shukuzo_store::sync::testing::observe(&local.directory, observer);
    (calls, observing)
}

#[test]
fn offchain_mutations_synchronize_before_returning_and_do_not_write_absent_clears() {
    let directory = shukuzo_test_utils::directory::scratch();
    let local = open(directory.path(), shukuzo_store::sync::testing::observed).unwrap();
    let (calls, _observing) = recorded(&local);
    set(&local, b"key", b"value").unwrap();
    assert_eq!(
        fs::read(local.directory.join("1")).unwrap(),
        b"\x01\x00\x00\x00\x01\x00\x00\x00\x03\x00\x00\x00\x05\x00\x00\x00keyvalue"
    );
    assert_eq!(*calls.lock(), [PathBuf::from("1.next"), PathBuf::new()]);
    assert_eq!(
        read(&local.directory.join("1")).unwrap().get(STORAGE_PREFIX, b"key"),
        Some(b"value".to_vec())
    );
    assert_eq!(local.records.lock().get(STORAGE_PREFIX, b"key"), Some(b"value".to_vec()));
    assert_eq!(fs::read_dir(&local.directory).unwrap().count(), 1);
    calls.lock().clear();
    clear(&local, b"absent").unwrap();
    assert!(calls.lock().is_empty());
    clear(&local, b"key").unwrap();
    assert_eq!(*calls.lock(), [PathBuf::from("1.next"), PathBuf::new()]);
    assert_eq!(read(&local.directory.join("1")).unwrap().get(STORAGE_PREFIX, b"key"), None);
}

#[test]
fn offchain_mutations_refuse_key_and_value_excess_before_staging() {
    let directory = shukuzo_test_utils::directory::scratch();
    let local = open(directory.path(), shukuzo_store::sync::testing::observed).unwrap();
    let key = vec![0; KEY_BYTES];
    let value = vec![1; VALUE_BYTES];
    set(&local, &key, &value).unwrap();
    assert_eq!(
        read(&local.directory.join("1")).unwrap().get(STORAGE_PREFIX, &key),
        Some(value.clone())
    );
    let (calls, _observing) = recorded(&local);
    for result in [
        set(&local, &vec![0; KEY_BYTES + 1], b"value"),
        set(&local, &key, &vec![0; VALUE_BYTES + 1]),
        clear(&local, &vec![0; KEY_BYTES + 1]),
    ] {
        assert_eq!(result.unwrap_err().code(), -32000);
    }
    assert!(calls.lock().is_empty());
    assert_eq!(fs::read_dir(&local.directory).unwrap().count(), 1);
    assert_eq!(local.records.lock().get(STORAGE_PREFIX, &key), Some(value));
}

#[test]
fn offchain_mutations_refuse_record_excess_without_eviction() {
    let directory = shukuzo_test_utils::directory::scratch();
    fs::create_dir(directory.path().join("offchain")).unwrap();
    let rows = (0..(RECORDS - 1) as u32)
        .map(|key| (key.to_be_bytes().to_vec(), Vec::new()))
        .collect::<Vec<_>>();
    write(&directory.path().join("offchain/1"), &rows);
    let local = open(directory.path(), shukuzo_store::sync::testing::observed).unwrap();
    set(&local, &((RECORDS - 1) as u32).to_be_bytes(), b"").unwrap();
    let before = fs::read(local.directory.join("1")).unwrap();
    let (calls, _observing) = recorded(&local);
    assert_eq!(set(&local, &(RECORDS as u32).to_be_bytes(), b"").unwrap_err().code(), -32000);
    assert!(calls.lock().is_empty());
    assert_eq!(fs::read(local.directory.join("1")).unwrap(), before);
    assert_eq!(local.records.lock().iter().count(), RECORDS);
    assert!(!local.directory.join("1.next").exists());
    clear(&local, &0u32.to_be_bytes()).unwrap();
    set(&local, &(RECORDS as u32).to_be_bytes(), b"").unwrap();
    assert_eq!(local.records.lock().iter().count(), RECORDS);
}

#[test]
fn offchain_mutations_refuse_combined_byte_excess_without_staging() {
    let directory = shukuzo_test_utils::directory::scratch();
    fs::create_dir(directory.path().join("offchain")).unwrap();
    let mut rows = (0u32..16)
        .map(|key| (key.to_be_bytes().to_vec(), vec![0; VALUE_BYTES]))
        .collect::<Vec<_>>();
    rows[15].1.truncate(VALUE_BYTES - 16 * 4 - 1);
    assert_eq!(rows.iter().map(|(key, value)| key.len() + value.len()).sum::<usize>(), BYTES - 1);
    write(&directory.path().join("offchain/1"), &rows);
    let local = open(directory.path(), shukuzo_store::sync::testing::observed).unwrap();
    rows[15].1.push(0);
    set(&local, &rows[15].0, &rows[15].1).unwrap();
    assert_eq!(
        read(&local.directory.join("1")).unwrap().get(STORAGE_PREFIX, &rows[15].0),
        Some(rows[15].1.clone())
    );
    let (calls, _observing) = recorded(&local);
    rows[15].1.push(0);
    assert_eq!(set(&local, &rows[15].0, &rows[15].1).unwrap_err().code(), -32000);
    assert!(calls.lock().is_empty());
    assert_eq!(fs::read_dir(&local.directory).unwrap().count(), 1);
    assert_eq!(
        local.records.lock().get(STORAGE_PREFIX, &rows[15].0).unwrap().len(),
        rows[15].1.len() - 1
    );
    clear(&local, &rows[0].0).unwrap();
    set(&local, &rows[15].0, &rows[15].1).unwrap();
}

#[test]
fn offchain_mutations_return_creation_and_rename_errors_without_installing_values() {
    let directory = shukuzo_test_utils::directory::scratch();
    let local = open(directory.path(), shukuzo_store::sync::testing::observed).unwrap();
    set(&local, b"key", b"old").unwrap();
    fs::write(local.directory.join("1.next"), b"unfinished").unwrap();
    assert_eq!(set(&local, b"key", b"new").unwrap_err().code(), -32603);
    assert_eq!(local.records.lock().get(STORAGE_PREFIX, b"key"), Some(b"old".to_vec()));
    assert_eq!(
        read(&local.directory.join("1")).unwrap().get(STORAGE_PREFIX, b"key"),
        Some(b"old".to_vec())
    );
    drop(local);
    let local = open(directory.path(), shukuzo_store::sync::testing::observed).unwrap();
    assert!(!local.directory.join("1.next").exists());
    let old = fs::read(local.directory.join("1")).unwrap();
    fs::remove_file(local.directory.join("1")).unwrap();
    fs::create_dir(local.directory.join("1")).unwrap();
    assert_eq!(set(&local, b"key", b"new").unwrap_err().code(), -32603);
    assert!(!local.directory.join("1.next").exists());
    assert_eq!(local.records.lock().get(STORAGE_PREFIX, b"key"), Some(b"old".to_vec()));
    fs::remove_dir(local.directory.join("1")).unwrap();
    fs::write(local.directory.join("1"), old).unwrap();
    set(&local, b"key", b"new").unwrap();
}

#[test]
fn offchain_mutations_apply_sdk_errors_before_local_capacity() {
    let directory = shukuzo_test_utils::directory::scratch();
    let local = open(directory.path(), shukuzo_store::sync::testing::observed).unwrap();
    let (calls, _observing) = recorded(&local);
    for (policy, kind) in [
        (DenyUnsafe::Yes, StorageKind::PERSISTENT),
        (DenyUnsafe::Yes, StorageKind::LOCAL),
        (DenyUnsafe::No, StorageKind::LOCAL),
    ] {
        let mut ext = Extensions::new();
        let _ = ext.insert(policy);
        let key = Bytes(vec![0; KEY_BYTES + 1]);
        let value = Bytes(vec![0; VALUE_BYTES + 1]);
        let sdk = sc_rpc::offchain::Offchain::new(
            sp_core::offchain::storage::InMemOffchainStorage::default(),
        );
        let expected = sc_rpc_api::offchain::OffchainApiServer::set_local_storage(
            &sdk,
            &ext,
            kind,
            key.clone(),
            value.clone(),
        )
        .unwrap_err();
        let expected = ErrorObjectOwned::from(expected);
        let actual = ErrorObjectOwned::from(
            store_local_storage(&local, &ext, kind, key, value).unwrap_err(),
        );
        assert_eq!(actual.code(), expected.code());
        assert_eq!(actual.message(), expected.message());
    }
    assert!(calls.lock().is_empty());
    assert_eq!(fs::read_dir(&local.directory).unwrap().count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offchain_mutations_keep_the_running_write_owned_after_cancellation() {
    const WAIT: Duration = Duration::from_secs(3);
    let directory = shukuzo_test_utils::directory::scratch();
    let local = open(directory.path(), shukuzo_store::sync::testing::observed).unwrap();
    let (entered, entering) = tokio::sync::oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let (release, released) = std::sync::mpsc::sync_channel::<()>(1);
    let released = Mutex::new(released);
    let observer: shukuzo_store::sync::testing::Observer = Arc::new({
        let path = local.directory.join("1.next");
        move |_, received, _| {
            if received == path {
                entered.lock().take().unwrap().send(()).unwrap();
                released.lock().recv_timeout(WAIT).unwrap();
            }
        }
    });
    let observing = shukuzo_store::sync::testing::observe(&local.directory, observer);
    let (finished, finishing) = tokio::sync::oneshot::channel();
    let task = tokio::task::spawn_blocking({
        let local = Arc::clone(&local);
        move || finished.send(set(&local, b"key", b"value")).unwrap()
    });
    tokio::time::timeout(WAIT, entering).await.unwrap().unwrap();
    let mut ext = Extensions::new();
    let _ = ext.insert(DenyUnsafe::No);
    for result in [
        set(&local, b"other", b"value"),
        clear(&local, b"key"),
        fetch_local_storage(&local, &ext, StorageKind::PERSISTENT, Bytes(b"key".to_vec()))
            .map(|_| ()),
    ] {
        assert_eq!(
            ErrorObjectOwned::from(result.unwrap_err()).code(),
            ErrorCode::ServerIsBusy.code()
        );
    }
    assert_eq!(fs::read_dir(&local.directory).unwrap().count(), 1);
    assert!(!local.directory.join("1").exists());
    task.abort();
    drop(task);
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, finishing).await.unwrap().unwrap().unwrap();
    drop(observing);
    assert_eq!(
        read(&local.directory.join("1")).unwrap().get(STORAGE_PREFIX, b"key"),
        Some(b"value".to_vec())
    );
    assert_eq!(local.records.lock().get(STORAGE_PREFIX, b"key"), Some(b"value".to_vec()));
    assert!(!local.directory.join("1.next").exists());
    set(&local, b"other", b"value").unwrap();
}
