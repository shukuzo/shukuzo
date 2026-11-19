use crate::rpc::local::{
    BYTES, FILE_BYTES, KEY_BYTES, LocalError, RECORDS, VALUE_BYTES, module, read,
};
use sc_rpc_api::DenyUnsafe;
use sc_rpc_api::offchain::OffchainApiServer as _;
use serde_json::{Value, json};
use sp_core::offchain::storage::InMemOffchainStorage;
use sp_core::offchain::{OffchainStorage as _, STORAGE_PREFIX};
use std::fs;
use std::fs::File;
use std::io::Write as _;
use std::path::Path;

mod mutations;
#[cfg(unix)]
mod recovery;

impl LocalError {
    /// The code of the error object the call answers with.
    pub(crate) fn code(self) -> i32 {
        jsonrpsee::types::ErrorObjectOwned::from(self).code()
    }
}

fn write(path: &Path, rows: &[(Vec<u8>, Vec<u8>)]) {
    let mut file = File::create(path).unwrap();
    file.write_all(&1u32.to_le_bytes()).unwrap();
    file.write_all(&u32::try_from(rows.len()).unwrap().to_le_bytes()).unwrap();
    for (key, value) in rows {
        file.write_all(&u32::try_from(key.len()).unwrap().to_le_bytes()).unwrap();
        file.write_all(&u32::try_from(value.len()).unwrap().to_le_bytes()).unwrap();
        file.write_all(key).unwrap();
        file.write_all(value).unwrap();
    }
}

#[test]
fn local_records_preserve_empty_and_absent_values() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("1");
    assert_eq!(read(&path).unwrap().get(STORAGE_PREFIX, b"a"), None);
    write(&path, &[(Vec::new(), Vec::new()), (b"a".to_vec(), b"value".to_vec())]);
    let storage = read(&path).unwrap();
    assert_eq!(storage.get(STORAGE_PREFIX, b""), Some(Vec::new()));
    assert_eq!(storage.get(STORAGE_PREFIX, b"a"), Some(b"value".to_vec()));
    assert_eq!(storage.get(STORAGE_PREFIX, b"b"), None);
}

#[test]
fn local_records_admit_exact_record_and_encoded_limits() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("1");
    let rows = (0..u32::try_from(RECORDS).unwrap())
        .map(|key| (key.to_be_bytes().to_vec(), vec![0; BYTES / RECORDS - 4]))
        .collect::<Vec<_>>();
    write(&path, &rows);
    assert_eq!(fs::metadata(&path).unwrap().len(), FILE_BYTES as u64);
    assert_eq!(read(&path).unwrap().iter().count(), RECORDS);

    fs::write(
        &path,
        [1u32.to_le_bytes(), u32::try_from(RECORDS + 1).unwrap().to_le_bytes()].concat(),
    )
    .unwrap();
    assert_eq!(read(&path).unwrap_err().to_string(), "offchain storage exceeds 4096 records",);

    File::create(&path).unwrap().set_len(FILE_BYTES as u64 + 1).unwrap();
    assert_eq!(
        read(&path).unwrap_err().to_string(),
        "offchain storage exceeds its encoded byte limit",
    );
}

#[test]
fn local_records_admit_exact_key_and_value_limits() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("1");
    write(&path, &[(vec![0; KEY_BYTES], vec![1; VALUE_BYTES])]);
    assert_eq!(
        read(&path).unwrap().get(STORAGE_PREFIX, &vec![0; KEY_BYTES]),
        Some(vec![1; VALUE_BYTES]),
    );
    write(&path, &[(vec![0; KEY_BYTES + 1], Vec::new())]);
    assert_eq!(read(&path).unwrap_err().to_string(), "offchain storage key exceeds 4096 bytes",);
    write(&path, &[(Vec::new(), vec![0; VALUE_BYTES + 1])]);
    assert_eq!(
        read(&path).unwrap_err().to_string(),
        "offchain storage value exceeds 1048576 bytes",
    );
}

#[test]
fn local_records_admit_exact_combined_bytes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("1");
    let mut rows = (0u32..16)
        .map(|key| (key.to_be_bytes().to_vec(), vec![0; VALUE_BYTES]))
        .collect::<Vec<_>>();
    rows[15].1.truncate(VALUE_BYTES - 16 * 4);
    write(&path, &rows);
    assert_eq!(read(&path).unwrap().iter().count(), rows.len());
    rows[15].1.push(0);
    write(&path, &rows);
    assert_eq!(
        read(&path).unwrap_err().to_string(),
        "offchain storage exceeds 16777216 record bytes",
    );
}

#[test]
fn local_records_refuse_invalid_order_version_and_truncation() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("1");
    for rows in [
        vec![(b"b".to_vec(), Vec::new()), (b"a".to_vec(), Vec::new())],
        vec![(b"a".to_vec(), Vec::new()), (b"a".to_vec(), Vec::new())],
    ] {
        write(&path, &rows);
        assert_eq!(
            read(&path).unwrap_err().to_string(),
            "offchain storage keys must be strictly increasing",
        );
    }
    fs::write(&path, 2u32.to_le_bytes()).unwrap();
    assert_eq!(read(&path).unwrap_err().to_string(), "offchain storage version must be 1",);
    write(&path, &[(b"a".to_vec(), b"value".to_vec())]);
    let len = fs::metadata(&path).unwrap().len();
    File::options().write(true).open(&path).unwrap().set_len(len - 1).unwrap();
    assert_eq!(read(&path).unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
    write(&path, &[]);
    File::options().append(true).open(&path).unwrap().write_all(&[0]).unwrap();
    assert_eq!(read(&path).unwrap_err().to_string(), "offchain storage has trailing bytes",);
}

#[test]
fn offchain_rpc_refuses_another_numeric_filename_without_creating_a_store() {
    let data = shukuzo_test_utils::directory::scratch();
    let directory = data.path().join("offchain");
    fs::create_dir(&directory).unwrap();
    let path = directory.join("2");
    let bytes = [2, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, b'k', b'v'];
    fs::write(&path, bytes).unwrap();
    let Err(error) = module(data.path(), shukuzo_store::sync::testing::observed) else {
        panic!("offchain RPC opened the wrong store version");
    };
    assert_eq!(
        error.to_string(),
        format!(
            "cannot read offchain storage {}: offchain storage version must be 1",
            path.display()
        )
    );
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert!(!directory.join("1").exists());
    assert!(!directory.join("1.next").exists());
}

#[tokio::test]
async fn offchain_storage_accepts_stock_named_and_positional_parameters() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut local = module(directory.path(), shukuzo_store::sync::issue).unwrap();
    let mut stock = sc_rpc::offchain::Offchain::new(InMemOffchainStorage::default()).into_rpc();
    let _ = local.extensions_mut().insert(DenyUnsafe::No);
    let _ = stock.extensions_mut().insert(DenyUnsafe::No);

    for (set, key) in [
        (json!(["PERSISTENT", "0x61", "0x62"]), json!(["PERSISTENT", "0x61"])),
        (
            json!({"value":"0x62", "key":"0x61", "kind":"PERSISTENT"}),
            json!({"key":"0x61", "kind":"PERSISTENT"}),
        ),
        (json!(["PERSISTENT", "0x61", "0x62", 7]), json!(["PERSISTENT", "0x61", 7])),
    ] {
        for (method, params, result) in [
            ("offchain_localStorageSet", set, Value::Null),
            ("offchain_localStorageGet", key.clone(), json!("0x62")),
            ("offchain_localStorageClear", key.clone(), Value::Null),
            ("offchain_localStorageGet", key, Value::Null),
        ] {
            let request = json!({
                "jsonrpc":"2.0", "id":1, "method":method, "params":params
            })
            .to_string();
            let expected = json!({"jsonrpc":"2.0", "id":1, "result":result});
            let stock = stock.raw_json_request(&request, 1).await.unwrap().0;
            let actual = local.raw_json_request(&request, 1).await.unwrap().0;
            assert_eq!(serde_json::from_str::<Value>(&stock).unwrap(), expected, "{request}");
            assert_eq!(serde_json::from_str::<Value>(&actual).unwrap(), expected, "{request}");
        }
    }
}
