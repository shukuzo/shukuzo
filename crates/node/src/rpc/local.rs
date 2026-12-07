use crate::rpc::{RpcError, parameters};
use jsonrpsee::types::{ErrorCode, ErrorObjectOwned};
use jsonrpsee::{Extensions, RpcModule};
use parking_lot::{Mutex, MutexGuard};
use serde::Deserialize;
use shukuzo_store::sync::Effects;
use sp_core::Bytes;
use sp_core::offchain::storage::InMemOffchainStorage;
use sp_core::offchain::{OffchainStorage, STORAGE_PREFIX, StorageKind};
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

// reason: local administration must bound both the replacement file and its decoded records.
const RECORDS: usize = 4096;
const WORD_BYTES: usize = size_of::<u32>();
const KEY_BYTES: usize = 4 * 1024;
const VALUE_BYTES: usize = 1024 * 1024;
const BYTES: usize = 16 * VALUE_BYTES;
const FILE_BYTES: usize = 8 + RECORDS * 8 + BYTES;

/// Reasons a local offchain storage method fails.
#[derive(Debug)]
pub(crate) enum LocalError {
    /// Another local operation holds the offchain storage.
    Busy,
    /// An offchain storage key is longer than `limit` bytes.
    KeyTooLong { limit: usize },
    /// The SDK's offchain API refused the method.
    Offchain(sc_rpc_api::offchain::error::Error),
    /// The offchain storage's file in `directory` could not be replaced.
    Persist { directory: PathBuf, source: io::Error },
    /// The offchain storage would exceed `limit` record bytes.
    TooManyBytes { limit: usize },
    /// The offchain storage would hold more than `limit` records.
    TooManyRecords { limit: usize },
    /// An offchain storage value is longer than `limit` bytes.
    ValueTooLong { limit: usize },
}

impl From<LocalError> for ErrorObjectOwned {
    fn from(failure: LocalError) -> Self {
        match failure {
            LocalError::Busy => Self::owned(
                ErrorCode::ServerIsBusy.code(),
                "offchain storage is processing another local operation; retry the request",
                None::<()>,
            ),
            LocalError::KeyTooLong { limit } => Self::owned(
                -32000,
                format!("offchain storage key exceeds {limit} bytes"),
                None::<()>,
            ),
            LocalError::Offchain(source) => Self::from(source),
            LocalError::Persist { directory, source } => Self::owned(
                ErrorCode::InternalError.code(),
                format!("cannot persist offchain storage {}: {source}", directory.display()),
                None::<()>,
            ),
            LocalError::TooManyBytes { limit } => Self::owned(
                -32000,
                format!("offchain storage exceeds {limit} record bytes"),
                None::<()>,
            ),
            LocalError::TooManyRecords { limit } => {
                Self::owned(-32000, format!("offchain storage exceeds {limit} records"), None::<()>)
            }
            LocalError::ValueTooLong { limit } => Self::owned(
                -32000,
                format!("offchain storage value exceeds {limit} bytes"),
                None::<()>,
            ),
        }
    }
}

impl From<sc_rpc_api::offchain::error::Error> for LocalError {
    fn from(source: sc_rpc_api::offchain::error::Error) -> Self {
        Self::Offchain(source)
    }
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct KeyParams {
    kind: StorageKind,
    key: Bytes,
}

#[derive(Deserialize)]
#[serde(rename = "ParamsObject")]
struct SetParams {
    kind: StorageKind,
    key: Bytes,
    value: Bytes,
}

pub(crate) fn module(data: &Path, effects: Effects) -> Result<RpcModule<()>, io::Error> {
    let mut module = RpcModule::new(open(data, effects)?);
    let _ = module
        .register_blocking_method("offchain_localStorageGet", |params, local, ext| {
            let KeyParams { kind, key } = parameters(&params, |sequence| {
                Ok(KeyParams {
                    kind: sequence.next().map_err(Box::new)?,
                    key: sequence.next().map_err(Box::new)?,
                })
            })?;
            Ok::<_, RpcError>(fetch_local_storage(&local, &ext, kind, key)?)
        })
        .map_err(io::Error::other)?;
    let _ = module
        .register_blocking_method("offchain_localStorageSet", |params, local, ext| {
            let SetParams { kind, key, value } = parameters(&params, |sequence| {
                Ok(SetParams {
                    kind: sequence.next().map_err(Box::new)?,
                    key: sequence.next().map_err(Box::new)?,
                    value: sequence.next().map_err(Box::new)?,
                })
            })?;
            Ok::<_, RpcError>(store_local_storage(&local, &ext, kind, key, value)?)
        })
        .map_err(io::Error::other)?;
    let _ = module
        .register_blocking_method("offchain_localStorageClear", |params, local, ext| {
            let KeyParams { kind, key } = parameters(&params, |sequence| {
                Ok(KeyParams {
                    kind: sequence.next().map_err(Box::new)?,
                    key: sequence.next().map_err(Box::new)?,
                })
            })?;
            Ok::<_, RpcError>(clear_local_storage(&local, &ext, kind, key)?)
        })
        .map_err(io::Error::other)?;
    Ok(module.remove_context())
}

/// One admitted operation owns the records through its `FILE_BYTES` replacement and syncs.
/// Concurrent calls are refused rather than waiting for disk I/O on additional workers.
struct Local {
    directory: PathBuf,
    /// How the storage file is made durable: the store's effects.
    effects: Effects,
    records: Mutex<InMemOffchainStorage>,
}

fn open(data: &Path, effects: Effects) -> Result<Arc<Local>, io::Error> {
    let directory = data.join("offchain");
    check_names(&directory)?;
    let path = directory.join("1");
    let storage = read(&path).map_err(|error| read_error(&path, &error))?;
    fs::create_dir_all(&directory)?;
    // reason: a preceding start may have died before making this directory's name durable.
    shukuzo_store::sync::directory(effects, data);
    match fs::remove_file(directory.join("1.next")) {
        Ok(()) => shukuzo_store::sync::directory(effects, &directory),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    Ok(Arc::new(Local { directory, effects, records: Mutex::new(storage) }))
}

/// An alternate numeric name identifies another version even if the current file is absent.
fn check_names(directory: &Path) -> Result<(), io::Error> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(read_error(directory, &error)),
    };
    for entry in entries {
        let entry = entry.map_err(|error| read_error(directory, &error))?;
        let name = entry.file_name();
        if name != "1" && name.as_encoded_bytes().iter().all(u8::is_ascii_digit) {
            return Err(read_error(&entry.path(), &invalid("offchain storage version must be 1")));
        }
    }
    Ok(())
}

fn read_error(path: &Path, error: &io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("cannot read offchain storage {}: {error}", path.display()),
    )
}

#[derive(Clone)]
struct Storage {
    local: Arc<Local>,
    result: Arc<Mutex<Result<(), LocalError>>>,
}

fn storage(local: &Arc<Local>) -> Storage {
    Storage { local: Arc::clone(local), result: Arc::new(Mutex::new(Ok(()))) }
}

fn fetch_local_storage(
    local: &Arc<Local>,
    ext: &Extensions,
    kind: StorageKind,
    key: Bytes,
) -> Result<Option<Bytes>, LocalError> {
    let storage = storage(local);
    let sdk = sc_rpc::offchain::Offchain::new(storage.clone());
    let value = sc_rpc_api::offchain::OffchainApiServer::get_local_storage(&sdk, ext, kind, key)?;
    storage.result()?;
    Ok(value)
}

fn store_local_storage(
    local: &Arc<Local>,
    ext: &Extensions,
    kind: StorageKind,
    key: Bytes,
    value: Bytes,
) -> Result<(), LocalError> {
    let storage = storage(local);
    let sdk = sc_rpc::offchain::Offchain::new(storage.clone());
    sc_rpc_api::offchain::OffchainApiServer::set_local_storage(&sdk, ext, kind, key, value)?;
    storage.result()
}

fn clear_local_storage(
    local: &Arc<Local>,
    ext: &Extensions,
    kind: StorageKind,
    key: Bytes,
) -> Result<(), LocalError> {
    let storage = storage(local);
    let sdk = sc_rpc::offchain::Offchain::new(storage.clone());
    sc_rpc_api::offchain::OffchainApiServer::clear_local_storage(&sdk, ext, kind, key)?;
    storage.result()
}

impl Local {
    fn persist(
        &self,
        storage: &mut InMemOffchainStorage,
        prefix: &[u8],
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<bool, LocalError> {
        if key.len() > KEY_BYTES {
            return Err(LocalError::KeyTooLong { limit: KEY_BYTES });
        }
        if let Some(value) = value
            && value.len() > VALUE_BYTES
        {
            return Err(LocalError::ValueTooLong { limit: VALUE_BYTES });
        }
        let full_key = [prefix, key].concat();
        let old = storage.iter().find(|(stored, _)| **stored == full_key);
        if old.is_none() && value.is_none() {
            return Ok(false);
        }
        let count =
            storage.iter().count() - usize::from(old.is_some()) + usize::from(value.is_some());
        if count > RECORDS {
            return Err(LocalError::TooManyRecords { limit: RECORDS });
        }
        let bytes = storage
            .iter()
            .map(|(stored, row)| stored.len() - STORAGE_PREFIX.len() + row.len())
            .sum::<usize>();
        let removed = match old {
            Some((_, stored)) => key.len() + stored.len(),
            None => 0,
        };
        let added = match value {
            Some(value) => key.len() + value.len(),
            None => 0,
        };
        if bytes - removed + added > BYTES {
            return Err(LocalError::TooManyBytes { limit: BYTES });
        }
        let mut rows = Vec::with_capacity(count);
        for (stored, row) in storage.iter() {
            if stored != &full_key {
                rows.push((stored.as_slice(), row.as_slice()));
            }
        }
        if let Some(value) = value {
            rows.push((full_key.as_slice(), value));
        }
        rows.sort_unstable_by(|left, right| left.0.cmp(right.0));
        self.write(&rows)
            .map_err(|source| LocalError::Persist { directory: self.directory.clone(), source })?;
        match value {
            Some(value) => storage.set(prefix, key, value),
            None => storage.remove(prefix, key),
        }
        Ok(true)
    }

    fn write(&self, rows: &[(&[u8], &[u8])]) -> Result<(), io::Error> {
        let temporary =
            tempfile::Builder::new().prefix("1.next").rand_bytes(0).tempfile_in(&self.directory)?;
        {
            let mut output = BufWriter::new(temporary.as_file());
            output.write_all(&1_u32.to_le_bytes())?;
            output.write_all(&encoded(rows.len())?)?;
            for (key, value) in rows {
                let key = key
                    .strip_prefix(STORAGE_PREFIX)
                    .expect("only the SDK's persistent RPC prefix enters this storage");
                output.write_all(&encoded(key.len())?)?;
                output.write_all(&encoded(value.len())?)?;
                output.write_all(key)?;
                output.write_all(value)?;
            }
            output.flush()?;
        }
        shukuzo_store::sync::file(self.effects, temporary.as_file(), temporary.path());
        let _ = temporary.persist(self.directory.join("1")).map_err(|error| error.error)?;
        shukuzo_store::sync::directory(self.effects, &self.directory);
        Ok(())
    }
}

impl Storage {
    fn records(&self) -> Result<MutexGuard<'_, InMemOffchainStorage>, LocalError> {
        let Some(records) = self.local.records.try_lock() else { return Err(LocalError::Busy) };
        Ok(records)
    }

    fn record(&self, result: Result<bool, LocalError>) -> bool {
        match result {
            Ok(changed) => changed,
            Err(error) => {
                *self.result.lock() = Err(error);
                false
            }
        }
    }

    fn result(&self) -> Result<(), LocalError> {
        core::mem::replace(&mut *self.result.lock(), Ok(()))
    }
}

impl OffchainStorage for Storage {
    fn set(&mut self, prefix: &[u8], key: &[u8], value: &[u8]) {
        let _ = self
            .record(self.records().and_then(|mut records| {
                self.local.persist(&mut records, prefix, key, Some(value))
            }));
    }

    fn remove(&mut self, prefix: &[u8], key: &[u8]) {
        let _ = self.record(
            self.records()
                .and_then(|mut records| self.local.persist(&mut records, prefix, key, None)),
        );
    }

    fn get(&self, prefix: &[u8], key: &[u8]) -> Option<Vec<u8>> {
        match self.records() {
            Ok(records) => records.get(prefix, key),
            Err(error) => {
                let _ = self.record(Err(error));
                None
            }
        }
    }

    fn compare_and_set(
        &mut self,
        prefix: &[u8],
        key: &[u8],
        old_value: Option<&[u8]>,
        new_value: &[u8],
    ) -> bool {
        let result = match self.records() {
            Ok(mut records) => {
                if records.get(prefix, key).as_deref() == old_value {
                    self.local.persist(&mut records, prefix, key, Some(new_value))
                } else {
                    Ok(false)
                }
            }
            Err(error) => Err(error),
        };
        self.record(result)
    }
}

fn read(path: &Path) -> Result<InMemOffchainStorage, io::Error> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(InMemOffchainStorage::default());
        }
        Err(error) => return Err(error),
    };
    let Ok(size) = usize::try_from(file.metadata()?.len()) else {
        return Err(invalid("offchain storage exceeds its encoded byte limit"));
    };
    if size > FILE_BYTES {
        return Err(invalid("offchain storage exceeds its encoded byte limit"));
    }
    let mut input = BufReader::new(file);
    if number(&mut input)? != 1 {
        return Err(invalid("offchain storage version must be 1"));
    }
    let Ok(count) = usize::try_from(number(&mut input)?) else {
        return Err(invalid(&format!("offchain storage exceeds {RECORDS} records")));
    };
    if count > RECORDS {
        return Err(invalid(&format!("offchain storage exceeds {RECORDS} records")));
    }
    let mut storage = InMemOffchainStorage::default();
    let mut previous: Option<Vec<u8>> = None;
    let mut bytes = 0;
    for _ in 0..count {
        let Ok(key_len) = usize::try_from(number(&mut input)?) else {
            return Err(invalid(&format!("offchain storage key exceeds {KEY_BYTES} bytes")));
        };
        let Ok(value_len) = usize::try_from(number(&mut input)?) else {
            return Err(invalid(&format!("offchain storage value exceeds {VALUE_BYTES} bytes")));
        };
        if key_len > KEY_BYTES {
            return Err(invalid(&format!("offchain storage key exceeds {KEY_BYTES} bytes")));
        }
        if value_len > VALUE_BYTES {
            return Err(invalid(&format!("offchain storage value exceeds {VALUE_BYTES} bytes")));
        }
        bytes += key_len + value_len;
        if bytes > BYTES {
            return Err(invalid(&format!("offchain storage exceeds {BYTES} record bytes")));
        }
        let mut key = vec![0; key_len];
        input.read_exact(&mut key)?;
        if let Some(previous) = &previous
            && previous >= &key
        {
            return Err(invalid("offchain storage keys must be strictly increasing"));
        }
        let mut value = vec![0; value_len];
        input.read_exact(&mut value)?;
        storage.set(STORAGE_PREFIX, &key, &value);
        previous = Some(key);
    }
    let mut trailing = [0];
    if input.read(&mut trailing)? != 0 {
        return Err(invalid("offchain storage has trailing bytes"));
    }
    Ok(storage)
}

fn encoded(length: usize) -> Result<[u8; WORD_BYTES], io::Error> {
    let Ok(length) = u32::try_from(length) else {
        return Err(invalid("offchain storage length exceeds 32 bits"));
    };
    Ok(length.to_le_bytes())
}

fn number(input: &mut BufReader<File>) -> Result<u32, io::Error> {
    let mut bytes = [0; WORD_BYTES];
    input.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, String::from(message))
}

#[cfg(test)]
mod tests;
