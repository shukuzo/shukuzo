use crate::archive::{
    BODY, BODY_INDEX, COLUMN_COUNT, COLUMNS, HEADER, JUSTIFICATIONS, ReadError, STATE, TRANSACTION,
    reason,
};
use parity_db::{CompressionType, Db, Options};
use rustix::fs::{FlockOperation, Mode, OFlags, flock, openat};
use std::borrow::Cow;
use std::ffi::OsString;
use std::fs;
use std::fs::File;
use std::io::{self, BufRead as _, BufReader, Read as _};
use std::os::fd::OwnedFd;
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::Path;

/// Largest metadata file accepted, in bytes.
const MAX_METADATA: u64 = 1 << 20;

/// The file parity-db locks in the directory it opens.
const LOCK: &str = "lock";
const SALT_HEX_LENGTH: usize = 64;
const METADATA_VERSION: u32 = 8;

/// Opens a `ParityDB` source in place, through links to its files in the empty `secondary`, and
/// returns the source's lock to hold while the database is open.
///
/// parity-db takes the `lock` of the directory it opens and replays any log it finds there. Opening
/// `secondary`, it locks a file of its own, so the source's lock is held without a break from before
/// the source is inspected: no writer can leave a log between the two. With no log files, which are
/// refused, the read-only open changes no byte of the source. parity-db opens a database's files for
/// writing even to read them, so a source this process may not write is copied into `secondary`
/// under the lock instead, which the copy then no longer needs.
pub(crate) fn open(path: &Path, secondary: &Path) -> Result<(Db, Option<File>), ReadError> {
    // reason: a running writer is refused before its half-written files are inspected.
    let exclusion = lock(path)?;
    let files = check(path)?;
    let held = if writable(path, &files)? {
        link(path, secondary, &files)?;
        Some(exclusion)
    } else {
        copy(path, secondary, &files)?;
        drop(exclusion);
        None
    };
    Ok((Db::open_read_only(&options(secondary))?, held))
}

/// Links each of `files` but the lock into `secondary`.
fn link(path: &Path, secondary: &Path, files: &[(OsString, u64)]) -> Result<(), ReadError> {
    for (name, _) in files.iter().filter(|(name, _)| name != LOCK) {
        symlink(path.join(name), secondary.join(name))?;
    }
    Ok(())
}

/// The exclusive lock parity-db's writers take, held until the file drops; the source's `lock`
/// must exist, as parity-db would otherwise create it.
pub(crate) fn lock(path: &Path) -> Result<File, ReadError> {
    let directory = File::open(path)?;
    // reason: a network filesystem locks only a file open for writing, and a read-only source
    // opens only for reading.
    let file = match open_lock(&directory, OFlags::RDWR) {
        Err(error) if unwritable(&error) => open_lock(&directory, OFlags::RDONLY),
        opened => opened,
    };
    let file = File::from(file.map_err(excluded)?);
    if !file.metadata()?.is_file() {
        return Err(excluded(io::Error::other("source lock is not a regular file")));
    }
    if let Err(source) = flock(&file, FlockOperation::NonBlockingLockExclusive) {
        return Err(excluded(io::Error::from(source)));
    }
    Ok(file)
}

fn open_lock(directory: &File, access: OFlags) -> Result<OwnedFd, io::Error> {
    let flags = access | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    Ok(openat(directory, LOCK, flags, Mode::empty())?)
}

/// A refusal to exclude the source's writers.
fn excluded(source: io::Error) -> ReadError {
    ReadError::from(parity_db::Error::Locked(source))
}

fn unwritable(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem)
}

fn writable(path: &Path, files: &[(OsString, u64)]) -> Result<bool, ReadError> {
    for (name, _) in files.iter().filter(|(name, _)| name != LOCK) {
        match File::options().write(true).open(path.join(name)) {
            Ok(_) => {}
            Err(error) if unwritable(&error) => return Ok(false),
            Err(error) => return Err(ReadError::from(error)),
        }
    }
    Ok(true)
}

/// Copies `files` into `secondary`, refusing a file whose length differs from the one `check`
/// read. The platform copy clones on copy-on-write filesystems.
pub(crate) fn copy(
    path: &Path,
    secondary: &Path,
    files: &[(OsString, u64)],
) -> Result<(), ReadError> {
    for (name, length) in files {
        let target = secondary.join(name);
        if fs::copy(path.join(name), &target)? != *length {
            return Err(ReadError::unsupported(reason::CHANGED));
        }
        // reason: the copy keeps the source mode, and parity-db opens files writable even read-only.
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

/// Refuses a source parity-db would not read as it is, or would change, and returns its files'
/// names and lengths.
fn check(path: &Path) -> Result<Vec<(OsString, u64)>, ReadError> {
    let mut files = Vec::new();
    let mut indexes = [false; COLUMNS.len()];
    let mut described = false;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let metadata = fs::symlink_metadata(entry.path())?;
        if !metadata.is_file() {
            return Err(ReadError::Unsupported(Cow::Owned(format!(
                "archive source contains a non-regular file: {}",
                entry.path().display()
            ))));
        }
        let name = entry.file_name();
        described |= name == "metadata";
        let text = name.to_str().ok_or(ReadError::unsupported(reason::INDEX))?;
        if text.starts_with("log") {
            return Err(ReadError::unsupported(reason::RECOVERY));
        }
        if let Some(index) = text.strip_prefix("index_") {
            check_index(&mut indexes, text, index, metadata.len())?;
        }
        if let Some(table) = text.strip_prefix("table_") {
            check_table(&entry.path(), text, table, metadata.len())?;
        }
        files.push((name, metadata.len()));
    }
    if !described {
        return Err(ReadError::unsupported(reason::METADATA));
    }
    check_metadata(path)?;
    Ok(files)
}

fn check_index(
    seen: &mut [bool; COLUMNS.len()],
    name: &str,
    index: &str,
    length: u64,
) -> Result<(), ReadError> {
    let refused = ReadError::unsupported(reason::INDEX);
    let Some((column, bits)) = index.split_once('_') else { return Err(refused) };
    let (Ok(column), Ok(bits)) = (column.parse::<usize>(), bits.parse::<u32>()) else {
        return Err(refused);
    };
    if !(16..64).contains(&bits) || name != format!("index_{column:02}_{bits}") {
        return Err(refused);
    }
    let Some(seen) = seen.get_mut(column) else { return Err(refused) };
    if *seen {
        return Err(ReadError::Unsupported(Cow::Owned(format!(
            "archive column {column} has multiple indexes and requires a clean shutdown"
        ))));
    }
    *seen = true;
    let bytes = 1_u64
        .checked_shl(bits)
        .and_then(|rows| rows.checked_mul(512))
        .and_then(|bytes| bytes.checked_add(16 * 1024));
    if bytes != Some(length) {
        return Err(refused);
    }
    Ok(())
}

fn check_table(path: &Path, name: &str, table: &str, length: u64) -> Result<(), ReadError> {
    let refused = ReadError::unsupported(reason::TABLE);
    let Some((column, tier)) = table.split_once('_') else { return Err(refused) };
    let (Ok(column), Ok(tier)) = (column.parse::<usize>(), u8::from_str_radix(tier, 16)) else {
        return Err(refused);
    };
    if column >= COLUMNS.len() || name != format!("table_{column:02}_{tier:02x}") {
        return Err(refused);
    }
    // reason: parity-db grows an empty table when it opens it.
    if length == 0 {
        return Err(ReadError::Unsupported(Cow::Owned(format!(
            "archive value table is empty: {}",
            path.display()
        ))));
    }
    Ok(())
}

fn check_metadata(path: &Path) -> Result<(), ReadError> {
    let mut source = BufReader::new(File::open(path.join("metadata"))?.take(MAX_METADATA + 1));
    let mut bytes = Vec::new();
    // Bound: each pass consumes the bytes it copies, and `take` ends the source after the limit.
    loop {
        let block = source.fill_buf()?;
        if block.is_empty() {
            break;
        }
        bytes
            .try_reserve(block.len())
            .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
        bytes.extend_from_slice(block);
        let copied = block.len();
        source.consume(copied);
    }
    if source.get_ref().limit() == 0 {
        return Err(ReadError::unsupported(reason::METADATA));
    }
    let Ok(text) = core::str::from_utf8(&bytes) else {
        return Err(ReadError::unsupported(reason::METADATA));
    };
    // The pinned public metadata parser copies the decoded salt into [u8; 32].
    if text
        .lines()
        .filter_map(|line| line.strip_prefix("salt="))
        .any(|salt| salt.len() != SALT_HEX_LENGTH)
    {
        return Err(ReadError::unsupported(reason::METADATA));
    }
    if options(path).load_and_validate_metadata(false)?.version != METADATA_VERSION {
        return Err(ReadError::unsupported(reason::VERSION));
    }
    Ok(())
}

/// sc-client-db's full-node options (`substrate/client/db/src/parity_db.rs:43-71`), which the
/// source's metadata must equal.
pub(crate) fn options(path: &Path) -> Options {
    let mut options = Options::with_columns(path, COLUMN_COUNT);
    options.stats = false;
    for column in [STATE, HEADER, BODY, BODY_INDEX, TRANSACTION, JUSTIFICATIONS] {
        let column = options.columns.get_mut(usize::from(column));
        column.expect("the options hold every column").compression = CompressionType::Lz4;
    }
    for column in [STATE, TRANSACTION] {
        let column = options.columns.get_mut(usize::from(column));
        let column = column.expect("the options hold every column");
        column.ref_counted = true;
        column.preimage = true;
        column.uniform = true;
    }
    options
}
