//! The owner of database commits and file synchronization: one transaction per finalization, a
//! flushed prefix always recoverable, and a failed synchronization aborting the process.

use core::panic::Location;
use std::path::Path;
use std::{fs, io};

/// Commits one database transaction and flushes it, which also saves redb's allocator state for
/// crash recovery.
pub(crate) fn commit(
    mut write: redb::WriteTransaction,
    writes: &crate::metrics::Writes,
) -> Result<(), crate::StoreError> {
    let _timer_guard = writes.flush.start_timer();
    write.set_durability(redb::Durability::Immediate).map_err(redb::Error::from)?;
    // redb 4.2.0 transactions.rs:1661-1663: quick repair enables two-phase commit.
    write.set_quick_repair(true);
    write.commit()?;
    writes.flushed.inc();
    Ok(())
}

/// Commits one database transaction without flushing it; a later flushed commit makes it durable.
pub(crate) fn commit_unflushed(
    mut write: redb::WriteTransaction,
    writes: &crate::metrics::Writes,
) -> Result<(), crate::StoreError> {
    write.set_durability(redb::Durability::None).map_err(redb::Error::from)?;
    write.set_quick_repair(false);
    write.commit()?;
    writes.unflushed.inc();
    Ok(())
}

/// One synchronization a store or a node file asks for.
#[derive(Debug, Clone, Copy)]
pub struct Synchronization<'file> {
    /// The file or directory to synchronize.
    pub file: &'file fs::File,
    /// The path the caller names the file by, which a failed synchronization names.
    pub path: &'file Path,
    /// What the synchronization makes durable.
    pub extent: Extent,
    /// The code that asked for the synchronization.
    pub site: &'static Location<'static>,
}

/// What a synchronization makes durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Extent {
    /// The data and metadata of a file, or the names in a directory.
    All,
    /// The data of an appended file and the length that reads it back, whose other metadata no
    /// reader needs.
    Data,
}

/// How a store and the node's files are made durable: `issue` where the node opens them; a test
/// that models stable storage passes a function that records each synchronization instead.
pub type Synchronize = fn(&Synchronization<'_>) -> io::Result<()>;

/// Issues the system call that makes `synchronization` durable.
///
/// # Errors
///
/// Returns the error of the system call.
pub fn issue(synchronization: &Synchronization<'_>) -> io::Result<()> {
    match synchronization.extent {
        Extent::All => synchronization.file.sync_all(),
        Extent::Data => synchronization.file.sync_data(),
    }
}

/// Synchronizes `file`, opened at `path`, to stable storage through `sync`.
///
/// A failed synchronization ends the process: the kernel may already have discarded the unsynchronized pages, so no retry can prove
/// them, and the next open restores the last flushed transaction as after any crash.
#[track_caller]
pub fn file(sync: Synchronize, file: &fs::File, path: &Path) {
    let site = Location::caller();
    synchronized(sync(&Synchronization { file, path, extent: Extent::All, site }), path);
}

/// Synchronizes the data of `file`, opened at `path`, and the length that reads it back, as
/// `file` does; for an appended file, whose other metadata no reader needs.
#[track_caller]
pub(crate) fn data(sync: Synchronize, file: &fs::File, path: &Path) {
    let site = Location::caller();
    synchronized(sync(&Synchronization { file, path, extent: Extent::Data, site }), path);
}

fn synchronized(result: io::Result<()>, path: &Path) {
    if let Err(error) = result {
        ended(format_args!("cannot synchronize {}: {error}", path.display()));
    }
}

/// Ends the process after a failed synchronization: one Error line naming the path and the
/// cause, then an abort, which runs no exit handler or destructor and lets no other thread
/// continue, so nothing in this process records a reference to the unproven bytes.
#[expect(
    clippy::disallowed_methods,
    reason = "a failed synchronization leaves no state to return to, so the process aborts"
)]
fn ended(message: core::fmt::Arguments<'_>) -> ! {
    log::error!("{message}");
    std::process::abort()
}

/// Synchronizes the names in `path`. A directory that cannot be opened cannot be synchronized,
/// so its names are unproven as after a failed synchronization.
#[track_caller]
pub fn directory(sync: Synchronize, path: &Path) {
    match fs::File::open(path) {
        Ok(directory) => file(sync, &directory, path),
        Err(error) => {
            ended(format_args!("cannot open {} to synchronize it: {error}", path.display()))
        }
    }
}

#[cfg(any(test, feature = "testing"))]
pub mod testing;
#[cfg(test)]
mod tests;
