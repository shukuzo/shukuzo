use std::fs;
use std::path::{Path, PathBuf};

#[cfg(any(target_os = "linux", target_os = "macos"))]
use nix::sys::stat::Mode;

/// A test's scratch directory in the platform's temporary directory, removed when dropped.
pub struct Scratch {
    #[expect(dead_code, reason = "dropping the temporary directory removes the scratch files")]
    directory: tempfile::TempDir,
    /// The directory's canonical path, as a store names its own directory, so a path a test
    /// joins to it names a file as the store does; macOS reaches its temporary directory
    /// through the link `/var`.
    path: PathBuf,
}

impl Scratch {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// The directory in the build that holds the running test binary, and the binary's file name. A
/// doctest's binary sits in a directory rustdoc makes for it and removes after it.
pub fn build() -> (PathBuf, PathBuf) {
    let binary = std::env::current_exe().expect("test binary path");
    let root = binary.parent().expect("test binary in a build directory").to_owned();
    (root, binary.file_name().expect("test binary name").into())
}

/// A new scratch directory of the running test, named after it; a pool thread a test names after
/// itself may add a `/`, which a file name cannot hold.
pub fn scratch() -> Scratch {
    let thread = std::thread::current();
    let test = thread.name().expect("libtest names each test thread");
    let directory = tempfile::Builder::new()
        .prefix(&format!("shukuzo-{}-", test.replace("::", "-").replace('/', "-")))
        .tempdir()
        .expect("create scratch");
    let path = fs::canonicalize(directory.path()).expect("the scratch directory exists");
    Scratch { directory, path }
}

/// Makes a FIFO at `path` that only its owner reads and writes.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn fifo(path: &Path) {
    nix::unistd::mkfifo(path, Mode::S_IRUSR | Mode::S_IWUSR).expect("make FIFO");
}

/// Copies the directory tree `from` to the new directory `to`, as a test's image of a small store
/// it built.
pub fn copy(from: &Path, to: &Path) {
    fs::create_dir(to).expect("create copy");
    copy_contents(from, to);
}

/// Copies the contents of `from` into an existing empty directory `to`.
pub fn copy_contents(from: &Path, to: &Path) {
    for entry in fs::read_dir(from).expect("read copied directory") {
        let entry = entry.expect("copied entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("copied entry type").is_dir() {
            copy(&entry.path(), &target);
        } else {
            let _ = fs::copy(entry.path(), &target).expect("copy file");
        }
    }
}
