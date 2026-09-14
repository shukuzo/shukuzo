use std::fs;
use std::path::{Path, PathBuf};

/// A test's scratch directory in the platform's temporary directory, removed when dropped.
pub struct Scratch(tempfile::TempDir);

impl Scratch {
    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

/// The build directory of the running test binary, which libtest runs from its deps directory,
/// and the binary's file name.
pub fn build() -> (PathBuf, PathBuf) {
    let binary = std::env::current_exe().expect("test binary path");
    let root = binary
        .parent()
        .and_then(Path::parent)
        .expect("test binary in a build directory")
        .to_owned();
    (root, binary.file_name().expect("test binary name").into())
}

/// A new scratch directory of the running test, named after it; a pool thread a test names after
/// itself may add a `/`, which a file name cannot hold.
pub fn scratch() -> Scratch {
    let thread = std::thread::current();
    let test = thread.name().expect("libtest names each test thread");
    Scratch(
        tempfile::Builder::new()
            .prefix(&format!("shukuzo-{}-", test.replace("::", "-").replace('/', "-")))
            .tempdir()
            .expect("create scratch"),
    )
}

/// Copies the directory tree `from` to the new directory `to`, as a test's image of a small store
/// it built.
pub fn copy(from: &Path, to: &Path) {
    fs::create_dir(to).expect("create copy");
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
