use std::collections::BTreeMap;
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

/// The directory holding the running test binary. For a doctest, rustdoc creates the directory
/// and removes it after the test.
pub fn build() -> PathBuf {
    let binary = std::env::current_exe().expect("test binary path");
    binary.parent().expect("test binary in a build directory").to_owned()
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

/// The relative names of every directory and file of a tree, with the contents of each file.
pub struct Image(BTreeMap<PathBuf, Option<Vec<u8>>>);

impl Image {
    pub fn of(root: &Path) -> Self {
        let mut image = BTreeMap::new();
        let mut directories = vec![root.to_path_buf()];
        while let Some(directory) = directories.pop() {
            for entry in fs::read_dir(directory).expect("read imaged directory") {
                let path = entry.expect("imaged entry").path();
                let relative = path.strip_prefix(root).expect("entry of the tree").to_path_buf();
                let contents = if path.is_dir() {
                    directories.push(path);
                    None
                } else {
                    Some(fs::read(path).expect("read imaged file"))
                };
                let _ = image.insert(relative, contents);
            }
        }
        Self(image)
    }

    /// The tree at `root` has the same names and contents.
    #[track_caller]
    pub fn assert_unchanged(&self, root: &Path) {
        let Self(after) = Self::of(root);
        assert_eq!(after.keys().collect::<Vec<_>>(), self.0.keys().collect::<Vec<_>>());
        for (path, contents) in &self.0 {
            assert!(&after[path] == contents, "{}", path.display());
        }
    }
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
