//! Direct file writes of bytes a counted store operation produced. Database transactions and
//! file encoding remain outside this file-writing floor.

use std::collections::BTreeSet;
use std::fs;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};

const MAX_PRODUCED_LEN: u64 = 1 << 30;

/// The history file names in the store root.
pub fn names(directory: &Path) -> BTreeSet<PathBuf> {
    let mut names = BTreeSet::new();
    for entry in fs::read_dir(directory).expect("the store directory is readable") {
        let name = entry.expect("a directory entry is readable").file_name();
        assert_ne!(name, "nodes");
        if name.as_encoded_bytes().len() == 64 {
            let _ = names.insert(PathBuf::from(name));
        }
    }
    names
}

/// The names and contents of files added since `before`.
pub fn produced(directory: &Path, before: &BTreeSet<PathBuf>) -> Vec<(PathBuf, Vec<u8>)> {
    names(directory)
        .difference(before)
        .map(|name| {
            let mut bytes = Vec::new();
            let _ = fs::File::open(directory.join(name))
                .expect("a produced file is openable")
                .take(MAX_PRODUCED_LEN)
                .read_to_end(&mut bytes)
                .expect("a produced file is readable");
            (name.clone(), bytes)
        })
        .collect()
}

/// Writes `files` with the same synchronization as the store.
pub fn write(directory: &Path, files: &[(PathBuf, Vec<u8>)]) {
    let pending = directory.join("pending");
    for (name, bytes) in files {
        let (mut output, temporary) = tempfile::NamedTempFile::new_in(&pending)
            .expect("a temporary file is created")
            .into_parts();
        output.write_all(bytes).expect("the temporary file is written");
        crate::sync::file(crate::sync::issue, &output, &temporary);
        drop(output);
        temporary.persist(directory.join(name)).expect("the temporary file is persisted");
    }
    crate::sync::directory(crate::sync::issue, directory);
}
