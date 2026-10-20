//! Direct file writes of bytes a counted store operation produced. Database transactions and
//! file encoding remain outside this file-writing floor.

use std::collections::BTreeSet;
use std::fs;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};

const MAX_PRODUCED_LEN: u64 = 1 << 30;

pub(crate) fn names(directory: &Path) -> BTreeSet<PathBuf> {
    let mut names = BTreeSet::new();
    for entry in fs::read_dir(directory).expect("the store directory is readable") {
        let entry = entry.expect("a directory entry is readable");
        if entry.file_name().as_encoded_bytes().len() == 64 {
            let _ = names.insert(PathBuf::from(entry.file_name()));
        }
    }
    for entry in fs::read_dir(directory.join("nodes")).expect("the nodes directory is readable") {
        let _ = names
            .insert(Path::new("nodes").join(entry.expect("a nodes entry is readable").file_name()));
    }
    names
}

pub(crate) fn produced(directory: &Path, before: &BTreeSet<PathBuf>) -> Vec<(PathBuf, Vec<u8>)> {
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

pub(crate) fn directory() -> shukuzo_test_utils::directory::Scratch {
    let directory = shukuzo_test_utils::directory::scratch();
    fs::create_dir_all(directory.path().join("nodes")).expect("the nodes directory is created");
    fs::create_dir_all(directory.path().join("pending")).expect("the pending directory is created");
    directory
}

pub(crate) fn write(directory: &Path, files: &[(PathBuf, Vec<u8>)]) {
    let mut nodes = false;
    for (name, bytes) in files {
        let node = name.starts_with("nodes");
        nodes |= node;
        let staging = directory.join(if node { "nodes" } else { "pending" });
        let (mut output, temporary) = tempfile::NamedTempFile::new_in(staging)
            .expect("a temporary file is created")
            .into_parts();
        output.write_all(bytes).expect("the temporary file is written");
        shukuzo_store::sync::file(shukuzo_store::sync::issue, &output, &temporary);
        drop(output);
        temporary.persist(directory.join(name)).expect("the temporary file is persisted");
    }
    shukuzo_store::sync::directory(shukuzo_store::sync::issue, directory);
    if nodes {
        shukuzo_store::sync::directory(shukuzo_store::sync::issue, &directory.join("nodes"));
    }
}

pub(crate) fn copy(source: &Path, target: &Path) {
    for entry in fs::read_dir(source).expect("the source directory is readable") {
        let entry = entry.expect("a directory entry is readable");
        let target = target.join(entry.file_name());
        if entry.file_type().expect("an entry has a file type").is_dir() {
            fs::create_dir_all(&target).expect("the target directory is created");
            copy(&entry.path(), &target);
        } else {
            let _ = fs::copy(entry.path(), target).expect("the file is copied");
        }
    }
}
