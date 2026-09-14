//! The protected inputs the repository keeps.

use std::path::{Path, PathBuf};

/// The repository's root.
fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().expect("repository root")
}

/// The bytes of a protected input under `vectors/`, from the file itself or from
/// its zstd form, `<path>.zst`, which the repository keeps for recordings of several megabytes.
pub fn protected(path: impl AsRef<Path>) -> Vec<u8> {
    let path = protected_path(path);
    match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let mut compressed = path.into_os_string();
            compressed.push(".zst");
            let compressed = std::fs::read(compressed).expect("preserved test vector");
            zstd::stream::decode_all(&compressed[..]).expect("a zstd test vector")
        }
        Err(error) => panic!("preserved test vector: {error}"),
    }
}

/// A protected input's path.
pub fn protected_path(path: impl AsRef<Path>) -> PathBuf {
    root().join("vectors").join(path)
}
