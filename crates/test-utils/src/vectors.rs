//! The protected inputs the repository keeps.

use std::path::{Path, PathBuf};

use sha2::{Digest as _, Sha256};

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

#[derive(serde::Deserialize)]
pub struct Runtime {
    pub spec_version: u64,
    metadata_sha256: String,
    pub blocks: Vec<Block>,
}

impl Runtime {
    pub fn metadata(&self) -> Vec<u8> {
        let bytes = protected(format!("v14-bodies/metadata/{}.scale", self.spec_version));
        assert_eq!(hex::encode(Sha256::digest(&bytes)), self.metadata_sha256);
        bytes
    }
}

#[derive(serde::Deserialize)]
pub struct Block {
    pub number: u32,
    pub extrinsics_root: String,
    extrinsics: Vec<String>,
}

impl Block {
    pub fn extrinsics(&self) -> Vec<Vec<u8>> {
        self.extrinsics.iter().map(|item| hex::decode(&item[2..]).unwrap()).collect()
    }
}

#[derive(serde::Deserialize)]
struct Bodies {
    runtimes: Vec<Runtime>,
}

/// The recorded Finney runtimes that serve only metadata V14, oldest first.
pub fn v14_bodies() -> Vec<Runtime> {
    let bodies: Bodies = serde_json::from_slice(&protected("v14-bodies/bodies.json")).unwrap();
    assert_eq!(bodies.runtimes.len(), 43);
    bodies.runtimes
}
