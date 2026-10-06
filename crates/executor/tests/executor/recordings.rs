//! The recorded Finney runtimes (`runtime-blocks`): each runtime's last executed block, its
//! extrinsics and the read proof of its parent state, and the chain spec's code substitute.

use crate::{Block, Header};
use parity_scale_codec::DecodeAll;
use sc_executor_common::runtime_blob::RuntimeBlob;
use sp_core::H256;
use sp_trie::StorageProof;
use std::io::Read as _;
use std::path::{Path, PathBuf};

/// One runtime's recorded block: the state before it, by its read proof, and the block itself.
pub(crate) struct Recorded {
    pub spec: u32,
    pub parent: Header,
    pub block: Block,
    pub proof: StorageProof,
}

/// The chain spec's code substitute: its first block, the spec version it replaces and its code.
pub(crate) struct Substitute {
    pub first: u32,
    pub spec: u32,
    pub code: Vec<u8>,
}

fn directory() -> PathBuf {
    shukuzo_test_utils::vectors::protected_path("runtime-blocks")
}

/// Largest recorded file read, in bytes.
const MAX_RECORDED_LEN: u64 = 256 << 20;

fn read_bytes(path: &Path) -> Vec<u8> {
    let mut bytes = Vec::new();
    let _ = std::fs::File::open(path)
        .expect("the recorded file opens")
        .take(MAX_RECORDED_LEN + 1)
        .read_to_end(&mut bytes)
        .expect("the recorded file is readable");
    assert!(
        u64::try_from(bytes.len()).is_ok_and(|len| len <= MAX_RECORDED_LEN),
        "the recorded file is within its limit"
    );
    bytes
}

fn read<T: DecodeAll>(path: &Path) -> T {
    let bytes = read_bytes(path);
    T::decode_all(&mut bytes.as_slice()).expect("the recorded file decodes")
}

/// Header `number` from the recording's 512-header chunks, which end before its target.
fn chunked(number: u32) -> Header {
    const CHUNK: u32 = 512;
    let first = number / CHUNK * CHUNK;
    let path = directory().join(format!("headers/{first:010}.scale.zst"));
    let file = std::fs::File::open(&path).expect("the recorded header chunk opens");
    let bytes = zstd::stream::decode_all(file).expect("zstd header chunk");
    let (parent_hash, fields) =
        <(H256, Vec<(H256, H256, sp_runtime::Digest)>)>::decode_all(&mut bytes.as_slice())
            .expect("header chunk");
    let mut previous = parent_hash;
    fields
        .into_iter()
        .zip(first..)
        .map(|((state_root, extrinsics_root, digest), height)| {
            let header = Header {
                number: height,
                parent_hash: previous,
                state_root,
                extrinsics_root,
                digest,
            };
            previous = header.hash();
            header
        })
        .nth(usize::try_from(number - first).expect("a chunk offset fits usize"))
        .expect("header in its chunk")
}

/// Each recorded runtime's block and its parent's header, each header hashing to the hash the
/// vector states for it, the block's header naming its parent's.
pub(crate) fn recordings() -> Vec<Recorded> {
    let provenance: serde_json::Value =
        serde_json::from_slice(&read_bytes(&directory().join("provenance.json")))
            .expect("provenance JSON");
    let (target, _): (Header, Vec<u8>) = read(&directory().join("target.scale"));
    let field = |block: &serde_json::Value, name: &str| -> u32 {
        u32::try_from(block[name].as_u64().expect(name)).expect("u32")
    };
    let hash = |block: &serde_json::Value, name: &str| -> H256 {
        let hex = block[name].as_str().expect(name);
        H256::from_slice(&hex::decode(hex.strip_prefix("0x").expect("0x hash")).expect("hex hash"))
    };
    provenance
        .get("blocks")
        .expect("blocks")
        .as_array()
        .expect("blocks")
        .iter()
        .map(|block| {
            let (spec, number) = (field(block, "spec"), field(block, "number"));
            let (extrinsics, proof): (Vec<sp_runtime::OpaqueExtrinsic>, StorageProof) =
                read(&directory().join(format!("{spec}.scale")));
            let header = if number == target.number { target.clone() } else { chunked(number) };
            let parent = chunked(number - 1);
            assert_eq!(header.number, number, "block {number}");
            assert_eq!(header.hash(), hash(block, "hash"), "block {number}: hash");
            assert_eq!(parent.hash(), hash(block, "parent"), "block {number}: parent hash");
            assert_eq!(header.parent_hash, parent.hash(), "block {number}: parent");
            Recorded { spec, parent, block: Block { header, extrinsics }, proof }
        })
        .collect()
}

pub(crate) fn substitutes() -> Vec<Substitute> {
    let substitutes: serde_json::Value =
        serde_json::from_slice(&read_bytes(&directory().join("code-substitutes.json")))
            .expect("code substitutes JSON");
    substitutes
        .as_object()
        .expect("code substitutes")
        .iter()
        .map(|(first, code)| {
            let code =
                hex::decode(code.as_str().expect("hex code").strip_prefix("0x").expect("0x code"))
                    .expect("code hex");
            let version = sc_executor::read_embedded_version(
                &RuntimeBlob::uncompress_if_needed(&code).expect("substitute blob"),
            )
            .expect("substitute version")
            .expect("substitute embeds its version");
            Substitute {
                first: first.parse().expect("substitute block"),
                spec: version.spec_version,
                code,
            }
        })
        .collect()
}
