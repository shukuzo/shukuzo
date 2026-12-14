//! Finney block 9,495,815, recorded with the metadata its parent's runtime (spec 490) serves,
//! and its `System.Events` value with that value's storage proof. Its extrinsic 9 is signed with a
//! `MultiAddress::Raw` address: from spec 490 Finney's runtime reads a `Raw` address as a hashed
//! account's authorization whose first 32 bytes are the account, and requires the dispatch
//! origin to be that account.
use std::io::Read as _;

use frame_metadata::RuntimeMetadataPrefixed;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use shukuzo_test_utils::vectors;
use sp_runtime::StateVersion;
use sp_runtime::generic::{Digest, DigestItem};
use sp_runtime::traits::{BlakeTwo256, Hash as _, Header as _};
use sp_state_machine::StorageProof;

use crate::spec::Header;

/// The block's number.
pub const NUMBER: u32 = 9_495_815;
/// The position of the extrinsic signed with a `MultiAddress::Raw` address.
pub const RAW: usize = 9;
/// The first 32 bytes of extrinsic 9's `Raw` address.
pub const ACCOUNT: [u8; 32] = [
    0xE2, 0x8B, 0xFC, 0xED, 0xF4, 0x02, 0x7D, 0xBC, 0x11, 0x0A, 0x8C, 0x7E, 0x94, 0xF3, 0x64, 0x1E,
    0x6F, 0x37, 0xA3, 0xD9, 0x30, 0xCC, 0x13, 0x7F, 0x93, 0x07, 0x4B, 0x3B, 0xA5, 0x4F, 0x17, 0xD9,
];

fn bytes(value: &serde_json::Value) -> Vec<u8> {
    hex::decode(&value.as_str().unwrap()[2..]).unwrap()
}

/// The recorded block: its header, its length-prefixed extrinsics and the parent's metadata.
///
/// The header hashes to the recorded block hash and the extrinsics to its extrinsics root, which
/// Finney computes under state version 0.
pub fn block() -> (Header, Vec<Vec<u8>>, RuntimeMetadataPrefixed) {
    let block: serde_json::Value =
        serde_json::from_slice(&vectors::protected("finney-raw-signer/block.json")).unwrap();
    let hash = |value: &serde_json::Value| sp_core::H256::from_slice(&bytes(value));
    let fields = &block["header"];
    let number = u32::from_str_radix(&fields["number"].as_str().unwrap()[2..], 16).unwrap();
    let logs = fields["digest"]["logs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|log| DigestItem::decode_all(&mut &bytes(log)[..]).unwrap())
        .collect();
    let header = Header::new(
        number,
        hash(&fields["extrinsicsRoot"]),
        hash(&fields["stateRoot"]),
        hash(&fields["parentHash"]),
        Digest { logs },
    );
    assert_eq!(number, NUMBER);
    assert_eq!(header.hash(), hash(&block["hash"]));
    let extrinsics: Vec<Vec<u8>> =
        block["extrinsics"].as_array().unwrap().iter().map(bytes).collect();
    assert_eq!(
        BlakeTwo256::ordered_trie_root(
            extrinsics
                .iter()
                .map(|encoded| sp_runtime::OpaqueExtrinsic::from_bytes(encoded).unwrap().encode())
                .collect(),
            StateVersion::V0
        ),
        *header.extrinsics_root()
    );
    let mut metadata = Vec::new();
    let _ = flate2::read::GzDecoder::new(
        &vectors::protected("finney-raw-signer/metadata.scale.gz")[..],
    )
    .read_to_end(&mut metadata)
    .unwrap();
    assert_eq!(
        hex::encode(sp_crypto_hashing::sha2_256(&metadata)),
        "6c1f9314e97e88d9ec4ffbdc1e2f7335e86c2b41bf27e726bef5bd3fa5305401"
    );
    let metadata = RuntimeMetadataPrefixed::decode_all(&mut &metadata[..]).unwrap();
    (header, extrinsics, metadata)
}

/// The block's `System.Events` value, which its recorded storage proof proves under the
/// header's state root.
pub fn events(header: &Header) -> Vec<u8> {
    let events: serde_json::Value =
        serde_json::from_slice(&vectors::protected("finney-raw-signer/events.json")).unwrap();
    let key = bytes(&events["key"]);
    assert_eq!(
        key,
        [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(b"Events")].concat()
    );
    let proof = StorageProof::new(events["proof"].as_array().unwrap().iter().map(bytes));
    let mut proven =
        sp_state_machine::read_proof_check::<BlakeTwo256, _>(*header.state_root(), proof, [&key])
            .unwrap();
    let value = proven.remove(&key).unwrap().unwrap();
    assert_eq!(value, bytes(&events["value"]));
    value
}
