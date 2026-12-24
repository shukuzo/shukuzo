use parity_scale_codec::Encode as _;
use shukuzo_core::block::Header;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::proof::Proof;
use crate::proof::kind::Kind;

#[test]
fn proof_refuses_another_version_before_decoding_its_body() {
    for version in [0, 2] {
        for body in [&[][..], &[255, 255, 255][..]] {
            let bytes = [&[version, 0, 0, 0][..], body].concat();
            let error = Proof::read(&bytes[..], &mut Charge::default()).unwrap_err();
            assert!(matches!(
                error,
                StoreError::UnsupportedProofVersion { version: found } if found == u32::from(version)
            ));
            assert_eq!(
                error.to_string(),
                format!("proof version {version} is unsupported, expected 1")
            );
        }
    }
}

fn example(kind: Kind) -> Proof {
    Proof {
        version: 1,
        chain: sp_core::H256::repeat_byte(0x11),
        specification: sp_core::H256::repeat_byte(0x22),
        extension: sp_core::H256::repeat_byte(0x33),
        query: Some(String::from("q")),
        finality: vec![(
            Header {
                parent_hash: sp_core::H256::repeat_byte(0x44),
                number: 7,
                state_root: sp_core::H256::repeat_byte(0x55),
                extrinsics_root: sp_core::H256::repeat_byte(0x66),
                digest: Default::default(),
            },
            Some(vec![0x71]),
        )],
        kind,
    }
}

fn envelope(body: &[u8]) -> Vec<u8> {
    [
        &[1, 0, 0, 0][..],
        &[0x11; 32],
        &[0x22; 32],
        &[0x33; 32],
        &[1, 4, b'q', 4],
        &[0x44; 32],
        &[28],
        &[0x55; 32],
        &[0x66; 32],
        &[0, 1, 4, 0x71],
        body,
    ]
    .concat()
}

#[test]
fn point_proof_preserves_the_complete_version_one_envelope() {
    let bytes = envelope(&[0, 7, 0, 0, 0, 0, 4, 4, b'k', 1, 4, b'v', 4, 8, 0xAB, 0xCD]);
    let proof = example(Kind::Point {
        block: 7,
        child: None,
        rows: vec![(vec![b'k'], Some(vec![b'v']))],
        proof: sp_trie::StorageProof::new([vec![0xAB, 0xCD]]),
    });
    assert_eq!(proof.encode(), bytes);
    assert_eq!(Proof::read(&bytes[..], &mut Charge::default()).unwrap().encode(), bytes);
}

#[test]
fn interval_proof_preserves_the_complete_version_one_envelope() {
    let body = [
        &[1, 7, 0, 0, 0, 8, 0, 0, 0, 4, 4, 7, 0, 0, 0, 4, 0x71, 4, 0, 4][..],
        &[
            0x07, 0xAD, 0x24, 0xDD, 0x8E, 0x8E, 0x16, 0x05, 0xC7, 0xAD, 0x7D, 0xEA, 0xC0, 0x3B,
            0xE7, 0xB4, 0x12, 0x9C, 0xB7, 0x92, 0x28, 0x00, 0xE8, 0x4A, 0x6D, 0x81, 0xCA, 0xEE,
            0x4E, 0x2F, 0xE0, 0x49,
        ],
        &[4, 0, 0, 0, 0, 0, 0, 0],
    ]
    .concat();
    let bytes = envelope(&body);
    let proof = example(Kind::Interval {
        blocks: 7..=8,
        entries: std::collections::BTreeSet::from([Entry::Extrinsics]),
        merkle: crate::proof::kind::Merkle {
            first: 7,
            values: vec![0x71],
            changes: vec![Vec::new()],
        },
        files: vec![crate::File::import(&mut std::io::Cursor::new(b"kept")).unwrap()],
    });
    assert_eq!(proof.encode(), bytes);
    assert_eq!(Proof::read(&bytes[..], &mut Charge::default()).unwrap().encode(), bytes);
}

#[test]
fn proof_read_accepts_short_buffered_chunks() {
    let bytes = envelope(&[0, 7, 0, 0, 0, 0, 4, 4, b'k', 1, 4, b'v', 4, 8, 0xAB, 0xCD]);
    for capacity in [1, 2, 3] {
        let reader = std::io::BufReader::with_capacity(capacity, &bytes[..]);
        assert_eq!(Proof::read(reader, &mut Charge::default()).unwrap().encode(), bytes);
    }
}
