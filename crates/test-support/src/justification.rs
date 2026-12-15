//! GRANDPA justifications: those test authorities sign, and the protected recording of the
//! trusted Finney checkpoint's.
use finality_grandpa::{Commit, Message, Precommit, SignedPrecommit};
use parity_scale_codec::DecodeAll as _;
use serde_json::Value;
use sp_consensus_grandpa::{AuthorityPair, GrandpaJustification};
use sp_core::Pair as _;
use sp_runtime::{Justifications, OpaqueExtrinsic};

use crate::spec::Header;

/// The justification of `header` that `keys`, each an authority of set `set`, sign in `round`.
pub fn justification(
    header: &Header,
    keys: &[AuthorityPair],
    round: u64,
    set: u64,
) -> GrandpaJustification<Header> {
    let precommit = Precommit { target_hash: header.hash(), target_number: header.number };
    let payload =
        sp_consensus_grandpa::localized_payload(round, set, &Message::Precommit(precommit.clone()));
    GrandpaJustification {
        round,
        commit: Commit {
            target_hash: header.hash(),
            target_number: header.number,
            precommits: keys
                .iter()
                .map(|key| SignedPrecommit {
                    precommit: precommit.clone(),
                    signature: key.sign(&payload).into(),
                    id: key.public().into(),
                })
                .collect(),
        },
        votes_ancestries: Vec::new(),
    }
}

/// The SDK's wire and storage encoding of a signed justification.
pub fn encode(proof: GrandpaJustification<Header>) -> Vec<u8> {
    sc_consensus_grandpa::GrandpaJustification::<crate::spec::Block>::from(proof)
        .encode_with_legacy()
}

/// The signed votes in a recorded or generated justification.
pub fn decode(bytes: &[u8]) -> GrandpaJustification<Header> {
    sc_consensus_grandpa::GrandpaJustification::<crate::spec::Block>::decode_with_legacy(bytes)
        .unwrap()
        .justification
}

/// The protected recording, under `vectors/`.
pub const RECORDING: &str = "finality/finney/finality-8867448.json";

/// The protected recording of the trusted checkpoint's GRANDPA justification: the block the
/// public Finney archive returned for the checkpoint's hash, whose header the recording script
/// required to equal the chain spec's.
pub fn recorded(recording: &[u8]) -> Vec<u8> {
    let recording: Value = serde_json::from_slice(recording).unwrap();
    let record = recording["nodes"][0]["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|record| record["request"]["method"] == "chain_getBlock")
        .unwrap();
    decoded_block(record).2.unwrap()
}

/// The recorded hash-bound header and GRANDPA justification; finality records have no body.
fn header(record: &Value) -> (Header, Option<Vec<u8>>) {
    let result = &record["response"]["result"];
    let header: Header = serde_json::from_value(result["block"]["header"].clone()).unwrap();
    assert_eq!(format!("{:#x}", header.hash()), record["request"]["params"][0].as_str().unwrap());
    let justification =
        serde_json::from_value::<Option<Justifications>>(result["justifications"].clone())
            .unwrap()
            .and_then(|justifications| {
                justifications.into_justification(sp_consensus_grandpa::GRANDPA_ENGINE_ID)
            });
    (header, justification)
}

/// The recorded block's header, body and GRANDPA justification.
fn decoded_block(record: &Value) -> (Header, Vec<OpaqueExtrinsic>, Option<Vec<u8>>) {
    let (header, justification) = header(record);
    let result = &record["response"]["result"];
    let body = result["block"]["extrinsics"]
        .as_array()
        .unwrap()
        .iter()
        .map(|extrinsic| {
            let bytes = hex::decode(extrinsic.as_str().unwrap().trim_start_matches("0x")).unwrap();
            OpaqueExtrinsic::decode_all(&mut bytes.as_slice()).unwrap()
        })
        .collect();
    (header, body, justification)
}
