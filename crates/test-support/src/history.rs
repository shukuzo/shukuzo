//! Generated headers and state changes.

use std::collections::{BTreeMap, BTreeSet};

use shukuzo_core::block::Header;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;

/// A body of no extrinsics as the network encodes it: its extrinsic count, zero.
pub fn empty_body() -> Vec<u8> {
    parity_scale_codec::Encode::encode(&parity_scale_codec::Compact(0_u32))
}

/// `bytes` bytes that do not compress, distinct for each `seed`.
pub fn noise(seed: u32, bytes: usize) -> Vec<u8> {
    (0_u32..)
        .flat_map(|chunk| {
            sp_core::hashing::blake2_256(&[seed.to_le_bytes(), chunk.to_le_bytes()].concat())
        })
        .take(bytes)
        .collect()
}

/// The consensus digest of a generated header. Genesis has no slot.
pub fn digest(slot: u64) -> sp_runtime::Digest {
    let mut digest = sp_runtime::Digest::default();
    if slot != 0 {
        digest.push(<sp_runtime::DigestItem as sp_consensus_aura::digests::CompatibleDigestItem<
            sp_consensus_aura::sr25519::AuthoritySignature,
        >>::aura_pre_digest(slot.into()));
    }
    digest
}

/// Block `number` over `parent`, whose state root is `state_root`.
pub fn header(number: u32, parent: H256, state_root: H256) -> Header {
    Header {
        number,
        parent_hash: parent,
        state_root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::<Vec<u8>>::new(), StateVersion::V1),
        digest: digest(u64::from(number)),
    }
}

/// The child of `parent` with state root `state_root`.
pub fn child(parent: &Header, state_root: H256) -> Header {
    header(parent.number + 1, parent.hash(), state_root)
}

/// The chain from block `first` over `parent` with one block per state root of `roots`.
pub fn chain(first: u32, parent: H256, roots: impl IntoIterator<Item = H256>) -> Vec<Header> {
    let empty = BlakeTwo256::ordered_trie_root(Vec::<Vec<u8>>::new(), StateVersion::V1);
    headers(first, parent, roots.into_iter().map(|root| (root, empty)))
}

/// The chain from `first` over `parent`, with each block's state and extrinsics roots.
pub fn headers(
    first: u32,
    mut parent: H256,
    roots: impl IntoIterator<Item = (H256, H256)>,
) -> Vec<Header> {
    roots
        .into_iter()
        .enumerate()
        .map(|(index, (state_root, extrinsics_root))| {
            let number = first + index as u32;
            let header = Header {
                number,
                parent_hash: parent,
                state_root,
                extrinsics_root,
                digest: digest(u64::from(number)),
            };
            parent = header.hash();
            header
        })
        .collect()
}

/// The ordered writes from `before` to `after`, omitting values that remain equal.
pub fn changes(
    before: &BTreeMap<Vec<u8>, Vec<u8>>,
    after: &BTreeMap<Vec<u8>, Vec<u8>>,
) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let keys: BTreeSet<_> = before.keys().chain(after.keys()).collect();
    keys.into_iter()
        .filter(|key| before.get(*key) != after.get(*key))
        .map(|key| (key.clone(), after.get(key).cloned()))
        .collect()
}
