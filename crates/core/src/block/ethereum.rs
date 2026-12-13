//! Ethereum identities and envelopes authenticated by a native header.

use ethereum::BlockV3;
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Error};
use sp_core::H256;
use sp_runtime::{Digest, DigestItem};

const HASH_BYTES: usize = 32;

/// The Ethereum facts supplied by a native header's Frontier consensus log.
#[derive(Debug)]
pub enum Log<'header> {
    /// The committed block hash and its ordered transaction hashes.
    Hashes {
        /// Hash of the committed Ethereum header.
        block: H256,
        /// The transaction hashes as they occur in the native header.
        transactions: &'header [[u8; HASH_BYTES]],
    },
    /// The committed Ethereum block.
    Block(Box<BlockV3>),
    /// An Ethereum block supplied as execution input. Only its transactions are committed here.
    PreBlock(Box<BlockV3>),
    /// The committed Ethereum block hash without transaction identities.
    Hash(H256),
}

/// Decodes the unique Frontier log, borrowing its hash vector. A malformed or ambiguous log
/// cannot establish Ethereum identities. Native block admission remains independent of this read.
pub fn log(digest: &Digest) -> Result<Option<Log<'_>>, Error> {
    let mut logs = digest.logs().iter().filter_map(|item| match item {
        DigestItem::PreRuntime([b'f', b'r', b'o', b'n'], bytes) => Some((true, bytes)),
        DigestItem::Consensus([b'f', b'r', b'o', b'n'], bytes) => Some((false, bytes)),
        DigestItem::Other(_)
        | DigestItem::Consensus(..)
        | DigestItem::Seal(..)
        | DigestItem::PreRuntime(..)
        | DigestItem::RuntimeEnvironmentUpdated => None,
    });
    let Some((pre, bytes)) = logs.next() else { return Ok(None) };
    if logs.next().is_some() {
        return Err(Error::from("multiple Ethereum digests"));
    }
    let mut input = bytes.as_slice();
    let found = match (pre, u8::decode(&mut input)?) {
        (false, 1) => {
            let block = H256::decode(&mut input)?;
            let Compact(count) = Compact::<u32>::decode(&mut input)?;
            let (transactions, tail) = input.as_chunks::<HASH_BYTES>();
            if !tail.is_empty() || usize::try_from(count) != Ok(transactions.len()) {
                return Err(Error::from("Ethereum hash count does not match its bytes"));
            }
            Log::Hashes { block, transactions }
        }
        (false, 2) => Log::Block(Box::<BlockV3>::decode_all(&mut input)?),
        (true, 3) => Log::PreBlock(Box::<BlockV3>::decode_all(&mut input)?),
        (false, 3) => Log::Hash(H256::decode_all(&mut input)?),
        (false, 0 | 4..=u8::MAX) | (true, 0..=2 | 4..=u8::MAX) => {
            return Err(Error::from("unknown Ethereum digest kind"));
        }
    };
    Ok(Some(found))
}

/// pallet-ethereum's `CurrentBlock` key, `twox_128(b"Ethereum") ++ twox_128(b"CurrentBlock")`.
pub const CURRENT_BLOCK: [u8; 32] = [
    0x20, 0x13, 0x75, 0x4D, 0xD0, 0x03, 0x84, 0x0A, 0xEA, 0x66, 0xB3, 0x49, 0xF8, 0x24, 0x1E, 0x25,
    0xC8, 0xC1, 0x56, 0xF8, 0x16, 0x4E, 0x04, 0x65, 0xC7, 0x4B, 0x89, 0x72, 0xEA, 0x68, 0xB4, 0xB3,
];

/// pallet-ethereum's `CurrentReceipts` key.
pub const CURRENT_RECEIPTS: [u8; 32] = [
    0x20, 0x13, 0x75, 0x4D, 0xD0, 0x03, 0x84, 0x0A, 0xEA, 0x66, 0xB3, 0x49, 0xF8, 0x24, 0x1E, 0x25,
    0xB1, 0xEF, 0x0B, 0x10, 0x89, 0x28, 0xF2, 0xA3, 0xC1, 0x49, 0x72, 0x8B, 0xBD, 0x19, 0xFB, 0x48,
];

/// pallet-ethereum's `CurrentTransactionStatuses` key.
pub const CURRENT_STATUSES: [u8; 32] = [
    0x20, 0x13, 0x75, 0x4D, 0xD0, 0x03, 0x84, 0x0A, 0xEA, 0x66, 0xB3, 0x49, 0xF8, 0x24, 0x1E, 0x25,
    0x82, 0xFB, 0xCE, 0x23, 0x62, 0x36, 0xC6, 0x3B, 0x34, 0x35, 0x10, 0x52, 0xF9, 0x6F, 0x67, 0x51,
];

/// The complete Ethereum identities of a stored `CurrentBlock` value.
#[derive(Debug)]
pub struct Identities {
    /// The exact committed Ethereum header hash.
    pub block: H256,
    /// Signed transactions in Ethereum order.
    pub transactions: Vec<H256>,
}

/// Decodes a stored `CurrentBlock`. Every Finney block holding one has storage schema V3.
pub fn identities(encoded: &[u8]) -> Result<Identities, Error> {
    let block = BlockV3::decode_all(&mut &encoded[..])?;
    Ok(Identities {
        block: block.header.hash(),
        transactions: block.transactions.iter().map(ethereum::TransactionV3::hash).collect(),
    })
}

#[cfg(test)]
mod tests {
    use sp_crypto_hashing::twox_128;

    use crate::block::ethereum;

    #[test]
    fn the_keys_are_the_pallet_storage_keys() {
        for (key, item) in [
            (ethereum::CURRENT_BLOCK, &b"CurrentBlock"[..]),
            (ethereum::CURRENT_RECEIPTS, b"CurrentReceipts"),
            (ethereum::CURRENT_STATUSES, b"CurrentTransactionStatuses"),
        ] {
            assert_eq!(key[..], [twox_128(b"Ethereum"), twox_128(item)].concat());
        }
    }
}
