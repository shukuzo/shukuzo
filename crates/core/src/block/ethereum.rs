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

/// The complete Ethereum identities decoded from an original runtime current-block answer.
#[derive(Debug)]
pub struct Identities {
    /// The exact committed Ethereum header hash.
    pub block: H256,
    /// Signed transactions in Ethereum order.
    pub transactions: Vec<H256>,
}

/// Decodes only supported historical shapes. A successfully decoded None proves no Ethereum block.
pub fn identities(api: u32, encoded: &[u8]) -> Result<Option<Identities>, Error> {
    let block = match api {
        1 => Option::<ethereum::BlockV0>::decode_all(&mut &encoded[..])?.map(BlockV3::from),
        2..=6 => Option::<BlockV3>::decode_all(&mut &encoded[..])?,
        _ => return Err(Error::from("unknown Ethereum runtime block encoding")),
    };
    Ok(block.map(|block| Identities {
        block: block.header.hash(),
        transactions: block.transactions.iter().map(ethereum::TransactionV3::hash).collect(),
    }))
}
