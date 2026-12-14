use either::Either;
use ethereum::BlockV3;
use parity_scale_codec::Error;
use shukuzo_core::block::ethereum::Log;
use sp_core::U256;
use sp_runtime::Digest;

/// What a block's digest carries: its transaction count, or the whole digest-carried block. A
/// block the digest does not carry is read from the stored state.
pub(crate) type Block = Either<U256, BlockV3>;

pub(crate) fn read(digest: &Digest) -> Result<Option<Block>, Error> {
    Ok(match shukuzo_core::block::ethereum::log(digest)? {
        Some(Log::Hashes { block: _, transactions }) => {
            Some(Either::Left(U256::from(transactions.len())))
        }
        Some(Log::Block(block)) => Some(Either::Right(*block)),
        Some(Log::PreBlock(block)) => Some(Either::Left(U256::from(block.transactions.len()))),
        Some(Log::Hash(_)) | None => None,
    })
}
