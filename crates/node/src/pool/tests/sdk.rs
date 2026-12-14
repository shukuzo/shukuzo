use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::Ready;
use parity_scale_codec::Encode as _;
use sc_transaction_pool::{ChainApi, Options, TimedTransactionSource, ValidateTransactionPriority};
use sc_transaction_pool_api::InPoolTransaction as _;
use sc_transaction_pool_api::error::Error;
use shukuzo_core::block::{Block, Header};
use shukuzo_test_support::generated::development;
use sp_blockchain::{HashAndNumber, TreeRoute};
use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::generic::BlockId;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::{TransactionSource, TransactionValidity, ValidTransaction};

pub(crate) type Pool = sc_transaction_pool::Pool<Api, ()>;

pub(crate) struct Api {
    at: H256,
    transactions: BTreeMap<H256, TransactionValidity>,
}

impl ChainApi for Api {
    type Block = Block;
    type Error = Error;
    type ValidationFuture = Ready<Result<TransactionValidity, Error>>;
    type BodyFuture = Ready<Result<Option<Vec<OpaqueExtrinsic>>, Error>>;

    fn validate_transaction(
        &self,
        at: H256,
        source: TransactionSource,
        uxt: Arc<OpaqueExtrinsic>,
        _: ValidateTransactionPriority,
    ) -> Self::ValidationFuture {
        futures::future::ready(self.validate_transaction_blocking(at, source, uxt))
    }

    fn validate_transaction_blocking(
        &self,
        at: H256,
        _: TransactionSource,
        uxt: Arc<OpaqueExtrinsic>,
    ) -> Result<TransactionValidity, Error> {
        assert_eq!(at, self.at);
        Ok(self.transactions[&hash(&uxt)].clone())
    }

    fn block_id_to_number(&self, at: &BlockId<Block>) -> Result<Option<u32>, Error> {
        assert!(matches!(at, BlockId::Hash(hash) if *hash == self.at));
        Ok(Some(1))
    }

    fn block_id_to_hash(&self, at: &BlockId<Block>) -> Result<Option<H256>, Error> {
        assert!(matches!(at, BlockId::Hash(hash) if *hash == self.at));
        Ok(Some(self.at))
    }

    fn hash_and_length(&self, uxt: &OpaqueExtrinsic) -> (H256, usize) {
        (hash(uxt), uxt.encoded_size())
    }

    fn block_body(&self, at: H256) -> Self::BodyFuture {
        futures::future::ready(Err(Error::InvalidBlockId(format!("{at:?}"))))
    }

    fn block_header(&self, at: H256) -> Result<Option<Header>, Error> {
        Err(Error::InvalidBlockId(format!("{at:?}")))
    }

    fn tree_route(&self, from: H256, to: H256) -> Result<TreeRoute<Block>, Error> {
        Err(Error::InvalidBlockId(format!("{from:?} to {to:?}")))
    }
}

pub(crate) fn hash(transaction: &OpaqueExtrinsic) -> H256 {
    BlakeTwo256::hash_of(transaction)
}

pub(crate) fn new(
    transactions: &[(u32, TransactionValidity)],
    options: Options,
) -> (Pool, HashAndNumber<Block>) {
    new_at(transactions, options, at())
}

/// The block `new` places its pool at.
pub(crate) fn at() -> HashAndNumber<Block> {
    HashAndNumber { hash: H256::repeat_byte(7), number: 1 }
}

pub(crate) fn new_at(
    transactions: &[(u32, TransactionValidity)],
    options: Options,
    at: HashAndNumber<Block>,
) -> (Pool, HashAndNumber<Block>) {
    let api = Arc::new(Api {
        at: at.hash,
        transactions: transactions
            .iter()
            .map(|(id, validity)| (hash(&development::extrinsic(*id)), validity.clone()))
            .collect(),
    });
    (Pool::new(options, false.into(), api), at)
}

pub(crate) async fn submit(pool: &Pool, at: &HashAndNumber<Block>, id: u32) -> Result<H256, Error> {
    pool.submit_one(
        at,
        TimedTransactionSource::new_external(false),
        Arc::new(development::extrinsic(id)),
    )
    .await
    .map(|outcome| outcome.hash())
}

pub(crate) fn inventory(pool: &Pool) -> Vec<H256> {
    pool.validated_pool().ready().map(|transaction| *transaction.hash()).collect()
}

pub(crate) fn validity(priority: u64, requires: &[u8], provides: &[u8]) -> TransactionValidity {
    Ok(ValidTransaction {
        priority,
        requires: requires.iter().map(|tag| vec![*tag]).collect(),
        provides: provides.iter().map(|tag| vec![*tag]).collect(),
        longevity: 64,
        propagate: true,
    })
}
