use futures::future::{Ready, ready};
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
use std::collections::BTreeMap;
use std::sync::Arc;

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
        ready(self.validate_transaction_blocking(at, source, uxt))
    }

    fn validate_transaction_blocking(
        &self,
        at: H256,
        _: TransactionSource,
        uxt: Arc<OpaqueExtrinsic>,
    ) -> Result<TransactionValidity, Error> {
        assert_eq!(at, self.at);
        Ok(self.transactions.get(&hash(&uxt)).unwrap().clone())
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
        ready(Err(Error::InvalidBlockId(format!("{at:?}"))))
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

#[test]
fn ready_inventory_keeps_dependencies_priority_and_ready_insertion() {
    futures::executor::block_on(async {
        let mut later = validity(10, &[], &[13]).unwrap();
        later.longevity = 10_000;
        let (pool, at) = new(
            &[
                (1, validity(200, &[10], &[11])),
                (2, validity(1, &[], &[10])),
                (3, validity(10, &[], &[12])),
                (4, Ok(later)),
            ],
            Options::default(),
        );
        let child = submit(&pool, &at, 1).await.unwrap();
        assert_eq!(inventory(&pool), []);
        assert_eq!(pool.validated_pool().status().future, 1);
        let first = submit(&pool, &at, 3).await.unwrap();
        let second = submit(&pool, &at, 4).await.unwrap();
        assert_eq!(inventory(&pool), [first, second]);
        let parent = submit(&pool, &at, 2).await.unwrap();
        for _ in 0..3 {
            assert_eq!(inventory(&pool), [first, second, parent, child]);
        }
        assert_eq!(pool.validated_pool().status().future, 0);
        assert_eq!(pool.validated_pool().status().ready, 4);
    });
}

#[test]
fn competing_future_nonce_transactions_have_only_the_possible_winners() {
    futures::executor::block_on(async {
        for priorities in [[10, 20], [20, 10], [10, 10]] {
            let (pool, at) = new(
                &[
                    (1, validity(priorities[0], &[10], &[11])),
                    (2, validity(priorities[1], &[10], &[11])),
                    (3, validity(0, &[], &[10])),
                ],
                Options::default(),
            );
            let first = submit(&pool, &at, 1).await.unwrap();
            let second = submit(&pool, &at, 2).await.unwrap();
            assert_eq!(pool.validated_pool().status().future, 2);
            let parent = submit(&pool, &at, 3).await.unwrap();
            let possible = [vec![parent, first], vec![parent, second]];
            assert!(possible.contains(&inventory(&pool)));
            assert_eq!(pool.validated_pool().status().future, 0);
            assert_eq!(pool.validated_pool().status().ready, 2);
        }
    });
}

#[test]
fn runtime_tag_groups_constrain_future_promotion_order() {
    futures::executor::block_on(async {
        for (tags, winner) in [([10, 20], 2), ([20, 10], 1)] {
            let (pool, at) = new(
                &[
                    (1, validity(100, &[10], &[30])),
                    (2, validity(1, &[20], &[30])),
                    (3, validity(0, &[], &tags)),
                ],
                Options::default(),
            );
            let _ = submit(&pool, &at, 1).await.unwrap();
            let _ = submit(&pool, &at, 2).await.unwrap();
            assert_eq!(pool.validated_pool().status().future, 2);
            let parent = submit(&pool, &at, 3).await.unwrap();
            assert_eq!(inventory(&pool), [parent, hash(&development::extrinsic(winner))]);
            assert_eq!(pool.validated_pool().status().future, 0);
        }
    });
}

#[test]
fn ready_capacity_removes_the_lowest_priority_dependency_subtree() {
    futures::executor::block_on(async {
        let mut options = Options::default();
        options.ready.count = 2;
        let (pool, at) = new(
            &[
                (1, validity(1, &[], &[10])),
                (2, validity(100, &[10], &[20])),
                (3, validity(50, &[], &[30])),
            ],
            options,
        );
        let _ = submit(&pool, &at, 1).await.unwrap();
        let _ = submit(&pool, &at, 2).await.unwrap();
        let independent = submit(&pool, &at, 3).await.unwrap();
        assert_eq!(inventory(&pool), [independent]);
        assert_eq!(pool.validated_pool().status().ready, 1);
        assert!(matches!(submit(&pool, &at, 1).await, Err(Error::TemporarilyBanned)));
    });
}
