pub(crate) mod sdk;

use crate::pool::{Limits, PoolError, TRANSACTION_BYTES, Transaction};
use core::time::Duration;
use parity_scale_codec::Encode as _;
use sc_cli::{TransactionPoolParams, TransactionPoolType};
use sc_transaction_pool_api::error::Error;
use shukuzo_core::memory::Budget;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use std::sync::Arc;

pub(crate) fn transaction(data: OpaqueExtrinsic) -> Arc<Transaction> {
    let budget = Arc::new(Budget::new(2 * data.encoded_size() + TRANSACTION_BYTES).unwrap());
    Transaction::new(data, &budget, &budget).unwrap()
}

#[test]
fn canonical_hash_matches_sdk_and_hashing_uses_its_admitted_exact_buffer() {
    for length in [0, 1, 63, 64, 16383, 16384] {
        let data = OpaqueExtrinsic::from_bytes(&vec![37u8; length].encode()).unwrap();
        let size = data.encoded_size();
        let expected = BlakeTwo256::hash_of(&data);
        let bytes = Arc::new(Budget::new(2 * size).unwrap());
        let metadata = Arc::new(Budget::new(TRANSACTION_BYTES).unwrap());
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let transaction = Transaction::new(data, &bytes, &metadata).unwrap();
        let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        assert_eq!(transaction.hash, expected);
        assert_eq!(allocated.allocations, 3);
        assert_eq!(allocated.bytes, u64::try_from(size + TRANSACTION_BYTES).unwrap());
        assert_eq!(bytes.remaining_shared(), size);
        assert_eq!(metadata.remaining_shared(), 0);
        drop(transaction);
        assert_eq!(bytes.remaining_shared(), bytes.limit());
        assert_eq!(metadata.remaining_shared(), metadata.limit());
    }
}

#[test]
fn hash_workspace_refusal_allocates_no_buffer_sized_by_the_extrinsic() {
    for length in [1024, 1 << 20, 10 << 20] {
        let data = OpaqueExtrinsic::from_bytes(&vec![37u8; length].encode()).unwrap();
        let bytes = Arc::new(Budget::new(data.encoded_size()).unwrap());
        let metadata = Arc::new(Budget::new(TRANSACTION_BYTES).unwrap());
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let result = Transaction::new(data, &bytes, &metadata);
        let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        assert!(matches!(result, Err(Error::ImmediatelyDropped)));
        assert!(allocated.bytes < 512, "refused hash workspace allocated {allocated:?}");
        assert_eq!(bytes.remaining_shared(), bytes.limit());
        assert_eq!(metadata.remaining_shared(), metadata.limit());
    }
}

/// A command line of the pool's flags alone.
#[derive(clap::Parser)]
struct Line {
    #[clap(flatten)]
    pool: TransactionPoolParams,
}

#[test]
fn limits_are_what_the_sdk_derives_from_the_pool_flags() {
    let stated = |pool_limit, pool_kbytes, tx_ban_seconds| TransactionPoolParams {
        pool_limit,
        pool_kbytes,
        tx_ban_seconds,
        pool_type: TransactionPoolType::ForkAware,
    };
    let limits = Limits::new(Some(&stated(105, 3, Some(7)))).unwrap();
    assert_eq!((limits.ready.count, limits.ready.total_bytes), (105, 3072));
    assert_eq!((limits.future.count, limits.future.total_bytes), (10, 307));
    assert_eq!(limits.ban_time, Duration::from_secs(7));

    let parsed = <Line as clap::Parser>::try_parse_from(["pool"]).unwrap();
    let defaults = Limits::new(None).unwrap();
    let absent = Limits::new(Some(&parsed.pool)).unwrap();
    for limits in [&defaults, &absent] {
        assert_eq!((limits.ready.count, limits.ready.total_bytes), (8192, 20 << 20));
        assert_eq!((limits.future.count, limits.future.total_bytes), (819, 2 << 20));
        assert_eq!(limits.ban_time, Duration::from_secs(30 * 60));
    }
    assert!(matches!(
        Limits::new(Some(&stated(1, usize::MAX, None))),
        Err(PoolError::LimitOverflow)
    ));
}
