pub(crate) mod sdk;

use core::time::Duration;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sc_transaction_pool_api::error::Error;
use shukuzo_core::memory::Budget;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use crate::pool::{Limits, Transaction};

pub(crate) fn transaction(data: OpaqueExtrinsic) -> Arc<Transaction> {
    let budget = Arc::new(
        Budget::try_new(2 * data.encoded_size() + crate::pool::TRANSACTION_BYTES).unwrap(),
    );
    Transaction::try_new(data, &budget, &budget).unwrap()
}

#[test]
fn canonical_hash_matches_sdk_and_hashing_uses_its_admitted_exact_buffer() {
    for length in [0, 1, 63, 64, 16383, 16384] {
        let data = OpaqueExtrinsic::from_bytes(&vec![37_u8; length].encode()).unwrap();
        let size = data.encoded_size();
        let expected = BlakeTwo256::hash_of(&data);
        let bytes = Arc::new(Budget::try_new(2 * size).unwrap());
        let metadata = Arc::new(Budget::try_new(crate::pool::TRANSACTION_BYTES).unwrap());
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let transaction = Transaction::try_new(data, &bytes, &metadata).unwrap();
        let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        assert_eq!(transaction.hash, expected);
        assert_eq!(allocated.allocations, 3);
        assert_eq!(allocated.bytes, u64::try_from(size + crate::pool::TRANSACTION_BYTES).unwrap());
        assert_eq!(bytes.remaining(), size);
        assert_eq!(metadata.remaining(), 0);
        drop(transaction);
        assert_eq!(bytes.remaining(), bytes.limit());
        assert_eq!(metadata.remaining(), metadata.limit());
    }
}

#[test]
fn hash_workspace_refusal_allocates_no_buffer_sized_by_the_extrinsic() {
    for length in [1024, 1 << 20, 10 << 20] {
        let data = OpaqueExtrinsic::from_bytes(&vec![37_u8; length].encode()).unwrap();
        let bytes = Arc::new(Budget::try_new(data.encoded_size()).unwrap());
        let metadata = Arc::new(Budget::try_new(crate::pool::TRANSACTION_BYTES).unwrap());
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let result = Transaction::try_new(data, &bytes, &metadata);
        let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        assert!(matches!(result, Err(Error::ImmediatelyDropped)));
        assert!(allocated.bytes < 512, "refused hash workspace allocated {allocated:?}");
        assert_eq!(bytes.remaining(), bytes.limit());
        assert_eq!(metadata.remaining(), metadata.limit());
    }
}

/// The pool keeps the SDK's default limits as `TransactionPoolOptions::new_with_params` derives
/// them from its default `--pool-limit` and `--pool-kbytes`: the future queue a tenth of the
/// ready one, and the SDK's 30-minute ban.
#[test]
fn limits_are_what_the_sdk_derives_from_its_defaults() {
    let limits = Limits::sdk();
    assert_eq!((limits.ready.count, limits.ready.total_bytes), (8192, 20 << 20));
    assert_eq!((limits.future.count, limits.future.total_bytes), (819, 2 << 20));
    assert_eq!(limits.ban_time, Duration::from_secs(30 * 60));
}
