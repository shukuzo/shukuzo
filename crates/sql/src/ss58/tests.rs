use crate::ss58;
use arrow::array::{Array as _, ArrayRef, NullArray, RecordBatch, StringArray};
use datafusion::prelude::SessionContext;

use std::sync::Arc;

#[tokio::test]
async fn ss58_null_arrays_remain_null() {
    let context = SessionContext::new();
    context.register_udf(ss58::encode(Some(42_u16.into())));
    context.register_udf(ss58::decode());
    let value: ArrayRef = Arc::new(NullArray::new(3));
    let _ = context
        .register_batch("input", RecordBatch::try_from_iter([("value", value)]).unwrap())
        .unwrap();
    let batches = context
        .sql("SELECT ss58(value), from_ss58(value) FROM input")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches[0].num_rows(), 3);
    for column in batches[0].columns() {
        assert_eq!(column.null_count(), 3);
    }
    let error =
        context.sql("SELECT ss58(decode('ff', 'hex'))").await.unwrap().collect().await.unwrap_err();
    assert!(
        shukuzo_core::error::report(&error).contains("32-byte account value at batch row 0"),
        "{error}"
    );
}

#[tokio::test]
async fn ss58_refuses_overlength_text_before_base58_decoding() {
    use datafusion::common::DataFusionError;
    use sp_core::crypto::{AccountId32, Ss58Codec as _};

    let context = SessionContext::new();
    context.register_udf(ss58::decode());
    let valid = AccountId32::new([7; 32]).to_ss58check_with_version(42_u16.into());
    let value: ArrayRef = Arc::new(StringArray::from(vec![valid, "1".repeat(51)]));
    let _ = context
        .register_batch("input", RecordBatch::try_from_iter([("value", value)]).unwrap())
        .unwrap();
    let error = context
        .sql("SELECT from_ss58(value) FROM input")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    let DataFusionError::Execution(message) = error.find_root() else {
        panic!("overlength SS58 text lost its execution error: {error}");
    };
    assert_eq!(message, "from_ss58 AccountId32 exceeds 50 characters at batch row 1");
}
