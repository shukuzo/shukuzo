use crate::arguments;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::placeholder;
use datafusion::prelude::{SessionContext, col, lit};

#[test]
fn arguments_use_datafusion_constants() {
    let state = SessionContext::new().state();
    let expressions = [lit(2_i64) + lit(5_i64), lit(7_i64) * lit(3_i64)];
    let values = arguments::simplified(&state, Vec::from(expressions)).unwrap();
    assert_eq!(values, [ScalarValue::Int64(Some(7)), ScalarValue::Int64(Some(21))]);
    let missing = arguments::simplified(&state, vec![placeholder("$1")]).unwrap_err();
    assert!(missing.to_string().contains("bound constants"), "{missing}");
    let error = arguments::simplified(&state, vec![col("row_value")]).unwrap_err();
    assert!(error.to_string().contains("bound constants"), "{error}");
    for value in [
        ScalarValue::UInt8(Some(7)),
        ScalarValue::UInt16(Some(7)),
        ScalarValue::UInt32(Some(7)),
        ScalarValue::UInt64(Some(7)),
        ScalarValue::Int8(Some(7)),
        ScalarValue::Int16(Some(7)),
        ScalarValue::Int32(Some(7)),
        ScalarValue::Int64(Some(7)),
    ] {
        assert_eq!(arguments::number(&value).unwrap(), 7);
    }
    for value in [
        ScalarValue::Int64(Some(-1)),
        ScalarValue::UInt32(None),
        ScalarValue::Float64(Some(7.0)),
        ScalarValue::Utf8(Some("7".into())),
    ] {
        let error = arguments::number(&value).unwrap_err();
        assert!(error.to_string().contains("expected a nonnegative integer constant"), "{error}");
    }
    for value in [
        ScalarValue::Binary(Some(vec![7; 32])),
        ScalarValue::BinaryView(Some(vec![7; 32])),
        ScalarValue::LargeBinary(Some(vec![7; 32])),
        ScalarValue::FixedSizeBinary(32, Some(vec![7; 32])),
    ] {
        assert_eq!(arguments::hash(&value).unwrap(), [7; 32]);
    }
    let short = arguments::hash(&ScalarValue::Binary(Some(vec![7; 31]))).unwrap_err();
    assert!(short.to_string().contains("exactly 32 bytes"), "{short}");
    for value in [ScalarValue::Binary(None), ScalarValue::Utf8(Some("07".repeat(32)))] {
        let error = arguments::hash(&value).unwrap_err();
        assert!(error.to_string().contains("non-null 32-byte binary constant"), "{error}");
    }
}

#[test]
fn execution_time_is_not_a_schema_constant() {
    for zone in ["UTC", "America/Los_Angeles"] {
        let context = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new()
                .set_str("datafusion.execution.time_zone", zone),
        );
        let mut state = context.state();
        state.execution_props_mut().query_execution_start_time =
            Some("1970-01-01T00:00:00Z".parse().unwrap());
        let expressions = [datafusion::functions::datetime::expr_fn::current_date()];
        let error = arguments::simplified(&state, Vec::from(expressions)).unwrap_err();
        assert!(error.to_string().contains("bound constants"), "{error}");
    }
}
