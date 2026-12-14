use super::array;
use arrow::array::AsArray as _;
use datafusion::common::{DataFusionError, ScalarValue};
use scale_info::build::Fields;
use scale_info::{Path, Registry, Type, TypeInfo, meta_type};
use shukuzo_core::schema::Schema;
use shukuzo_test_support::runtime::registry_metadata;
use sp_core::crypto::{AccountId32, Ss58Codec as _};
use std::sync::Arc;

/// A chain's own type at the SDK account's path, of another shape.
struct Foreign;

impl TypeInfo for Foreign {
    type Identity = Self;

    fn type_info() -> Type {
        Type::builder()
            .path(Path::new("AccountId32", "sp_core::crypto"))
            .composite(Fields::unnamed().field(|field| field.ty::<Vec<u8>>()))
    }
}

#[test]
fn only_the_sdk_account_takes_ss58_text() {
    let mut registry = Registry::new();
    let sdk = registry.register_type(&meta_type::<AccountId32>()).id;
    let foreign = registry.register_type(&meta_type::<Foreign>()).id;
    let metadata = Arc::new(registry_metadata(registry.into()));
    let schema =
        Schema::try_new(metadata, &[0; 32], &[("sdk", sdk), ("foreign", foreign)]).unwrap();
    let [(_, sdk), (_, foreign)] = schema.columns() else { panic!("two roots") };
    let account = AccountId32::new([7; 32]);
    let format = 42_u16.into();
    let address = account.to_ss58check_with_version(format);
    let text = ScalarValue::Utf8(Some(address.clone()));

    let encoded = array(&text, sdk, Some(format)).unwrap();
    assert_eq!(encoded.as_fixed_size_binary().value(0), AsRef::<[u8]>::as_ref(&account));
    let missing = array(&text, sdk, None).unwrap_err();
    assert_eq!(
        crate::wording(&missing).to_string(),
        "argument sdk: ss58 requires properties.ss58Format in the chain specification"
    );
    assert!(matches!(missing.find_root(), DataFusionError::Plan(_)));
    let long = ScalarValue::Utf8(Some("1".repeat(51)));
    let error = array(&long, sdk, Some(format)).unwrap_err();
    assert!(matches!(error.find_root(), DataFusionError::Plan(_)), "{error}");
    assert_eq!(
        crate::wording(&error).to_string(),
        "argument sdk: SS58 account exceeds 50 characters"
    );
    for (number, invalid, reason) in [
        (105_u16, address.as_str(), "expected SS58 prefix 105"),
        (42, "0", "invalid base58 character"),
        (42, "1", "invalid length or leading zeroes"),
        (42, "5CDvHBym6RLoxTdX9MS1acpaDbNxaFagqM5LpBiFGjWT6o1m", "invalid checksum"),
    ] {
        let value = ScalarValue::Utf8(Some(invalid.into()));
        let error = array(&value, sdk, Some(number.into())).unwrap_err();
        assert!(matches!(error.find_root(), DataFusionError::Plan(_)), "{error}");
        assert_eq!(
            crate::wording(&error).to_string(),
            format!("argument sdk: from_ss58: '{invalid}': {reason}")
        );
    }
    assert!(matches!(
        array(&text, foreign, Some(format)),
        Err(DataFusionError::Plan(message)) if message == "argument cannot convert Utf8 to Binary"
    ));
}
