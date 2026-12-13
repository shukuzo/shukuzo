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
    let text = ScalarValue::Utf8(Some(account.to_ss58check()));

    let encoded = array(&text, sdk).unwrap();
    assert_eq!(encoded.as_fixed_size_binary().value(0), AsRef::<[u8]>::as_ref(&account));
    assert!(matches!(
        array(&text, foreign),
        Err(DataFusionError::Plan(message)) if message == "argument cannot convert Utf8 to Binary"
    ));
}
