use datafusion::common::{DataFusionError, ScalarValue};
use scale_info::build::Fields;
use scale_info::{Path, Registry, Type, TypeInfo};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::ss58::Format;
use shukuzo_test_support::runtime;
use sp_core::crypto::{AccountId32, Ss58Codec as _};

use crate::call::declared::{self, InputShape};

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
    let sdk_id = registry.register_type(&scale_info::meta_type::<AccountId32>()).id;
    let foreign_id = registry.register_type(&scale_info::meta_type::<Foreign>()).id;
    let metadata = runtime::registry_metadata(registry.into());
    let runtime = shukuzo_core::schema::declaration::Runtime::read(&metadata.1).unwrap();
    let sdk_tree = runtime.tree(sdk_id).unwrap();
    let foreign_tree = runtime.tree(foreign_id).unwrap();
    let mut charge = Charge::default();
    let sdk_decl = Declaration::bound("sdk", &(&sdk_tree).into(), &mut charge).unwrap();
    let foreign_decl = Declaration::bound("foreign", &(&foreign_tree).into(), &mut charge).unwrap();
    let sdk_domain = Domain::new_charged(core::slice::from_ref(&sdk_decl), &mut charge).unwrap();
    let foreign_domain =
        Domain::new_charged(core::slice::from_ref(&foreign_decl), &mut charge).unwrap();
    let account = AccountId32::new([7; 32]);
    let format = Format::bind(42).unwrap();
    let address = account.to_ss58check_with_version(42_u16.into());
    let text = ScalarValue::Utf8(Some(address.clone()));

    let encoded =
        declared::encode_argument(&sdk_decl, &sdk_domain, &text, Some(format), &mut charge)
            .unwrap();
    assert_eq!(encoded.as_slice(), AsRef::<[u8]>::as_ref(&account));
    let missing =
        declared::encode_argument(&sdk_decl, &sdk_domain, &text, None, &mut charge).unwrap_err();
    assert!(matches!(missing.find_root(), DataFusionError::Plan(_)));
    assert_eq!(
        format!("{}", crate::wording(&missing)),
        "argument sdk: ss58 requires properties.ss58Format in the chain specification"
    );
    let long = ScalarValue::Utf8(Some("1".repeat(51)));
    let error = declared::encode_argument(&sdk_decl, &sdk_domain, &long, Some(format), &mut charge)
        .unwrap_err();
    assert!(matches!(error.find_root(), DataFusionError::Plan(_)), "{error}");
    assert_eq!(
        format!("{}", crate::wording(&error)),
        "argument sdk: SS58 account exceeds 50 characters"
    );
    for (number, invalid, reason) in [
        (105_u16, address.as_str(), "expected SS58 prefix 105"),
        (42, "0", "invalid base58 character"),
        (42, "1", "invalid length or leading zeroes"),
        (42, "5CDvHBym6RLoxTdX9MS1acpaDbNxaFagqM5LpBiFGjWT6o1m", "invalid checksum"),
    ] {
        let value = ScalarValue::Utf8(Some(invalid.into()));
        let error = declared::encode_argument(
            &sdk_decl,
            &sdk_domain,
            &value,
            Some(Format::bind(number).unwrap()),
            &mut charge,
        )
        .unwrap_err();
        assert!(matches!(error.find_root(), DataFusionError::Plan(_)), "{error}");
        assert_eq!(
            format!("{}", crate::wording(&error)),
            format!("argument sdk: from_ss58: '{invalid}': {reason}")
        );
    }
    assert!(matches!(
        declared::array(&text, foreign_domain.field(), InputShape::Ordinary),
        Err(DataFusionError::Plan(message)) if message == "argument cannot convert Utf8 to BinaryView"
    ));
}
