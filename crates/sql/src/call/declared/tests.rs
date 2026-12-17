use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use datafusion::common::{DataFusionError, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, LogicalPlan, ScalarUDF};
use frame_metadata::v15;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode as _;
use scale_info::build::Fields;
use scale_info::{Path, Registry, Type, TypeInfo};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::Shape;
use shukuzo_core::schema::declaration::Tree;
use shukuzo_core::ss58::Format;
use shukuzo_test_support::runtime;
use sp_core::crypto::{AccountId32, Ss58Codec as _};

use crate::call::declared::{self, InputShape};
use crate::call::{Callable, Target};
use crate::history::tests::{bodies, runtimes};

async fn method(session: &crate::session::Session, sql: &str) -> Arc<ScalarUDF> {
    let (plan, _) = session.prepare(sql, Vec::new(), false).await.unwrap();
    let LogicalPlan::Projection(projection) = plan else { panic!("expected a projection") };
    let [Expr::ScalarFunction(call)] = projection.expr.as_slice() else {
        panic!("expected one method call")
    };
    Arc::clone(&call.func)
}

#[tokio::test]
async fn null_arguments_follow_the_method_declaration() {
    let mut metadata = bodies::signing::<bodies::wire::Ledger, bodies::wire::Call>(
        scale_info::meta_type::<Option<u32>>(),
        scale_info::meta_type::<u32>(),
        Vec::new(),
    );
    let optional = metadata.extrinsic.address_ty;
    let required = metadata.extrinsic.signature_ty;
    metadata.apis.push(v15::RuntimeApiMetadata {
        name: "Api".into(),
        methods: vec![v15::RuntimeApiMethodMetadata {
            name: "page".into(),
            inputs: vec![
                v15::RuntimeApiMethodParamMetadata { name: "start".into(), ty: optional },
                v15::RuntimeApiMethodParamMetadata { name: "limit".into(), ty: required },
                v15::RuntimeApiMethodParamMetadata { name: "end".into(), ty: optional },
            ],
            output: required,
            docs: Vec::new(),
        }],
        docs: Vec::new(),
    });
    let state = |spec| {
        let code = runtime::metadata_code(spec, 1, metadata.clone().into());
        BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), code)])
    };
    let states = [state(1), state(2)];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let session = crate::session::Head::new(store).session(None, 64 << 20).unwrap().unwrap();
    let function = method(&session, "SELECT Api.page(NULL, 50, NULL)").await;
    let binding = function.inner().downcast_ref::<Callable>().unwrap();
    let Target::Method(methods) = binding.target().unwrap() else { panic!("expected method") };
    let mut charge = methods.charge().unwrap();
    let null = ColumnarValue::Scalar(ScalarValue::Null);
    let limit = ColumnarValue::Scalar(ScalarValue::UInt32(Some(50)));
    let mut input =
        |args: &[ColumnarValue]| methods.input(&binding.0.scope, args, 0, 0, &mut charge).unwrap();
    assert!(input(&[limit.clone(), null.clone(), limit.clone()]).is_none());
    let (_, bytes) =
        input(&[null.clone(), limit, null.clone()]).expect("optional NULL calls the method");
    assert_eq!(bytes, (None::<u32>, 50_u32, None::<u32>).encode());
    let bad = ColumnarValue::Scalar(ScalarValue::Utf8(Some(String::from("bad"))));
    let error =
        methods.input(&binding.0.scope, &[null.clone(), bad, null], 0, 1, &mut charge).unwrap_err();
    assert!(crate::wording(&error).to_string().starts_with("block 1 (spec 2):"), "{error}");

    let hash = Tree::Option(Box::new(Tree::Bytes(Some(32))));
    let domain = Shape::bound("hash", &hash, &mut charge).unwrap().column().unwrap();
    let text = ScalarValue::Utf8(None);
    let encoded = declared::encode_argument(&domain, &text, None, &mut charge).unwrap();
    assert_eq!(encoded, None::<[u8; 32]>.encode());
}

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
    let sdk_domain = Shape::bound("sdk", &sdk_tree.root, &mut charge).unwrap().column().unwrap();
    let foreign_domain =
        Shape::bound("foreign", &foreign_tree.root, &mut charge).unwrap().column().unwrap();
    let account = AccountId32::new([7; 32]);
    let format = Format::bind(42).unwrap();
    let address = account.to_ss58check_with_version(42_u16.into());
    let text = ScalarValue::Utf8(Some(address.clone()));

    let encoded = declared::encode_argument(&sdk_domain, &text, Some(format), &mut charge).unwrap();
    assert_eq!(encoded.as_slice(), AsRef::<[u8]>::as_ref(&account));
    let missing = declared::encode_argument(&sdk_domain, &text, None, &mut charge).unwrap_err();
    assert!(matches!(missing.find_root(), DataFusionError::Plan(_)));
    assert_eq!(
        format!("{}", crate::wording(&missing)),
        "argument sdk: ss58 requires properties.ss58Format in the chain specification"
    );
    let long = ScalarValue::Utf8(Some("1".repeat(51)));
    let error =
        declared::encode_argument(&sdk_domain, &long, Some(format), &mut charge).unwrap_err();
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

#[test]
fn optional_sdk_account_argument_accepts_fixed_binary_from_ss58() {
    let mut registry = Registry::new();
    let optional_id = registry.register_type(&scale_info::meta_type::<Option<AccountId32>>()).id;
    let metadata = runtime::registry_metadata(registry.into());
    let runtime = shukuzo_core::schema::declaration::Runtime::read(&metadata.1).unwrap();
    let tree = runtime.tree(optional_id).unwrap();
    let mut charge = Charge::default();
    let domain = Shape::bound("sdk", &tree.root, &mut charge).unwrap().column().unwrap();
    let account = AccountId32::new([7; 32]);
    let format = Format::bind(42).unwrap();
    let value = ScalarValue::FixedSizeBinary(32, Some(AsRef::<[u8]>::as_ref(&account).to_vec()));

    let encoded = declared::encode_argument(&domain, &value, Some(format), &mut charge).unwrap();
    assert_eq!(encoded, Some(account).encode());
}

#[tokio::test]
async fn absent_method_names_the_requested_block_and_every_declaration() {
    let mut metadata = bodies::metadata(scale_info::meta_type::<[u8; 32]>(), Vec::new());
    metadata.apis.push(v15::RuntimeApiMetadata {
        name: "Api".into(),
        methods: vec![v15::RuntimeApiMethodMetadata {
            name: "foo".into(),
            inputs: Vec::new(),
            output: metadata.ty,
            docs: Vec::new(),
        }],
        docs: Vec::new(),
    });
    let state = |code| BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), code)]);
    let present = state(runtime::metadata_code(1, 1, metadata.clone().into()));
    metadata.apis[0].name = "Other".into();
    let other = state(runtime::metadata_code(2, 1, metadata.into()));
    let absent = state(runtime::metadata_code(3, 1, runtime::empty_metadata()));
    let states = [present.clone(), other, absent, present];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let owner = crate::session::Head::new(store);
    let session = owner.session(None, 64 << 20).unwrap().unwrap();
    let function = method(&session, "SELECT Api.foo()").await;
    let binding = function.inner().downcast_ref::<Callable>().unwrap();
    let Target::Method(methods) = binding.target().unwrap() else { panic!("expected a method") };
    let view = &binding.0.scope.view;
    assert_eq!(methods.index(view, 0).unwrap(), 0);
    let error = methods.index(view, 1).unwrap_err();
    assert_eq!(
        crate::wording(&error).to_string(),
        "runtime API Api.foo is not declared at block 1. It is declared over blocks 0 to 0, 3 to 3."
    );
    let error = methods.index(view, 2).unwrap_err();
    assert_eq!(
        crate::wording(&error).to_string(),
        "runtime API Api.foo is not declared at block 2: the runtime's metadata there declares no runtime API. It is declared over blocks 0 to 0, 3 to 3."
    );
}

fn listing(size: usize) -> (shukuzo_test_utils::directory::Scratch, Arc<shukuzo_store::Store>) {
    let mut metadata = bodies::metadata(scale_info::meta_type::<u32>(), Vec::new());
    let method = |name: &str, docs| v15::RuntimeApiMethodMetadata {
        name: name.to_owned(),
        inputs: vec![v15::RuntimeApiMethodParamMetadata {
            name: "key".into(),
            ty: metadata.extrinsic.address_ty,
        }],
        output: metadata.outer_enums.event_enum_ty,
        docs,
    };
    metadata.apis.push(v15::RuntimeApiMetadata {
        name: "Api".into(),
        methods: vec![method("one", Vec::new()), method("two", vec!["x".repeat(size)])],
        docs: Vec::new(),
    });
    let code = runtime::metadata_code(1, 1, metadata.into());
    let state = BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), code)]);
    let (directory, store, _, _, _) =
        runtimes::setup(&[state], serde_json::json!({}), serde_json::json!({}), 0);
    (directory, store)
}

#[tokio::test]
async fn typed_planning_reads_only_the_method() {
    let (_directory, store) = listing(0);
    let reads = crate::probe::tests::Watch::outers(&store);
    let head = crate::session::Head::new(store);
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let control = Arc::clone(session.control());
    let _schema = session.schema("SELECT Api.one(1)", Vec::new()).await.unwrap();
    assert_eq!(reads.passes(), 0);
    assert_eq!((control.blocks_read(), control.bytes_fetched()), (0, 0));
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let stream = session.stream("SELECT Ledger.Events(block => 0)", Vec::new()).await.unwrap();
    assert_eq!(reads.passes(), 0);
    let rows = stream.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(rows[0].num_rows(), 1);
    assert_eq!(reads.passes(), 1);
}

#[tokio::test]
async fn routines_resolve_matching_names() {
    let (_directory, store) = listing(0);
    let head = crate::session::Head::new(Arc::clone(&store));
    for (table, column, expected) in
        [("routines", "routine_name", 1), ("parameters", "specific_name", 2)]
    {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let reads = crate::probe::tests::Watch::functions(&store);
        let sql = format!(
            "SELECT {column} FROM information_schema.{table} WHERE {column} LIKE 'Api.on%'"
        );
        let stream = session.stream(&sql, Vec::new()).await.unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(
            batches.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(),
            expected
        );
        assert_eq!(reads.passes(), 1);
    }
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let stream = session
        .stream("SELECT routine_name FROM information_schema.routines", Vec::new())
        .await
        .unwrap();
    let names: Vec<String> = stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| {
            let column = batch.column(0).as_string::<i32>();
            (0..batch.num_rows()).map(|row| column.value(row).to_owned()).collect::<Vec<_>>()
        })
        .collect();
    for expected in ["abs", "count", "row_number", "Api.one", "Api.two"] {
        assert!(names.iter().any(|name| name == expected), "missing {expected}");
    }
}

#[tokio::test]
async fn routine_memory_refusal_keeps_the_account_error() {
    let limit = 1 << 20;
    let (_directory, store) = listing(limit * 2);
    let head = crate::session::Head::new(store);
    let session = head.session(None, limit).unwrap().unwrap();
    let sql = "SELECT data_type FROM information_schema.routines WHERE routine_name = 'Api.two'";
    let stream = session.stream(sql, Vec::new()).await.unwrap();
    let error = stream.try_collect::<Vec<_>>().await.unwrap_err();
    let status = tonic::Status::from(crate::error::wording(&error));
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert!(status.message().contains("Api.two"), "{status}");
    assert!(status.message().contains("when declared call asked for"), "{status}");
}
