//! A generated development runtime that builds one block from a timestamp and a value call.

use crate::{generated, runtime, spec};
use parity_scale_codec::Encode as _;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::transaction_validity::{TransactionValidity, ValidTransaction};
use sp_storage::well_known_keys::CODE;

pub const VALUE: &[u8] = b"development:value";
pub const TIMESTAMP: &[u8] = b"development:timestamp";
pub const INITIALIZE: &str = "development_initialize_block";
pub const INHERENTS: &str = "development_inherent_extrinsics";
pub const APPLY_TIMESTAMP: &str = "development_apply_timestamp";
pub const APPLY_VALUE: &str = "development_apply_value";
pub const FINALIZE: &str = "development_finalize_block";
pub const EXECUTE: &str = "development_execute_block";

/// A call that writes its four-byte payload to `VALUE`.
pub fn extrinsic(value: u32) -> OpaqueExtrinsic {
    OpaqueExtrinsic::from_bytes(&[vec![1], value.encode()].concat().encode()).unwrap()
}

/// Raw development genesis with the generated authority and no bootnodes.
pub fn document() -> Vec<u8> {
    let mut document = spec::document("development", [(CODE.to_vec(), code())], &[]);
    let _ = document.as_object_mut().unwrap().remove("shukuzo");
    serde_json::to_vec(&document).unwrap()
}

/// Block construction uses storage for intermediate header/body data, removed before its root.
/// `Core_execute_block` logs and traps so an unexpected replay cannot succeed.
pub fn code() -> Vec<u8> {
    let version = runtime::version(
        "development",
        1,
        1,
        &[
            ("Core", 5),
            ("Metadata", 1),
            ("BlockBuilder", 6),
            ("TaggedTransactionQueue", 3),
            ("AuraApi", 1),
            ("BabeApi", 2),
            ("GrandpaApi", 3),
        ],
    );
    let mut exports = generated::exports("development", 1);
    exports.retain(|(name, _)| !matches!(*name, "Core_version" | "Core_execute_block"));
    exports.push(("Core_version", version.encode()));
    let validity: TransactionValidity = Ok(ValidTransaction {
        priority: 1,
        requires: Vec::new(),
        provides: vec![VALUE.to_vec()],
        longevity: 64,
        propagate: true,
    });
    exports.push(("TaggedTransactionQueue_validate_transaction", validity.encode()));
    let mut data = Vec::new();
    let mut put = |bytes: &[u8]| {
        let result = sp_runtime_interface::pack_ptr_and_len(data.len() as u32, bytes.len() as u32);
        data.extend_from_slice(bytes);
        result
    };
    let mut functions = String::new();
    for (name, bytes) in exports {
        let result = put(&bytes);
        functions.push_str(&format!(
            r#"(func (export "{name}") (param i32 i32) (result i64) i64.const {result})"#
        ));
    }
    let value = put(VALUE);
    let timestamp = put(TIMESTAMP);
    let header = put(b":development:header");
    let body = put(b":development:body");
    let empty = put(&[0]);
    let applied = put(&[0, 0]);
    let initialize = put(INITIALIZE.as_bytes());
    let inherents = put(INHERENTS.as_bytes());
    let apply_timestamp = put(APPLY_TIMESTAMP.as_bytes());
    let apply_value = put(APPLY_VALUE.as_bytes());
    let finalize = put(FINALIZE.as_bytes());
    let execute = put(EXECUTE.as_bytes());
    let timestamp_id = u64::from_le_bytes(*b"timstap0");
    let data: String = data.iter().map(|byte| format!("\\{byte:02x}")).collect();
    let code = wat::parse_str(format!(
        r#"(module
        (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
        (import "env" "ext_storage_clear_version_1" (func $clear (param i64)))
        (import "env" "ext_storage_root_version_2" (func $root (param i32) (result i64)))
        (import "env" "ext_trie_blake2_256_ordered_root_version_2" (func $ordered (param i64 i32) (result i32)))
        (import "env" "ext_logging_log_version_1" (func $log (param i32 i64 i64)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{data}")
        {functions}
        (func $pack (param $ptr i32) (param $len i32) (result i64)
            (i64.or (i64.extend_i32_u (local.get $ptr))
                (i64.shl (i64.extend_i32_u (local.get $len)) (i64.const 32))))
        (func $copy (param $out i32) (param $input i32) (param $len i32)
            (local $offset i32)
            (block $end
                (loop $bytes
                    (br_if $end (i32.eq (local.get $offset) (local.get $len)))
                    (i32.store8 (i32.add (local.get $out) (local.get $offset))
                        (i32.load8_u (i32.add (local.get $input) (local.get $offset))))
                    (local.set $offset (i32.add (local.get $offset) (i32.const 1)))
                    (br $bytes))))
        (func $read (param $key i64) (param $out i32) (result i32)
            (local $ptr i32) (local $len i32) (local $prefix i32)
            (local.set $ptr (i32.wrap_i64 (call $get (local.get $key))))
            (if (i32.ne (i32.load8_u (local.get $ptr)) (i32.const 1)) (then unreachable))
            (local.set $ptr (i32.add (local.get $ptr) (i32.const 1)))
            (local.set $prefix (i32.and (i32.load8_u (local.get $ptr)) (i32.const 3)))
            (if (i32.eqz (local.get $prefix))
                (then
                    (local.set $len (i32.shr_u (i32.load8_u (local.get $ptr)) (i32.const 2)))
                    (local.set $ptr (i32.add (local.get $ptr) (i32.const 1))))
                (else
                    (if (i32.ne (local.get $prefix) (i32.const 1)) (then unreachable))
                    (local.set $len (i32.shr_u (i32.load16_u (local.get $ptr)) (i32.const 2)))
                    (local.set $ptr (i32.add (local.get $ptr) (i32.const 2)))))
            (call $copy (local.get $out) (local.get $ptr) (local.get $len))
            (local.get $len))
        (func (export "Core_initialize_block") (param $input i32) (param $len i32) (result i64)
            (call $log (i32.const 2) (i64.const {initialize}) (i64.const {initialize}))
            (if (i32.ne (local.get $len) (i32.const 98)) (then unreachable))
            (call $set (i64.const {header}) (call $pack (local.get $input) (local.get $len)))
            (call $set (i64.const {body}) (i64.const {empty}))
            i64.const {empty})
        (func (export "BlockBuilder_inherent_extrinsics") (param $input i32) (param $len i32) (result i64)
            (call $log (i32.const 2) (i64.const {inherents}) (i64.const {inherents}))
            (if (i32.ne (local.get $len) (i32.const 18)) (then unreachable))
            (if (i32.ne (i32.load8_u (local.get $input)) (i32.const 4)) (then unreachable))
            (if (i64.ne (i64.load offset=1 (local.get $input)) (i64.const {timestamp_id})) (then unreachable))
            (if (i32.ne (i32.load8_u offset=9 (local.get $input)) (i32.const 32)) (then unreachable))
            (i32.store8 (i32.const 12288) (i32.const 4))
            (i32.store8 (i32.const 12289) (i32.const 36))
            (i32.store8 (i32.const 12290) (i32.const 0))
            (call $copy (i32.const 12291) (i32.add (local.get $input) (i32.const 10)) (i32.const 8))
            (call $pack (i32.const 12288) (i32.const 11)))
        (func (export "BlockBuilder_apply_extrinsic") (param $input i32) (param $len i32) (result i64)
            (local $body_len i32)
            (local.set $body_len (call $read (i64.const {body}) (i32.const 8192)))
            (if (i32.eq (i32.load8_u (i32.const 8192)) (i32.const 0))
                (then
                    (call $log (i32.const 2) (i64.const {apply_timestamp}) (i64.const {apply_timestamp}))
                    (if (i32.ne (local.get $len) (i32.const 10)) (then unreachable))
                    (if (i32.ne (i32.load8_u (local.get $input)) (i32.const 36)) (then unreachable))
                    (if (i32.ne (i32.load8_u offset=1 (local.get $input)) (i32.const 0)) (then unreachable))
                    (call $set (i64.const {timestamp}) (call $pack (i32.add (local.get $input) (i32.const 2)) (i32.const 8))))
                (else
                    (call $log (i32.const 2) (i64.const {apply_value}) (i64.const {apply_value}))
                    (if (i32.ne (i32.load8_u (i32.const 8192)) (i32.const 4)) (then unreachable))
                    (if (i32.ne (local.get $len) (i32.const 6)) (then unreachable))
                    (if (i32.ne (i32.load8_u (local.get $input)) (i32.const 20)) (then unreachable))
                    (if (i32.ne (i32.load8_u offset=1 (local.get $input)) (i32.const 1)) (then unreachable))
                    (call $set (i64.const {value}) (call $pack (i32.add (local.get $input) (i32.const 2)) (i32.const 4)))))
            (i32.store8 (i32.add (i32.const 8192) (local.get $body_len)) (i32.shl (local.get $len) (i32.const 2)))
            (call $copy (i32.add (i32.const 8193) (local.get $body_len)) (local.get $input) (local.get $len))
            (i32.store8 (i32.const 8192) (i32.add (i32.load8_u (i32.const 8192)) (i32.const 4)))
            (call $set (i64.const {body}) (call $pack (i32.const 8192) (i32.add (local.get $body_len) (i32.add (local.get $len) (i32.const 1)))))
            i64.const {applied})
        (func (export "BlockBuilder_finalize_block") (param i32 i32) (result i64)
            (local $body_len i32) (local $root i32)
            (call $log (i32.const 2) (i64.const {finalize}) (i64.const {finalize}))
            (drop (call $read (i64.const {header}) (i32.const 4096)))
            (local.set $body_len (call $read (i64.const {body}) (i32.const 8192)))
            (call $clear (i64.const {header}))
            (call $clear (i64.const {body}))
            (local.set $root (i32.wrap_i64 (call $root (i32.const 1))))
            (call $copy (i32.const 4129) (local.get $root) (i32.const 32))
            (local.set $root (call $ordered (call $pack (i32.const 8192) (local.get $body_len)) (i32.const 0)))
            (call $copy (i32.const 4161) (local.get $root) (i32.const 32))
            (call $pack (i32.const 4096) (i32.const 98)))
        (func (export "Core_execute_block") (param i32 i32) (result i64)
            (call $log (i32.const 2) (i64.const {execute}) (i64.const {execute}))
            unreachable))"#,
    ))
    .unwrap();
    runtime::embedded(code, &version)
}
