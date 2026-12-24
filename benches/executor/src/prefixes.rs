//! Prefix deletion through each host version, beside direct SDK externalities.
//! An immutable backend is shared; each call owns a fresh deletion overlay.

use std::borrow::Cow;
use std::collections::BTreeMap;

use parity_scale_codec::Encode as _;
use shukuzo_executor::Executor;
use sp_core::storage::StateVersion;
use sp_core::traits::WrappedRuntimeCode;
use sp_externalities::{Externalities as _, MultiRemovalResults};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Ext, InMemoryBackend, OverlayedChanges};

use crate::{runtime, transactions};

const WORK: usize = 256;

pub(crate) fn run() {
    let mut imports = String::new();
    let mut exports = String::new();
    for version in [1, 2, 3] {
        let (parameters, result, arguments) = match version {
            1 => ("i64", "", "(local.get $prefix)"),
            2 => ("i64 i64", "(result i64)", "(local.get $prefix) (local.get $limit)"),
            3 => (
                "i64 i64 i64",
                "(result i64)",
                "(local.get $prefix) (local.get $limit) (local.get $cursor)",
            ),
            _ => unreachable!("three storage clear-prefix versions"),
        };
        imports.push_str(&format!(r#"(import "env" "ext_storage_clear_prefix_version_{version}" (func $clear_{version} (param {parameters}) {result}))"#));
        let returned = if version == 1 { "(i64.const 0)" } else { "" };
        exports.push_str(&format!(
            r#"(func (export "clear_{version}") (param $input i32) (param i32) (result i64)
                (local $prefix i64) (local $limit i64) (local $cursor i64)
                (local.set $prefix
                    (i64.or (i64.extend_i32_u (i32.add (local.get $input) (i32.const 12)))
                        (i64.shl (i64.extend_i32_u (i32.load (local.get $input))) (i64.const 32))))
                (local.set $limit
                    (i64.or
                        (i64.extend_i32_u (i32.add (local.get $input)
                            (i32.add (i32.const 12) (i32.load (local.get $input)))))
                        (i64.shl (i64.extend_i32_u (i32.load offset=4 (local.get $input))) (i64.const 32))))
                (local.set $cursor
                    (i64.or
                        (i64.extend_i32_u (i32.add (local.get $input)
                            (i32.add (i32.const 12)
                                (i32.add (i32.load (local.get $input)) (i32.load offset=4 (local.get $input))))))
                        (i64.shl (i64.extend_i32_u (i32.load offset=8 (local.get $input))) (i64.const 32))))
                (call $clear_{version} {arguments}) {returned})"#
        ));
    }
    let wasm = runtime::embedded(&format!(
        r#"(module {imports}
        (memory (export "memory") 1)
        (global (export "__heap_base") i32 (i32.const 1024)) {exports})"#
    ));
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk(crate::HEAP_PAGES, crate::KEPT, None);
    for (count, width, bytes) in
        [(0, 4, 32), (1, 4, 32), (16, 4, 32), (256, 4, 32), (16, 4, 0), (16, 4, 4096), (16, 32, 32)]
    {
        let prefix = vec![0xAB; width];
        let keys: Vec<_> = (0..count)
            .map(|index| {
                let mut key = prefix.clone();
                key.extend_from_slice(&(index as u32).to_le_bytes());
                key
            })
            .collect();
        let value = vec![0x5A; bytes];
        for overlay in [false, true] {
            let mut rows = BTreeMap::from([(vec![0xFE; 4], vec![0x33])]);
            if !overlay {
                rows.extend(keys.iter().cloned().map(|key| (key, value.clone())));
            }
            let backend: InMemoryBackend<BlakeTwo256> = (rows, StateVersion::V1).into();
            let initial = || {
                let mut changes = OverlayedChanges::default();
                if overlay {
                    let mut ext = Ext::new(&mut changes, &backend, None);
                    for key in &keys {
                        ext.set_storage(key.clone(), value.clone());
                    }
                }
                changes
            };
            for version in [1, 2, 3] {
                let method = format!("clear_{version}");
                let mut limits = vec![None];
                if version != 1 {
                    limits.push(Some(0));
                    if count > 1 {
                        limits.push(Some((count / 2) as u32));
                    }
                }
                for limit in limits {
                    let encoded_limit = limit.encode();
                    let cursor = Option::<Vec<u8>>::None.encode();
                    let mut input = (prefix.len() as u32).to_le_bytes().to_vec();
                    input.extend_from_slice(&(encoded_limit.len() as u32).to_le_bytes());
                    input.extend_from_slice(&(cursor.len() as u32).to_le_bytes());
                    input.extend_from_slice(&prefix);
                    input.extend_from_slice(&encoded_limit);
                    input.extend_from_slice(&cursor);
                    let place = if overlay { "overlay" } else { "backend" };
                    let limit_name = match limit {
                        None => "unlimited".to_owned(),
                        Some(limit) => format!("limit {limit}"),
                    };
                    let mut changes = initial();
                    let mut ext = Ext::new(&mut changes, &backend, None);
                    let expected = encode(version, ext.clear_prefix(&prefix, limit, None));
                    let mut changes = initial();
                    let mut ext = Ext::new(&mut changes, &backend, None);
                    assert_eq!(
                        runtime::call(&executor, &mut ext, &code, &method, &input),
                        expected
                    );
                    let name = format!(
                        "clear {count} {place} values of {bytes} bytes with a {width} byte prefix using version {version} and {limit_name}"
                    );
                    let iterations = WORK / count.max(1);
                    let states = || (0..iterations + 1).map(|_| initial()).collect();
                    transactions::measure(
                        &format!("{name} in a runtime"),
                        &backend,
                        states(),
                        |ext| runtime::call(&executor, ext, &code, &method, &input),
                    );
                    transactions::measure(
                        &format!("{name} through the SDK host"),
                        &backend,
                        states(),
                        |ext| runtime::call(&sdk, ext, &code, &method, &input),
                    );
                    transactions::measure(
                        &format!("{name} in the externalities"),
                        &backend,
                        states(),
                        |ext| encode(version, ext.clear_prefix(&prefix, limit, None)),
                    );
                }
            }
        }
    }
}

fn encode(version: u32, result: MultiRemovalResults) -> Vec<u8> {
    match version {
        1 => Vec::new(),
        2 => sp_io::KillStorageResult::from(result).encode(),
        3 => result.encode(),
        _ => unreachable!("three storage clear-prefix versions"),
    }
}
