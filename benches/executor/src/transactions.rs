//! Storage transaction boundaries at independent nesting depths and change sizes.
//! Each measured operation owns its overlay above the same immutable backend.

use crate::runtime::call;
use crate::{HEAP_PAGES, HostFunctions, KEPT, LIVE, host, runtime};
use shukuzo_executor::Executor;
use shukuzo_test_utils::bench::bench;
use sp_core::storage::StateVersion;
use sp_core::traits::WrappedRuntimeCode;
use sp_externalities::Externalities;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Ext, InMemoryBackend, OverlayedChanges};
use std::borrow::Cow;
use std::collections::BTreeMap;

const WORK: usize = 256;
const MARKER: [u8; 32] = [0xFE; 32];

#[derive(Clone, Copy)]
enum Operation {
    Start,
    Commit,
    Rollback,
}

impl Operation {
    fn name(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Commit => "commit",
            Self::Rollback => "rollback",
        }
    }

    fn run(self, ext: &mut dyn Externalities) -> Vec<u8> {
        match self {
            Self::Start => ext.storage_start_transaction(),
            Self::Commit => ext.storage_commit_transaction().expect("open transaction"),
            Self::Rollback => ext.storage_rollback_transaction().expect("open transaction"),
        }
        Vec::new()
    }
}

struct Outcome<'a> {
    keys: &'a [Vec<u8>],
    value: &'a [u8],
    marker: u8,
    depth: usize,
}

pub(crate) fn run() {
    let mut imports = String::new();
    let mut exports = String::new();
    for operation in [Operation::Start, Operation::Commit, Operation::Rollback] {
        let name = operation.name();
        imports.push_str(&format!(
            r#"(import "env" "ext_storage_{name}_transaction_version_1" (func ${name}))"#
        ));
        exports.push_str(&format!(
            r#"(func (export "{name}") (param i32 i32) (result i64) (call ${name}) (i64.const 0))"#
        ));
    }
    let wasm = host::runtime(&format!(
        r#"(module {imports}
        (memory (export "memory") 1)
        (global (export "__heap_base") i32 (i32.const 1024)) {exports})"#
    ));
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    let executor = Executor::<HostFunctions>::new(HEAP_PAGES, LIVE, KEPT, None).unwrap();
    let sdk = runtime::sdk();
    for (count, bytes) in [(0, 32), (1, 32), (16, 32), (256, 32), (16, 0), (16, 4096)] {
        let keys: Vec<_> = (0..count)
            .map(|index| {
                let mut key = vec![0xAB; 28];
                key.extend_from_slice(&(index as u32).to_le_bytes());
                key
            })
            .collect();
        let old = vec![0x11; bytes];
        let value = vec![0x5A; bytes];
        let mut rows: BTreeMap<_, _> = keys.iter().cloned().map(|key| (key, old.clone())).collect();
        let _ = rows.insert(MARKER.to_vec(), vec![0x33]);
        let backend: InMemoryBackend<BlakeTwo256> = (rows, StateVersion::V1).into();
        for parent in [0, 3, 15] {
            for operation in [Operation::Start, Operation::Commit, Operation::Rollback] {
                let depth = match operation {
                    Operation::Start => parent,
                    Operation::Commit | Operation::Rollback => parent + 1,
                };
                let initial = || {
                    let mut changes = OverlayedChanges::default();
                    for at in 0..depth {
                        changes.start_transaction();
                        Ext::new(&mut changes, &backend, None)
                            .set_storage(MARKER.to_vec(), vec![0x80 + at as u8]);
                    }
                    {
                        let mut ext = Ext::new(&mut changes, &backend, None);
                        for key in &keys {
                            ext.set_storage(key.clone(), value.clone());
                        }
                    }
                    changes
                };
                let (after, expected_value, marker_depth) = match operation {
                    Operation::Start => (depth + 1, value.as_slice(), depth),
                    Operation::Commit => (depth - 1, value.as_slice(), depth),
                    Operation::Rollback => (depth - 1, old.as_slice(), depth - 1),
                };
                let outcome = Outcome {
                    keys: &keys,
                    value: expected_value,
                    marker: if marker_depth == 0 { 0x33 } else { 0x80 + (marker_depth - 1) as u8 },
                    depth: after,
                };
                let name = format!(
                    "{} a storage transaction at depth {depth} with {count} changes of {bytes} bytes",
                    operation.name()
                );
                let iterations = WORK / count.max(1);
                let states = || (0..iterations + 2).map(|_| initial()).collect();
                measure(&format!("{name} in a runtime"), &backend, states(), &outcome, |ext| {
                    call(&executor, ext, &code, operation.name(), &[])
                });
                measure(
                    &format!("{name} through the SDK host"),
                    &backend,
                    states(),
                    &outcome,
                    |ext| call(&sdk, ext, &code, operation.name(), &[]),
                );
                measure(
                    &format!("{name} in the externalities"),
                    &backend,
                    states(),
                    &outcome,
                    |ext| operation.run(ext),
                );
            }
        }
    }
}

fn measure(
    name: &str,
    backend: &InMemoryBackend<BlakeTwo256>,
    mut states: Vec<OverlayedChanges<BlakeTwo256>>,
    expected: &Outcome<'_>,
    mut operation: impl FnMut(&mut dyn Externalities) -> Vec<u8>,
) {
    let iterations = (states.len() - 2) as u32;
    let mut changes = states.pop().unwrap();
    {
        let mut ext = Ext::new(&mut changes, backend, None);
        assert_eq!(operation(&mut ext), [0_u8; 0]);
        for key in expected.keys {
            assert_eq!(ext.storage(key).as_deref(), Some(expected.value));
        }
        assert_eq!(ext.storage(&MARKER).as_deref(), Some([expected.marker].as_slice()));
    }
    assert_eq!(changes.transaction_depth(), expected.depth, "transaction depth");
    bench(name, iterations, || {
        let mut changes = states.pop().unwrap();
        let output = operation(&mut Ext::new(&mut changes, backend, None));
        (changes, output)
    });
}
