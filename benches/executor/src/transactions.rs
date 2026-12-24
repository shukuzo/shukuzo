//! Storage transaction boundaries at independent nesting depths and change sizes.
//! Each measured operation owns its overlay above the same immutable backend.

use std::borrow::Cow;
use std::collections::BTreeMap;

use shukuzo_executor::Executor;
use sp_core::storage::StateVersion;
use sp_core::traits::WrappedRuntimeCode;
use sp_externalities::Externalities;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Ext, InMemoryBackend, OverlayedChanges};

use crate::runtime;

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
    let wasm = runtime::embedded(&format!(
        r#"(module {imports}
        (memory (export "memory") 1)
        (global (export "__heap_base") i32 (i32.const 1024)) {exports})"#
    ));
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = runtime::runtime(&fetcher);
    let executor = Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None).unwrap();
    let sdk = runtime::sdk(crate::HEAP_PAGES, crate::KEPT, None);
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
                let (depth, after) = match operation {
                    Operation::Start => (parent, parent + 1),
                    Operation::Commit | Operation::Rollback => (parent + 1, parent),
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
                let mut changes = initial();
                let _ = runtime::call(
                    &executor,
                    &mut Ext::new(&mut changes, &backend, None),
                    &code,
                    operation.name(),
                    &[],
                );
                assert_eq!(changes.transaction_depth(), after);
                let name = format!(
                    "{} a storage transaction at depth {depth} with {count} changes of {bytes} bytes",
                    operation.name()
                );
                let iterations = WORK / count.max(1);
                let states = || (0..iterations + 1).map(|_| initial()).collect();
                measure(&format!("{name} in a runtime"), &backend, states(), |ext| {
                    runtime::call(&executor, ext, &code, operation.name(), &[])
                });
                measure(&format!("{name} through the SDK host"), &backend, states(), |ext| {
                    runtime::call(&sdk, ext, &code, operation.name(), &[])
                });
                measure(&format!("{name} in the externalities"), &backend, states(), |ext| {
                    operation.run(ext)
                });
            }
        }
    }
}

pub(crate) fn measure(
    name: &str,
    backend: &InMemoryBackend<BlakeTwo256>,
    mut states: Vec<OverlayedChanges<BlakeTwo256>>,
    mut operation: impl FnMut(&mut dyn Externalities) -> Vec<u8>,
) {
    let iterations = (states.len() - 1) as u32;
    shukuzo_test_utils::bench::bench(name, iterations, || {
        let mut changes = states.pop().unwrap();
        let output = operation(&mut Ext::new(&mut changes, backend, None));
        (changes, output)
    });
}
