//! Executor construction without a compile cache, and with one over fresh directory paths.

use std::borrow::Cow;
use std::path::Path;

use shukuzo_executor::Executor;
use sp_core::traits::{CodeExecutor, WrappedRuntimeCode};
use sp_state_machine::BasicExternalities;

use crate::runtime;

const CALLS: u32 = 4;

pub(crate) fn run() {
    let executor = |cache: Option<&Path>| {
        Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, cache).unwrap()
    };
    let sdk = |cache: Option<&Path>| runtime::sdk(crate::HEAP_PAGES, crate::KEPT, cache);
    shukuzo_test_utils::bench::bench("create an executor", 10, || executor(None));
    shukuzo_test_utils::bench::bench("create the SDK executor", 10, || sdk(None));
    for existing in [false, true] {
        for depth in [0, 4, 16] {
            construct("the executor", existing, depth, |path| executor(Some(path)));
            construct("the SDK builder", existing, depth, |path| sdk(Some(path)));
        }
    }
}

fn construct<E: CodeExecutor>(
    route: &str,
    existing: bool,
    depth: usize,
    build: impl Fn(&Path) -> E,
) {
    let temporary = tempfile::Builder::new()
        .prefix("cacheinit-")
        .tempdir_in(shukuzo_test_utils::directory::build())
        .unwrap();
    let mut parent = temporary.path().to_path_buf();
    parent.extend(core::iter::repeat_n("d", depth));
    std::fs::create_dir_all(&parent).unwrap();
    let paths: Vec<_> =
        (0..CALLS + 2).map(|index| parent.join(format!("cache-{index:04}"))).collect();
    if existing {
        for path in &paths {
            std::fs::create_dir_all(path.join("wasmtime")).unwrap();
        }
    }
    let mut remaining = paths.iter();
    let mut create = || build(remaining.next().unwrap());
    let wasm = runtime::embedded(
        r#"(module
        (memory (export "memory") 1)
        (global (export "__heap_base") i32 (i32.const 1024))
        (data (i32.const 0) "Z")
        (func (export "answer") (param i32 i32) (result i64) (i64.const 0x100000000)))"#,
    );
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let mut ext = BasicExternalities::new_empty();
    let answer = runtime::call(&create(), &mut ext, &runtime::runtime(&fetcher), "answer", &[]);
    assert_eq!(answer, [b'Z']);
    let placement = if existing { "an existing empty directory" } else { "a new directory" };
    shukuzo_test_utils::bench::bench(
        &format!(
            "construct {route} with a compile cache in {placement} below {depth} extra directory levels in {} path bytes",
            paths[0].as_os_str().len()
        ),
        CALLS,
        create,
    );
}
