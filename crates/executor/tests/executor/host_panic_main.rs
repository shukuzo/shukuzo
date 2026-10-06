//! A shipped-profile executable that checks the SDK and Shukuzo host panic boundary.

mod host_panic;
mod wasm;

use core::num::NonZeroU32;
use std::process::ExitCode;

use sc_executor::{HeapAllocStrategy, WasmExecutor};
use shukuzo_executor::Executor;
use sp_io::SubstrateHostFunctions;

fn main() -> ExitCode {
    sp_panic_handler::set("", env!("CARGO_PKG_VERSION"));
    let arm = std::env::args().nth(1);
    match arm.as_deref() {
        None => assert_eq!(ours(), sdk()),
        Some("ours") => {
            let _ = ours();
        }
        Some("sdk") => {
            let _ = sdk();
        }
        Some("unrelated") => panic!("unrelated panic outside the executor"),
        Some(_) => return ExitCode::FAILURE,
    }
    ExitCode::SUCCESS
}

fn ours() -> String {
    let executor =
        Executor::<SubstrateHostFunctions>::new(0, NonZeroU32::MIN, NonZeroU32::MIN, None)
            .expect("Shukuzo executor");
    let trap = host_panic::check(&executor);
    println!("Shukuzo: {trap}; state unchanged and retry succeeded");
    trap
}

fn sdk() -> String {
    let executor = WasmExecutor::<SubstrateHostFunctions>::builder()
        .with_onchain_heap_alloc_strategy(HeapAllocStrategy::Static { extra_pages: 0 })
        .with_max_runtime_instances(1)
        .with_runtime_cache_size(1)
        .build();
    let trap = host_panic::check(&executor);
    println!("SDK: {trap}; state unchanged and retry succeeded");
    trap
}
