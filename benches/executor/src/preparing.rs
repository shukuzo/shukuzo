//! Cold runtime preparation of runtimes with an embedded version and of runtimes without one,
//! whose version the SDK reads by calling `Core_version`.

use std::borrow::Cow;

use sc_executor::RuntimeVersionOf as _;
use sc_executor_common::runtime_blob::RuntimeBlob;
use shukuzo_executor::Executor;
use sp_core::traits::{RuntimeCode, WrappedRuntimeCode};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::BasicExternalities;

use crate::versions;

const CALLS: u32 = 1;

pub(crate) fn run() {
    for (name_bytes, apis, padding) in versions::CASES {
        let expected = versions::version(name_bytes, apis, 2468, 11);
        let legacy = versions::module(&expected, padding);
        for embedded in [true, false] {
            let wasm = if embedded {
                sp_version::embed::embed_runtime_version(&legacy, expected.clone()).unwrap()
            } else {
                legacy.clone()
            };
            let blob = RuntimeBlob::new(&wasm).unwrap();
            assert_eq!(
                sc_executor::read_embedded_version(&blob).unwrap(),
                embedded.then(|| expected.clone()),
            );
            let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
            let hash = BlakeTwo256::hash(&wasm).as_bytes().to_vec();
            for heap_pages in [None, Some(0), Some(16)] {
                let code = RuntimeCode { code_fetcher: &fetcher, hash: hash.clone(), heap_pages };
                let form = if embedded { "embedded metadata" } else { "Core_version" };
                let heap = match heap_pages {
                    None => format!(
                        "the default {HEAP_PAGES} extra heap pages",
                        HEAP_PAGES = crate::HEAP_PAGES
                    ),
                    Some(pages) => format!("{pages} declared extra heap pages"),
                };
                let name = format!(
                    "prepare a new executor's runtime through {form} with {name_bytes} byte names and {apis} APIs and {padding} padding bytes using {heap}"
                );
                let mut ext = BasicExternalities::new_empty();
                let mut ours = || {
                    Executor::try_new(crate::HEAP_PAGES, crate::LIVE, crate::KEPT, None)
                        .unwrap()
                        .runtime_version(&mut ext, &code)
                        .unwrap()
                };
                assert_eq!(ours(), expected);
                shukuzo_test_utils::bench::bench(&format!("{name} in the executor"), CALLS, ours);
                let mut sdk = || {
                    versions::sdk(crate::KEPT.get() as usize)
                        .runtime_version(&mut ext, &code)
                        .unwrap()
                };
                assert_eq!(sdk(), expected);
                shukuzo_test_utils::bench::bench(
                    &format!("{name} with the SDK executor"),
                    CALLS,
                    sdk,
                );
            }
        }
    }
}
