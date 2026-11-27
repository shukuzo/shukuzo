//! Concurrent first version reads join preparation before every caller returns.

use crate::{HEAP_PAGES, HostFunctions, LIVE, versions};
use core::num::NonZeroU32;
use core::sync::atomic::{AtomicUsize, Ordering};
use sc_executor::RuntimeVersionOf;
use shukuzo_executor::Executor;
use shukuzo_test_utils::bench::bench;
use sp_core::traits::{FetchRuntimeCode, RuntimeCode};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::BasicExternalities;
use sp_version::RuntimeVersion;
use std::borrow::Cow;
use std::sync::Barrier;

const CALLS: u32 = 1;

struct Source {
    bytes: Vec<u8>,
    hash: Vec<u8>,
    version: RuntimeVersion,
    fetches: AtomicUsize,
}

impl FetchRuntimeCode for Source {
    fn fetch_runtime_code(&self) -> Option<Cow<'_, [u8]>> {
        let _ = self.fetches.fetch_add(1, Ordering::Relaxed);
        Some(Cow::Borrowed(&self.bytes))
    }
}

pub(crate) fn run() {
    for count in [1, 2, 4, 16] {
        for shared in [true, false] {
            if count == 1 && !shared {
                continue;
            }
            for (padding, apis) in [(0, 1), (65536, 1), (0, 64)] {
                let identities = if shared { 1 } else { count };
                let sources: Vec<_> = (0..identities)
                    .map(|index| {
                        let mut declarations = vec![(sp_crypto_hashing::blake2_64(b"Core"), 4)];
                        declarations.extend(
                            (1..apis).map(|index| ((index as u64).to_le_bytes(), index as u32)),
                        );
                        let version = RuntimeVersion {
                            spec_name: "parallel".to_owned().into(),
                            impl_name: "parallel".to_owned().into(),
                            spec_version: 1000 + index as u32,
                            transaction_version: 11 + index as u32,
                            system_version: 1,
                            apis: declarations.into(),
                            ..Default::default()
                        };
                        let bytes = sp_version::embed::embed_runtime_version(
                            &versions::module(&version, padding),
                            version.clone(),
                        )
                        .unwrap();
                        Source {
                            hash: BlakeTwo256::hash(&bytes).as_bytes().to_vec(),
                            bytes,
                            version,
                            fetches: AtomicUsize::new(0),
                        }
                    })
                    .collect();
                let placement = if shared { "one shared identity" } else { "distinct identities" };
                let name = format!(
                    "prepare {identities} runtime identities for {count} callers using {placement}, {apis} APIs and {padding} padding bytes"
                );
                let states: Vec<_> = (0..CALLS + 2)
                    .map(|_| {
                        Executor::<HostFunctions>::new(
                            HEAP_PAGES,
                            LIVE,
                            NonZeroU32::new(identities as u32).unwrap(),
                            None,
                        )
                        .unwrap()
                    })
                    .collect();
                measure(states, &sources, count, shared, &format!("{name} in the executor"));
                let states = (0..CALLS + 2).map(|_| versions::sdk(identities)).collect();
                measure(states, &sources, count, shared, &format!("{name} with the SDK executor"));
            }
        }
    }
}

fn measure<E: RuntimeVersionOf + Sync>(
    mut states: Vec<E>,
    sources: &[Source],
    count: usize,
    shared: bool,
    name: &str,
) {
    let fetches =
        || sources.iter().map(|source| source.fetches.load(Ordering::Relaxed)).sum::<usize>();
    let mut operation = || {
        let executor = states.pop().unwrap();
        let versions = callers(&executor, sources, count, shared);
        (executor, versions)
    };
    let expected: Vec<_> =
        (0..count).map(|index| sources[if shared { 0 } else { index }].version.clone()).collect();
    let before = fetches();
    let (prepared, actual) = operation();
    assert_eq!(actual, expected);
    drop(prepared);
    assert_eq!(fetches() - before, sources.len(), "one preparation per identity");
    let before = fetches();
    bench(name, CALLS, operation);
    assert_eq!(
        fetches() - before,
        sources.len() * (CALLS as usize + 1),
        "preparations in warm and measured rounds"
    );
    assert!(states.is_empty());
}

#[expect(
    clippy::disallowed_methods,
    reason = "the benchmark owns and joins every concurrent caller"
)]
fn callers<E: RuntimeVersionOf + Sync>(
    executor: &E,
    sources: &[Source],
    count: usize,
    shared: bool,
) -> Vec<RuntimeVersion> {
    let ready = Barrier::new(count);
    std::thread::scope(|scope| {
        let mut callers = Vec::with_capacity(count);
        for index in 0..count {
            let source = &sources[if shared { 0 } else { index }];
            let ready = &ready;
            callers.push(scope.spawn(move || {
                let code = RuntimeCode {
                    code_fetcher: source,
                    hash: source.hash.clone(),
                    heap_pages: None,
                };
                let mut ext = BasicExternalities::new_empty();
                let _ = ready.wait();
                executor.runtime_version(&mut ext, &code).unwrap()
            }));
        }
        callers.into_iter().map(|caller| caller.join().unwrap()).collect()
    })
}
