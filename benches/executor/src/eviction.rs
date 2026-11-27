//! Calls across runtime working sets below, at and above retained-cache capacity.

use crate::runtime::call;
use crate::versions::Code;
use crate::{HEAP_PAGES, HostFunctions, LIVE, versions};
use core::num::NonZeroU32;
use parity_scale_codec::Encode;
use shukuzo_executor::Executor;
use shukuzo_test_utils::bench::bench;
use sp_core::traits::{CodeExecutor, RuntimeCode};
use sp_externalities::Externalities;
use sp_state_machine::BasicExternalities;
use sp_version::RuntimeVersion;

const WORK: usize = 16;

pub(crate) fn run() {
    for kept in [1, 2, 4] {
        for working in [1, 2, 4, 16] {
            for padding in [0, 4096, 65536] {
                let declarations: Vec<_> = (0..working)
                    .map(|index| RuntimeVersion {
                        spec_name: "cached".into(),
                        impl_name: "cached".into(),
                        spec_version: 1000 + index as u32,
                        transaction_version: 11 + index as u32,
                        system_version: 1,
                        apis: vec![(sp_crypto_hashing::blake2_64(b"Core"), 4)].into(),
                        ..Default::default()
                    })
                    .collect();
                let expected: Vec<_> = declarations.iter().map(Encode::encode).collect();
                let fetchers: Vec<_> = declarations
                    .iter()
                    .map(|version| {
                        Code::new(
                            sp_version::embed::embed_runtime_version(
                                &versions::module(version, padding),
                                version.clone(),
                            )
                            .unwrap(),
                        )
                    })
                    .collect();
                let codes: Vec<_> = fetchers.iter().map(Code::runtime).collect();
                let executor = Executor::<HostFunctions>::new(
                    HEAP_PAGES,
                    LIVE,
                    NonZeroU32::new(kept as u32).unwrap(),
                    None,
                )
                .unwrap();
                let sdk = versions::sdk(kept);
                let mut ext = BasicExternalities::new_empty();
                let misses = if working > kept { working } else { 0 };
                let name = format!(
                    "call Core_version of {working} runtime identities with {kept} runtimes retained and {padding} padding bytes"
                );
                measure(
                    &executor,
                    &mut ext,
                    &codes,
                    &fetchers,
                    &expected,
                    misses,
                    &format!("{name} in the executor"),
                );
                measure(
                    &sdk,
                    &mut ext,
                    &codes,
                    &fetchers,
                    &expected,
                    misses,
                    &format!("{name} with the SDK executor"),
                );
            }
        }
    }
}

fn measure(
    executor: &impl CodeExecutor,
    ext: &mut dyn Externalities,
    codes: &[RuntimeCode<'_>],
    fetchers: &[Code],
    expected: &[Vec<u8>],
    misses: usize,
    name: &str,
) {
    let fetches = || fetchers.iter().map(Code::fetches).sum::<usize>();
    let mut cycle = || {
        codes.iter().map(|code| call(executor, ext, code, "Core_version", &[])).collect::<Vec<_>>()
    };
    assert_eq!(cycle(), expected);
    let before = fetches();
    assert_eq!(cycle(), expected);
    assert_eq!(fetches() - before, misses, "preparations in one primed cycle");
    let iterations = (WORK / codes.len()) as u32;
    let before = fetches();
    bench(name, iterations, cycle);
    assert_eq!(
        fetches() - before,
        misses * (iterations as usize + 1),
        "preparations in warm and measured cycles"
    );
}
