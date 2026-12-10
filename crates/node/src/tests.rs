//! Fixtures for the node's unit tests.

use shukuzo_store::chain::Request;
use std::sync::Arc;

pub(crate) const RANDOMNESS: shukuzo_store::Randomness =
    shukuzo_store::Randomness { identity: [0x70; 32] };

/// One process-owned executor; clones share the SDK runtime cache and the build's compiled artifacts.
pub(crate) fn executor() -> shukuzo_executor::Executor<shukuzo_store::runtime::HostFunctions> {
    static EXECUTOR: std::sync::LazyLock<
        shukuzo_executor::Executor<shukuzo_store::runtime::HostFunctions>,
    > = std::sync::LazyLock::new(|| {
        shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES)
    });
    EXECUTOR.clone()
}

pub(crate) fn chain(
    hard_forks: &[sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>],
) -> Request {
    Request::new(
        &shukuzo_test_support::spec::small(hard_forks),
        &executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap()
    .0
}

/// The service command of `arguments`, after the program name, over the chain `document`, and
/// the node's configuration of it on the current Tokio runtime. A test that syncs in full or
/// runs another JSON-RPC method set sets the configuration's own field, as the node decides both.
pub(crate) fn configured(
    document: &[u8],
    arguments: &[&str],
) -> (crate::cli::Run, sc_service::Configuration) {
    let mut line = vec![std::ffi::OsString::from("shukuzo")];
    line.extend(arguments.iter().map(std::ffi::OsString::from));
    let crate::cli::Command::Run(run) = crate::cli::options::parse(&line).unwrap().command else {
        panic!("the service command")
    };
    let config = crate::cli::configuration(
        &run,
        crate::cli::chain_spec(document).unwrap(),
        core::num::NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    (run, config)
}

/// A state and a closing pool of their own for one store, so no other test's work runs on
/// their threads.
pub(crate) fn pools() -> shukuzo_store::Pools {
    let pool = || Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    shukuzo_store::Pools {
        state: pool(),
        closing: pool(),
        effects: shukuzo_store::sync::testing::observed,
    }
}

/// A bootstrap awaiting closing, followed by one authenticated block with unchanged state.
pub(crate) fn closing_store() -> (
    shukuzo_test_utils::directory::Scratch,
    Arc<shukuzo_store::Store>,
    shukuzo_store::finality::Finalized,
) {
    closing_store_over(pools())
}

/// Runs `fault` once, in place of the next synchronization under `root` while the returned
/// registration lives: in a store's closing pass, the first file the pass writes.
pub(crate) fn at_next_sync(
    root: &std::path::Path,
    fault: impl FnOnce() + Send + 'static,
) -> shukuzo_store::sync::testing::Observing {
    let fault = parking_lot::Mutex::new(Some(fault));
    let observer: shukuzo_store::sync::testing::Observer = Arc::new(move |_, _, _| {
        let taken = fault.lock().take();
        if let Some(fault) = taken {
            fault();
        }
    });
    shukuzo_store::sync::testing::observe(root, observer)
}

/// [`closing_store`] over the state and closing `pools`.
pub(crate) fn closing_store_over(
    pools: shukuzo_store::Pools,
) -> (
    shukuzo_test_utils::directory::Scratch,
    Arc<shukuzo_store::Store>,
    shukuzo_store::finality::Finalized,
) {
    use shukuzo_test_support::{history, spec};
    let initial = chain(&[spec::small_genesis()]);
    let next = history::child(initial.genesis(), initial.genesis().state_root);
    let (chain, storage) = Request::new(
        &spec::small(&[spec::small_genesis(), spec::fork(1, (next.hash(), 1))]),
        &executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = shukuzo_store::Store::open(
        directory.path(),
        chain,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools,
            budgets: shukuzo_store::Budgets { cache_bytes: crate::service::CACHE_BYTES },
        },
        None,
        &RANDOMNESS,
    )
    .unwrap();
    let mut authorities = store.authority_set();
    let genesis =
        authorities.advance(core::slice::from_ref(store.chain().genesis()), None).unwrap().unwrap();
    let finalized = authorities.advance(&[next], None).unwrap().unwrap();
    {
        let _import_guard = store.import_lock().write();
        let _ = store
            .bootstrap(
                shukuzo_store::genesis::rows(storage, sp_storage::StateVersion::V1).map(Ok),
                &genesis,
                None,
            )
            .unwrap();
    }
    (directory, store, finalized)
}

/// Sets the store directory's mode, so a closing that writes into it fails while the mode refuses
/// writes.
pub(crate) fn store_mode(directory: &std::path::Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(directory, std::fs::Permissions::from_mode(mode)).unwrap();
}

pub(crate) fn closing_commit(
    store: &shukuzo_store::Store,
    finalized: &shukuzo_store::finality::Finalized,
) -> Result<(), shukuzo_store::StoreError> {
    let _import_guard = store.import_lock().write();
    store
        .commit(
            shukuzo_store::Candidate {
                changes: shukuzo_store::Unfinalized::new(
                    finalized.header().clone(),
                    Vec::new(),
                    Vec::new(),
                    sp_storage::StateVersion::V1,
                    shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                ),
                body: shukuzo_test_support::history::empty_body(),
                version: sp_storage::StateVersion::V1,
            },
            finalized,
        )
        .map(|_| ())
}

/// The IPv4 and IPv6 wildcard listeners `--rpc-external` and `--flight-external` bind hold one
/// port together, also on a dual-stack Linux host.
#[tokio::test]
async fn wildcard_listeners_share_their_port() {
    let ipv4 = crate::listener::bind(
        "IPv4",
        "--port",
        &"0.0.0.0:0".parse().unwrap(),
        crate::listener::Presence::Required,
    )
    .unwrap()
    .unwrap();
    let mut ipv6: core::net::SocketAddr = "[::]:0".parse().unwrap();
    ipv6.set_port(ipv4.local_addr().unwrap().port());
    let ipv6 = crate::listener::bind("IPv6", "--port", &ipv6, crate::listener::Presence::Required)
        .unwrap()
        .unwrap();
    let _ipv4 = crate::listener::listen(ipv4).unwrap();
    let _ipv6 = crate::listener::listen(ipv6).unwrap();
}

#[test]
fn errors_stay_within_48_bytes() {
    for (name, size) in [
        ("BackfillError", size_of::<crate::backfill::BackfillError>()),
        ("ExecutionError", size_of::<crate::execution::ExecutionError>()),
        ("LoggingError", size_of::<crate::cli::logging::LoggingError>()),
        ("OutputError", size_of::<crate::cli::output::OutputError>()),
        ("Failure", size_of::<crate::rpc::memo::Failure>()),
        ("InformantError", size_of::<crate::informant::InformantError>()),
        ("Mismatch", size_of::<crate::execution::Mismatch>()),
        ("PoolError", size_of::<crate::pool::PoolError>()),
        ("PrepareError", size_of::<crate::prepared::PrepareError>()),
        ("ProofError", size_of::<crate::cli::proof::ProofError>()),
        ("RpcError", size_of::<crate::rpc::RpcError>()),
        ("StatusError", size_of::<crate::cli::status::StatusError>()),
        ("WarpError", size_of::<crate::warp::WarpError>()),
    ] {
        assert!(size <= 48, "{name} takes {size} bytes");
    }
}
