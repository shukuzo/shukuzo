//! The node's benchmarks, one module per subject: `cargo run --locked --profile production -p shukuzo-node_bench -- rpc` runs one.
//! Without a selection each subject runs in a process of its own.

#[path = "../../allocator.rs"]
mod allocator;
mod announcement;
mod backfill;
mod blocks;
mod calls;
mod cases;
mod changes;
mod childkeys;
mod childproof;
mod cursors;
mod defaults;
mod entries;
mod enumeration;
mod flight;
mod headers;
mod heights;
mod history;
mod keysets;
mod lifecycle;
mod metadata;
mod namedchild;
mod network;
mod objects;
mod pageedges;
mod proofs;
mod queries;
mod rpc;
#[path = "../../../crates/sql/tests/sql/slice.rs"]
mod slice;
mod sparse;
mod state;
mod transports;
mod versions;

fn rpc_listeners(config: &sc_service::Configuration) -> shukuzo_node::service::Listeners {
    shukuzo_node::service::reserve(
        config,
        &shukuzo_node::cli::Run::DEFAULT,
        core::num::NonZero::<usize>::MIN,
    )
    .unwrap()
}

#[cfg(target_os = "linux")]
struct WakeupGuard(
    #[expect(dead_code, reason = "keeps the shared-page wakeup thread alive until drop")]
    shukuzo_node::rpc::remote::client::WakeupThread,
);
#[cfg(not(target_os = "linux"))]
struct WakeupGuard;

#[cfg(target_os = "linux")]
fn spawn_wakeup_guard(
    remote_client: &std::sync::Arc<shukuzo_node::rpc::remote::client::RemoteClient>,
    remote_pool: std::sync::Arc<shukuzo_node::rpc::remote::services::RemotePool>,
    remote_system: std::sync::Arc<shukuzo_node::rpc::remote::services::RemoteSystem>,
    on_fatal: shukuzo_node::boundary::OnFatal,
) -> WakeupGuard {
    WakeupGuard(remote_client.spawn_wakeup_thread(remote_pool, remote_system, on_fatal).unwrap())
}

#[cfg(not(target_os = "linux"))]
fn spawn_wakeup_guard(
    _remote_client: &std::sync::Arc<shukuzo_node::rpc::remote::client::RemoteClient>,
    _remote_pool: std::sync::Arc<shukuzo_node::rpc::remote::services::RemotePool>,
    _remote_system: std::sync::Arc<shukuzo_node::rpc::remote::services::RemoteSystem>,
    on_fatal: shukuzo_node::boundary::OnFatal,
) -> WakeupGuard {
    drop(on_fatal);
    WakeupGuard
}

#[clippy::has_significant_drop]
pub(crate) struct ServingRpc {
    server: Option<shukuzo_node::rpc::server::Server>,
    boundary: Option<shukuzo_node::service::BoundaryServer>,
    boundary_pool: std::sync::Arc<shukuzo_node::boundary::BoundaryPool>,
    wakeup: Option<WakeupGuard>,
}

impl ServingRpc {
    pub(crate) fn server(&self) -> &shukuzo_node::rpc::server::Server {
        self.server.as_ref().expect("serving RPC server lives until drop")
    }

    pub(crate) fn authority(&self) -> String {
        self.server().listen_addrs()[0].to_string()
    }
}

impl Drop for ServingRpc {
    fn drop(&mut self) {
        let _ = self.server.take();
        let _ = self.wakeup.take();
        self.boundary_pool.close_all();
        if let Some(boundary) = self.boundary.take() {
            boundary.join_blocking();
        }
    }
}

pub(crate) fn start_rpc(
    listeners: shukuzo_node::service::Listeners,
    config: sc_service::Configuration,
    partial: shukuzo_node::service::Service,
    store: &std::sync::Arc<shukuzo_store::Store>,
) -> (shukuzo_node::service::Started, ServingRpc) {
    let width = listeners.width();
    let serving_config = shukuzo_node::rpc::server::ServingConfiguration::try_from_node(
        &config,
        &shukuzo_node::cli::Run::DEFAULT,
        &shukuzo_node::cli::Log { directives: Vec::new(), colored: false },
        store,
        [7, 19],
        0,
    )
    .unwrap();
    let chain_spec = serving_config.chain_spec().unwrap();
    let runtime = config.tokio_handle.clone();
    let (serving_listeners, p2p_flag) = listeners.release();
    let shukuzo_node::rpc::ChildListeners { rpc: rpc_listeners, prometheus: _, registry: _ } =
        serving_listeners.into_child_listeners();
    let (started, boundary) = shukuzo_node::service::start(
        p2p_flag,
        width,
        config,
        partial,
        &shukuzo_node::service::Moment::now(),
        None,
    )
    .map_err(|failure| failure.error)
    .unwrap();

    let (fast_n, fast_c) = std::os::unix::net::UnixStream::pair().unwrap();
    let (ctrl_n, ctrl_c) = std::os::unix::net::UnixStream::pair().unwrap();
    let boundary_server = boundary.serve_lanes(vec![fast_n], vec![ctrl_n], Vec::new());

    #[cfg(target_os = "linux")]
    let shared_page = std::sync::Arc::new(boundary.shared_page().unwrap().reader().unwrap());
    #[cfg(not(target_os = "linux"))]
    let shared_page = {
        let info = sc_client_api::HeaderBackend::info(store.as_ref());
        let mut snap = shukuzo_workers::shared_page::Snapshot::initial(&info.genesis_hash.0, 0);
        snap.best_hash = info.best_hash.0;
        snap.best_number = info.best_number;
        snap.finalized_hash = info.finalized_hash.0;
        snap.finalized_number = info.finalized_number;
        std::sync::Arc::new(shukuzo_workers::shared_page::SharedPageReader::from_snapshot(&snap))
    };

    let on_fatal: shukuzo_node::boundary::OnFatal = std::sync::Arc::new(|_| {});
    let boundary_pool = std::sync::Arc::new(
        shukuzo_node::boundary::BoundaryPool::try_new(
            vec![fast_c],
            vec![ctrl_c],
            Vec::new(),
            std::sync::Arc::clone(&on_fatal),
        )
        .unwrap(),
    );
    let transport: std::sync::Arc<dyn shukuzo_node::boundary::BoundaryTransport> =
        std::sync::Arc::<shukuzo_node::boundary::BoundaryPool>::clone(&boundary_pool);
    let client_boundary = shukuzo_node::boundary::BoundaryClient::new(transport);
    let backend = std::sync::Arc::new(shukuzo_node::rpc::remote::backend::RemoteBackend::new(
        client_boundary.clone(),
        std::sync::Arc::clone(&shared_page),
    ));
    let form_store = std::sync::Arc::clone(store);
    let receive_form: shukuzo_node::rpc::remote::executor::FormReceiver =
        std::sync::Arc::new(move |code_hash, _file| {
            form_store.worker_form(code_hash).unwrap().wait(None).unwrap()
        });
    let executor = shukuzo_node::rpc::remote::executor::RemoteCallExecutor::try_new(
        std::sync::Arc::clone(&backend),
        receive_form,
    )
    .unwrap();
    let remote_client = std::sync::Arc::new(shukuzo_node::rpc::remote::client::RemoteClient::new(
        backend,
        executor,
        std::sync::Arc::clone(&shared_page),
    ));
    let remote_pool = std::sync::Arc::new(shukuzo_node::rpc::remote::services::RemotePool::new(
        client_boundary.clone(),
        std::sync::Arc::clone(&shared_page),
    ));
    let remote_keystore = std::sync::Arc::new(
        shukuzo_node::rpc::remote::services::RemoteKeystore::new(client_boundary.clone()),
    );
    let remote_system = std::sync::Arc::new(
        shukuzo_node::rpc::remote::services::RemoteSystem::new(client_boundary, shared_page),
    );
    let wakeup = spawn_wakeup_guard(
        &remote_client,
        std::sync::Arc::clone(&remote_pool),
        std::sync::Arc::clone(&remote_system),
        on_fatal,
    );
    let spawner = started.task_manager.spawn_handle();
    let system_rpc_tx = remote_system.spawn(&spawner, 2);
    let bound = shukuzo_node::rpc::server::try_from_listeners(
        &serving_config.rpc,
        rpc_listeners,
        core::num::NonZero::<usize>::MIN,
    )
    .unwrap();
    let serving = std::sync::Arc::new(tokio::sync::Semaphore::new(bound.width().get()));
    let runtime_slots = std::sync::Arc::new(tokio::sync::Semaphore::new(
        usize::try_from(serving_config.offchain_runtime_slots).unwrap_or(1).max(1),
    ));
    let input = std::sync::Arc::clone(bound.input());
    let remote_rpc = shukuzo_node::rpc::build(shukuzo_node::rpc::RemoteRpcParams {
        client: remote_client,
        pool: remote_pool,
        keystore: remote_keystore,
        system: remote_system,
        system_rpc_tx,
        manual_seal_tx: None,
        spawner,
        serving: std::sync::Arc::clone(&serving),
        runtime_slots,
        input,
        chain_spec,
        impl_name: serving_config.impl_name,
        impl_version: serving_config.impl_version,
        is_archive: serving_config.is_archive,
        warp_sync_checkpoint_rpc: serving_config.warp_sync_checkpoint_rpc,
        max_subs_per_conn: serving_config.rpc.max_subs_per_conn,
        clock: || tokio::time::Instant::now().into_std(),
        filter_seed: serving_config.filter_seed,
        hasher: shukuzo_store::SeedableRandomState::fixed(),
        prometheus_registry: None,
    })
    .unwrap();
    let (server, _failed) = shukuzo_node::rpc::server::start_serving(
        bound,
        None,
        &runtime,
        remote_rpc,
        None,
        serving,
        shukuzo_node::sockets::FIRST_REQUEST,
    )
    .unwrap();
    (
        started,
        ServingRpc {
            server: Some(server),
            boundary: Some(boundary_server),
            boundary_pool,
            wakeup: Some(wakeup),
        },
    )
}

fn main() -> std::process::ExitCode {
    #[expect(
        clippy::disallowed_methods,
        reason = "the inherited control socket selects the zygote role before benchmark startup"
    )]
    if std::env::var_os(shukuzo_workers::zygote::SOCKET).is_some_and(|fd| fd == "0") {
        return match shukuzo_workers::zygote::run(
            shukuzo_sql::worker::load,
            shukuzo_sql::worker::serve,
        ) {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(_) => std::process::ExitCode::FAILURE,
        };
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "main reads the arguments and opens the standard streams for the benchmark"
    )]
    let (arguments, program, output, errors) = (
        std::env::args_os().skip(1).collect::<Vec<_>>(),
        std::env::current_exe(),
        std::io::stdout().lock(),
        std::io::stderr().lock(),
    );
    let catalogue = shukuzo_test_utils::bench::counts::Catalogue::new(
        &[("announcement", announcement::run)],
        // Serving fixtures retain an assembled service.
        &[
            ("rpc", rpc::run),
            ("blocks", blocks::run),
            ("flight", flight::run),
            ("state", state::run),
            ("backfill", backfill::run),
            ("history", history::run),
            ("lifecycle", lifecycle::run),
            ("transports", transports::run),
            ("headers", headers::run),
            ("heights", heights::run),
            ("versions", versions::run),
            ("metadata", metadata::run),
            ("queries", queries::run),
            ("changes", changes::run),
            ("enumeration", enumeration::run),
            ("proofs", proofs::run),
            ("objects", objects::run),
            ("sparse", sparse::run),
            ("cursors", cursors::run),
            ("entries", entries::run),
            ("childkeys", childkeys::run),
            ("childproof", childproof::run),
            ("namedchild", namedchild::run),
            ("defaults", defaults::run),
            ("keysets", keysets::run),
            ("pageedges", pageedges::run),
        ],
    );
    shukuzo_test_utils::bench::counts::main(&arguments, program, output, errors, &catalogue)
}
