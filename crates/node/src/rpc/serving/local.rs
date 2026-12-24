//! Run both sides of the serving boundary in one process for tests and benchmarks.

use core::net::SocketAddr;
use core::num::NonZero;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use jsonrpsee::core::BoxError;
use sc_rpc_api::DenyUnsafe;
use sc_service::RpcHandlers;
use shukuzo_core::memory::Budget;
use shukuzo_workers::budget::Serving;
use substrate_prometheus_endpoint::Registry;

use crate::rpc::serving::{Endpoint, Services, Started};
use crate::{cli, rpc, service};

#[cfg(target_os = "linux")]
type Wakeup = Option<rpc::remote::client::WakeupThread>;
#[cfg(not(target_os = "linux"))]
type Wakeup = Option<core::convert::Infallible>;

fn lanes(count: usize) -> std::io::Result<(Vec<UnixStream>, Vec<UnixStream>)> {
    let mut nodes = Vec::with_capacity(count);
    let mut clients = Vec::with_capacity(count);
    for _ in 0..count {
        let (node, client) = UnixStream::pair()?;
        nodes.push(node);
        clients.push(client);
    }
    Ok((nodes, clients))
}

fn socket_multiaddr(address: &SocketAddr) -> sc_network::Multiaddr {
    let mut multiaddr = sc_network::Multiaddr::empty();
    match address.ip() {
        core::net::IpAddr::V4(ip) => multiaddr.push(sc_network::multiaddr::Protocol::Ip4(ip)),
        core::net::IpAddr::V6(ip) => multiaddr.push(sc_network::multiaddr::Protocol::Ip6(ip)),
    }
    multiaddr.push(sc_network::multiaddr::Protocol::Tcp(address.port()));
    multiaddr
}

#[clippy::has_significant_drop]
struct ServingRpcInner {
    rpc: RpcHandlers,
    server: Option<rpc::server::Server>,
    prometheus: Option<tokio::task::JoinHandle<()>>,
    remote_client: Arc<rpc::remote::client::RemoteClient>,
    runtime_slots: Arc<tokio::sync::Semaphore>,
    serving: Arc<tokio::sync::Semaphore>,
    wakeup: Wakeup,
    boundary_pool: Arc<crate::boundary::BoundaryPool>,
    boundary_server: Option<service::BoundaryServer>,
}

impl Drop for ServingRpcInner {
    fn drop(&mut self) {
        if let Some(task) = self.prometheus.take() {
            task.abort();
        }
        let _ = self.server.take();
        let _ = self.wakeup.take();
        self.boundary_pool.close_all();
        if let Some(server) = self.boundary_server.take() {
            server.join_blocking();
        }
    }
}

#[derive(Clone)]
pub struct ServingRpc(Arc<ServingRpcInner>);

impl ServingRpc {
    pub fn remote_client(&self) -> &Arc<rpc::remote::client::RemoteClient> {
        &self.0.remote_client
    }

    pub fn runtime_slots(&self) -> &Arc<tokio::sync::Semaphore> {
        &self.0.runtime_slots
    }

    pub fn serving(&self) -> &Arc<tokio::sync::Semaphore> {
        &self.0.serving
    }

    pub fn address(&self) -> SocketAddr {
        *self
            .0
            .server
            .as_ref()
            .expect("server lives until drop")
            .listen_addrs()
            .first()
            .expect("the server bound a listener")
    }

    pub fn handlers(&self) -> &RpcHandlers {
        &self.0.rpc
    }
}

struct Connected {
    services: Services,
    client_boundary: crate::boundary::BoundaryClient,
    wakeup: Wakeup,
    boundary_pool: Arc<crate::boundary::BoundaryPool>,
    boundary_server: service::BoundaryServer,
}

fn connect(
    memory: &Arc<Budget>,
    boundary: &service::Boundary,
    store: Arc<shukuzo_store::Store>,
    count: usize,
    config: &rpc::server::ServingConfiguration,
) -> Result<Connected, BoxError> {
    let (fast, fast_clients) = lanes(count)?;
    let (control, control_clients) = lanes(count)?;
    let boundary_server = boundary.serve_lanes(fast, control, Vec::new())?;
    let shared_page = Arc::new(boundary.shared_page().reader()?);
    let on_fatal: crate::boundary::OnFatal = Arc::new(|_| {});
    let boundary_pool = Arc::new(crate::boundary::BoundaryPool::try_new(
        fast_clients,
        control_clients,
        Vec::new(),
        Arc::clone(&on_fatal),
    )?);
    let client_boundary = crate::boundary::BoundaryClient::new(
        Arc::<crate::boundary::BoundaryPool>::clone(&boundary_pool),
    );
    let services = Services::try_new(
        memory,
        &client_boundary,
        &shared_page,
        Arc::new(move |code_hash, _file| {
            store
                .worker_form(code_hash)
                .expect("the fixture stores the form")
                .wait(None)
                .expect("the recorded form is ready")
        }),
        config.read_cache_bytes(),
        rpc::serving::seed_hasher(config.hasher_seed),
    )?;
    let wakeup = wakeup(&services, on_fatal)?;
    Ok(Connected { services, client_boundary, wakeup, boundary_pool, boundary_server })
}

fn serving_config(
    config: &sc_service::Configuration,
    run: &cli::Run,
    store: &shukuzo_store::Store,
) -> Result<rpc::server::ServingConfiguration, BoxError> {
    let log = cli::Log { directives: Vec::new(), colored: false };
    let query_memory = run.query_memory.unwrap_or(rpc::server::DEFAULT_QUERY_MEMORY);
    rpc::server::ServingConfiguration::try_from_node(
        config,
        run,
        &log,
        store,
        query_memory,
        [7, 19],
        0,
    )
}

pub fn start(
    listeners: service::Listeners,
    mut config: sc_service::Configuration,
    run: &cli::Run,
    partial: service::Service,
    started: &service::Moment,
    sealing: Option<cli::Sealing>,
    serving_registry: Option<&Registry>,
) -> Result<(service::Started, ServingRpc), BoxError> {
    let store = Arc::clone(&partial.parts.backend);
    let width = rpc::serving_width(NonZero::<usize>::MIN);
    let id_provider = config.rpc.id_provider.take();
    let serving_config = serving_config(&config, run, &store)?;
    let chain_spec = serving_config.chain_spec()?;
    let runtime = config.tokio_handle.clone();
    let (serving_listeners, p2p_flag) = listeners.release();
    let rpc::ChildListeners {
        rpc: rpc_listeners,
        prometheus: prom_listener,
        registry: node_registry,
    } = serving_listeners.into_child_listeners();
    let (started, boundary) = service::start(
        p2p_flag,
        crate::boundary::server::read_gate(width),
        config,
        partial,
        started,
        sealing,
    )
    .map_err(|failure| failure.error)?;

    let memory =
        rpc::server::root_budget(Serving::of(width, serving_config.query_memory).budget_bytes())?;
    let bound = rpc::server::try_from_listeners(&serving_config.rpc, rpc_listeners, width)?
        .with_budget(Arc::clone(&memory));
    let count = width.get();
    let Connected { services, client_boundary, wakeup, boundary_pool, boundary_server } =
        connect(&memory, &boundary, store, count, &serving_config)?;
    let serving = Arc::new(tokio::sync::Semaphore::new(count));
    let slots = usize::try_from(serving_config.offchain_runtime_slots.get())
        .expect("runtime slots fit in usize");
    let runtime_slots = Arc::new(tokio::sync::Semaphore::new(slots));
    let registry = match serving_registry {
        Some(registry) => Some(registry),
        None => node_registry.as_ref(),
    };
    let endpoint = Endpoint {
        bound,
        registry,
        runtime: &runtime,
        tasks: &started.task_manager,
        methods: &boundary.static_service_methods(),
        control_permits: count,
        serving: Arc::clone(&serving),
        runtime_slots: Arc::clone(&runtime_slots),
        chain_spec,
        config: serving_config,
        id_provider,
    };
    let Started { server, failed: _, captured: mut rpc_module } =
        services.prepare(endpoint, Clone::clone)?.start();
    let _ = rpc_module.extensions_mut().insert(DenyUnsafe::No);
    let scraped = serving_registry.cloned();
    let prometheus = prom_listener.map(|listener| {
        runtime.spawn(scrape(listener, scraped, client_boundary, Arc::clone(&serving)))
    });
    let listen_addrs = server.listen_addrs().iter().map(socket_multiaddr).collect();
    let inner = ServingRpcInner {
        rpc: RpcHandlers::new(Arc::new(rpc_module), listen_addrs),
        server: Some(server),
        prometheus,
        remote_client: services.client,
        runtime_slots,
        serving,
        wakeup,
        boundary_pool,
        boundary_server: Some(boundary_server),
    };
    Ok((started, ServingRpc(Arc::new(inner))))
}

fn wakeup(services: &Services, on_fatal: crate::boundary::OnFatal) -> Result<Wakeup, BoxError> {
    cfg_select! {
        target_os = "linux" => Ok(Some(services.wakeup(on_fatal)?)),
        _ => {
            let _ = (services, on_fatal);
            Ok(None)
        }
    }
}

async fn scrape(
    listener: std::net::TcpListener,
    registry: Option<Registry>,
    boundary: crate::boundary::BoundaryClient,
    serving: Arc<tokio::sync::Semaphore>,
) {
    let registry = match registry {
        Some(registry) => registry,
        None => Registry::new(),
    };
    rpc::server::prometheus::serve_remote(
        listener,
        registry,
        boundary,
        crate::sockets::FIRST_REQUEST,
        serving,
    )
    .await
    .expect("the metrics listener serves requests");
}
