//! Services shared by the serving child and in-process RPC servers.

#[cfg(feature = "testing")]
pub mod local;

use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::core::BoxError;
use sc_rpc_server::SubscriptionIdProvider;
use sc_service::{ChainSpec, TaskManager};
use shukuzo_core::memory::Budget;
use shukuzo_store::SeedableRandomState;
use shukuzo_workers::serve::FormReceiver;
use shukuzo_workers::shared_page::SharedPageReader;
use substrate_prometheus_endpoint::Registry;
use tokio::runtime::Handle;
use tokio::sync::{Semaphore, mpsc};

use crate::boundary::BoundaryClient;
use crate::rpc::remote::backend::RemoteBackend;
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::remote::executor::RemoteCallExecutor;
use crate::rpc::remote::services::{RemotePool, RemoteSystem};
use crate::rpc::{self, RemoteRpcParams, server};

pub struct Started<T> {
    pub server: server::Server,
    pub failed: mpsc::Receiver<BoxError>,
    pub captured: T,
}

pub struct Prepared<T> {
    server: server::PreparedServer,
    captured: T,
}

impl<T> Prepared<T> {
    /// Spawns all prepared accept loops without failing.
    pub fn start(self) -> Started<T> {
        let (server, failed) = self.server.start();
        Started { server, failed, captured: self.captured }
    }
}

pub struct Services {
    pub client: Arc<RemoteClient>,
    pub pool: Arc<RemotePool>,
    pub system: Arc<RemoteSystem>,
}

pub struct Endpoint<'startup> {
    pub bound: server::Bound,
    pub registry: Option<&'startup Registry>,
    pub runtime: &'startup Handle,
    pub tasks: &'startup TaskManager,
    pub methods: &'startup [&'static str],
    pub control_permits: usize,
    pub serving: Arc<Semaphore>,
    pub runtime_slots: Arc<Semaphore>,
    pub chain_spec: Box<dyn ChainSpec>,
    pub config: server::ServingConfiguration,
    pub id_provider: Option<Box<dyn SubscriptionIdProvider>>,
}

impl Services {
    pub fn try_new(
        memory: &Arc<Budget>,
        boundary: &BoundaryClient,
        shared_page: &Arc<SharedPageReader>,
        receive_form: FormReceiver,
        read_cache_bytes: usize,
        hasher: SeedableRandomState,
    ) -> Result<Self, BoxError> {
        let backend = Arc::new(RemoteBackend::within(
            memory,
            boundary.clone(),
            Arc::clone(shared_page),
            read_cache_bytes,
            hasher,
        ));
        let executor = RemoteCallExecutor::try_new(Arc::clone(&backend), receive_form)?;
        let client = Arc::new(RemoteClient::new(backend, executor, Arc::clone(shared_page)));
        let pool = Arc::new(RemotePool::new(boundary.clone(), Arc::clone(shared_page)));
        let system = Arc::new(RemoteSystem::new(boundary.clone(), Arc::clone(shared_page)));
        Ok(Self { client, pool, system })
    }

    #[cfg(target_os = "linux")]
    pub fn wakeup(
        &self,
        on_fatal: crate::boundary::OnFatal,
    ) -> Result<rpc::remote::client::WakeupThread, crate::boundary::BoundaryError> {
        self.client.spawn_wakeup_thread(Arc::clone(&self.pool), Arc::clone(&self.system), on_fatal)
    }

    /// Builds the RPC surface and spawns serving threads without starting accept loops yet.
    pub fn prepare<T, F: FnOnce(&jsonrpsee::RpcModule<()>) -> T>(
        &self,
        endpoint: Endpoint<'_>,
        capture: F,
    ) -> Result<Prepared<T>, BoxError> {
        let Endpoint {
            bound,
            registry,
            runtime,
            tasks,
            methods,
            control_permits,
            serving,
            runtime_slots,
            chain_spec,
            config,
            id_provider,
        } = endpoint;
        let call_memo_bytes = config.call_memo_bytes();
        let remote = rpc::build(RemoteRpcParams {
            client: Arc::clone(&self.client),
            pool: Arc::clone(&self.pool),
            system: Arc::clone(&self.system),
            service_methods: methods,
            control_permits: Arc::new(Semaphore::new(control_permits)),
            spawner: tasks.spawn_handle(),
            serving: Arc::clone(&serving),
            runtime_slots,
            budget: Arc::clone(bound.budget()),
            chain_spec,
            impl_name: config.impl_name,
            impl_version: config.impl_version,
            pruning: config.pruning,
            warp_sync_checkpoint_rpc: config.warp_sync_checkpoint_rpc,
            max_subs_per_conn: config.rpc.max_subs_per_conn,
            clock,
            filter_seed: config.filter_seed,
            call_memo_bytes,
            hasher: seed_hasher(config.hasher_seed),
            prometheus_registry: registry,
        })?;
        let captured = capture(remote.module());
        let server = server::prepare_serving(
            bound,
            registry,
            runtime,
            remote,
            id_provider,
            serving,
            crate::sockets::FIRST_REQUEST,
        )?;
        Ok(Prepared { server, captured })
    }

    /// Capture the in-memory method table before the server takes its native entries.
    pub fn start<T, F: FnOnce(&jsonrpsee::RpcModule<()>) -> T>(
        &self,
        endpoint: Endpoint<'_>,
        capture: F,
    ) -> Result<Started<T>, BoxError> {
        Ok(self.prepare(endpoint, capture)?.start())
    }
}

pub fn seed_hasher(seed: u64) -> SeedableRandomState {
    SeedableRandomState::with_seed(seed, foldhash::SharedSeed::global_fixed())
}

#[expect(
    clippy::disallowed_methods,
    reason = "the serving child owns the clock for Ethereum filter and log deadlines"
)]
fn clock() -> Instant {
    Instant::now()
}
