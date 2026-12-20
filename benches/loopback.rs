use std::sync::Arc;

use shukuzo_sql::boundary::ReadGate;
use shukuzo_sql::flight::{self, Server};
use shukuzo_store::Store;
use shukuzo_workers::pool::{self, Limits};
use tokio::runtime::Runtime;

pub(crate) struct Loopback {
    server: Server,
    _boundary: shukuzo_flight::flight::LocalFlight,
    supervisor: tokio::task::JoinHandle<()>,
}

impl Loopback {
    pub(crate) fn new(store: Arc<Store>, runtime: &Runtime, mut errors: std::io::Stderr) -> Self {
        let cpus = core::num::NonZero::new(2).expect("two CPUs are nonzero");
        let limits = Limits {
            query_memory: 2 << 30,
            query_bytes: flight::QUERY_BYTES,
            stack_bytes: flight::STACK_BYTES,
            call_bytes: shukuzo_sql::boundary::CALL_BYTES,
            cpus,
            pre_fork: 2,
        };
        let gate = ReadGate::new(cpus);
        let declaration = flight::declaration_key(&store).expect("the fixture has a declaration");
        let (pool, supervisor) =
            pool::channel(&limits, declaration).expect("the fixture has valid worker limits");
        let loader = flight::DeclarationLoader::new(
            Arc::clone(&store),
            gate.clone(),
            runtime.handle().clone(),
        );
        let (_, running) = runtime
            .block_on(supervisor.start(|key| loader.load(key)))
            .expect("the fixture starts its query workers");
        let task = runtime.spawn(async move {
            running
                .run(|key| loader.load(key), |_| {}, &mut errors)
                .await
                .expect("the query supervisor stays available");
        });
        let (server, loopback) = shukuzo_flight::flight::loopback_server(
            store,
            pool,
            gate,
            runtime.handle().clone(),
            4,
            None,
        );
        Self { server, _boundary: loopback, supervisor: task }
    }

    pub(crate) fn server(&self) -> Server {
        self.server.clone()
    }
}

impl Drop for Loopback {
    fn drop(&mut self) {
        self.supervisor.abort();
    }
}
