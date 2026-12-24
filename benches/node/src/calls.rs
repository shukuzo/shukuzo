use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::core::client::{Client, ClientT as _};
use jsonrpsee::core::traits::ToRpcParams;
use serde_json::Value;
use shukuzo_node::cli::stop;
use shukuzo_node::service;
use shukuzo_store::{Cause, End};
use tokio::runtime::Runtime;

use crate::{network, rpc};

pub(crate) struct Calls<'a> {
    runtime: &'a Runtime,
    pub headers: &'a [shukuzo_core::block::Header],
    websocket: &'a Client,
}

impl Calls<'_> {
    pub(crate) fn call<Params: ToRpcParams + Send>(&self, method: &str, params: Params) -> Value {
        self.runtime.block_on(self.websocket.request(method, params)).unwrap()
    }
}

pub(crate) fn run(fixture: network::Fixture<'_>, operation: impl FnOnce(Calls<'_>)) {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let network::Serving { store, headers, document, storage, directory: input } =
        network::build(fixture);
    let directory = shukuzo_test_utils::directory::scratch();
    let config = network::configuration(&document, directory.path(), &runtime);
    let partial = service::new_partial(&config, Arc::clone(&store), storage).unwrap();
    let (service::Started { task_manager: tasks, network, shutdown }, serving) =
        crate::start_rpc(crate::rpc_listeners(&config), config, partial);
    let websocket = runtime.block_on(rpc::websocket(&serving.address().to_string()));
    operation(Calls { runtime: &runtime, headers: &headers, websocket: &websocket });
    drop((websocket, serving, network));
    drop(_entered);
    let _ = store.end(End::Stopping(Cause::Terminate));
    let signals = runtime.block_on(async { stop::Signals::capture().unwrap() });
    let stopped = stop::stop(runtime, &signals, shutdown(tasks), store, deadline()).unwrap();
    assert_eq!(stopped.status, std::process::ExitCode::SUCCESS);
    drop((input, directory));
}

#[expect(
    clippy::disallowed_methods,
    reason = "the caller supplies the public stop operation's required clock input"
)]
pub(crate) fn deadline() -> Instant {
    Instant::now() + stop::SHUTDOWN
}
