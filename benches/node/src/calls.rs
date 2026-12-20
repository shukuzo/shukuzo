use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::core::client::{Client, ClientT as _};
use jsonrpsee::core::params::{ArrayParams, ObjectParams};
use jsonrpsee::core::traits::ToRpcParams;
use serde_json::Value;
use shukuzo_node::cli::stop;
use shukuzo_node::service;
use shukuzo_store::{Cause, End};
use tokio::runtime::Runtime;

use crate::network;

pub(crate) const ANSWER: Duration = Duration::from_secs(5);

pub(crate) struct Calls<'a> {
    runtime: &'a Runtime,
    pub headers: &'a [shukuzo_core::block::Header],
    websocket: &'a Client,
    pub authority: &'a str,
}

impl Calls<'_> {
    pub(crate) fn call<Params: ToRpcParams + Send>(&self, method: &str, params: Params) -> Value {
        self.runtime.block_on(self.websocket.request(method, params)).unwrap()
    }

    pub(crate) fn wait<T>(&self, operation: impl Future<Output = T>) -> T {
        self.runtime.block_on(tokio::time::timeout(ANSWER, operation)).unwrap()
    }
}

pub(crate) fn positional(methods: &[&str], shape: &str, mut wire: impl FnMut(&str) -> Value) {
    for method in methods {
        shukuzo_test_utils::bench::bench(&format!("{method} of {shape}"), 200, || wire(method));
    }
}

pub(crate) fn parameters(
    calls: &Calls<'_>,
    methods: &[&str],
    place: &str,
    params: &[(&str, Value)],
    iterations: u32,
) {
    let object = || {
        let mut object = ObjectParams::new();
        for (name, value) in params {
            object.insert(name, value).unwrap();
        }
        object
    };
    let array = || {
        let mut array = ArrayParams::new();
        for (_, value) in params {
            array.insert(value).unwrap();
        }
        array
    };
    for method in methods {
        shukuzo_test_utils::bench::bench(
            &format!("{method} with named parameters {place}"),
            iterations,
            || calls.call(method, object()),
        );
        shukuzo_test_utils::bench::bench(
            &format!("{method} with positional parameters {place}"),
            iterations,
            || calls.call(method, array()),
        );
    }
}

pub(crate) fn run(fixture: network::Fixture<'_>, operation: impl FnOnce(Calls<'_>)) {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let network::Serving { store, headers, document, storage, directory: input } =
        network::prepare(fixture);
    let directory = shukuzo_test_utils::directory::scratch();
    let config = network::configuration(&document, directory.path(), &runtime);
    let partial = service::new_partial(&config, Arc::clone(&store), storage).unwrap();
    let (service::Started { task_manager: tasks, network, shutdown }, rpc) =
        crate::start_rpc(crate::rpc_listeners(&config), config, partial);
    let authority = rpc.address().to_string();
    let websocket = runtime.block_on(async {
        let (sender, receiver) =
            jsonrpsee::client_transport::ws::WsTransportClientBuilder::default()
                .connection_timeout(ANSWER)
                .build(format!("ws://{authority}").parse().unwrap())
                .await
                .unwrap();
        jsonrpsee::core::client::ClientBuilder::default()
            .request_timeout(ANSWER)
            .build_with_tokio(sender, receiver)
    });
    operation(Calls {
        runtime: &runtime,
        headers: &headers,
        websocket: &websocket,
        authority: &authority,
    });
    drop((websocket, rpc, network));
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
fn deadline() -> Instant {
    Instant::now() + stop::SHUTDOWN
}
