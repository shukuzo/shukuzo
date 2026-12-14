use core::fmt::Debug;
use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::core::client::{Client, ClientT as _};
use jsonrpsee::core::params::{ArrayParams, ObjectParams};
use jsonrpsee::core::traits::ToRpcParams;
use sc_client_api::backend::LocalBackend;
use sc_service::RpcHandlers;
use serde::Serialize;
use serde_json::{Value, json};
use shukuzo_core::block::Block;
use shukuzo_executor::Executor;
use shukuzo_node::cli::stop;
use shukuzo_node::service;
use shukuzo_store::{Cause, End};
use sp_storage::ChildInfo;
use tokio::runtime::Runtime;

use crate::network;

pub(crate) const ANSWER: Duration = Duration::from_secs(5);

pub(crate) fn executor() -> sc_rpc::SubscriptionTaskExecutor {
    Arc::new(sp_core::testing::TaskExecutor::new())
}

type BenchClient<B> = service::ClientOf<B, Executor>;

type StateApis<B> =
    (sc_rpc::state::State<Block, BenchClient<B>>, sc_rpc::state::ChildState<Block, BenchClient<B>>);

pub(crate) fn state<B: LocalBackend<Block> + 'static>(
    client: &Arc<BenchClient<B>>,
    executor: sc_rpc::SubscriptionTaskExecutor,
) -> StateApis<B> {
    sc_rpc::state::new_full::<B, Block, _>(Arc::clone(client), executor)
}

pub(crate) fn chain(
    client: &Arc<service::Client>,
    executor: sc_rpc::SubscriptionTaskExecutor,
) -> sc_rpc::chain::Chain<Block, service::Client> {
    sc_rpc::chain::new_full(Arc::clone(client), executor)
}

pub(crate) struct Calls<'a> {
    pub runtime: &'a Runtime,
    pub built: &'a network::Serving,
    pub rpc: &'a RpcHandlers,
    pub websocket: &'a Client,
    pub authority: &'a str,
}

impl Calls<'_> {
    pub(crate) fn call<Params: ToRpcParams + Send>(&self, method: &str, params: Params) -> Value {
        self.runtime.block_on(self.websocket.request(method, params)).unwrap()
    }

    pub(crate) fn local(&self, request: &str) -> String {
        self.wait(self.rpc.rpc_query(request)).unwrap().0
    }

    pub(crate) fn wait<T>(&self, operation: impl Future<Output = T>) -> T {
        self.runtime.block_on(tokio::time::timeout(ANSWER, operation)).unwrap()
    }
}

/// The four layers an iterating call is measured at.
pub(crate) struct Layers<W, S, C, I> {
    /// The call over the WebSocket transport, by method name.
    pub wire: W,
    /// The SDK's own implementation.
    pub sdk: S,
    /// The iterator over the client.
    pub client: C,
    /// The iterator over the captured state.
    pub captured: I,
}

pub(crate) fn iterators<
    T: Debug + PartialEq + Serialize,
    W: FnMut(&str) -> Value,
    S: FnMut() -> T,
    C: FnMut() -> T,
    I: FnMut() -> T,
>(
    calls: &Calls<'_>,
    methods: &[&str],
    shape: &str,
    params: &[Value],
    expected: &T,
    layers: Layers<W, S, C, I>,
) {
    let Layers { mut wire, mut sdk, mut client, mut captured } = layers;
    assert_eq!(&sdk(), expected);
    assert_eq!(&client(), expected);
    assert_eq!(&captured(), expected);
    let json = serde_json::to_value(expected).unwrap();
    for method in methods {
        assert_eq!(wire(method), json);
        let request = serde_json::to_string(&json!({
            "jsonrpc": "2.0", "id": 1, "method": method, "params": params,
        }))
        .unwrap();
        let response: Value = serde_json::from_str(&calls.local(&request)).unwrap();
        assert_eq!(response["result"], json);
        shukuzo_test_utils::bench::bench(&format!("{method} of {shape}"), 200, || wire(method));
        shukuzo_test_utils::bench::bench(
            &format!("transportless {method} of {shape}"),
            200,
            || calls.local(&request),
        );
    }
    let method = methods.first().unwrap();
    shukuzo_test_utils::bench::bench(&format!("SDK {method} of {shape}"), 200, &mut sdk);
    shukuzo_test_utils::bench::bench(
        &format!("client iterator for {method} of {shape}"),
        200,
        &mut client,
    );
    shukuzo_test_utils::bench::bench(
        &format!("captured iterator for {method} of {shape}"),
        200,
        &mut captured,
    );
    shukuzo_test_utils::bench::bench(&format!("encode {method} of {shape} as JSON"), 200, || {
        serde_json::to_vec(expected).unwrap()
    });
}

/// How many times each sample of a call with parameters runs.
#[derive(Clone, Copy)]
pub(crate) struct Iterations {
    /// For each call through the RPC server.
    pub rpc: u32,
    /// For the SDK's call and the JSON encoding of its result.
    pub sdk: u32,
}

pub(crate) fn parameters<T: Serialize>(
    calls: &Calls<'_>,
    methods: &[&str],
    place: &str,
    params: &[(&str, Value)],
    expected: &Value,
    mut sdk: impl FnMut() -> T,
    iterations: Iterations,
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
    let answer = sdk();
    assert_eq!(&serde_json::to_value(&answer).unwrap(), expected);
    for method in methods {
        let named: serde_json::Map<_, _> =
            params.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).collect();
        let positional: Vec<_> = params.iter().map(|(_, value)| value).collect();
        let named = serde_json::to_string(
            &json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": named}),
        )
        .unwrap();
        let positional = serde_json::to_string(
            &json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": positional}),
        )
        .unwrap();
        assert_eq!(&calls.call(method, object()), expected);
        assert_eq!(&calls.call(method, array()), expected);
        for request in [&named, &positional] {
            let response: Value = serde_json::from_str(&calls.local(request)).unwrap();
            assert_eq!(&response["result"], expected);
        }
        shukuzo_test_utils::bench::bench(
            &format!("{method} with named parameters {place}"),
            iterations.rpc,
            || calls.call(method, object()),
        );
        shukuzo_test_utils::bench::bench(
            &format!("{method} with positional parameters {place}"),
            iterations.rpc,
            || calls.call(method, array()),
        );
        shukuzo_test_utils::bench::bench(
            &format!("transportless {method} with named parameters {place}"),
            iterations.rpc,
            || calls.local(&named),
        );
        shukuzo_test_utils::bench::bench(
            &format!("transportless {method} with positional parameters {place}"),
            iterations.rpc,
            || calls.local(&positional),
        );
    }
    let method = methods.first().unwrap();
    shukuzo_test_utils::bench::bench(&format!("SDK {method} {place}"), iterations.sdk, &mut sdk);
    shukuzo_test_utils::bench::bench(
        &format!("encode {method} result as JSON {place}"),
        iterations.sdk,
        || serde_json::to_vec(&answer).unwrap(),
    );
}

pub(crate) fn run<F: FnOnce(Calls<'_>)>(operation: F) {
    run_with(network::prepare_values, operation);
}

pub(crate) fn run_keys<F: FnOnce(Calls<'_>)>(key: fn(u32, u32) -> Vec<u8>, operation: F) {
    run_with(|| network::prepare_keys(key), operation);
}

pub(crate) fn run_changes<F: FnOnce(Calls<'_>)>(value: fn(u32) -> Option<Vec<u8>>, operation: F) {
    run_with(|| network::prepare_changes(value), operation);
}

pub(crate) fn run_child<F: FnOnce(Calls<'_>)>(
    child: &ChildInfo,
    key: fn(u32, u32) -> Vec<u8>,
    operation: F,
) {
    run_with(|| network::prepare_child(child, key), operation);
}

pub(crate) fn run_headers<F: FnOnce(Calls<'_>)>(bytes: usize, operation: F) {
    run_with(|| network::prepare_headers(bytes), operation);
}

pub(crate) fn run_codes<F: FnOnce(Calls<'_>)>(codes: &[Vec<u8>; network::CODES], operation: F) {
    run_with(|| network::prepare_codes(codes), operation);
}

fn run_with<F: FnOnce() -> network::Serving>(prepare: F, operation: impl FnOnce(Calls<'_>)) {
    // reason: synchronous SDK samples must not stop the WebSocket client's ping responses.
    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let polling = runtime.spawn(async move { sender.send(()).unwrap() });
    receiver.recv_timeout(ANSWER).unwrap();
    runtime.block_on(polling).unwrap();
    let _entered = runtime.enter();
    let mut built = prepare();
    let directory = shukuzo_test_utils::directory::scratch();
    let config = network::configuration(&built.document, directory.path(), &runtime);
    assert_eq!(config.network.boot_nodes, []);
    let partial =
        service::new_partial(&config, Arc::clone(&built.store), built.storage.clone()).unwrap();
    built.client = Arc::clone(&partial.parts.client);
    let service::Started { task_manager: tasks, network, rpc, shutdown } = service::start(
        crate::rpc_listeners(&config),
        config,
        partial,
        None,
        &service::Moment::now(),
    )
    .map_err(|failure| failure.error)
    .unwrap();
    let address = rpc.listen_addresses()[0].to_string();
    let parts: Vec<_> = address.split('/').collect();
    let [_, "ip4", ip, "tcp", port] = parts[..] else { panic!("{address}") };
    let authority = format!("{ip}:{port}");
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
        built: &built,
        rpc: &rpc,
        websocket: &websocket,
        authority: &authority,
    });
    drop((websocket, rpc, network));
    drop(_entered);
    let network::Serving {
        store,
        client,
        memory,
        directory: input,
        headers: _,
        bodies: _,
        proofs: _,
        document: _,
        storage: _,
    } = built;
    drop((client, memory));
    let _ = store.end(End::Stopping(Cause::Terminate));
    let signals = runtime.block_on(async { stop::Signals::capture().unwrap() });
    let stopped = stop::stop(runtime, &signals, shutdown(tasks), store, deadline()).unwrap();
    assert_eq!(stopped.running, Vec::<&str>::new());
    assert_eq!(stopped.head, Some(network::LAST));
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
