//! Transport, streaming, admission, descriptor-passing, lane isolation, and policy tests for the boundary layer.

use core::num::NonZero;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::io::{Read as _, Write as _};
use std::os::fd::AsFd as _;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::thread;

use parity_scale_codec::{Encode as _, Output as _};
use parking_lot::Mutex;
use sc_transaction_pool_api::error::IntoPoolError as _;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::frame::{FrameError, Frames};
use sp_runtime::generic::BlockId;
use sp_runtime::transaction_validity::TransactionSource;

use crate::boundary::flight::{FlightLanes, FlightLease};
use crate::boundary::wire::{
    AuxGetRequest, FlightEnding, FlightExecReply, FlightExecRequest, FlightExit,
    MetricsGatherRequest, Operation as _, PoolRemoveRequest, PoolSnapshotRequest,
    PoolStatusesRequest, PoolSubmitReply, PoolSubmitRequest, ReadAt, Request, ServiceCallReply,
    ServiceCallRequest, StateCodeRequest, StateFormRequest, StateGetBatchRequest, StateGetRequest,
    StorageChangesRequest, WireError, WirePoolError, WireRefusal, WireTransactionSource,
};
use crate::boundary::{
    self, BoundaryClient, BoundaryError, BoundaryPool, CallLane, LaneCounts, OnFatal, UnsafeGate,
};

fn call_charge() -> Charge {
    Arc::new(Budget::try_new(boundary::CALL_BYTES).unwrap()).charge(0).unwrap()
}

fn noop_fatal() -> OnFatal {
    Arc::new(|_error| {})
}

fn make_pairs(count: usize) -> (Vec<UnixStream>, Vec<UnixStream>) {
    let mut clients = Vec::with_capacity(count);
    let mut servers = Vec::with_capacity(count);
    for _ in 0..count {
        let (client, server) = UnixStream::pair().unwrap();
        clients.push(client);
        servers.push(server);
    }
    (clients, servers)
}

fn make_pool_pairs(counts: LaneCounts) -> (BoundaryClient, Vec<UnixStream>, Vec<UnixStream>) {
    let (fast_clients, fast_servers) = make_pairs(counts.fast.get());
    let (control_clients, control_servers) = make_pairs(counts.control.get());
    let pool = BoundaryPool::try_new(fast_clients, control_clients, noop_fatal()).unwrap();
    (BoundaryClient::new(Arc::new(pool)), fast_servers, control_servers)
}

fn serve_lane<F>(servers: Vec<UnixStream>, handle: F) -> Vec<thread::JoinHandle<()>>
where
    F: FnMut(Request, &mut Frames<UnixStream>) + Send + 'static,
{
    let shared = Arc::new(Mutex::new(handle));
    servers
        .into_iter()
        .map(|stream| {
            let shared = Arc::clone(&shared);
            thread::spawn(move || {
                let socket = Arc::new(stream);
                let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
                // Bound: exits when the client drops its boundary pool sockets.
                loop {
                    let mut charge = call_charge();
                    let Ok(Some(request)) = boundary::read_request(&socket, &mut charge) else {
                        break;
                    };
                    (shared.lock())(request, &mut frames);
                }
            })
        })
        .collect()
}

#[test]
fn lane_counts_scale_with_cpus_and_worker_limits() {
    let one = LaneCounts::from_cpus(NonZero::new(1).unwrap(), 2);
    assert_eq!((one.fast.get(), one.control.get(), one.flight), (1, 2, 2));

    let sql_off = shukuzo_workers::pool::Limits {
        query_memory: 0,
        query_bytes: 64 << 20,
        stack_bytes: 8 << 20,
        call_bytes: boundary::CALL_BYTES,
        cpus: NonZero::new(16).unwrap(),
        pre_fork: 0,
    };
    let no_flight = LaneCounts::from_cpus(sql_off.cpus, sql_off.max_workers().unwrap());
    assert_eq!((no_flight.fast.get(), no_flight.control.get(), no_flight.flight), (16, 16, 0));

    let tight_limits = shukuzo_workers::pool::Limits {
        query_memory: 512 << 20,
        query_bytes: 64 << 20,
        stack_bytes: 8 << 20,
        call_bytes: boundary::CALL_BYTES,
        cpus: NonZero::new(16).unwrap(),
        pre_fork: 0,
    };
    let bounded = LaneCounts::from_cpus(tight_limits.cpus, tight_limits.max_workers().unwrap());
    assert_eq!(bounded.flight, tight_limits.max_workers().unwrap());

    // A lane without sockets is rejected by construction.
    assert!(matches!(
        BoundaryPool::try_new(Vec::new(), Vec::new(), noop_fatal()),
        Err(BoundaryError::Frame(FrameError::Closed))
    ));
    let error = FlightLanes::try_new(Vec::new(), noop_fatal()).unwrap_err();
    assert!(matches!(error, BoundaryError::Frame(FrameError::Closed)));
}

#[test]
fn lane_routing_unsafe_gate_and_source_invariants() {
    const {
        assert!(matches!(StateCodeRequest::LANE, CallLane::Fast));
        assert!(matches!(StateGetBatchRequest::LANE, CallLane::Fast));
        assert!(matches!(PoolSnapshotRequest::LANE, CallLane::Fast));
        assert!(matches!(MetricsGatherRequest::LANE, CallLane::Fast));
        assert!(matches!(PoolSubmitRequest::LANE, CallLane::Control));
        assert!(matches!(PoolRemoveRequest::LANE, CallLane::Control));
        assert!(matches!(ServiceCallRequest::LANE, CallLane::Control));
    }

    let hash = sp_core::H256::repeat_byte(0xAA);
    let (client, fast_servers, control_servers) =
        make_pool_pairs(LaneCounts::from_cpus(NonZero::new(1).unwrap(), 0));
    let fast_threads = serve_lane(fast_servers, move |request, frames| match &request {
        Request::StateGet(_) => {
            let read = ReadAt { finalized: Some(7), value: Some(vec![1_u8, 2]) };
            frames.reply::<_, WireError>(Ok(&read)).unwrap();
        }
        other => panic!("unexpected op on fast lane: {other:?}"),
    });
    let control_threads = serve_lane(control_servers, move |request, frames| match &request {
        Request::PoolSubmit(_) => {
            frames.reply::<_, WireError>(Ok(&PoolSubmitReply { hash, start_index: 0 })).unwrap();
        }
        Request::ServiceCall(_) => {
            let reply = ServiceCallReply::Result(String::from("\"12D3\""));
            frames.reply::<_, WireError>(Ok(&reply)).unwrap();
        }
        other => panic!("unexpected op on control lane: {other:?}"),
    });

    assert_eq!(
        client.call(StateGetRequest { block: hash, child: None, key: vec![1] }).unwrap(),
        ReadAt { finalized: Some(7), value: Some(vec![1, 2]) }
    );
    assert_eq!(
        client
            .call(PoolSubmitRequest {
                at: hash,
                source: WireTransactionSource::External,
                extrinsic: vec![1],
                watch: true,
            })
            .unwrap(),
        PoolSubmitReply { hash, start_index: 0 }
    );
    assert_eq!(
        client
            .call(ServiceCallRequest {
                method: String::from("system_localPeerId"),
                params: None,
                deny_unsafe: true,
                max_response: 4096,
            })
            .unwrap(),
        ServiceCallReply::Result(String::from("\"12D3\""))
    );

    drop(client);
    for handle in fast_threads.into_iter().chain(control_threads) {
        handle.join().unwrap();
    }

    let unsafe_op = Request::StorageChanges(StorageChangesRequest {
        child: None,
        key: vec![1],
        after_number: 0,
        to: sp_core::H256::zero(),
        cursor: None,
    });
    assert_eq!(UnsafeGate::Deny.check(&unsafe_op), Err(WireError::UnsafeDenied));
    assert_eq!(UnsafeGate::Allow.check(&unsafe_op), Ok(()));
    for safe in [
        Request::StateCode(StateCodeRequest { block: sp_core::H256::zero() }),
        Request::StateGetBatch(StateGetBatchRequest {
            block: sp_core::H256::zero(),
            child: None,
            keys: vec![vec![1], vec![2]],
        }),
        Request::StateForm(StateFormRequest { code_hash: [0; 32] }),
        Request::PoolRemove(PoolRemoveRequest {
            at: None,
            momentary: Vec::new(),
            invalid: vec![sp_core::H256::zero()],
        }),
        Request::ServiceCall(ServiceCallRequest {
            method: String::from("system_localPeerId"),
            params: None,
            deny_unsafe: true,
            max_response: 4096,
        }),
        Request::MetricsGather(MetricsGatherRequest),
    ] {
        assert_eq!(UnsafeGate::Deny.check(&safe), Ok(()));
    }

    assert_eq!(
        WireTransactionSource::try_from(TransactionSource::InBlock),
        Err(WirePoolError::Unactionable)
    );
    let _ = crate::rpc::remote::services::RemotePoolError::from_boundary(BoundaryError::Frame(
        FrameError::Closed,
    ))
    .into_pool_error()
    .unwrap_err();
    let _ = crate::rpc::remote::services::RemotePoolError::from_boundary(BoundaryError::Remote(
        WireError::Pool(WirePoolError::TemporarilyBanned),
    ))
    .into_pool_error()
    .unwrap();
}

#[test]
fn streaming_frames_and_midstream_error_supersede_partial_output() {
    let counts = LaneCounts::from_cpus(NonZero::new(1).unwrap(), 0);
    let (client, fast_servers, _control_servers) = make_pool_pairs(counts);
    let big = Some(vec![0x5A_u8; boundary::FRAME_BYTES * 2 + 123]);
    let expected = big.clone();
    let call_index = Arc::new(Mutex::new(0_usize));
    let call_counter = Arc::clone(&call_index);

    let fast_threads = serve_lane(fast_servers, move |_request, frames| {
        let mut step = call_counter.lock();
        *step += 1;
        if *step == 1 {
            big.encode_to(frames);
            frames.finish_streamed::<WireError>(Ok(())).unwrap();
        } else {
            frames.write(&vec![0xEE_u8; boundary::FRAME_BYTES + 16]);
            frames.finish_streamed(Err(&WireError::Limit)).unwrap();
        }
    });

    let got = client.call(AuxGetRequest { key: vec![1] }).unwrap();
    assert_eq!(got, expected);

    let failure = client.call(AuxGetRequest { key: vec![1] }).unwrap_err();
    assert!(matches!(failure, BoundaryError::Remote(WireError::Limit)));

    // Socket stayed synchronized after a clean ERROR|LAST frame, so another call succeeds.
    let again = client.call(AuxGetRequest { key: vec![1] }).unwrap_err();
    assert!(matches!(again, BoundaryError::Remote(WireError::Limit)));

    drop(client);
    for handle in fast_threads {
        handle.join().unwrap();
    }
}

#[test]
fn oversized_request_preserves_lane_and_frame_error_triggers_fatal_closure() {
    let (fast_clients, fast_servers) = make_pairs(1);
    let (control_clients, _control_servers) = make_pairs(1);
    let fatal_calls = Arc::new(AtomicUsize::new(0));
    let fatal_counter = Arc::clone(&fatal_calls);
    let pool = BoundaryPool::try_new(
        fast_clients,
        control_clients,
        Arc::new(move |_error| {
            let _ = fatal_counter.fetch_add(1, Ordering::SeqCst);
        }),
    )
    .unwrap();
    let client = BoundaryClient::new(Arc::new(pool));

    let mut server = fast_servers.into_iter().next().unwrap();
    let server_thread = thread::spawn(move || {
        let socket = Arc::new(server.try_clone().unwrap());
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
        // First call succeeds cleanly (proving the earlier Oversized rejection never touched the wire).
        let mut charge = call_charge();
        if let Ok(Some(Request::AuxGet(_))) = boundary::read_request(&socket, &mut charge) {
            frames.reply::<_, WireError>(Ok(&Some(b"ok".to_vec()))).unwrap();
        }
        // Second call writes a malformed frame header to trigger fatal transport closure.
        let mut charge = call_charge();
        if boundary::read_request(&socket, &mut charge).ok().flatten().is_some() {
            let invalid_header: u32 = (1 << 31) | 0x00FF_FFFF;
            let _ = server.write_all(&invalid_header.to_le_bytes());
        }
    });

    // Request larger than MAX_REQUEST_BYTES is rejected before checkout without tripping fatal.
    let oversized_key = vec![0xAA_u8; boundary::MAX_REQUEST_BYTES];
    let oversized = client.call(AuxGetRequest { key: oversized_key }).unwrap_err();
    assert!(matches!(oversized, BoundaryError::Frame(FrameError::Oversized)));
    assert_eq!(fatal_calls.load(Ordering::SeqCst), 0);

    // Healthy wire still serves calls after Oversized rejection.
    assert_eq!(client.call(AuxGetRequest { key: vec![1] }).unwrap(), Some(b"ok".to_vec()));
    assert_eq!(fatal_calls.load(Ordering::SeqCst), 0);

    // Malformed frame triggers fatal hook and permanently closes the lane.
    let failure = client.call(AuxGetRequest { key: vec![1] }).unwrap_err();
    assert!(matches!(failure, BoundaryError::Frame(FrameError::Malformed)));
    assert_eq!(fatal_calls.load(Ordering::SeqCst), 1);

    let after = client.call(AuxGetRequest { key: vec![1] }).unwrap_err();
    assert!(matches!(after, BoundaryError::Frame(FrameError::Closed)));

    server_thread.join().unwrap();
}

#[test]
fn lane_release_hands_off_fifo_without_barging() {
    let (fast_clients, fast_servers) = make_pairs(1);
    let (control_clients, _control_servers) = make_pairs(1);
    let pool =
        Arc::new(BoundaryPool::try_new(fast_clients, control_clients, noop_fatal()).unwrap());
    let cloned_pool = Arc::clone(&pool);
    let client = BoundaryClient::new(cloned_pool);

    let gate = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
    let gate_server = Arc::clone(&gate);
    let order = Arc::new(Mutex::new(Vec::new()));
    let order_server = Arc::clone(&order);
    let first_entered = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
    let first_entered_server = Arc::clone(&first_entered);

    let server_threads = serve_lane(fast_servers, move |request, frames| {
        let Request::AuxGet(op) = &request else { panic!("expected AuxGet") };
        let tag = op.key[0];
        order_server.lock().push(tag);
        if tag == 1 {
            {
                let mut entered = first_entered_server.0.lock();
                *entered = true;
                let _ = first_entered_server.1.notify_all();
            }
            let mut open = gate_server.0.lock();
            while !*open {
                gate_server.1.wait(&mut open);
            }
        }
        frames.reply::<_, WireError>(Ok(&Some(vec![tag]))).unwrap();
    });

    // Holder acquires the sole Fast socket and then tries to barge immediately upon release.
    let holder_client = client.clone();
    let holder = thread::spawn(move || {
        assert_eq!(holder_client.call(AuxGetRequest { key: vec![1] }).unwrap(), Some(vec![1]));
        assert_eq!(holder_client.call(AuxGetRequest { key: vec![9] }).unwrap(), Some(vec![9]));
    });

    {
        let mut entered = first_entered.0.lock();
        while !*entered {
            first_entered.1.wait(&mut entered);
        }
    }

    // Queue waiter 2 before releasing holder 1; FIFO handoff guarantees waiter 2 runs before holder's re-acquisition (9).
    let waiter_client = client.clone();
    let waiter = thread::spawn(move || {
        assert_eq!(waiter_client.call(AuxGetRequest { key: vec![2] }).unwrap(), Some(vec![2]));
    });
    // Bound: exits as soon as waiter 2 enters the Fast lane FIFO wait queue.
    while pool.fast.slots.lock().waiters.is_empty() {
        thread::yield_now();
    }

    {
        let mut open = gate.0.lock();
        *open = true;
        let _ = gate.1.notify_all();
    }

    holder.join().unwrap();
    waiter.join().unwrap();
    drop(client);
    drop(pool);
    for handle in server_threads {
        handle.join().unwrap();
    }

    assert_eq!(*order.lock(), vec![1, 2, 9]);
}

#[test]
fn read_request_charges_decode_allocations_before_completion() {
    let (mut client_socket, server_socket) = UnixStream::pair().unwrap();
    let request = Request::PoolStatuses(PoolStatusesRequest {
        watches: vec![(sp_core::H256::zero(), 0); 1024],
    });
    let payload = request.encode();
    let payload_len = payload.len();
    let len = u32::try_from(payload_len).unwrap();

    let writer = thread::spawn(move || {
        client_socket.write_all(&len.to_le_bytes()).unwrap();
        client_socket.write_all(&payload).unwrap();
    });

    // Budget holds the raw wire frame (~40 KiB) but refuses the ~40 KiB decoded Vec<(H256, u64)>.
    let mut tight = Arc::new(Budget::try_new(payload_len + 2048).unwrap()).charge(0).unwrap();
    let result = boundary::read_request(&server_socket, &mut tight);
    assert!(matches!(result, Err(FrameError::Limit)));
    writer.join().unwrap();
}

#[test]
fn a_compiled_form_comes_as_a_descriptor_once_it_is_ready() {
    let counts = LaneCounts::from_cpus(NonZero::new(1).unwrap(), 0);
    let (client, _fast_servers, control_servers) = make_pool_pairs(counts);

    // StateForm on Control lane: first call returns FormPending (no FD); second returns Ok + FD.
    let form_attempt = Arc::new(AtomicUsize::new(0));
    let form_counter = Arc::clone(&form_attempt);
    let control_threads = serve_lane(control_servers, move |request, frames| {
        let Request::StateForm(_) = &request else {
            panic!("expected StateForm request");
        };
        if form_counter.fetch_add(1, Ordering::SeqCst) == 0 {
            frames.reply_with_fd(Err::<&(), _>(&WireError::FormPending), None).unwrap();
        } else {
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(b"compiled-form").unwrap();
            frames.reply_with_fd(Ok::<_, &WireError>(&()), Some(file.as_fd())).unwrap();
        }
    });

    // StateForm FormPending -> then Ok + FD.
    let pending = client.state_form(&[0x55; 32]).unwrap_err();
    assert!(matches!(pending, BoundaryError::Remote(WireError::FormPending)));
    let descriptor = client.state_form(&[0x55; 32]).unwrap();
    let mut received = std::fs::File::from(descriptor);
    let mut text = Vec::new();
    assert_eq!(std::io::Seek::seek(&mut received, std::io::SeekFrom::Start(0)).unwrap(), 0);
    let _ = received.read_to_end(&mut text).unwrap();
    assert_eq!(text, b"compiled-form");

    drop(client);
    for handle in control_threads {
        handle.join().unwrap();
    }
}

async fn open(lanes: &Arc<FlightLanes>, block: u32) -> Result<FlightLease, BoundaryError> {
    let place = lanes.place().await?;
    lanes.open(place, &FlightExecRequest { head: Some(BlockId::Number(block)) }).await
}

/// The node's end of a Flight lane, whose steps are the test's own.
struct LaneNode {
    socket: Arc<UnixStream>,
    frames: Frames<UnixStream>,
}

impl LaneNode {
    fn new(socket: UnixStream) -> Self {
        let socket = Arc::new(socket);
        Self { frames: Frames::new(Arc::clone(&socket), |sock| sock), socket }
    }

    /// Reads the next request, before which the lane must hold nothing.
    fn request(&self, block: u32) {
        let request = boundary::read_request(&self.socket, &mut call_charge()).unwrap();
        let Some(Request::FlightExec(asked)) = request else { panic!("expected FlightExec") };
        assert_eq!(asked.head, Some(BlockId::Number(block)));
    }

    fn cancelled(&self) {
        let mut prefix = [0xFF; 4];
        (&*self.socket).read_exact(&mut prefix).unwrap();
        assert_eq!(prefix, boundary::FLIGHT_CANCEL_PREFIX);
    }

    fn refuse(&mut self, error: &WireError) {
        boundary::reply_flight_open(&mut self.frames, Err(error)).unwrap();
    }

    fn lend(&mut self, block: u32, statement: &UnixStream) {
        let reply = FlightExecReply { head: (block, sp_core::H256::repeat_byte(0x99)) };
        boundary::reply_flight_open(&mut self.frames, Ok((&reply, statement.as_fd()))).unwrap();
    }

    fn end(&mut self, exit: FlightExit, refusal: Option<WireRefusal>) {
        boundary::reply_flight_ending(&mut self.frames, &FlightEnding { exit, refusal }).unwrap();
    }

    fn closed(&self) {
        assert!(boundary::read_request(&self.socket, &mut call_charge()).unwrap().is_none());
    }
}

#[tokio::test]
async fn a_flight_lane_serves_on_however_a_statement_ended() {
    let (lane, node) = UnixStream::pair().unwrap();
    let lanes = Arc::new(FlightLanes::try_new(vec![lane], noop_fatal()).unwrap());
    let (seen, mut asked) = tokio::sync::mpsc::unbounded_channel();
    let refusal =
        WireRefusal { held: 128 << 20, needed: 64 << 20, free: 16 << 20, budget: 1 << 30 };
    let node = thread::spawn(move || {
        let mut node = LaneNode::new(node);
        let (mut worker, statement) = UnixStream::pair().unwrap();

        node.request(1);
        node.refuse(&WireError::EmptyPublication);

        // Its client leaves while the node looks for a worker.
        node.request(2);
        seen.send(()).unwrap();
        node.cancelled();
        node.refuse(&WireError::FlightCancelled);

        // Its client leaves when the node has found one.
        node.request(3);
        seen.send(()).unwrap();
        node.cancelled();
        node.lend(3, &statement);
        node.cancelled();
        node.end(FlightExit::Stopped, None);

        node.request(4);
        node.lend(4, &statement);
        worker.write_all(b"rows").unwrap();
        node.end(FlightExit::Preempted, Some(refusal));

        // Its client leaves with the worker.
        node.request(5);
        node.lend(5, &statement);
        node.cancelled();
        node.end(FlightExit::Stopped, None);

        node.request(6);
        node.refuse(&WireError::EmptyPublication);
        node.closed();
    });

    let refused = open(&lanes, 1).await.unwrap_err();
    assert!(matches!(refused, BoundaryError::Remote(WireError::EmptyPublication)));
    for block in [2, 3] {
        let lanes = Arc::clone(&lanes);
        let asking = tokio::spawn(async move { drop(open(&lanes, block).await) });
        asked.recv().await.unwrap();
        asking.abort();
    }
    let FlightLease { head, mut worker, ending } = open(&lanes, 4).await.unwrap();
    assert_eq!(head, (4, sp_core::H256::repeat_byte(0x99)));
    let mut rows = [0; 4];
    let _ = tokio::io::AsyncReadExt::read_exact(&mut worker, &mut rows).await.unwrap();
    assert_eq!(&rows, b"rows");
    let ending = ending.wait().await.unwrap();
    assert_eq!(ending, FlightEnding { exit: FlightExit::Preempted, refusal: Some(refusal) });
    drop(open(&lanes, 5).await.unwrap());
    let refused = open(&lanes, 6).await.unwrap_err();
    assert!(matches!(refused, BoundaryError::Remote(WireError::EmptyPublication)));
    drop(lanes);
    tokio::task::spawn_blocking(move || node.join().unwrap()).await.unwrap();
}

#[tokio::test]
async fn a_malformed_answer_closes_the_flight_lanes() {
    let (clients, nodes) = make_pairs(2);
    let fatal_calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&fatal_calls);
    let on_fatal: OnFatal = Arc::new(move |error| {
        assert!(matches!(error, BoundaryError::Frame(FrameError::Malformed)));
        let _ = seen.fetch_add(1, Ordering::SeqCst);
    });
    let lanes = Arc::new(FlightLanes::try_new(clients, on_fatal).unwrap());
    let header: u32 = (1 << 31) | 0x00FF_FFFF;
    for mut node in &nodes {
        node.write_all(&header.to_le_bytes()).unwrap();
    }
    let kept = lanes.place().await.unwrap();
    for _ in 0..2 {
        assert!(matches!(open(&lanes, 1).await, Err(BoundaryError::Frame(FrameError::Closed))));
    }
    assert_eq!(fatal_calls.load(Ordering::SeqCst), 1);
    drop(kept);
}

#[test]
fn corrupt_reply_decode_invokes_on_fatal_and_closes_lanes() {
    let (fast_c, fast_s) = UnixStream::pair().unwrap();
    let (ctrl_c, _ctrl_s) = UnixStream::pair().unwrap();
    let fatal_count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&fatal_count);
    let on_fatal: OnFatal = Arc::new(move |error| {
        assert!(matches!(error, BoundaryError::Frame(FrameError::Malformed)));
        let _ = seen.fetch_add(1, Ordering::SeqCst);
    });
    let pool = Arc::new(BoundaryPool::try_new(vec![fast_c], vec![ctrl_c], on_fatal).unwrap());
    let client = BoundaryClient::new(pool);

    let server = thread::spawn(move || {
        let mut charge = call_charge();
        let fast_s = Arc::new(fast_s);
        let request = boundary::read_request(&fast_s, &mut charge).unwrap();
        assert!(matches!(request, Some(Request::StateGet(_))));
        let mut frames = Frames::new(Arc::clone(&fast_s), |sock| sock);
        // Write valid framing carrying corrupt SCALE bytes for `Option<u32>` (tag `0xFF`).
        frames.write(&[0xFF_u8]);
        frames.finish_streamed::<WireError>(Ok(())).unwrap();
    });

    let failure = client
        .call(StateGetRequest { block: sp_core::H256::zero(), child: None, key: vec![1] })
        .unwrap_err();
    assert!(matches!(failure, BoundaryError::Frame(FrameError::Malformed)));
    assert_eq!(fatal_count.load(Ordering::SeqCst), 1);

    let closed = client
        .call(ServiceCallRequest {
            method: String::from("system_localPeerId"),
            params: None,
            deny_unsafe: true,
            max_response: 4096,
        })
        .unwrap_err();
    assert!(matches!(closed, BoundaryError::Frame(FrameError::Closed)));
    server.join().unwrap();
}

#[test]
fn fatal_lane_closure_wakes_blocked_waiters_with_closed() {
    let (fast_clients, fast_servers) = make_pairs(1);
    let (control_clients, _control_servers) = make_pairs(1);
    let pool =
        Arc::new(BoundaryPool::try_new(fast_clients, control_clients, noop_fatal()).unwrap());
    let client = BoundaryClient::new(Arc::<BoundaryPool>::clone(&pool));
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let mut server = fast_servers.into_iter().next().unwrap();
    let server_thread = thread::spawn(move || {
        let socket = Arc::new(server.try_clone().unwrap());
        let mut charge = call_charge();
        let _ = boundary::read_request(&socket, &mut charge).unwrap();
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        let invalid_header: u32 = (1 << 31) | 0x00FF_FFFF;
        let _ = server.write_all(&invalid_header.to_le_bytes());
    });

    let holder_client = client.clone();
    let holder =
        thread::spawn(move || holder_client.call(AuxGetRequest { key: vec![1] }).unwrap_err());
    entered_rx.recv().unwrap();

    let waiter_client = client.clone();
    let waiter =
        thread::spawn(move || waiter_client.call(AuxGetRequest { key: vec![2] }).unwrap_err());
    // Bound: waiter blocks on the sole Fast slot and enqueues itself in `slots.waiters`.
    while pool.fast.slots.lock().waiters.is_empty() {
        thread::yield_now();
    }
    release_tx.send(()).unwrap();

    assert!(matches!(holder.join().unwrap(), BoundaryError::Frame(FrameError::Malformed)));
    assert!(matches!(waiter.join().unwrap(), BoundaryError::Frame(FrameError::Closed)));
    drop((client, pool));
    server_thread.join().unwrap();
}

/// Sends more descriptors than a message may carry, which a receiver sees as it sees the exhaustion
/// of its own.
fn send_overflow_descriptors(socket: &UnixStream, fd: std::os::fd::BorrowedFd<'_>) {
    shukuzo_platform::socket::send(socket, &[0], &[fd; 3 * shukuzo_platform::socket::RIGHTS])
        .unwrap();
}

#[test]
fn descriptor_exhaustion_ctrunc_fails_per_call_without_killing_lanes() {
    let (fast_c, _fast_s) = UnixStream::pair().unwrap();
    let (ctrl_c, ctrl_s) = UnixStream::pair().unwrap();
    let fatal_count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&fatal_count);
    let on_fatal: OnFatal = Arc::new(move |_error| {
        let _ = seen.fetch_add(1, Ordering::SeqCst);
    });
    let pool = Arc::new(BoundaryPool::try_new(vec![fast_c], vec![ctrl_c], on_fatal).unwrap());
    let client = BoundaryClient::new(pool);

    // Control lane: StateForm hits MSG_CTRUNC on call 1, recovers without on_fatal, succeeds on call 2.
    let ctrl_thread = thread::spawn(move || {
        let socket = Arc::new(ctrl_s);
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
        let mut charge = call_charge();
        let Some(Request::StateForm(_)) = boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected first StateForm");
        };
        frames.reply(Ok::<_, &WireError>(&())).unwrap();
        let file = tempfile::tempfile().unwrap();
        send_overflow_descriptors(&socket, file.as_fd());

        let mut charge = call_charge();
        let Some(Request::StateForm(_)) = boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected second StateForm");
        };
        let mut ok_file = tempfile::tempfile().unwrap();
        ok_file.write_all(b"ok-form").unwrap();
        frames.reply_with_fd(Ok::<_, &WireError>(&()), Some(ok_file.as_fd())).unwrap();
    });

    let err_form = client.state_form(&[0x11; 32]).unwrap_err();
    assert!(matches!(err_form, BoundaryError::Frame(FrameError::Io(_))));
    assert_eq!(fatal_count.load(Ordering::SeqCst), 0);

    let recovered_fd = client.state_form(&[0x22; 32]).unwrap();
    let mut recovered = std::fs::File::from(recovered_fd);
    let _ = std::io::Seek::seek(&mut recovered, std::io::SeekFrom::Start(0)).unwrap();
    let mut content = Vec::new();
    let _ = recovered.read_to_end(&mut content).unwrap();
    assert_eq!(content, b"ok-form");
    assert_eq!(fatal_count.load(Ordering::SeqCst), 0);

    drop(client);
    ctrl_thread.join().unwrap();
}

#[tokio::test]
async fn descriptor_exhaustion_fails_one_statement_and_no_lane() {
    let (lane, node) = UnixStream::pair().unwrap();
    let on_fatal: OnFatal = Arc::new(|error| panic!("the lane closed: {error}"));
    let lanes = Arc::new(FlightLanes::try_new(vec![lane], on_fatal).unwrap());
    let node = thread::spawn(move || {
        let mut node = LaneNode::new(node);
        node.request(1);
        let reply = FlightExecReply { head: (1, sp_core::H256::repeat_byte(0x11)) };
        reply.encode_to(&mut node.frames);
        node.frames.finish_streamed::<WireError>(Ok(())).unwrap();
        let (_worker, statement) = UnixStream::pair().unwrap();
        send_overflow_descriptors(&node.socket, statement.as_fd());
        node.cancelled();
        node.end(FlightExit::Stopped, None);
        node.request(2);
        node.refuse(&WireError::EmptyPublication);
        node.closed();
    });
    let exhausted = open(&lanes, 1).await.unwrap_err();
    assert!(matches!(exhausted, BoundaryError::Frame(FrameError::Io(_))));
    let next = open(&lanes, 2).await.unwrap_err();
    assert!(matches!(next, BoundaryError::Remote(WireError::EmptyPublication)));
    drop(lanes);
    tokio::task::spawn_blocking(move || node.join().unwrap()).await.unwrap();
}
