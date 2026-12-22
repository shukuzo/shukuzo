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

use crate::boundary::wire::{
    AuxGetRequest, FlightEnding, FlightExecReply, FlightExecRequest, FlightExit,
    MetricsGatherRequest, Operation as _, PoolRemoveRequest, PoolSnapshotRequest,
    PoolStatusesRequest, PoolSubmitReply, PoolSubmitRequest, Request, ServiceCallReply,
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

fn make_pool_pairs(
    counts: LaneCounts,
) -> (BoundaryClient, Vec<UnixStream>, Vec<UnixStream>, Vec<UnixStream>) {
    let (fast_clients, fast_servers) = make_pairs(counts.fast.get());
    let (control_clients, control_servers) = make_pairs(counts.control.get());
    let (flight_clients, flight_servers) = make_pairs(counts.flight);
    let pool =
        BoundaryPool::try_new(fast_clients, control_clients, flight_clients, noop_fatal()).unwrap();
    (BoundaryClient::new(Arc::new(pool)), fast_servers, control_servers, flight_servers)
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
    let no_flight = LaneCounts::try_from_limits(&sql_off).unwrap();
    assert_eq!((no_flight.fast.get(), no_flight.control.get(), no_flight.flight), (16, 16, 0));

    let tight_limits = shukuzo_workers::pool::Limits {
        query_memory: 512 << 20,
        query_bytes: 64 << 20,
        stack_bytes: 8 << 20,
        call_bytes: boundary::CALL_BYTES,
        cpus: NonZero::new(16).unwrap(),
        pre_fork: 0,
    };
    let bounded = LaneCounts::try_from_limits(&tight_limits).unwrap();
    assert_eq!(bounded.flight, tight_limits.max_workers().unwrap());

    // Zero Flight sockets are valid when SQL is off; open_flight fails with Unsupported.
    let (client, _fast, _control, _flight) = make_pool_pairs(no_flight);
    let failure = client.open_flight(&FlightExecRequest { head: None }).unwrap_err();
    assert!(matches!(failure, BoundaryError::Unsupported));

    // Empty fast or control lane is rejected by construction.
    assert!(matches!(
        BoundaryPool::try_new(Vec::new(), Vec::new(), Vec::new(), noop_fatal()),
        Err(BoundaryError::Frame(FrameError::Closed))
    ));
}

#[test]
fn lane_routing_unsafe_gate_and_source_invariants() {
    const {
        assert!(matches!(StateCodeRequest::LANE, CallLane::Fast));
        assert!(matches!(PoolSnapshotRequest::LANE, CallLane::Fast));
        assert!(matches!(MetricsGatherRequest::LANE, CallLane::Fast));
        assert!(matches!(PoolSubmitRequest::LANE, CallLane::Control));
        assert!(matches!(PoolRemoveRequest::LANE, CallLane::Control));
        assert!(matches!(ServiceCallRequest::LANE, CallLane::Control));
    }

    let hash = sp_core::H256::repeat_byte(0xAA);
    let (client, fast_servers, control_servers, _flight) =
        make_pool_pairs(LaneCounts::from_cpus(NonZero::new(1).unwrap(), 0));
    let fast_threads = serve_lane(fast_servers, move |request, frames| match &request {
        Request::StateGet(op) => boundary::reply_op(op, frames, Ok(&Some(vec![1, 2]))).unwrap(),
        other => panic!("unexpected op on fast lane: {other:?}"),
    });
    let control_threads = serve_lane(control_servers, move |request, frames| match &request {
        Request::PoolSubmit(op) => {
            boundary::reply_op(op, frames, Ok(&PoolSubmitReply { hash, start_index: 0 })).unwrap();
        }
        Request::ServiceCall(op) => {
            boundary::reply_op(op, frames, Ok(&ServiceCallReply::Result(String::from("\"12D3\""))))
                .unwrap()
        }
        other => panic!("unexpected op on control lane: {other:?}"),
    });

    assert_eq!(
        client.call(StateGetRequest { block: hash, child: None, key: vec![1] }).unwrap(),
        Some(vec![1, 2])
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
    let (client, fast_servers, _control_servers, _flight_servers) = make_pool_pairs(counts);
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
        Vec::new(),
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
        if let Ok(Some(Request::AuxGet(op))) = boundary::read_request(&socket, &mut charge) {
            boundary::reply_op(&op, &mut frames, Ok(&Some(b"ok".to_vec()))).unwrap();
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
    let pool = Arc::new(
        BoundaryPool::try_new(fast_clients, control_clients, Vec::new(), noop_fatal()).unwrap(),
    );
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
        boundary::reply_op(op, frames, Ok(&Some(vec![tag]))).unwrap();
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
fn state_form_descriptor_and_flight_lease_finish_and_cancel() {
    let counts = LaneCounts::from_cpus(NonZero::new(1).unwrap(), 1);
    let (client, _fast_servers, control_servers, flight_servers) = make_pool_pairs(counts);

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

    // FlightExec on Flight lane: EmptyPublication, cancel-before-Reply-1, finish, non-blocking drop + reuse.
    let (mut worker_peer, worker_end) = UnixStream::pair().unwrap();
    let (worker_peer_drop, worker_end_drop) = UnixStream::pair().unwrap();
    let flight_socket = flight_servers.into_iter().next().unwrap();
    let cancel_observed = Arc::new(AtomicUsize::new(0));
    let cancel_flag = Arc::clone(&cancel_observed);
    let flight_thread = thread::spawn(move || {
        let socket = Arc::new(flight_socket);
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
        // Call 1: EmptyPublication -> no FD, socket stays open for reuse.
        let mut charge = call_charge();
        let Some(Request::FlightExec(first)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected first FlightExec");
        };
        assert!(first.head.is_none());
        boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();

        // Call 2: Cancel queued statement BEFORE Reply 1 -> server reads FLIGHT_CANCEL_PREFIX and replies FlightCancelled.
        let mut charge = call_charge();
        let Some(Request::FlightExec(queued)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected queued FlightExec");
        };
        assert_eq!(queued.head, Some(BlockId::Number(9)));
        let mut cancel_bytes = [0_u8; 4];
        (&*socket).read_exact(&mut cancel_bytes).unwrap();
        assert_eq!(cancel_bytes, boundary::FLIGHT_CANCEL_PREFIX);
        let _ = cancel_flag.fetch_add(1, Ordering::SeqCst);
        boundary::reply_flight_open(&mut frames, Err(&WireError::FlightCancelled)).unwrap();

        // Call 3: Active lease -> Reply 1 attaches worker FD, Reply 2 delivers Preempted ending.
        let mut charge = call_charge();
        let Some(Request::FlightExec(second)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected second FlightExec");
        };
        assert_eq!(second.head, Some(BlockId::Number(10)));
        boundary::reply_flight_open(
            &mut frames,
            Ok((
                &FlightExecReply { head: (10, sp_core::H256::repeat_byte(0x99)) },
                worker_end.as_fd(),
            )),
        )
        .unwrap();
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding {
                exit: FlightExit::Preempted,
                refusal: Some(WireRefusal {
                    held: 128 << 20,
                    needed: 64 << 20,
                    free: 16 << 20,
                    budget: 1 << 30,
                }),
            },
        )
        .unwrap();

        // Call 4: Client drops FlightLease without calling finish() -> non-blocking drop writes
        // FLIGHT_CANCEL_PREFIX, server sends Reply 2, and Call 5 drains Reply 2 cleanly before reuse.
        let mut charge = call_charge();
        let Some(Request::FlightExec(_third)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected third FlightExec");
        };
        boundary::reply_flight_open(
            &mut frames,
            Ok((
                &FlightExecReply { head: (11, sp_core::H256::repeat_byte(0xAA)) },
                worker_end_drop.as_fd(),
            )),
        )
        .unwrap();
        let mut drop_cancel = [0_u8; 4];
        (&*socket).read_exact(&mut drop_cancel).unwrap();
        assert_eq!(drop_cancel, boundary::FLIGHT_CANCEL_PREFIX);
        let _ = cancel_flag.fetch_add(1, Ordering::SeqCst);
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding { exit: FlightExit::Stopped, refusal: None },
        )
        .unwrap();
        drop(worker_peer_drop);

        // Call 5: Reuses the exact same socket after non-blocking drop drained Reply 2.
        let mut charge = call_charge();
        let Some(Request::FlightExec(fifth)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected fifth FlightExec after drain");
        };
        assert!(fifth.head.is_none());
        boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();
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

    // FlightExec call 1: EmptyPublication with no FD.
    let empty =
        client.open_flight(&FlightExecRequest { head: None }).unwrap().admitted().unwrap_err();
    assert!(matches!(empty, BoundaryError::Remote(WireError::EmptyPublication)));

    // FlightExec call 2: Cancel queued statement BEFORE Reply 1 via cancel_handle().
    let queued = client.open_flight(&FlightExecRequest { head: Some(BlockId::Number(9)) }).unwrap();
    let cancel_queued = queued.cancel_handle();
    let canceller = thread::spawn(move || cancel_queued.cancel());
    let cancelled = queued.admitted().unwrap_err();
    canceller.join().unwrap();
    assert!(matches!(cancelled, BoundaryError::Remote(WireError::FlightCancelled)));

    // FlightExec call 3: leased worker stream + Reply 2 FlightEnding::Preempted.
    let lease = client
        .open_flight(&FlightExecRequest { head: Some(BlockId::Number(10)) })
        .unwrap()
        .admitted()
        .unwrap();
    assert_eq!(lease.head(), (10, sp_core::H256::repeat_byte(0x99)));
    worker_peer.write_all(b"flight").unwrap();
    let mut buffer = [0_u8; 6];
    lease.worker().read_exact(&mut buffer).unwrap();
    assert_eq!(&buffer, b"flight");
    let ending = lease.finish().unwrap();
    assert_eq!(ending.exit, FlightExit::Preempted);
    assert_eq!(ending.refusal.unwrap().needed, 64 << 20);

    // FlightExec call 4: drop cancels without blocking; call 5 drains Reply 2 and reuses socket cleanly.
    let drop_lease = client
        .open_flight(&FlightExecRequest { head: Some(BlockId::Number(11)) })
        .unwrap()
        .admitted()
        .unwrap();
    drop(drop_lease);
    let reused =
        client.open_flight(&FlightExecRequest { head: None }).unwrap().admitted().unwrap_err();
    assert!(matches!(reused, BoundaryError::Remote(WireError::EmptyPublication)));

    drop(client);
    flight_thread.join().unwrap();
    assert_eq!(cancel_observed.load(Ordering::SeqCst), 2);
    for handle in control_threads {
        handle.join().unwrap();
    }
}

#[test]
fn flight_cancel_after_finish_and_admitted_error_writes_nothing() {
    let (fast_c, _fast_s) = UnixStream::pair().unwrap();
    let (ctrl_c, _ctrl_s) = UnixStream::pair().unwrap();
    let (flight_c, flight_s) = UnixStream::pair().unwrap();
    let (worker_a_peer, worker_a_end) = UnixStream::pair().unwrap();
    let (worker_b_peer, worker_b_end) = UnixStream::pair().unwrap();

    let pool = Arc::new(
        BoundaryPool::try_new(vec![fast_c], vec![ctrl_c], vec![flight_c], noop_fatal()).unwrap(),
    );
    let client = BoundaryClient::new(pool);

    let server = thread::spawn(move || {
        let socket = Arc::new(flight_s);
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);

        // Call 1: admitted() remote error.
        let mut charge = call_charge();
        let Some(Request::FlightExec(first)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected first FlightExec");
        };
        assert_eq!(first.head, Some(BlockId::Number(1)));
        boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();

        // Call 2: succeeds and finishes normally.
        let mut charge = call_charge();
        let Some(Request::FlightExec(second)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected second FlightExec");
        };
        assert_eq!(second.head, Some(BlockId::Number(2)));
        boundary::reply_flight_open(
            &mut frames,
            Ok((
                &FlightExecReply { head: (2, sp_core::H256::repeat_byte(0x22)) },
                worker_a_end.as_fd(),
            )),
        )
        .unwrap();
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding { exit: FlightExit::Exited(0), refusal: None },
        )
        .unwrap();
        drop(worker_a_peer);

        // Call 3: must read the third request directly with no stray FLIGHT_CANCEL_PREFIX bytes
        // from either stale handle.
        let mut charge = call_charge();
        let Some(Request::FlightExec(third)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected third FlightExec without stray cancel prefix");
        };
        assert_eq!(third.head, Some(BlockId::Number(3)));
        boundary::reply_flight_open(
            &mut frames,
            Ok((
                &FlightExecReply { head: (3, sp_core::H256::repeat_byte(0x33)) },
                worker_b_end.as_fd(),
            )),
        )
        .unwrap();
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding { exit: FlightExit::Exited(0), refusal: None },
        )
        .unwrap();
        drop(worker_b_peer);
    });

    // Keep cancel handle past admitted() remote error.
    let pending_err =
        client.open_flight(&FlightExecRequest { head: Some(BlockId::Number(1)) }).unwrap();
    let stale_after_err = pending_err.cancel_handle();
    assert!(matches!(
        pending_err.admitted().unwrap_err(),
        BoundaryError::Remote(WireError::EmptyPublication)
    ));
    stale_after_err.cancel();

    // Keep cancel handle past finish().
    let pending_ok =
        client.open_flight(&FlightExecRequest { head: Some(BlockId::Number(2)) }).unwrap();
    let stale_after_finish = pending_ok.cancel_handle();
    let lease = pending_ok.admitted().unwrap();
    let ending = lease.finish().unwrap();
    assert_eq!(ending.exit, FlightExit::Exited(0));
    stale_after_finish.cancel();

    // Reuse the same socket and invoke both stale handles again while call 3 is open.
    let third = client.open_flight(&FlightExecRequest { head: Some(BlockId::Number(3)) }).unwrap();
    stale_after_err.cancel();
    stale_after_finish.cancel();
    let lease3 = third.admitted().unwrap();
    assert_eq!(lease3.head(), (3, sp_core::H256::repeat_byte(0x33)));
    stale_after_err.cancel();
    stale_after_finish.cancel();
    let ending3 = lease3.finish().unwrap();
    assert_eq!(ending3.exit, FlightExit::Exited(0));

    drop(client);
    server.join().unwrap();
}

#[test]
fn dropping_pending_flight_drains_admit_before_reuse() {
    let (fast_c, _fast_s) = UnixStream::pair().unwrap();
    let (ctrl_c, _ctrl_s) = UnixStream::pair().unwrap();
    let (flight_c, flight_s) = UnixStream::pair().unwrap();
    let (worker_peer, worker_end) = UnixStream::pair().unwrap();

    let pool = Arc::new(
        BoundaryPool::try_new(vec![fast_c], vec![ctrl_c], vec![flight_c], noop_fatal()).unwrap(),
    );
    let client = BoundaryClient::new(pool);

    let server = thread::spawn(move || {
        let socket = Arc::new(flight_s);
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);

        // Call 1: client drops PendingFlight before admitted(); server already admitted and sends
        // Reply 1 + worker FD, reads FLIGHT_CANCEL_PREFIX, and replies with FlightEnding.
        let mut charge = call_charge();
        let Some(Request::FlightExec(first)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected first FlightExec");
        };
        assert_eq!(first.head, Some(BlockId::Number(7)));
        boundary::reply_flight_open(
            &mut frames,
            Ok((
                &FlightExecReply { head: (7, sp_core::H256::repeat_byte(0x77)) },
                worker_end.as_fd(),
            )),
        )
        .unwrap();
        let mut cancel_bytes = [0_u8; 4];
        (&*socket).read_exact(&mut cancel_bytes).unwrap();
        assert_eq!(cancel_bytes, boundary::FLIGHT_CANCEL_PREFIX);
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding { exit: FlightExit::Stopped, refusal: None },
        )
        .unwrap();
        drop(worker_peer);

        // Call 2: next open_flight drains PendingAdmit cleanly and reuses the socket.
        let mut charge = call_charge();
        let Some(Request::FlightExec(second)) =
            boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected second FlightExec after PendingAdmit drain");
        };
        assert_eq!(second.head, Some(BlockId::Number(8)));
        boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();
    });

    let pending =
        client.open_flight(&FlightExecRequest { head: Some(BlockId::Number(7)) }).unwrap();
    drop(pending);

    let second = client
        .open_flight(&FlightExecRequest { head: Some(BlockId::Number(8)) })
        .unwrap()
        .admitted()
        .unwrap_err();
    assert!(matches!(second, BoundaryError::Remote(WireError::EmptyPublication)));

    drop(client);
    server.join().unwrap();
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
    let pool =
        Arc::new(BoundaryPool::try_new(vec![fast_c], vec![ctrl_c], Vec::new(), on_fatal).unwrap());
    let client = BoundaryClient::new(pool);

    let server = thread::spawn(move || {
        let mut charge = call_charge();
        let fast_s = Arc::new(fast_s);
        let request = boundary::read_request(&fast_s, &mut charge).unwrap();
        assert!(matches!(request, Some(Request::StateGet(_))));
        let mut frames = Frames::new(Arc::clone(&fast_s), |sock| sock);
        // Write valid framing carrying corrupt SCALE bytes for `Option<Vec<u8>>` (tag `0xFF`).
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
fn state_get_batch_routes_on_fast_lane_and_checkout_hands_off_fifo() {
    const {
        assert!(matches!(StateGetBatchRequest::LANE, CallLane::Fast));
    }
    let hash = sp_core::H256::repeat_byte(0xBB);
    let batch_req = Request::StateGetBatch(StateGetBatchRequest {
        block: hash,
        child: None,
        keys: vec![vec![1], vec![2]],
    });
    assert!(!batch_req.requires_unsafe());

    let counts = LaneCounts::from_cpus(NonZero::new(1).unwrap(), 0);
    let (fast_clients, fast_servers) = make_pairs(counts.fast.get());
    let (control_clients, _control_servers) = make_pairs(counts.control.get());
    let pool = Arc::new(
        BoundaryPool::try_new(fast_clients, control_clients, Vec::new(), noop_fatal()).unwrap(),
    );
    let client = BoundaryClient::new(Arc::<BoundaryPool>::clone(&pool));
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let order = Arc::new(Mutex::new(Vec::<Vec<Vec<u8>>>::new()));
    let order_server = Arc::clone(&order);
    let first = Arc::new(AtomicUsize::new(0));
    let fast_threads = serve_lane(fast_servers, move |request, frames| match &request {
        Request::StateGetBatch(op) => {
            order_server.lock().push(op.keys.clone());
            if first.fetch_add(1, Ordering::SeqCst) == 0 {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            }
            let reply: Vec<Option<Vec<u8>>> =
                op.keys.iter().map(|key| Some([b"v-", key.as_slice()].concat())).collect();
            boundary::reply_op(op, frames, Ok(&reply)).unwrap();
        }
        other => panic!("unexpected op on fast lane: {other:?}"),
    });

    let c1 = client.clone();
    let t1 = thread::spawn(move || {
        c1.call(StateGetBatchRequest { block: hash, child: None, keys: vec![vec![1], vec![2]] })
            .unwrap()
    });
    entered_rx.recv().unwrap();

    let c2 = client.clone();
    let t2 = thread::spawn(move || {
        c2.call(StateGetBatchRequest { block: hash, child: None, keys: vec![vec![3]] }).unwrap()
    });
    // Bound: c2 immediately blocks on the single fast-lane slot and enqueues one waiter.
    while pool.fast.slots.lock().waiters.is_empty() {
        thread::yield_now();
    }

    let c3 = client.clone();
    let t3 = thread::spawn(move || {
        c3.call(StateGetBatchRequest { block: hash, child: None, keys: vec![vec![4]] }).unwrap()
    });
    // Bound: c3 immediately blocks behind c2 and enqueues a second waiter.
    while pool.fast.slots.lock().waiters.len() < 2 {
        thread::yield_now();
    }
    release_tx.send(()).unwrap();

    assert_eq!(t1.join().unwrap(), vec![Some(b"v-\x01".to_vec()), Some(b"v-\x02".to_vec())]);
    assert_eq!(t2.join().unwrap(), vec![Some(b"v-\x03".to_vec())]);
    assert_eq!(t3.join().unwrap(), vec![Some(b"v-\x04".to_vec())]);
    assert_eq!(
        *order.lock(),
        vec![vec![vec![1], vec![2]], vec![vec![3]], vec![vec![4]]],
        "fast-lane checkout must hand off sockets to queued waiters in strict FIFO order"
    );
    drop((client, pool));
    for handle in fast_threads {
        handle.join().unwrap();
    }
}

/// Descriptor count exceeding `cmsg_space!(ScmRights(1))` on both 64-bit Linux (32 B = 4 FDs
/// max) and macOS (20 B = 2 FDs max), forcing real kernel `MSG_CTRUNC`.
const OVERFLOW_DESCRIPTOR_COUNT: usize = 6;
const OVERFLOW_SCM_RIGHTS_SPACE: usize = rustix::cmsg_space!(ScmRights(OVERFLOW_DESCRIPTOR_COUNT));

/// Sends `OVERFLOW_DESCRIPTOR_COUNT` descriptors in one message so the 1-descriptor receiver trips
/// real kernel `MSG_CTRUNC` while still delivering the 1-byte marker.
fn send_overflow_descriptors(socket: &UnixStream, fd: std::os::fd::BorrowedFd<'_>) {
    #[expect(clippy::disallowed_types, reason = "rustix takes uninitialized ancillary storage")]
    let mut space = [core::mem::MaybeUninit::uninit(); OVERFLOW_SCM_RIGHTS_SPACE];
    let rights = [fd; OVERFLOW_DESCRIPTOR_COUNT];
    let sent = rustix::io::retry_on_intr(|| {
        let mut control = rustix::net::SendAncillaryBuffer::new(&mut space);
        assert!(control.push(rustix::net::SendAncillaryMessage::ScmRights(&rights)));
        rustix::net::sendmsg(
            socket,
            &[std::io::IoSlice::new(&[0_u8])],
            &mut control,
            rustix::net::SendFlags::empty(),
        )
    })
    .unwrap();
    assert_eq!(sent, 1);
}

#[test]
fn descriptor_exhaustion_ctrunc_fails_per_call_without_killing_lanes() {
    let (fast_c, _fast_s) = UnixStream::pair().unwrap();
    let (ctrl_c, ctrl_s) = UnixStream::pair().unwrap();
    let (flight_c, flight_s) = UnixStream::pair().unwrap();
    let fatal_count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&fatal_count);
    let on_fatal: OnFatal = Arc::new(move |_error| {
        let _ = seen.fetch_add(1, Ordering::SeqCst);
    });
    let pool = Arc::new(
        BoundaryPool::try_new(vec![fast_c], vec![ctrl_c], vec![flight_c], on_fatal).unwrap(),
    );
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

    // Flight lane: FlightExec hits MSG_CTRUNC on Reply 1, cancels cleanly, drains Reply 2, and reuses socket.
    let flight_thread = thread::spawn(move || {
        let socket = Arc::new(flight_s);
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
        let mut charge = call_charge();
        let Some(Request::FlightExec(_)) = boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected first FlightExec");
        };
        let reply = FlightExecReply { head: (1, sp_core::H256::repeat_byte(0x11)) };
        reply.encode_to(&mut frames);
        frames.finish_streamed::<WireError>(Ok(())).unwrap();
        let (worker, _worker_peer) = UnixStream::pair().unwrap();
        send_overflow_descriptors(&socket, worker.as_fd());

        let mut cancel_bytes = [0_u8; 4];
        (&*socket).read_exact(&mut cancel_bytes).unwrap();
        assert_eq!(cancel_bytes, boundary::FLIGHT_CANCEL_PREFIX);
        boundary::reply_flight_ending(
            &mut frames,
            &FlightEnding { exit: FlightExit::Stopped, refusal: None },
        )
        .unwrap();

        let mut charge = call_charge();
        let Some(Request::FlightExec(_)) = boundary::read_request(&socket, &mut charge).unwrap()
        else {
            panic!("expected second FlightExec after CTRUNC drain");
        };
        boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();
        let mut eof_charge = call_charge();
        assert!(boundary::read_request(&socket, &mut eof_charge).unwrap().is_none());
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

    let err_flight =
        client.open_flight(&FlightExecRequest { head: None }).unwrap().admitted().unwrap_err();
    assert!(matches!(err_flight, BoundaryError::Frame(FrameError::Io(_))));
    assert_eq!(fatal_count.load(Ordering::SeqCst), 0);

    let next_flight =
        client.open_flight(&FlightExecRequest { head: None }).unwrap().admitted().unwrap_err();
    assert!(matches!(next_flight, BoundaryError::Remote(WireError::EmptyPublication)));
    assert_eq!(fatal_count.load(Ordering::SeqCst), 0);

    drop(client);
    ctrl_thread.join().unwrap();
    flight_thread.join().unwrap();
}
