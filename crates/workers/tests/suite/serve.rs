//! Serving-child isolation, 64-thread 300 MiB burst, youngest-SQL preemption, and respawn tests.
use core::hint;
use core::net::SocketAddr;
use core::time::Duration;
use std::io::{self, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::os::fd::AsFd as _;
use std::sync::{Arc, Barrier};

use rustix::process::{self, Resource, Signal};
use shukuzo_workers::pool::{Limits, ServingPool};
use shukuzo_workers::serve::{self, Config, Generation, Inherited, Ready};
use shukuzo_workers::shared_page::{
    self, ChainEventUpdate, SharedPageReader, SharedPageWriter, Snapshot, StoreStateUpdate,
};
use tokio::io::AsyncWriteExt as _;
use tokio::runtime::Builder;
use tokio::sync::watch;

/// Number of concurrent threads hammered in the multi-threaded burst test.
const BURST_THREADS: usize = 64;

/// Allocation size per thread so 64 concurrent threads hold 320 MiB (> 300 MiB) simultaneously.
const PER_THREAD_BYTES: usize = 5 << 20;

/// Number of concurrent allocate/deallocate burst rounds per 64-thread wave.
const BURST_ROUNDS: usize = 4;

/// Stack size per burst thread so 64 threads fit comfortably inside the initial floor.
const THREAD_STACK_BYTES: usize = 512 << 10;
fn assert_serving_isolation() {
    // SAFETY: PR_GET_DUMPABLE takes no pointers and reads the calling process flag.
    let dumpable = unsafe { libc::prctl(libc::PR_GET_DUMPABLE, 0, 0, 0, 0) };
    assert_eq!(dumpable, 0, "serving child must not be dumpable");
    assert_eq!(process::parent_process_death_signal().unwrap(), Some(Signal::KILL));
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let after = stat.rsplit_once(')').unwrap().1;
    let policy: u32 = after.split_ascii_whitespace().nth(38).unwrap().parse().unwrap();
    assert_eq!(policy, u32::try_from(libc::SCHED_IDLE).unwrap());
    assert_eq!(std::fs::read_to_string("/proc/self/oom_score_adj").unwrap().trim_ascii(), "1000");
    let data = process::getrlimit(Resource::Data);
    assert!(data.current.unwrap() >= (2 << 20));
    assert!(data.maximum.unwrap() >= data.current.unwrap());
    let stack = process::getrlimit(Resource::Stack);
    assert!(stack.current.unwrap() >= (2 << 20));
    assert_eq!(stack.maximum, stack.current);
}
struct BurstReport {
    peak_data: u64,
    peak_soft: u64,
    final_data: u64,
    final_soft: u64,
}

fn run_burst_64_threads() -> BurstReport {
    let floor = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    let reserve_before = shukuzo_allocator::reserve_bytes();
    let peak_data = core::sync::atomic::AtomicUsize::new(0);
    let peak_soft = core::sync::atomic::AtomicUsize::new(0);
    let barrier = Barrier::new(BURST_THREADS);

    // Wave 1: synchronized 64-thread 320 MiB allocate / check / drop cycles.
    std::thread::scope(|scope| {
        shukuzo_allocator::try_granted(BURST_THREADS * THREAD_STACK_BYTES, || -> Result<(), ()> {
            for thread_idx in 0..BURST_THREADS {
                let barrier = &barrier;
                let peak_data = &peak_data;
                let peak_soft = &peak_soft;
                let _ = std::thread::Builder::new()
                    .stack_size(THREAD_STACK_BYTES)
                    .spawn_scoped(scope, move || {
                        for round in 0..BURST_ROUNDS {
                            let _ = barrier.wait();
                            let mut buffer = vec![0_u8; PER_THREAD_BYTES];
                            // Touch pages across the allocation to commit mappings.
                            let fill = u8::try_from((thread_idx + round) & 0xFF).unwrap();
                            for offset in (0..buffer.len()).step_by(65_536) {
                                buffer[offset] = fill;
                            }
                            let _ = hint::black_box(&buffer);
                            let _ = barrier.wait();
                            if thread_idx == 0 {
                                let data = shukuzo_allocator::data_bytes().unwrap();
                                let soft = usize::try_from(
                                    process::getrlimit(Resource::Data).current.unwrap(),
                                )
                                .unwrap();
                                assert!(
                                    data <= soft,
                                    "data_bytes {data} exceeded soft RLIMIT_DATA {soft} during burst"
                                );
                                let _ = peak_data
                                    .fetch_max(data, core::sync::atomic::Ordering::Relaxed);
                                let _ = peak_soft
                                    .fetch_max(soft, core::sync::atomic::Ordering::Relaxed);
                            }
                            let _ = barrier.wait();
                            drop(buffer);
                            let _ = barrier.wait();
                        }
                        // Wave 2: staggered concurrent allocate vs deallocate across all 64 threads.
                        for round in 0..BURST_ROUNDS {
                            let _ = barrier.wait();
                            if (thread_idx + round) % 2 == 0 {
                                let mut buffer = vec![0xA5_u8; PER_THREAD_BYTES];
                                let _ = hint::black_box(&mut buffer);
                                drop(buffer);
                            } else {
                                let mut first = vec![0x5A_u8; PER_THREAD_BYTES / 2];
                                let mut second = vec![0x3C_u8; PER_THREAD_BYTES / 2];
                                let _ = hint::black_box((&mut first, &mut second));
                                drop(first);
                                drop(second);
                            }
                        }
                    })
                    .unwrap();
            }
            Ok(())
        })
        .expect("burst thread stack grant must succeed")
        .unwrap();
    });

    assert!(shukuzo_allocator::settle(), "post-burst settle must succeed");
    let final_soft = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    let final_data = shukuzo_allocator::data_bytes().unwrap();
    assert!(
        final_data <= final_soft,
        "post-burst data {final_data} exceeded soft limit {final_soft}"
    );
    let head = shukuzo_allocator::head_bytes(final_data).unwrap();
    if final_soft > floor {
        let ceiling = final_data + 2 * head;
        assert!(
            final_soft < ceiling,
            "post-burst soft RLIMIT_DATA {final_soft} exceeded settle bound {ceiling} (data={final_data}, head={head}, floor={floor})"
        );
    }
    let reserve_after = shukuzo_allocator::reserve_bytes();
    assert!(
        reserve_after <= reserve_before.max(32 << 20),
        "false base-block inflation detected: reserve grew from {reserve_before} to {reserve_after}"
    );
    let peak_data_bytes = peak_data.load(core::sync::atomic::Ordering::Relaxed);
    let peak_soft_bytes = peak_soft.load(core::sync::atomic::Ordering::Relaxed);
    println!(
        "locked 64-thread 320 MiB burst: peak_data={peak_data_bytes} peak_soft={peak_soft_bytes} final_data={final_data} final_soft={final_soft} floor={floor} reserve_before={reserve_before} reserve_after={reserve_after}"
    );
    BurstReport {
        peak_data: u64::try_from(peak_data_bytes).unwrap(),
        peak_soft: u64::try_from(peak_soft_bytes).unwrap(),
        final_data: u64::try_from(final_data).unwrap(),
        final_soft: u64::try_from(final_soft).unwrap(),
    }
}
fn run_spawn_blocking_burst(blocking: usize) -> (u64, u64) {
    let floor = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    let base_before = shukuzo_allocator::base_mapped_bytes().unwrap();
    let reserve_before = shukuzo_allocator::reserve_bytes();
    let workers: usize = 2;
    let stack_bytes: usize = 2 << 20;
    let grant = (workers + blocking) * stack_bytes;
    let runtime =
        shukuzo_allocator::try_granted(grant, || -> io::Result<tokio::runtime::Runtime> {
            let runtime = Builder::new_multi_thread()
                .worker_threads(workers)
                .max_blocking_threads(blocking)
                .thread_keep_alive(Duration::from_secs(365 * 24 * 3600))
                .thread_stack_size(stack_bytes)
                .enable_all()
                .build()?;
            let barrier = Arc::new(Barrier::new(blocking));
            runtime.block_on(async move {
                let mut warm = Vec::with_capacity(blocking);
                for _ in 0..blocking {
                    let barrier = Arc::clone(&barrier);
                    warm.push(tokio::task::spawn_blocking(move || {
                        let _ = barrier.wait();
                    }));
                }
                for handle in warm {
                    handle.await.unwrap();
                }
            });
            Ok(runtime)
        })
        .expect("fixed thread-stack grant must succeed")
        .unwrap();

    let during_soft = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    assert!(
        during_soft > floor,
        "fixed thread-stack grant ({grant} bytes) must trigger OP_UP above floor {floor} (soft={during_soft})"
    );

    runtime.block_on(async {
        for round in 0..4_usize {
            let mut tasks = Vec::with_capacity(64);
            for index in 0..64_usize {
                tasks.push(tokio::task::spawn_blocking(move || {
                    let mut scratch =
                        vec![u8::try_from((round + index) & 0xFF).unwrap(); 128 << 10];
                    let _ = hint::black_box(&mut scratch);
                    scratch.len()
                }));
            }
            for task in tasks {
                assert_eq!(task.await.unwrap(), 128 << 10);
            }
        }
    });
    runtime.shutdown_background();

    let data = shukuzo_allocator::data_bytes().unwrap();
    let soft = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    assert!(data <= soft, "data {data} exceeded soft limit {soft} during spawn_blocking burst");
    let reserve_after = shukuzo_allocator::reserve_bytes();
    let base_after = shukuzo_allocator::base_mapped_bytes().unwrap();
    let base_growth = base_after.saturating_sub(base_before);
    let reserve_bound = shukuzo_allocator::base_reserve_bound(reserve_before, base_growth);
    assert!(
        reserve_after <= reserve_bound,
        "spawn_blocking burst inflated BASE_BLOCK reserve from {reserve_before} to {reserve_after} \
         above jemalloc base bound {reserve_bound} (base_mapped {base_before} -> {base_after})"
    );
    (u64::try_from(reserve_after).unwrap(), u64::try_from(reserve_bound).unwrap())
}
fn exhaust_until_exit_75() -> ! {
    let mut blocks: Vec<Vec<u8>> = Vec::new();
    // Bound: allocates 16 MiB chunks until pool refusal triggers `_exit(EXIT_ALLOCATION)`.
    loop {
        let mut chunk = vec![0xEE_u8; 16 << 20];
        let _ = hint::black_box(&mut chunk);
        blocks.push(chunk);
    }
}

pub(crate) fn child_entry() -> io::Result<()> {
    serve::run(|mut inherited: Inherited, ready: Ready| -> io::Result<()> {
        if inherited.payload == b"fail-setup" {
            return Err(io::Error::other("simulated setup failure"));
        }
        if let Some(addr_bytes) = inherited.payload.strip_prefix(b"ready-then-exit:") {
            let addr = core::str::from_utf8(addr_bytes)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-utf8 gate addr"))?;
            let mut gate = TcpStream::connect(addr)?;
            let mut action = [0_u8; 1];
            gate.read_exact(&mut action)?;
            if action[0] == b'F' {
                return Err(io::Error::other("simulated late-generation setup failure"));
            }
            if action[0] == b'E' {
                ready.signal()?;
                return Ok(());
            }
        }
        assert_serving_isolation();
        let reader = inherited
            .shared_page
            .take()
            .map(|(page, wakeup)| SharedPageReader::try_from_fds(page.as_fd(), wakeup).unwrap());

        let listener = inherited.rpc.remove(0);
        listener.set_nonblocking(false)?;
        if inherited.payload == b"pre-ready-grant" {
            let (after, bound) = run_spawn_blocking_burst(32);
            assert!(after <= bound);
        }
        ready.signal()?;
        // Bound: serves one command connection at a time until killed or exhausted.
        loop {
            let (mut stream, _) = listener.accept()?;
            let mut command = [0_u8; 1];
            if stream.read_exact(&mut command).is_err() {
                continue;
            }
            match command[0] {
                b'I' => {
                    let pid = process::getpid().as_raw_pid().to_le_bytes();
                    let best = reader.as_ref().map_or(0_u32, |page| page.snapshot().best_number);
                    let fast = u32::try_from(inherited.fast.len()).unwrap().to_le_bytes();
                    let control = u32::try_from(inherited.control.len()).unwrap().to_le_bytes();
                    let flight =
                        u32::try_from(inherited.flight_sockets.len()).unwrap().to_le_bytes();
                    let mut reply = [0_u8; 20];
                    reply[0..4].copy_from_slice(&pid);
                    reply[4..8].copy_from_slice(&best.to_le_bytes());
                    reply[8..12].copy_from_slice(&fast);
                    reply[12..16].copy_from_slice(&control);
                    reply[16..20].copy_from_slice(&flight);
                    stream.write_all(&reply)?;
                    if let Some(first_fast) = inherited.fast.first_mut() {
                        first_fast.write_all(b"F")?;
                        let mut ack = [0_u8; 1];
                        first_fast.read_exact(&mut ack)?;
                        assert_eq!(ack, *b"f");
                    }
                    if let Some(first_control) = inherited.control.first_mut() {
                        first_control.write_all(b"C")?;
                        let mut ack = [0_u8; 1];
                        first_control.read_exact(&mut ack)?;
                        assert_eq!(ack, *b"c");
                    }
                    if let Some(first_flight) = inherited.flight_sockets.first_mut() {
                        first_flight.write_all(b"Q")?;
                        let mut ack = [0_u8; 1];
                        first_flight.read_exact(&mut ack)?;
                        assert_eq!(ack, *b"q");
                    }
                }
                b'B' => {
                    let report = run_burst_64_threads();
                    let mut reply = [0_u8; 34];
                    reply[0..2].copy_from_slice(b"OK");
                    reply[2..10].copy_from_slice(&report.peak_data.to_le_bytes());
                    reply[10..18].copy_from_slice(&report.peak_soft.to_le_bytes());
                    reply[18..26].copy_from_slice(&report.final_data.to_le_bytes());
                    reply[26..34].copy_from_slice(&report.final_soft.to_le_bytes());
                    stream.write_all(&reply)?;
                }
                b'T' => {
                    let (after, bound) = run_spawn_blocking_burst(32);
                    let mut reply = [0_u8; 18];
                    reply[0..2].copy_from_slice(b"OK");
                    reply[2..10].copy_from_slice(&after.to_le_bytes());
                    reply[10..18].copy_from_slice(&bound.to_le_bytes());
                    stream.write_all(&reply)?;
                }
                b'X' => {
                    drop(stream);
                    exhaust_until_exit_75();
                }
                b'Q' => return Ok(()),
                _ => {}
            }
        }
    })?
}

struct ChildReport {
    pid: i32,
    best: u32,
    fast: u32,
    control: u32,
    flight: u32,
}

fn query_info(address: SocketAddr) -> ChildReport {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.write_all(b"I").unwrap();
    let mut reply = [0_u8; 20];
    stream.read_exact(&mut reply).unwrap();
    ChildReport {
        pid: i32::from_le_bytes(reply[0..4].try_into().unwrap()),
        best: u32::from_le_bytes(reply[4..8].try_into().unwrap()),
        fast: u32::from_le_bytes(reply[8..12].try_into().unwrap()),
        control: u32::from_le_bytes(reply[12..16].try_into().unwrap()),
        flight: u32::from_le_bytes(reply[16..20].try_into().unwrap()),
    }
}
fn trigger_burst(address: SocketAddr) -> BurstReport {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.write_all(b"B").unwrap();
    let mut reply = [0_u8; 34];
    stream.read_exact(&mut reply).unwrap();
    assert_eq!(&reply[0..2], b"OK");
    BurstReport {
        peak_data: u64::from_le_bytes(reply[2..10].try_into().unwrap()),
        peak_soft: u64::from_le_bytes(reply[10..18].try_into().unwrap()),
        final_data: u64::from_le_bytes(reply[18..26].try_into().unwrap()),
        final_soft: u64::from_le_bytes(reply[26..34].try_into().unwrap()),
    }
}
fn burst_64_threads_and_preempt_youngest_sql() {
    let (pool, sql_supervisor) = shukuzo_workers::pool::channel(&crate::BUDGET, 1_u8).unwrap();
    let serving_pool = pool.serving();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();

    let genesis = [0x11_u8; 32];
    let shared_page = Arc::new(
        SharedPageWriter::try_new(&Snapshot::initial(&genesis, shared_page::IS_BABE)).unwrap(),
    );
    let (stop_tx, stop_rx) = watch::channel(false);
    let (gen_tx, mut gen_rx) = watch::channel::<Option<Generation>>(None);

    let flight_width = crate::BUDGET.max_workers().unwrap();
    assert!(flight_width > 0);
    let config = Config {
        rpc: vec![listener],
        flight: Vec::new(),
        prometheus: None,
        fast_connections: 1,
        control_connections: 2,
        flight_connections: flight_width,
        payload: Vec::from(&b"serve-test"[..]),
    };

    let mut sql_output = Vec::new();
    let mut serve_output = Vec::new();
    let mut boundary_tasks = Vec::new();
    let attach = |mut ends: serve::BoundaryEnds| {
        assert_eq!(ends.fast.len(), 1);
        assert_eq!(ends.control.len(), 2);
        assert_eq!(ends.flight.len(), flight_width);
        let mut fast0 = ends.fast.remove(0);
        let mut control0 = ends.control.remove(0);
        let mut flight0 = ends.flight.remove(0);
        boundary_tasks.push(std::thread::spawn(move || {
            let mut buffer = [0_u8; 1];
            if fast0.read_exact(&mut buffer).is_ok() && buffer[0] == b'F' {
                let _ = fast0.write_all(b"f");
            }
        }));
        boundary_tasks.push(std::thread::spawn(move || {
            let mut buffer = [0_u8; 1];
            if control0.read_exact(&mut buffer).is_ok() && buffer[0] == b'C' {
                let _ = control0.write_all(b"c");
            }
        }));
        boundary_tasks.push(std::thread::spawn(move || {
            let mut buffer = [0_u8; 1];
            if flight0.read_exact(&mut buffer).is_ok() && buffer[0] == b'Q' {
                let _ = flight0.write_all(b"q");
            }
        }));
        Ok(core::future::ready(()))
    };

    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let driver = async {
            let first_gen = gen_rx.wait_for(Option::is_some).await.unwrap().unwrap();
            assert_eq!(first_gen.number, 1);

            shared_page.publish_store_state(&StoreStateUpdate {
                best_hash: [0x22; 32],
                best_number: 77,
                finalized_hash: [0x22; 32],
                finalized_number: 75,
                number_leaves: 1,
                block_gap: None,
                has_finalized_state: true,
                first_kept_state: Some(0),
            });
            shared_page.publish_chain_event(ChainEventUpdate { seq: 1, is_babe: true });
            let info = tokio::task::spawn_blocking(move || query_info(address)).await.unwrap();
            assert_eq!(u32::try_from(info.pid).unwrap(), first_gen.pid);
            assert_eq!(info.best, 77);
            assert_eq!(
                (info.fast, info.control, info.flight),
                (1, 2, u32::try_from(flight_width).unwrap())
            );

            // Launch older SQL statement #1 and younger SQL statement #2, each holding 300 MiB.
            let (sql_old, _, _) = crate::take(&pool, 1).await;
            sql_old.request.socket().write_all(b"c").unwrap();
            let req_old = Arc::clone(&sql_old.request);
            tokio::task::spawn_blocking(move || {
                let mut ack = [0_u8; 1];
                req_old.socket().read_exact(&mut ack).unwrap();
                assert_eq!(ack, *b"c");
            })
            .await
            .unwrap();

            let (sql_young, _, _) = crate::take(&pool, 1).await;
            sql_young.request.socket().write_all(b"c").unwrap();
            let req_young = Arc::clone(&sql_young.request);
            tokio::task::spawn_blocking(move || {
                let mut ack = [0_u8; 1];
                req_young.socket().read_exact(&mut ack).unwrap();
                assert_eq!(ack, *b"c");
            })
            .await
            .unwrap();

            // Trigger 64-thread 320 MiB burst in S; pool lacks room, so S must preempt sql_young
            // with ResourceExhausted while sql_old survives and S completes cleanly.
            let burst_task = tokio::task::spawn_blocking(move || trigger_burst(address));
            let young_ending = tokio::time::timeout(Duration::from_secs(15), sql_young.status)
                .await
                .unwrap()
                .unwrap();
            assert!(
                young_ending.preempted,
                "youngest SQL statement must be preempted: {young_ending:?}"
            );
            let refusal = young_ending
                .refusal
                .expect("preempted SQL statement must carry 4-figure Refusal ledger");
            assert_eq!(refusal.budget, crate::BUDGET.query_memory);
            assert!(refusal.needed > 0);
            assert!(refusal.held > 0);
            assert!(refusal.free < refusal.budget);
            drop(sql_young.request);

            let BurstReport { peak_data, peak_soft, final_data, final_soft } =
                tokio::time::timeout(Duration::from_secs(30), burst_task).await.unwrap().unwrap();
            assert!(
                peak_data >= (300 << 20),
                "64-thread burst peak data {peak_data} did not reach 300 MiB"
            );
            assert!(
                peak_data <= peak_soft,
                "64-thread burst peak data {peak_data} exceeded granted soft limit {peak_soft}"
            );
            let floor = u64::try_from(crate::BUDGET.query_bytes).unwrap();
            let heads = u64::try_from(2 * shukuzo_allocator::HEAD_BYTES).unwrap();
            assert!(
                final_soft <= final_data.max(floor) + heads,
                "final soft limit {final_soft} did not settle back within data.max(floor) + two heads (final_data={final_data}, floor={floor})"
            );

            // Older SQL statement #1 must still be alive and finish cleanly.
            sql_old.request.socket().write_all(b"x").unwrap();
            let old_ending = sql_old.status.await.unwrap();
            assert!(
                old_ending.status.success(),
                "older SQL statement must survive: {old_ending:?}"
            );
            assert!(!old_ending.preempted);
            drop(sql_old.request);

            let _ = stop_tx.send_replace(true);
            drop(pool);
        };

        let (sql_res, serve_res, ()) = tokio::join!(
            crate::run_supervisor(sql_supervisor, crate::declaration, &mut sql_output),
            serve::supervise(
                serving_pool,
                Some(Arc::clone(&shared_page)),
                config,
                stop_rx,
                Some(gen_tx),
                attach,
                &mut serve_output,
            ),
            driver,
        );
        let _ = sql_res.unwrap();
        serve_res.unwrap();
    });
    for handle in boundary_tasks {
        handle.join().unwrap();
    }
    let sql_report = String::from_utf8(sql_output).unwrap();
    assert!(
        !sql_report.contains("query worker abnormal ending"),
        "preempted SQL statement must not log as an abnormal crash: {sql_report}"
    );
}

fn respawn_on_exit_75_same_listeners() {
    let limits = Limits { query_memory: 512 << 20, ..crate::BUDGET };
    let serving_pool = ServingPool::try_standalone(&limits).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();

    let shared_page = Arc::new(
        SharedPageWriter::try_new(&Snapshot::initial(&[0x33; 32], shared_page::IS_BABE)).unwrap(),
    );

    let (stop_tx, stop_rx) = watch::channel(false);
    let (gen_tx, mut gen_rx) = watch::channel::<Option<Generation>>(None);
    let sql_off = Limits { query_memory: 0, ..crate::BUDGET };
    assert_eq!(sql_off.max_workers().unwrap(), 0);
    let config = Config {
        rpc: vec![listener],
        flight: Vec::new(),
        prometheus: None,
        fast_connections: 0,
        control_connections: 0,
        flight_connections: 0,
        payload: Vec::new(),
    };
    let mut output = Vec::new();

    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let driver = async {
            let gen1 = gen_rx.wait_for(Option::is_some).await.unwrap().unwrap();
            assert_eq!(gen1.number, 1);
            shared_page.publish_store_state(&StoreStateUpdate {
                best_hash: [0x44; 32],
                best_number: 42,
                finalized_hash: [0x44; 32],
                finalized_number: 40,
                number_leaves: 1,
                block_gap: None,
                has_finalized_state: true,
                first_kept_state: Some(0),
            });
            shared_page.publish_chain_event(ChainEventUpdate { seq: 1, is_babe: true });
            let info1 = tokio::task::spawn_blocking(move || query_info(address)).await.unwrap();
            assert_eq!(u32::try_from(info1.pid).unwrap(), gen1.pid);
            assert_eq!((info1.fast, info1.control, info1.flight), (0, 0, 0));
            assert_eq!(info1.best, 42);

            // Trigger EXIT_ALLOCATION (75) and verify seamless respawn on the same TCP listener.
            tokio::task::spawn_blocking(move || {
                let mut stream = TcpStream::connect(address).unwrap();
                stream.write_all(b"X").unwrap();
            })
            .await
            .unwrap();

            let gen2 = tokio::time::timeout(
                Duration::from_secs(15),
                gen_rx.wait_for(|state| state.is_some_and(|generation| generation.number == 2)),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            assert_ne!(gen2.pid, gen1.pid, "respawned serving child must have a new PID");

            shared_page.publish_store_state(&StoreStateUpdate {
                best_hash: [0x55; 32],
                best_number: 99,
                finalized_hash: [0x55; 32],
                finalized_number: 98,
                number_leaves: 1,
                block_gap: None,
                has_finalized_state: true,
                first_kept_state: Some(0),
            });
            shared_page.publish_chain_event(ChainEventUpdate { seq: 2, is_babe: true });
            let info2 = tokio::task::spawn_blocking(move || query_info(address)).await.unwrap();
            assert_eq!(u32::try_from(info2.pid).unwrap(), gen2.pid);
            assert_eq!((info2.fast, info2.control, info2.flight), (0, 0, 0));
            assert_eq!(info2.best, 99);

            let _ = stop_tx.send_replace(true);
        };

        let (serve_res, ()) = tokio::join!(
            serve::supervise(
                serving_pool,
                Some(Arc::clone(&shared_page)),
                config,
                stop_rx,
                Some(gen_tx),
                |_| Ok(core::future::ready(())),
                &mut output,
            ),
            driver,
        );
        serve_res.unwrap();
    });

    let report = String::from_utf8(output).unwrap();
    assert!(report.contains("respawning"), "expected respawn log line: {report}");
    assert!(
        report.contains(&format!("{}", shukuzo_allocator::EXIT_ALLOCATION)),
        "expected EXIT_ALLOCATION (75) in respawn log: {report}"
    );
}

fn startup_failure_ends_supervise_without_respawning() {
    let limits = Limits { query_memory: 512 << 20, ..crate::BUDGET };
    let serving_pool = ServingPool::try_standalone(&limits).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let (_stop_tx, stop_rx) = watch::channel(false);
    let (gen_tx, gen_rx) = watch::channel::<Option<Generation>>(None);
    let config = Config {
        rpc: vec![listener],
        flight: Vec::new(),
        prometheus: None,
        fast_connections: 1,
        control_connections: 1,
        flight_connections: 0,
        payload: Vec::from(&b"fail-setup"[..]),
    };
    let mut attached = 0_usize;
    let mut output = Vec::new();

    let result = Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        tokio::time::timeout(
            Duration::from_secs(10),
            serve::supervise(
                serving_pool,
                None,
                config,
                stop_rx,
                Some(gen_tx),
                |_| {
                    attached += 1;
                    Ok(core::future::ready(()))
                },
                &mut output,
            ),
        )
        .await
        .expect("startup failure must terminate supervise instead of respawning")
    });
    let error = result.expect_err("setup failure before ready must return Err");
    let message = error.to_string();
    assert!(
        message.contains("serving child failed at startup")
            && message.contains("exit status:")
            && !message.contains("signal:"),
        "expected child's real exit status without premature SIGKILL: {message}"
    );
    assert_eq!(attached, 0, "failed startup must not attach dead boundary sockets");
    assert!(gen_rx.borrow().is_none(), "failed startup must not publish a generation");
}

fn ready_then_immediate_exit_respawns_second_generation() {
    for _ in 0..8_u32 {
        let limits = Limits { query_memory: 512 << 20, ..crate::BUDGET };
        let serving_pool = ServingPool::try_standalone(&limits).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let gate_std = TcpListener::bind("127.0.0.1:0").unwrap();
        let gate_addr = gate_std.local_addr().unwrap();
        gate_std.set_nonblocking(true).unwrap();
        let (stop_tx, stop_rx) = watch::channel(false);
        let (gen_tx, mut gen_rx) = watch::channel::<Option<Generation>>(None);
        let payload = format!("ready-then-exit:{gate_addr}").into_bytes();
        let config = Config {
            rpc: vec![listener],
            flight: Vec::new(),
            prometheus: None,
            fast_connections: 0,
            control_connections: 0,
            flight_connections: 0,
            payload,
        };
        let mut output = Vec::new();

        Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let gate = tokio::net::TcpListener::from_std(gate_std).unwrap();
            let driver = async {
                let (mut first, _) = tokio::time::timeout(Duration::from_secs(15), gate.accept())
                    .await
                    .expect("gen 1 must connect to gate")
                    .unwrap();
                first.write_all(b"E").await.unwrap();
                drop(first);

                let (mut second, _) = tokio::time::timeout(Duration::from_secs(15), gate.accept())
                    .await
                    .expect("exit right after READY must respawn gen 2")
                    .unwrap();
                second.write_all(b"S").await.unwrap();
                drop(second);

                let gen2 = tokio::time::timeout(
                    Duration::from_secs(15),
                    gen_rx.wait_for(|state| state.is_some_and(|gen_info| gen_info.number == 2)),
                )
                .await
                .expect("generation 2 must reach READY")
                .unwrap()
                .unwrap();
                assert_eq!(gen2.number, 2);
                let _ = stop_tx.send_replace(true);
            };
            let (serve_res, ()) = tokio::join!(
                serve::supervise(
                    serving_pool,
                    None,
                    config,
                    stop_rx,
                    Some(gen_tx),
                    |_| Ok(core::future::ready(())),
                    &mut output,
                ),
                driver,
            );
            serve_res.unwrap();
        });
    }
}
fn spawn_blocking_burst_under_tight_rlimit_no_eagain_or_base_inflation() {
    let limits = Limits { query_memory: 256 << 20, ..crate::BUDGET };
    let serving_pool = ServingPool::try_standalone(&limits).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let (gen_tx, mut gen_rx) = watch::channel::<Option<Generation>>(None);
    let config = Config {
        rpc: vec![listener],
        flight: Vec::new(),
        prometheus: None,
        fast_connections: 0,
        control_connections: 0,
        flight_connections: 0,
        payload: Vec::from(&b"pre-ready-grant"[..]),
    };
    let mut output = Vec::new();

    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let driver = async {
            let first =
                tokio::time::timeout(Duration::from_secs(30), gen_rx.wait_for(Option::is_some))
                    .await
                    .expect("pre-READY OP_UP above floor must not deadlock")
                    .unwrap()
                    .unwrap();
            assert_eq!(first.number, 1);
            let (after, bound) = tokio::time::timeout(
                Duration::from_secs(30),
                tokio::task::spawn_blocking(move || {
                    let mut stream = TcpStream::connect(address).unwrap();
                    stream.write_all(b"T").unwrap();
                    let mut reply = [0_u8; 18];
                    stream.read_exact(&mut reply).unwrap();
                    assert_eq!(&reply[0..2], b"OK");
                    (
                        u64::from_le_bytes(reply[2..10].try_into().unwrap()),
                        u64::from_le_bytes(reply[10..18].try_into().unwrap()),
                    )
                }),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                after <= bound,
                "spawn_blocking burst inflated reserve_bytes to {after} above jemalloc base bound {bound}"
            );
            let _ = stop_tx.send_replace(true);
        };
        let (serve_res, ()) = tokio::join!(
            serve::supervise(
                serving_pool,
                None,
                config,
                stop_rx,
                Some(gen_tx),
                |_| Ok(core::future::ready(())),
                &mut output
            ),
            driver,
        );
        serve_res.unwrap();
    });
}
fn surviving_older_sql_grow_held_during_preemption_then_granted() {
    let (pool, sql_supervisor) = shukuzo_workers::pool::channel(&crate::BUDGET, 1_u8).unwrap();
    let serving_pool = pool.serving();
    let mut sql_output = Vec::new();

    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let driver = async {
            let hold = serving_pool.reserve_initial().await.unwrap();
            // Admit older SQL worker #1 (kept at initial 64 MiB floor) and younger worker #2 at 300 MiB.
            let (mut sql_old, _, _) = crate::take(&pool, 1).await;

            let (sql_young, _, _) = crate::take(&pool, 1).await;
            sql_young.request.socket().write_all(b"c").unwrap();
            let req_young = Arc::clone(&sql_young.request);
            tokio::task::spawn_blocking(move || {
                let mut ack = [0_u8; 1];
                req_young.socket().read_exact(&mut ack).unwrap();
                assert_eq!(ack, *b"c");
            })
            .await
            .unwrap();

            // First poll enters ServingWaiter (serving_waiters == 1) and queues preemption of
            // `sql_young` without releasing the waiter until `up` is awaited below.
            let old_ack = {
                let up = hold.up(560 << 20, 560 << 20);
                tokio::pin!(up);
                let mut context = core::task::Context::from_waker(core::task::Waker::noop());
                assert!(
                    up.as_mut().poll(&mut context).is_pending(),
                    "serving ask must wait for preemption"
                );

                // While serving_waiters == 1, older SQL worker asks to grow by 128 MiB (`b'u'`).
                sql_old.request.socket().write_all(b"u").unwrap();
                let req_old = Arc::clone(&sql_old.request);
                let old_ack = tokio::task::spawn_blocking(move || {
                    let mut ack = [0_u8; 1];
                    req_old.socket().read_exact(&mut ack).unwrap();
                    ack
                });
                tokio::time::sleep(Duration::from_millis(80)).await;
                assert!(
                    sql_old.status.try_recv().is_err(),
                    "older SQL worker must be held, not killed, while S is preempting"
                );

                // Let S finish preempting only `sql_young` and drop ServingWaiter.
                let granted = tokio::time::timeout(Duration::from_secs(15), up).await.unwrap();
                assert!(granted >= (560 << 20), "serving grant failed: {granted}");
                old_ack
            };

            let young_ending = tokio::time::timeout(Duration::from_secs(15), sql_young.status)
                .await
                .unwrap()
                .unwrap();
            assert!(young_ending.preempted);
            assert!(young_ending.refusal.is_some(), "{young_ending:?}");
            drop(sql_young.request);

            // Held grow ask on surviving older SQL worker must now be flushed and granted.
            let ack =
                tokio::time::timeout(Duration::from_secs(15), old_ack).await.unwrap().unwrap();
            assert_eq!(ack, *b"1");
            sql_old.request.socket().write_all(b"x").unwrap();
            let req_old = Arc::clone(&sql_old.request);
            let done_ack = tokio::time::timeout(
                Duration::from_secs(15),
                tokio::task::spawn_blocking(move || {
                    let mut ack = [0_u8; 1];
                    req_old.socket().read_exact(&mut ack).unwrap();
                    ack
                }),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(done_ack, *b"2");
            sql_old.request.socket().write_all(b"x").unwrap();
            let old_ending = tokio::time::timeout(Duration::from_secs(15), sql_old.status)
                .await
                .unwrap()
                .unwrap();
            assert!(
                old_ending.status.success(),
                "surviving older SQL worker must succeed after held grow ask: {old_ending:?}"
            );
            assert!(!old_ending.preempted);
            drop(sql_old.request);
            drop(hold);
            drop(pool);
        };

        let (sql_res, ()) = tokio::join!(
            crate::run_supervisor(sql_supervisor, crate::declaration, &mut sql_output),
            driver
        );
        let _ = sql_res.unwrap();
    });
}

fn gen2_startup_failure_retries_with_backoff_and_joins_old_lanes() {
    let limits = Limits { query_memory: 512 << 20, ..crate::BUDGET };
    let serving_pool = ServingPool::try_standalone(&limits).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let gate_std = TcpListener::bind("127.0.0.1:0").unwrap();
    let gate_addr = gate_std.local_addr().unwrap();
    gate_std.set_nonblocking(true).unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let (gen_tx, mut gen_rx) = watch::channel::<Option<Generation>>(None);
    let config = Config {
        rpc: vec![listener],
        flight: Vec::new(),
        prometheus: None,
        fast_connections: 0,
        control_connections: 0,
        flight_connections: 0,
        payload: format!("ready-then-exit:{gate_addr}").into_bytes(),
    };
    let mut output = Vec::new();
    let joined_gen1 = Arc::new(core::sync::atomic::AtomicBool::new(false));
    let attach_count = Arc::new(core::sync::atomic::AtomicUsize::new(0));

    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let gate = tokio::net::TcpListener::from_std(gate_std).unwrap();
        let joined_check = Arc::clone(&joined_gen1);
        let attach_seen = Arc::clone(&attach_count);
        let attach = move |_ends: serve::BoundaryEnds| {
            let order = attach_seen.fetch_add(1, core::sync::atomic::Ordering::SeqCst);
            if order > 0 {
                assert!(
                    joined_check.load(core::sync::atomic::Ordering::SeqCst),
                    "previous generation boundary lanes must finish joining before attaching"
                );
            }
            let joined_flag = Arc::clone(&joined_check);
            Ok(async move {
                if order == 0 {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    joined_flag.store(true, core::sync::atomic::Ordering::SeqCst);
                }
            })
        };

        let driver = async {
            let (mut g1, _) = tokio::time::timeout(Duration::from_secs(15), gate.accept())
                .await
                .unwrap()
                .unwrap();
            g1.write_all(b"S").await.unwrap();
            drop(g1);
            let first =
                tokio::time::timeout(Duration::from_secs(15), gen_rx.wait_for(Option::is_some))
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
            assert_eq!(first.number, 1);

            // End gen 1 cleanly, then fail gen 2 and gen 3 BEFORE READY; gen 4 must recover.
            let started_retry = tokio::time::Instant::now();
            tokio::task::spawn_blocking(move || {
                let mut stream = TcpStream::connect(address).unwrap();
                stream.write_all(b"Q").unwrap();
            })
            .await
            .unwrap();

            for _ in 0..2 {
                let (mut failing, _) = tokio::time::timeout(Duration::from_secs(15), gate.accept())
                    .await
                    .unwrap()
                    .unwrap();
                failing.write_all(b"F").await.unwrap();
                drop(failing);
            }

            let (mut recovered, _) = tokio::time::timeout(Duration::from_secs(15), gate.accept())
                .await
                .unwrap()
                .unwrap();
            recovered.write_all(b"S").await.unwrap();
            drop(recovered);

            let live = tokio::time::timeout(
                Duration::from_secs(15),
                gen_rx.wait_for(|state| state.is_some_and(|generation| generation.number >= 4)),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            assert!(
                started_retry.elapsed() >= Duration::from_millis(250),
                "consecutive gen >= 2 retries must apply capped backoff"
            );
            let info = tokio::task::spawn_blocking(move || query_info(address)).await.unwrap();
            assert_eq!(u32::try_from(info.pid).unwrap(), live.pid);
            let _ = stop_tx.send_replace(true);
        };

        let (serve_res, ()) = tokio::join!(
            serve::supervise(
                serving_pool,
                None,
                config,
                stop_rx,
                Some(gen_tx),
                attach,
                &mut output,
            ),
            driver,
        );
        serve_res.unwrap();
    });

    assert!(joined_gen1.load(core::sync::atomic::Ordering::SeqCst));
    assert_eq!(attach_count.load(core::sync::atomic::Ordering::SeqCst), 2);
    let report = String::from_utf8(output).unwrap();
    assert!(report.contains("failed at startup"), "expected startup failure log: {report}");
    assert!(
        report.contains("grant ") && report.contains("refused ") && report.contains("uptime "),
        "expected grant/refused/uptime details in log: {report}"
    );
}

fn preemption_releases_full_slot_without_waiting_for_request_drop() {
    let limits = Limits { query_memory: 256 << 20, ..crate::BUDGET };
    let (pool, sql_supervisor) = shukuzo_workers::pool::channel(&limits, 1_u8).unwrap();
    let serving_pool = pool.serving();
    let mut sql_output = Vec::new();

    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let driver = async {
            let hold = serving_pool.reserve_initial().await.unwrap();
            let (sql_call, _, _) = crate::take(&pool, 1).await;
            // Ask for memory that only fits if the preempted worker's ENTIRE slot (including
            // call_cost) returns on reap while `sql_call.request` is still held by the caller.
            let target = 190 << 20;
            let granted = tokio::time::timeout(Duration::from_secs(10), hold.up(target, target))
                .await
                .expect(
                    "preemption must release call_cost on reap without waiting on Request drop",
                );
            assert_eq!(granted, target);
            let ending = tokio::time::timeout(Duration::from_secs(5), sql_call.status)
                .await
                .unwrap()
                .unwrap();
            assert!(ending.preempted, "SQL worker must report preemption: {ending:?}");
            drop(sql_call.request);
            drop(hold);
            drop(pool);
        };
        let (sql_res, ()) = tokio::join!(
            crate::run_supervisor(sql_supervisor, crate::declaration, &mut sql_output),
            driver
        );
        let _ = sql_res.unwrap();
    });
}

pub(crate) fn run() {
    startup_failure_ends_supervise_without_respawning();
    ready_then_immediate_exit_respawns_second_generation();
    gen2_startup_failure_retries_with_backoff_and_joins_old_lanes();
    preemption_releases_full_slot_without_waiting_for_request_drop();
    respawn_on_exit_75_same_listeners();
    spawn_blocking_burst_under_tight_rlimit_no_eagain_or_base_inflation();
    surviving_older_sql_grow_held_during_preemption_then_granted();
    burst_64_threads_and_preempt_youngest_sql();
}
