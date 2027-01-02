//! Like the node, enter the zygote before starting any threads.

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entry 1: call libc::malloc, libc::free and pthread_atfork directly to test worker laws"
)]

use core::ffi::c_void;
use core::num::NonZero;
use core::ptr;
use std::io::{self, Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt as _;
use std::sync::Arc;

use rustix::process::{self, Pid, Resource, Rlimit};
use shukuzo_allocator::Allocator;
use shukuzo_platform::testing;
use shukuzo_workers::pool::{self, Call, Limits, Pool};
use shukuzo_workers::zygote;
use tokio::runtime::Builder;
use tokio::sync::oneshot::error::TryRecvError;

mod serve;
mod shared_page;
mod workers;

#[global_allocator]
static ALLOCATOR: Allocator = Allocator;

/// A file that stays open across exec, and must not reach a serving child or worker.
const LEFT_OPEN: &str = "/etc/hosts";

/// Pre-fork burst matching Flight's per-connection stream limit.
const BURST: usize = 64;

const BUDGET: Limits = Limits {
    query_memory: 1 << 30,
    query_bytes: 64 << 20,
    stack_bytes: 8 << 20,
    call_bytes: 32 << 20,
    cpus: NonZero::new(1).unwrap(),
    pre_fork: BURST,
};

/// Declaration key triggering a catalogue larger than `QUERY_BYTES` (`80 MiB`).
const LARGE_KEY: u8 = 9;
const LARGE_CATALOGUE: usize = 80 << 20;

/// Declaration key whose workers abort before they take a call.
const ABORT_KEY: u8 = 8;

struct Declaration {
    key: u8,
    payload: Vec<u8>,
}

struct CBuffer {
    ptr: *mut c_void,
    len: usize,
}

impl CBuffer {
    fn allocate(len: usize) -> Option<Self> {
        // SAFETY: libc::malloc accepts any size and returns null on failure.
        let raw = core::hint::black_box(unsafe { libc::malloc(len) });
        if raw.is_null() {
            return None;
        }
        Some(Self { ptr: raw, len })
    }

    fn touch(&mut self, byte: u8) {
        // SAFETY: self.ptr points to self.len writable bytes obtained from libc::malloc.
        let _ = unsafe { libc::memset(self.ptr, i32::from(byte), self.len) };
        let _ = core::hint::black_box(self.ptr);
    }

    fn addr(&self) -> usize {
        self.ptr as usize
    }

    fn grow_in_place(&mut self, len: usize) -> bool {
        let old = self.ptr;
        // SAFETY: self.ptr was obtained from libc::malloc/realloc and is live.
        let grown = unsafe { libc::realloc(self.ptr, len) };
        if grown.is_null() {
            return false;
        }
        self.ptr = grown;
        self.len = len;
        grown == old
    }
}

impl Drop for CBuffer {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            let raw = self.ptr;
            self.ptr = ptr::null_mut();
            // SAFETY: raw was obtained from libc::malloc and has not been freed.
            unsafe { libc::free(raw) };
        }
    }
}

/// Counts the fork on the declaration's socket, then aborts.
extern "C" fn abort_at_start() {
    io::stderr().write_all(b"f").unwrap();
    // SAFETY: abort takes nothing and ends only the calling worker.
    unsafe { libc::abort() }
}

fn load(mut socket: UnixStream) -> io::Result<Declaration> {
    assert!(testing::is_unhardened() && testing::is_idle_class());
    let mut key = [0];
    socket.read_exact(&mut key)?;
    let [key] = key;
    if key == ABORT_KEY {
        rustix::stdio::dup2_stderr(&socket)?;
        // SAFETY: the handler lives as long as the process and runs only in its forks.
        assert_eq!(unsafe { libc::pthread_atfork(None, None, Some(abort_at_start)) }, 0);
    }
    let payload = if key == LARGE_KEY { vec![key; LARGE_CATALOGUE] } else { Vec::new() };
    Ok(Declaration { key, payload })
}

/// Gives `socket` back if the worker can serve on.
fn serve_once(declaration: &Declaration, mut socket: UnixStream) -> io::Result<Option<UnixStream>> {
    let mut command = [0];
    socket.read_exact(&mut command)?;
    if declaration.key == LARGE_KEY {
        assert_eq!(declaration.payload.len(), LARGE_CATALOGUE);
        assert_eq!(declaration.payload.first().copied(), Some(LARGE_KEY));
        assert_eq!(declaration.payload.last().copied(), Some(LARGE_KEY));
    }
    workers::inherited();
    socket.write_all(&[declaration.key])?;
    socket.write_all(&process::getpid().as_raw_pid().to_le_bytes())?;
    socket.write_all(&process::getppid().unwrap().as_raw_pid().to_le_bytes())?;
    let image = u64::try_from(shukuzo_allocator::image_bytes()).unwrap();
    socket.write_all(&image.to_le_bytes())?;
    socket.read_exact(&mut command)?;
    match command[0] {
        b'g' => workers::grow(None),
        b'm' => workers::grow(Some(socket)),
        b'c' => workers::compete(socket, 0),
        b'E' => workers::compete(socket, 8 << 20),
        b'f' => workers::non_data_failure(socket),
        b'u' => workers::map_unmap(socket),
        b'F' => workers::map_fixed_settle(socket),
        b'W' => workers::walk_128g(socket),
        b'S' => workers::walk_small_6g(socket),
        b'T' => workers::walk_exact_need(socket),
        b'H' => workers::hold_pool(socket),
        b'r' => workers::recurse(4096),
        b'D' => workers::recurse(8192),
        b's' => workers::segfault(),
        b'h' => loop {
            std::thread::park();
        },
        b'C' => workers::close_grants(&socket),
        b'R' => {
            workers::reuse_trivial(&socket);
            return Ok(Some(socket));
        }
        b'A' => {
            workers::reuse_alloc_in_floor(&socket);
            return Ok(Some(socket));
        }
        b'G' => {
            workers::reuse_after_growth(&socket);
            return Ok(Some(socket));
        }
        _ => {}
    }
    Ok(None)
}

fn serve(declaration: &Declaration, mut socket: UnixStream) -> io::Result<()> {
    while let Some(next) = serve_once(declaration, socket)?
        && zygote::try_reuse(&next)
    {
        socket = next;
    }
    Ok(())
}

fn declaration(key: &u8) -> io::Result<UnixStream> {
    let (mut writer, reader) = UnixStream::pair()?;
    writer.write_all(&[*key])?;
    Ok(reader)
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Zygote {
    pid: Pid,
    image: usize,
}

async fn take(pool: &Pool<u8>, expected: u8) -> (Call, Pid, Zygote) {
    let (call, key, worker, parent) = take_any(pool).await;
    assert_eq!(key, expected);
    (call, worker, parent)
}

/// Publishes `key` and returns once a call reaches its generation.
async fn renew(pool: &Pool<u8>, key: u8) {
    pool.finalized(key);
    // Bound: the older generation answers only until the one of `key` has loaded.
    loop {
        let (call, reached, _, _) = take_any(pool).await;
        finish(call).await;
        if reached == key {
            return;
        }
    }
}

async fn take_any(pool: &Pool<u8>) -> (Call, u8, Pid, Zygote) {
    let call = pool.acquire(None).await.unwrap();
    let request = Arc::clone(&call.request);
    let handshake = tokio::task::spawn_blocking(move || -> io::Result<(u8, Pid, Zygote)> {
        let mut socket = request.socket();
        socket.write_all(b"o")?;
        let mut key = [0];
        socket.read_exact(&mut key)?;
        let mut worker = [0; 4];
        socket.read_exact(&mut worker)?;
        let mut parent = [0; 4];
        socket.read_exact(&mut parent)?;
        let mut image = [0; 8];
        socket.read_exact(&mut image)?;
        let zygote = Zygote {
            pid: Pid::from_raw(i32::from_le_bytes(parent)).unwrap(),
            image: usize::try_from(u64::from_le_bytes(image)).unwrap(),
        };
        Ok((key[0], Pid::from_raw(i32::from_le_bytes(worker)).unwrap(), zygote))
    })
    .await
    .unwrap();
    let (key, worker, parent) = match handshake {
        Ok(values) => values,
        Err(error) => {
            let ending =
                tokio::time::timeout(core::time::Duration::from_secs(5), call.status).await;
            panic!("worker handshake failed ({error}); ending={ending:?}");
        }
    };
    (call, key, worker, parent)
}

async fn finish(call: Call) {
    call.request.socket().write_all(b"x").unwrap();
    assert!(call.status.await.unwrap().status.success());
}

/// Takes every call the pool has bytes for while `held` ended calls keep their node-side share.
async fn saturate(pool: &Pool<u8>, parent: Zygote, held: usize, saturated: &mut Vec<(Call, Pid)>) {
    let slot = parent.image + BUDGET.query_bytes + BUDGET.stack_bytes + BUDGET.call_bytes;
    let taken =
        pool::charge(parent.image).unwrap() + held * pool::charge(BUDGET.call_bytes).unwrap();
    for _ in saturated.len()..(BUDGET.query_memory - taken) / pool::charge(slot).unwrap() {
        let (call, worker, _) = take(pool, 2).await;
        saturated.push((call, worker));
    }
}

async fn calls(pool: Pool<u8>, mode: &str) {
    let (busy, _, first) = take(&pool, 1).await;
    if mode == "node" {
        let mut held = vec![busy];
        for _ in 1..4 {
            held.push(take(&pool, 1).await.0);
        }
        for call in &held {
            call.request.socket().write_all(b"h").unwrap();
        }
        io::stdout().write_all(&first.pid.as_raw_pid().to_le_bytes()).unwrap();
        io::stdout().flush().unwrap();
        core::future::pending::<()>().await;
        return;
    }
    pool.finalized(1);
    let (same, _, parent) = take(&pool, 1).await;
    assert_eq!(first, parent);
    finish(same).await;
    renew(&pool, 2).await;
    let (next, next_pid, second) = take(&pool, 2).await;
    assert_ne!(first, second);
    finish(busy).await;
    workers::wait_reaped(&[first.pid]).await;
    tokio::task::yield_now().await;
    // Saturate the 1 GiB pool so held Requests keep their call-cost share until dropped.
    let mut saturated = vec![(next, next_pid)];
    saturate(&pool, second, 0, &mut saturated).await;
    // Kill four workers while keeping their Requests alive (4 * 32 MiB > one 104 MiB slot),
    // wait for all four PIDs to be reaped, then re-saturate so no further worker bytes can return.
    let mut held_requests = Vec::new();
    let mut killed_pids = Vec::new();
    for _ in 0..4 {
        let (mut released, pid) = saturated.pop().unwrap();
        released.request.socket().write_all(b"h").unwrap();
        drop(released.status);
        assert!(matches!(released.released.try_recv(), Err(TryRecvError::Empty)));
        held_requests.push((released.request, released.released));
        killed_pids.push(pid);
    }
    workers::wait_reaped(&killed_pids).await;
    tokio::task::yield_now().await;
    saturate(&pool, second, held_requests.len(), &mut saturated).await;
    for (_, released) in &mut held_requests {
        assert!(matches!(released.try_recv(), Err(TryRecvError::Empty)));
    }
    tokio::select! {
        call = pool.acquire(None) => panic!("admitted before request drop: {}", call.is_some()),
        () = tokio::time::sleep(core::time::Duration::from_millis(30)) => {}
    }
    let free_while_held = pool.free_bytes();
    for (request, released) in held_requests {
        drop(request);
        released.await.unwrap_or(());
    }
    assert!(pool.free_bytes() >= free_while_held + 4 * BUDGET.call_bytes);
    finish(take(&pool, 2).await.0).await;
    for (call, _) in saturated {
        finish(call).await;
    }
    workers::exits(&pool, second).await;
}

pub(crate) async fn run_supervisor<K>(
    supervisor: pool::Supervisor<K>,
    mut load: impl FnMut(&K) -> io::Result<UnixStream>,
    output: &mut Vec<u8>,
) -> io::Result<Vec<pool::Started>> {
    let (started, running) = supervisor.start(&mut load).await?;
    let mut generations = vec![started];
    running.run(load, |next| generations.push(*next), output).await?;
    Ok(generations)
}

fn check_minimum_budget() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    for (query_memory, expected) in
        [(80 << 20, "required to start a worker"), (105 << 20, "required for one worker")]
    {
        let too_small = Limits { query_memory, ..BUDGET };
        let (_pool, supervisor) = pool::channel(&too_small, 1_u8).unwrap();
        let mut output = Vec::new();
        let error = rt.block_on(run_supervisor(supervisor, declaration, &mut output)).unwrap_err();
        let error = format!("{error}");
        assert!(error.contains(expected), "expected `{expected}` in: {error}");
    }
}

fn check_supervisor_stop_signal() {
    let (pool, supervisor) = pool::channel(&BUDGET, 1_u8).unwrap();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let supervisor = supervisor.with_stop(stop_rx);
    let mut output = Vec::new();
    let mut load = |key: &u8| {
        if *key == 2 {
            return Err(io::Error::other("simulated permanent reload error"));
        }
        declaration(key)
    };
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let driver = async {
            let (call, _, _) = take(&pool, 1).await;
            finish(call).await;
            // Enter reload retry backoff, then stop cleanly via stop signal.
            pool.finalized(2);
            tokio::time::sleep(core::time::Duration::from_millis(50)).await;
            let _ = stop_tx.send_replace(true);
        };
        let (outcome, ()) =
            tokio::join!(run_supervisor(supervisor, &mut load, &mut output), driver);
        let _ = outcome.unwrap();
    });
}

fn check_per_core_saturation() {
    let limits = Limits {
        query_memory: 4 << 30,
        query_bytes: 64 << 20,
        stack_bytes: 8 << 20,
        call_bytes: 32 << 20,
        cpus: NonZero::new(1).unwrap(),
        pre_fork: BURST,
    };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let mut held = Vec::new();
            for _ in 0..pool::PER_CORE {
                let (call, _, _) = take(&pool, 1).await;
                held.push(call);
            }
            // All PER_CORE places are occupied; a 33rd acquire must wait.
            tokio::select! {
                call = pool.acquire(None) => panic!("exceeded PER_CORE: {}", call.is_some()),
                () = tokio::time::sleep(core::time::Duration::from_millis(40)) => {}
            }
            let one = held.pop().unwrap();
            one.request.socket().write_all(b"h").unwrap();
            drop(one.status);
            // Holding the node-side Request still occupies the place.
            tokio::select! {
                call = pool.acquire(None) => panic!("admitted before request drop: {}", call.is_some()),
                () = tokio::time::sleep(core::time::Duration::from_millis(40)) => {}
            }
            drop(one.request);
            let (replacement, _, _) = take(&pool, 1).await;
            finish(replacement).await;
            for call in held {
                finish(call).await;
            }
            drop(pool);
        };
        let (outcome, ()) =
            tokio::join!(run_supervisor(supervisor, declaration, &mut output), test);
        let _ = outcome.unwrap();
    });
}

fn check_zygote_killed_on_startup_cancel() {
    let (_pool, supervisor) = pool::channel(&BUDGET, 1_u8).unwrap();
    // The declaration never arrives, so the zygote cannot finish starting.
    let (client, _held_peer) = UnixStream::pair().unwrap();
    let mut pending = Some(client);
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let mut start = Box::pin(supervisor.start(|_| Ok(pending.take().unwrap())));
        let mut context = core::task::Context::from_waker(core::task::Waker::noop());
        assert!(start.as_mut().poll(&mut context).is_pending());
        let zygotes = testing::children(process::getpid());
        assert_ne!(zygotes, []);
        drop(start);
        workers::wait_reaped(&zygotes).await;
    });
}

fn check_zygote_reload_failure_retries() {
    let (pool, supervisor) = pool::channel(&BUDGET, 1_u8).unwrap();
    let mut output = Vec::new();
    let mut failures_left = 2_u32;
    let load_with_transient_error = move |key: &u8| {
        if *key == 2 && failures_left > 0 {
            failures_left -= 1;
            return Err(io::Error::other("simulated reload failure"));
        }
        declaration(key)
    };
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let driver = async {
            let (first, _, parent1) = take(&pool, 1).await;
            finish(first).await;
            tokio::time::timeout(core::time::Duration::from_secs(15), renew(&pool, 2))
                .await
                .expect("zygote reload must retry past transient errors");
            let (second, _, parent2) = take(&pool, 2).await;
            assert_ne!(parent1, parent2);
            finish(second).await;
            drop(pool);
        };
        let (outcome, ()) = tokio::join!(
            run_supervisor(supervisor, load_with_transient_error, &mut output),
            driver
        );
        let generations = outcome.unwrap();
        assert_eq!(generations.len(), 2);
    });
    let report = String::from_utf8(output).unwrap();
    assert!(
        report.contains("query zygote reload failed") && report.contains("retrying in"),
        "expected reload retry log: {report}"
    );
}

fn check_calls_across_changes() {
    let (pool, supervisor) = pool::channel(&BUDGET, 1_u8).unwrap();
    let (loads, mut loading) = tokio::sync::mpsc::unbounded_channel();
    // A generation loads until the test sends its key.
    let load = |key: &u8| {
        let (writer, reader) = UnixStream::pair()?;
        loads.send((*key, writer)).unwrap();
        Ok(reader)
    };
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (key, mut start) = loading.recv().await.unwrap();
            start.write_all(&[key]).unwrap();
            let mut calls = vec![take(&pool, 1).await];
            for next in 2..5 {
                pool.finalized(next);
                let (key, mut start) = loading.recv().await.unwrap();
                assert_eq!(key, next);
                calls.push(take(&pool, next - 1).await);
                finish(take(&pool, next - 1).await.0).await;
                start.write_all(&[key]).unwrap();
                renew(&pool, next).await;
            }
            // Each generation lives until its last call ends.
            while let Some((call, _, zygote)) = calls.pop() {
                let ending = calls.last().is_none_or(|(_, _, older)| *older != zygote);
                finish(call).await;
                if ending {
                    workers::wait_reaped(&[zygote.pid]).await;
                }
                for (_, _, older) in &calls {
                    process::test_kill_process(older.pid).unwrap();
                }
            }
            drop(pool);
        };
        let both = async { tokio::join!(run_supervisor(supervisor, load, &mut output), test) };
        let (outcome, ()) = tokio::time::timeout(core::time::Duration::from_secs(15), both)
            .await
            .expect("a call must not wait for one of an older generation");
        assert_eq!(outcome.unwrap().len(), 4);
    });
}

fn check_workers_dead_at_start() {
    let limits = Limits { pre_fork: 1, ..BUDGET };
    let (pool, supervisor) = pool::channel(&limits, ABORT_KEY).unwrap();
    let (mut forks, declared) = UnixStream::pair().unwrap();
    forks.write_all(&[ABORT_KEY]).unwrap();
    let mut declared = Some(declared);
    let mut output = Vec::new();
    let calls = 2;
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            for _ in 0..calls {
                let call = pool.acquire(None).await.unwrap();
                assert_eq!(call.status.await.unwrap().status.signal(), Some(libc::SIGABRT));
            }
            // Room for forks that nothing asked for.
            tokio::time::sleep(core::time::Duration::from_millis(50)).await;
            drop(pool);
        };
        let run = run_supervisor(supervisor, |_| Ok(declared.take().unwrap()), &mut output);
        let both = async { tokio::join!(run, test) };
        let (outcome, ()) = tokio::time::timeout(core::time::Duration::from_secs(15), both)
            .await
            .expect("a call must end with its dead worker");
        let _ = outcome.unwrap();
    });
    let mut forked = Vec::new();
    let _ = forks.read_to_end(&mut forked).unwrap();
    assert!(forked.len() <= limits.pre_fork + calls, "{} forks", forked.len());
    let report = String::from_utf8(output).unwrap();
    assert_eq!(report.matches("query worker abnormal ending (signal: 6").count(), 1, "{report}");
}

fn main() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test binary reads its inherited role before starting threads"
    )]
    if std::env::var_os(shukuzo_workers::serve::SOCKET).is_some_and(|fd| fd == "0") {
        serve::child_entry().unwrap();
        return;
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the test binary reads its inherited role before starting threads"
    )]
    if std::env::var_os(zygote::SOCKET).is_some_and(|fd| fd == "0") {
        zygote::run(load, serve).unwrap();
        return;
    }
    // Jemalloc maps 2 MiB of index for every GiB of addresses it enters, so an image and its growth
    // are only the same in every child when the children's layout is.
    testing::fix_addresses();
    #[cfg(target_os = "linux")]
    process::set_child_subreaper(Some(Pid::INIT)).unwrap();
    // Whether a process leaves a core file is the inherited limit's word until the process hardens.
    let core = process::getrlimit(Resource::Core);
    process::setrlimit(Resource::Core, Rlimit { current: core.maximum, ..core }).unwrap();
    let inherited = std::fs::File::open(LEFT_OPEN).unwrap();
    rustix::io::fcntl_setfd(&inherited, rustix::io::FdFlags::empty()).unwrap();
    let mode = std::env::args().nth(1).unwrap_or_default();
    if mode == "serving-node" {
        serve::node();
        return;
    }
    if mode != "node" {
        shared_page::run();
        serve::run();
        check_minimum_budget();
        check_supervisor_stop_signal();
        check_zygote_killed_on_startup_cancel();
        check_per_core_saturation();
        check_zygote_reload_failure_retries();
        check_calls_across_changes();
        check_workers_dead_at_start();
        workers::node_death();
        workers::pre_fork_burst();
        workers::check_clean_reuse();
        workers::check_stack();
        workers::check_beside_others_in_flight();
        workers::check_walk_128g();
        workers::check_small_6g();
        workers::check_ask_before_new();
        workers::check_ask_after_refused();
        workers::check_asks_across_generations();
        workers::check_load_gives_way();
        workers::check_reload_error_releases_memory();
        workers::check_load_in_place();
        workers::check_close();
        workers::check_dead_asker();
    }
    let (pool, supervisor) = pool::channel(&BUDGET, 1).unwrap();
    let mut output = Vec::new();
    let generations = Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let (outcome, ()) =
            tokio::join!(run_supervisor(supervisor, declaration, &mut output), calls(pool, &mode));
        outcome.unwrap()
    });
    drop(inherited);
    assert_ne!(generations, []);
    for started in &generations {
        assert_eq!(started.max_workers, pool::PER_CORE);
        assert_eq!(started.budget, BUDGET.query_memory);
        assert_eq!(started.stack_bytes, BUDGET.stack_bytes);
    }
    let report = String::from_utf8(output).unwrap();
    assert!(report.contains("query zygote stopped (signal: 9"), "{report}");
    assert_eq!(
        report.matches("query worker abnormal ending").count(),
        1,
        "duplicate abnormal endings must log only once: {report}"
    );
    println!("{report}");
}
