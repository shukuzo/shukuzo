//! Like the node, enter the zygote before starting any threads.

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entry 1: call libc::malloc, libc::free and prctl directly to test worker laws"
)]

use core::ffi::c_void;
use core::num::NonZero;
use core::ptr;
use std::io::{self, Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use rustix::process::{self, Pid};
use shukuzo_allocator::Allocator;
use shukuzo_workers::pool::{self, Call, Limits, Pool};
use shukuzo_workers::zygote;
use tokio::runtime::Builder;

#[cfg(target_os = "linux")]
mod linux;
mod serve;
mod shared_page;

#[global_allocator]
static ALLOCATOR: Allocator = Allocator;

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
        let raw = unsafe { libc::malloc(len) };
        if raw.is_null() {
            return None;
        }
        Some(Self { ptr: raw, len })
    }

    fn touch(&mut self, byte: u8) {
        // SAFETY: self.ptr points to self.len writable bytes obtained from libc::malloc.
        let _ = unsafe { libc::memset(self.ptr, i32::from(byte), self.len) };
    }

    #[cfg(target_os = "linux")]
    fn addr(&self) -> usize {
        self.ptr as usize
    }

    #[cfg(target_os = "linux")]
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

fn load(mut socket: UnixStream) -> io::Result<Declaration> {
    #[cfg(target_os = "linux")]
    linux::assert_zygote_dumpable();
    let mut key = [0];
    socket.read_exact(&mut key)?;
    let [key] = key;
    let payload = if key == LARGE_KEY { vec![key; LARGE_CATALOGUE] } else { Vec::new() };
    Ok(Declaration { key, payload })
}

fn serve(declaration: Declaration, mut socket: UnixStream) -> io::Result<()> {
    let mut command = [0];
    socket.read_exact(&mut command)?;
    if declaration.key == LARGE_KEY {
        assert_eq!(declaration.payload.len(), LARGE_CATALOGUE);
        assert_eq!(declaration.payload.first().copied(), Some(LARGE_KEY));
        assert_eq!(declaration.payload.last().copied(), Some(LARGE_KEY));
    }
    #[cfg(target_os = "linux")]
    linux::inherited();
    #[cfg(target_os = "macos")]
    {
        let data = process::getrlimit(process::Resource::Data);
        assert_ne!(data.current, Some(0), "non-enforcing kernel must not set soft data limit to 0");
    }
    socket.write_all(&[declaration.key])?;
    socket.write_all(&process::getpid().as_raw_pid().to_le_bytes())?;
    socket.write_all(&process::getppid().unwrap().as_raw_pid().to_le_bytes())?;
    socket.read_exact(&mut command)?;
    match command[0] {
        #[cfg(target_os = "linux")]
        b'g' => linux::grow(None),
        #[cfg(target_os = "linux")]
        b'm' => linux::grow(Some(socket)),
        #[cfg(target_os = "linux")]
        b'c' => linux::compete(socket),
        #[cfg(target_os = "linux")]
        b'f' => linux::non_data_failure(socket),
        #[cfg(target_os = "linux")]
        b'u' => linux::map_unmap(socket),
        #[cfg(target_os = "linux")]
        b'F' => linux::map_fixed_settle(socket),
        #[cfg(target_os = "linux")]
        b'W' => linux::walk_128g(socket),
        #[cfg(target_os = "linux")]
        b'S' => linux::walk_small_6g(socket),
        #[cfg(target_os = "linux")]
        b'T' => linux::walk_exact_need(socket),
        #[cfg(target_os = "linux")]
        b'K' => linux::hold_exact_need(socket),
        #[cfg(target_os = "linux")]
        b'H' => linux::hold_pool(socket),
        #[cfg(target_os = "linux")]
        b'p' => linux::probe_free(),
        #[cfg(target_os = "linux")]
        b'r' => linux::recurse(4096),
        #[cfg(target_os = "linux")]
        b's' => linux::segfault(),
        b'h' => loop {
            std::thread::park();
        },
        _ => {}
    }
    Ok(())
}

fn declaration(key: &u8) -> io::Result<UnixStream> {
    let (mut writer, reader) = UnixStream::pair()?;
    writer.write_all(&[*key])?;
    Ok(reader)
}

async fn take(pool: &Pool<u8>, expected: u8) -> (Call, Pid, Pid) {
    let call = pool.acquire().await.unwrap();
    let request = Arc::clone(&call.request);
    let (worker, parent) = tokio::task::spawn_blocking(move || {
        let mut socket = request.socket();
        socket.write_all(b"o").unwrap();
        let mut key = [0];
        socket.read_exact(&mut key).unwrap();
        assert_eq!(key, [expected]);
        let mut worker = [0; 4];
        socket.read_exact(&mut worker).unwrap();
        let mut parent = [0; 4];
        socket.read_exact(&mut parent).unwrap();
        (
            Pid::from_raw(i32::from_le_bytes(worker)).unwrap(),
            Pid::from_raw(i32::from_le_bytes(parent)).unwrap(),
        )
    })
    .await
    .unwrap();
    (call, worker, parent)
}

async fn finish(call: Call) {
    call.request.socket().write_all(b"x").unwrap();
    assert!(call.status.await.unwrap().status.success());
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
        io::stdout().write_all(&first.as_raw_pid().to_le_bytes()).unwrap();
        io::stdout().flush().unwrap();
        core::future::pending::<()>().await;
        return;
    }
    pool.finalized(1);
    let (same, _, parent) = take(&pool, 1).await;
    assert_eq!(first, parent);
    finish(same).await;
    pool.finalized(2);
    let (next, _, second) = take(&pool, 2).await;
    assert_ne!(first, second);
    finish(busy).await;
    // Saturate the 1 GiB pool so one more request must wait until a Request drops.
    let mut saturated = vec![next];
    loop {
        let admitted = tokio::select! {
            call = pool.acquire() => Some(call.unwrap()),
            () = tokio::time::sleep(core::time::Duration::from_millis(150)) => None,
        };
        let Some(call) = admitted else { break };
        let request = Arc::clone(&call.request);
        tokio::task::spawn_blocking(move || {
            let mut socket = request.socket();
            socket.write_all(b"o").unwrap();
            let mut header = [0; 9];
            socket.read_exact(&mut header).unwrap();
        })
        .await
        .unwrap();
        saturated.push(call);
        assert!(saturated.len() <= pool::PER_CORE);
    }
    let released = saturated.pop().unwrap();
    released.request.socket().write_all(b"h").unwrap();
    drop(released.status);
    // The node-side request still holds the slot until dropped.
    tokio::select! {
        call = pool.acquire() => panic!("admitted before request drop: {}", call.is_some()),
        () = tokio::time::sleep(core::time::Duration::from_millis(30)) => {}
    }
    drop(released.request);
    finish(take(&pool, 2).await.0).await;
    for call in saturated {
        finish(call).await;
    }
    #[cfg(target_os = "linux")]
    linux::exits(&pool, second).await;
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
    // A budget above query_bytes (so the zygote runs and measures its exact image) but below
    // one slot (query + stack + call) must be refused at startup naming the exact figure.
    let too_small = Limits { query_memory: 80 << 20, ..BUDGET };
    let (_pool, supervisor) = pool::channel(&too_small, 1_u8).unwrap();
    let mut output = Vec::new();
    let error = Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(run_supervisor(supervisor, declaration, &mut output))
        .unwrap_err()
        .to_string();
    assert!(error.contains("bytes required"), "startup refusal must name required bytes: {error}");
    let mut small = CBuffer::allocate(64).unwrap();
    small.touch(0x5A);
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
                call = pool.acquire() => panic!("exceeded PER_CORE: {}", call.is_some()),
                () = tokio::time::sleep(core::time::Duration::from_millis(40)) => {}
            }
            let one = held.pop().unwrap();
            one.request.socket().write_all(b"h").unwrap();
            drop(one.status);
            // Holding the node-side Request still occupies the place.
            tokio::select! {
                call = pool.acquire() => panic!("admitted before request drop: {}", call.is_some()),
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
    let mode = std::env::args().nth(1).unwrap_or_default();
    if mode != "node" {
        shared_page::run();
        serve::run();
        if cfg!(target_os = "linux") {
            check_minimum_budget();
        }
        check_per_core_saturation();
    }
    #[cfg(target_os = "linux")]
    if mode != "node" {
        linux::node_death();
        linux::pre_fork_burst();
        linux::check_walk_128g();
        linux::check_small_6g();
    }
    // A descriptor left open across exec must not reach a worker.
    let inherited = std::fs::File::open("/dev/null").unwrap();
    rustix::io::fcntl_setfd(&inherited, rustix::io::FdFlags::empty()).unwrap();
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
        if cfg!(target_os = "linux") {
            assert_eq!(started.budget, BUDGET.query_memory);
            assert_eq!(started.stack_bytes, Some(BUDGET.stack_bytes));
        } else {
            assert_eq!(started.budget, 0);
            assert_eq!(started.stack_bytes, None);
        }
    }
    let report = String::from_utf8(output).unwrap();
    #[cfg(target_os = "linux")]
    {
        assert!(report.contains("query zygote stopped (signal: 9"), "{report}");
        assert_eq!(
            report.matches("query worker abnormal ending").count(),
            1,
            "duplicate abnormal endings must log only once: {report}"
        );
    }
    println!("{report}");
}
