//! Observe the worker's kernel count and limit while the node holds its grant ledger.

use core::num::{NonZeroU32, NonZeroUsize};
use std::io::{self, Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;

use rustix::fs::OFlags;
use shukuzo_executor::{Executor, Worker};
use shukuzo_platform::testing;
use shukuzo_wasm_form::Directory;
use shukuzo_workers::pool::{self, Limits, Pool, Request};
use shukuzo_workers::zygote;
use sp_core::traits::{Externalities, ReadRuntimeVersion, ReadRuntimeVersionExt};
use sp_state_machine::BasicExternalities;

#[global_allocator]
static ALLOCATOR: shukuzo_allocator::Allocator = shukuzo_allocator::Allocator;

const PAGES: u32 = 6144;
const INITIAL: usize = 128 << 20;
const BUDGET: usize = 320 << 20;

// The end bytes force a dense copy-on-write image without a large source blob.
const WASM: &str = r#"(module
    (import "env" "ext_misc_runtime_version_version_1" (func $sample (param i64) (result i64)))
    (import "env" "ext_allocator_malloc_version_1" (func $alloc (param i32) (result i32)))
    (memory (export "memory") 2048)
    (global (export "__heap_base") i32 (i32.const 134217600))
    (data (i32.const 0) "a")
    (data (i32.const 134217727) "z")
    (func (export "run") (param i32 i32) (result i64)
        (drop (call $sample (i64.const 0)))
        (drop (call $alloc (i32.const 33554432)))
        (drop (call $alloc (i32.const 33554432)))
        (drop (call $sample (i64.const 0)))
        (i64.const 0))
    (func (export "exhaust") (param i32 i32) (result i64)
        (local $n i32)
        (loop $more
            (drop (call $alloc (i32.const 33554432)))
            (local.set $n (i32.add (local.get $n) (i32.const 1)))
            (br_if $more (i32.lt_u (local.get $n) (i32.const 8))))
        (i64.const 0)))"#;

// Its 24 MiB image needs more than a worker starts with, but less than two heads above that.
const SMALL: &str = r#"(module
    (memory (export "memory") 384)
    (data (i32.const 0) "a")
    (data (i32.const 25165823) "z"))"#;

struct Declaration {
    worker: Worker,
    directory: Directory,
    name: String,
}

fn load(mut socket: UnixStream) -> io::Result<Declaration> {
    let mut head = [0; 32];
    let mut other = [0; 32];
    socket.read_exact(&mut head)?;
    socket.read_exact(&mut other)?;
    let mut path = String::new();
    let _ = socket.read_to_string(&mut path)?;
    let directory = Directory::new(path.into());
    let name = |hash| format!("{}-d{PAGES}", hex::encode(hash));
    let file = directory.open(&name(head))?;
    let mut worker = Worker::try_new().unwrap();
    worker.replace(&head, file).unwrap();
    Ok(Declaration { worker, directory, name: name(other) })
}

struct Sample(Arc<UnixStream>);

impl ReadRuntimeVersion for Sample {
    fn read_runtime_version(&self, _: &[u8], _: &mut dyn Externalities) -> Result<Vec<u8>, String> {
        sample(&self.0).unwrap();
        Ok(Vec::new())
    }
}

fn sample(mut socket: &UnixStream) -> io::Result<()> {
    let count = shukuzo_allocator::data_bytes().unwrap();
    let soft = shukuzo_allocator::limit_bytes();
    socket.write_all(&count.to_le_bytes())?;
    socket.write_all(&soft.to_le_bytes())?;
    socket.read_exact(&mut [0])
}

fn descriptors(forms: usize) {
    let files = std::fs::read_dir("/dev/fd").unwrap();
    // The directory itself, three standard streams, two sockets and the mapped forms. Linux reads
    // its count from one more.
    let others = if shukuzo_platform::memory::COUNTS_ADDRESS_SPACE { 6 } else { 7 };
    assert_eq!(files.count(), others + forms);
    assert_eq!(testing::threads(rustix::process::getpid()), 1);
}

fn serve(state: Declaration, mut socket: UnixStream) -> io::Result<()> {
    let mut command = [0];
    socket.read_exact(&mut command)?;
    let Declaration { worker, directory, name } = state;
    let mut ext = BasicExternalities::new_empty();
    match command {
        [b'l'] => {
            let Err(error) = worker.link(directory.open(&name)?) else { panic!("linked") };
            writeln!(socket, "{error}")?;
        }
        [b'i'] => {
            let error = worker.call(worker.head().unwrap().1, &mut ext, "run", &[]).unwrap_err();
            writeln!(socket, "{error}")?;
        }
        [b'g'] => {
            let linked = match worker.link(directory.open(&name)?) {
                Ok(linked) => linked,
                Err(error) => return writeln!(socket, "{error}"),
            };
            let error = worker.call(&linked, &mut ext, "exhaust", &[]).unwrap_err();
            writeln!(socket, "{error}")?;
        }
        [b'k'] => {
            let socket = Arc::new(socket);
            let file = directory.open(&name)?;
            sample(&socket)?;
            let linked = worker.link(file).unwrap();
            sample(&socket)?;
            drop(linked);
        }
        [b's'] => {
            let socket = Arc::new(socket);
            ext.register_extension(ReadRuntimeVersionExt::new(Sample(Arc::clone(&socket))));
            descriptors(1);
            let file = directory.open(&name)?;
            assert_eq!(rustix::fs::fcntl_getfl(file.file())? & OFlags::ACCMODE, OFlags::RDONLY);
            descriptors(2);
            sample(&socket)?;
            let linked = worker.link(file).unwrap();
            sample(&socket)?;
            assert_eq!(worker.call(&linked, &mut ext, "run", &[]).unwrap(), Vec::<u8>::new());
            sample(&socket)?;
            drop(linked);
            descriptors(1);
            sample(&socket)?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

fn observe(request: &Request, stage: &str) -> (usize, usize) {
    let mut socket = request.socket();
    let mut data = [0; size_of::<usize>()];
    socket.read_exact(&mut data).unwrap();
    let count = usize::from_le_bytes(data);
    socket.read_exact(&mut data).unwrap();
    let soft = usize::from_le_bytes(data);
    eprintln!("{stage}: count={count} soft={soft}");
    let head = shukuzo_allocator::head_bytes(count).unwrap();
    assert!(count <= soft && soft < count + 2 * head);
    socket.write_all(b"+").unwrap();
    (count, soft)
}

fn checkpoints(request: &Request) {
    let (_, floor) = observe(request, "before link");
    let (linked, after) = observe(request, "linked");
    assert_eq!(after, floor);
    let (live, created) = observe(request, "instantiated");
    assert!(live >= linked + INITIAL && created > floor);
    let (grown, raised) = observe(request, "grown");
    assert!(grown >= live + (64 << 20) && raised > created);
    let (dropped, released) = observe(request, "store dropped");
    assert!(grown >= dropped + INITIAL);
    assert_eq!(released, floor);
    assert_eq!(observe(request, "module dropped").1, floor);
}

async fn run(pool: &Pool<()>, command: u8) -> pool::Ending {
    let call = pool.acquire().await.unwrap();
    let request = call.request;
    tokio::task::spawn_blocking(move || {
        request.socket().write_all(&[command]).unwrap();
        if command == b's' {
            checkpoints(&request);
        } else if command == b'k' {
            let (_, floor) = observe(&request, "before link");
            assert_eq!(observe(&request, "linked").1, floor);
        } else {
            let mut error = String::new();
            let _ = request.socket().read_to_string(&mut error).unwrap();
            let expected = match command {
                b'l' => "cannot create module: Cannot allocate memory",
                b'i' => "failed to instantiate",
                b'g' => "Allocator ran out of space",
                _ => unreachable!(),
            };
            eprintln!("{expected}: {error}");
            assert!(error.contains(expected), "{error}");
        }
    })
    .await
    .unwrap();
    let ending = call.status.await.unwrap();
    eprintln!("{} {ending:?}", char::from(command));
    assert!(ending.status.success());
    ending
}

async fn exercise(pool: Pool<()>, commands: &[u8]) {
    for &command in commands {
        let ending = run(&pool, command).await;
        assert_eq!(ending.refusal.is_none(), matches!(command, b'l' | b's' | b'k'));
    }
}

fn check(
    path: &Path,
    head: &[u8; 32],
    other: &[u8; 32],
    (query_memory, query_bytes): (usize, usize),
    commands: &[u8],
) {
    let limits = Limits {
        query_memory,
        query_bytes,
        stack_bytes: 8 << 20,
        call_bytes: 1 << 20,
        cpus: NonZeroUsize::MIN,
        pre_fork: 1,
    };
    let (pool, supervisor) = pool::channel(&limits, ()).unwrap();
    let declare = |(): &()| {
        let (mut writer, reader) = UnixStream::pair()?;
        writer.write_all(head)?;
        writer.write_all(other)?;
        writer.write_all(path.as_os_str().as_encoded_bytes())?;
        Ok(reader)
    };
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let mut output = Vec::new();
        let (_started, running) = supervisor.start(declare).await.unwrap();
        let (result, ()) =
            tokio::join!(running.run(declare, |_| {}, &mut output), exercise(pool, commands));
        result.unwrap();
    });
}

pub(crate) fn zygote() {
    zygote::run(load, serve).unwrap();
}

pub(crate) fn check_limits() {
    let cache = shukuzo_test_utils::directory::scratch();
    let executor =
        Executor::try_new(PAGES, NonZeroU32::MIN, NonZeroU32::MIN, Some(cache.path())).unwrap();
    let prepare = |wat: &str| {
        let wasm = wat::parse_str(wat).unwrap();
        let hash = sp_crypto_hashing::blake2_256(&wasm);
        let pending = executor.worker_form(&hash, move || Ok(Arc::from(wasm))).unwrap();
        let file = pending.wait(None).unwrap();
        (hash, file.file().metadata().unwrap().len())
    };
    let (head, _) = prepare(r#"(module (memory (export "memory") 2048))"#);
    let (small, _) = prepare(SMALL);
    let (other, bytes) = prepare(WASM);
    assert!(bytes >= u64::try_from(INITIAL).unwrap());
    let path = std::fs::read_dir(cache.path()).unwrap().next().unwrap().unwrap().path();
    // Linux counts a file that is mapped privately against the budget until it is read-only.
    let refused: &[u8] = if shukuzo_platform::memory::COUNTS_ADDRESS_SPACE { b"i" } else { b"li" };
    check(&path, &head, &other, (INITIAL, 48 << 20), refused);
    check(&path, &head, &other, (BUDGET, 48 << 20), b"sg");
    check(&path, &head, &small, (BUDGET, 24 << 20), b"k");
}
