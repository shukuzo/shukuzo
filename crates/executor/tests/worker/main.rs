//! A worker has its own signal handlers, rayon registry and only the main thread.

mod grants;

use core::num::NonZeroU32;
use std::borrow::Cow;
use std::io::Write as _;
use std::sync::Arc;

use parking_lot::Mutex;
use shukuzo_executor::{Executor, Worker};
use shukuzo_platform::testing;
use sp_core::traits::{CallContext, Externalities as _, RuntimeCode, WrappedRuntimeCode};
use sp_state_machine::BasicExternalities;
use tracing_subscriber::layer::{Context, SubscriberExt as _};
use tracing_subscriber::{Layer, Registry};

const HEAP: u32 = 8;
const MODULE: &str = r#"(module
    (import "env" "memory" (memory 1))
    (import "env" "ext_allocator_malloc_version_1" (func $alloc (param i32) (result i32)))
    (import "env" "ext_allocator_free_version_1" (func $free (param i32)))
    (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
    (import "env" "ext_host_calls_bls12_381_msm_g1_version_1" (func $msm (param i64 i64) (result i64)))
    (global (export "__heap_base") i32 (i32.const 1024))
    (data (i32.const 0) "k")
    (func (export "run") (param $input i32) (param i32) (result i64)
        (local $p i32)
        (if (i32.ne (memory.grow (i32.const 1)) (i32.const -1)) (then unreachable))
        (local.set $p (call $alloc (i32.const 65536)))
        (call $free (local.get $p))
        (if (i32.ne (local.get $p) (call $alloc (i32.const 65536))) (then unreachable))
        (i32.store (i32.const 4) (local.get $input))
        (i32.store (i32.const 8) (i32.load (local.get $input)))
        (i32.store (i32.const 12) (local.get $p))
        (i64.store (i32.const 16) (call $get (i64.const 0x100000000)))
        (if (i32.ne (memory.grow (i32.const 1)) (i32.const -1)) (then unreachable))
        (i64.const 0x1400000004))
    (func (export "point") (param i32 i32) (result i64)
        (call $get (i64.const 0x100000000)))
    (func (export "limit") (param i32 i32) (result i64)
        (drop (call $alloc (i32.const 1048576))) (i64.const 0))
    (func (export "msm") (param $input i32) (param i32) (result i64)
        (call $msm (i64.or (i64.const 0xc800000000) (i64.extend_i32_u (local.get $input)))
                   (i64.or (i64.const 0x4800000000) (i64.extend_i32_u (i32.add (local.get $input) (i32.const 200)))))))"#;

fn alone() {
    assert_eq!(testing::threads(rustix::process::getpid()), 1);
}

struct Observed {
    thread: std::thread::ThreadId,
    name: &'static str,
    idle: bool,
    nice: std::io::Result<i32>,
}

#[derive(Clone, Default)]
struct Events {
    forms: Arc<Mutex<Vec<Observed>>>,
    warnings: Arc<Mutex<Vec<String>>>,
}

impl Layer<Registry> for Events {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, Registry>) {
        let name = event.metadata().name();
        if matches!(name, "compile_worker_form" | "refuse_worker_form") {
            self.forms.lock().push(Observed {
                thread: std::thread::current().id(),
                name,
                idle: testing::is_idle_class(),
                nice: shukuzo_platform::process::thread_nice(),
            });
        } else if event.metadata().target() == "shukuzo::executor"
            && *event.metadata().level() <= tracing::Level::WARN
        {
            self.warnings.lock().push(format!("{event:?}"));
        }
    }
}

fn request(executor: &Executor, pages: u32) -> shukuzo_executor::PendingForm {
    let wasm = wat::parse_str(format!("(module (memory {pages}))")).unwrap();
    let hash = sp_crypto_hashing::blake2_256(&wasm);
    executor.worker_form(&hash, move || Ok(Arc::from(wasm))).unwrap()
}

fn forms<F: FnMut()>(executor: &Executor, events: &Events, caller: i32, mut read: F) {
    events.forms.lock().clear();
    let ready = request(executor, 1);
    drop(ready.wait(None).unwrap());
    // Hold the next completion at its log event while another caller reads a ready form.
    let hold = events.forms.lock();
    let mut forms = Vec::new();
    for pages in 1..=8 {
        forms.push(request(executor, pages));
        forms.push(request(executor, pages));
    }
    read();
    drop(ready.wait(None).unwrap());
    drop(hold);
    for form in &forms {
        drop(form.wait(None).unwrap());
    }
    for _ in 0..2 {
        let bad = executor
            .worker_form(&sp_crypto_hashing::blake2_256(&[]), || Ok(Arc::from([])))
            .unwrap();
        assert!(bad.wait(None).is_err());
    }
    let expected_nice = (caller + 10).min(shukuzo_platform::process::MAX_NICE);
    let warnings = events.warnings.lock();
    let lines = events.forms.lock();
    let thread = lines.first().unwrap().thread;
    assert_ne!(thread, std::thread::current().id());
    for observed in lines.iter() {
        assert_eq!(observed.thread, thread);
        assert!(!observed.idle, "compiler thread entered idle class; warnings={warnings:?}");
        assert_eq!(
            observed.nice.as_ref().ok().copied(),
            Some(expected_nice),
            "unexpected compiler nice (caller={caller}, warnings={warnings:?}): {:?}",
            observed.nice
        );
    }
    assert_eq!(lines.iter().filter(|item| item.name == "compile_worker_form").count(), 8);
    assert_eq!(lines.iter().filter(|item| item.name == "refuse_worker_form").count(), 1);
}

fn main() {
    #[expect(clippy::disallowed_methods, reason = "the zygote starts before any threads")]
    if std::env::var_os(shukuzo_workers::zygote::SOCKET).is_some() {
        grants::zygote();
        return;
    }
    let mut ext = BasicExternalities::new_empty();
    ext.set_storage(b"k".to_vec(), vec![7; 65536]);
    let input = vec![42; 65536];
    let wasm = wat::parse_str(MODULE).unwrap();
    let hash = sp_crypto_hashing::blake2_256(&wasm);
    let other = wat::parse_str(MODULE.replace("\"run\"", "\"next\"")).unwrap();
    let next = sp_crypto_hashing::blake2_256(&other);
    if let Some(path) = shukuzo_test_utils::process::handed_directory() {
        let directory = shukuzo_wasm_form::Directory::new(path);
        let file = directory.open(&format!("{}-d{HEAP}", hex::encode(hash))).unwrap();
        let mut worker = Worker::try_new().unwrap();
        worker.replace(&hash, file).unwrap();
        assert_eq!(log::max_level(), log::LevelFilter::Off);
        assert!(shukuzo_test_utils::process::signal_stack_bytes().unwrap() >= 256 * 1024);
        assert_eq!(
            Worker::version_reader().read_runtime_version(&wasm, &mut ext).unwrap_err(),
            "no embedded runtime version"
        );
        alone();
        let (have, head) = worker.head().unwrap();
        assert_eq!(have, &hash);
        let output = worker.call(head, &mut ext, "run", &input).unwrap();
        alone();
        let file = directory.open(&format!("{}-d{HEAP}", hex::encode(next))).unwrap();
        let linked = worker.link(file).unwrap();
        alone();
        assert_eq!(worker.call(&linked, &mut ext, "next", &input).unwrap(), output);
        assert!(core::ptr::eq(head, worker.head().unwrap().1));
        alone();
        // Two uncompressed points at infinity and two nonzero scalars.
        let mut msm = vec![0; 272];
        msm[0] = 2;
        msm[103] = 64;
        msm[199] = 64;
        msm[200] = 2;
        msm[208] = 1;
        msm[240] = 2;
        let answer = worker.call(head, &mut ext, "msm", &msm).unwrap();
        assert_eq!(answer.first(), Some(&0));
        assert!(answer.len() > 100);
        alone();
        let _ = worker.call(&linked, &mut ext, "limit", &[]).unwrap_err();
        std::io::stdout().write_all(&output).unwrap();
        return;
    }
    grants::check_limits();
    let events = Events::default();
    tracing::subscriber::set_global_default(Registry::default().with(events.clone())).unwrap();
    let caller = shukuzo_platform::process::thread_nice().unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let executor =
        Executor::try_new(HEAP, NonZeroU32::MIN, NonZeroU32::MIN, Some(directory.path())).unwrap();
    let code = RuntimeCode {
        code_fetcher: &WrappedRuntimeCode(Cow::Borrowed(&wasm)),
        hash: hash.to_vec(),
        heap_pages: None,
    };
    let fixed =
        executor.execute_call(&mut ext, &code, "run", &input, CallContext::Offchain).unwrap();
    for (identity, bytes) in [(&hash, &wasm), (&next, &other)] {
        let blob = Arc::from(bytes.as_slice());
        let form = executor.worker_form(identity, move || Ok(blob)).unwrap();
        drop(std::fs::File::from(form.wait(None).unwrap()));
    }
    let engine = std::fs::read_dir(directory.path()).unwrap().next().unwrap().unwrap().path();
    let output = shukuzo_test_utils::process::test_command_in("worker", &engine)
        .unwrap()
        // The global jemalloc default would start a background thread in the worker.
        .env(shukuzo_platform::memory::JEMALLOC_OPTIONS, "background_thread:false")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(output.stdout, fixed);
    ext.set_storage(b"k".to_vec(), vec![7]);
    forms(&executor, &events, caller, || {
        let point =
            executor.execute_call(&mut ext, &code, "point", &[], CallContext::Offchain).unwrap();
        assert_eq!(point, [1, 4, 7]);
    });
}
