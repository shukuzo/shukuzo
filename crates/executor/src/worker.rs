//! Execution of the node's precompiled forms in single-threaded and multi-threaded workers.

use core::panic::AssertUnwindSafe;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sc_executor::error::WasmError;
use shukuzo_allocator::{Apart, Mapping};
use shukuzo_wasm_form::FormFile;
use shukuzo_wasm_memory::{Bound, Growing};
use sp_core::traits::{Externalities, ReadRuntimeVersion, ReadRuntimeVersionExt};
use wasmtime::{Engine, ExternType, Linker};

use crate::{CallError, Failure, Guest, Linked, MissingImports, Worker, form};

impl Linked {
    /// Returns whether this linked runtime exports `method` without instantiating it.
    pub fn exports(&self, method: &str) -> bool {
        self.instance.module().get_export(method).is_some()
    }
}

impl Worker {
    /// Initializes the zygote's only thread before any worker forks.
    pub fn try_new() -> Result<Self, WasmError> {
        initialize_thread()?;
        let linker = initialize(&mut crate::config())?;
        Ok(Self { linker, head: None, heap: Box::new(|_| Growing::default()) })
    }

    /// Initializes the linker when the process already has its own thread pool.
    pub fn in_process() -> Result<Self, WasmError> {
        let linker = initialize(&mut crate::config())?;
        Ok(Self { linker, head: None, heap: Box::new(|_| Growing::default()) })
    }

    /// The node's own worker, whose engine compiles by `config`. A call holds no more memory than
    /// the module's initial linear memory plus `heap_pages`.
    pub(crate) fn compiling(config: &wasmtime::Config, heap_pages: u32) -> Result<Self, WasmError> {
        let linker = crate::linker(&crate::engine(config)?)?;
        let extra = usize::try_from(heap_pages)
            .expect("a usize holds every u32 count")
            .saturating_mul(crate::PAGE_BYTES);
        let heap = Box::new(move |form: &Linked| {
            let limit = initial_memory(form).saturating_add(extra);
            Growing::admitted(move |bytes| bytes <= limit)
        });
        Ok(Self { linker, head: None, heap })
    }

    /// The extension available to a worker without a compiler.
    pub fn version_reader() -> ReadRuntimeVersionExt {
        ReadRuntimeVersionExt::new(Embedded)
    }

    pub(crate) const fn linker(&self) -> &Linker<Bound<Guest, Growing>> {
        &self.linker
    }

    /// The inherited form and its identity, even while a worker uses a different code.
    pub fn head(&self) -> Option<(&[u8; form::HASH_BYTES], &Arc<Linked>)> {
        self.head.as_ref().map(|(hash, linked)| (hash, linked))
    }

    /// Links a read-only form from the node without taking a node instance.
    pub fn link(&self, file: FormFile) -> Result<Linked, WasmError> {
        attach(&self.linker, file)
    }

    /// Runs a fresh instance against the caller's externalities.
    pub fn call(
        &self,
        form: &Linked,
        ext: &mut dyn Externalities,
        method: &str,
        input: &[u8],
    ) -> Result<Vec<u8>, Failure> {
        self.invoke(form, ext, method, input).map_err(|failure| Failure::of(failure, method))
    }

    pub(crate) fn invoke(
        &self,
        form: &Linked,
        ext: &mut dyn Externalities,
        method: &str,
        input: &[u8],
    ) -> Result<Vec<u8>, CallError> {
        assert!(
            Engine::same(self.linker.engine(), form.instance.module().engine()),
            "the worker calls its own linked form"
        );
        Engine::tls_eager_initialize();
        let stop = crate::STOP.try_with(Arc::clone).ok();
        if stop.as_ref().is_some_and(|stop| stop.is_stopped()) {
            return Err(crate::stopped_trap());
        }
        let mut view = (self.heap)(form);
        if let Some(stop) = stop {
            view = view.stopped_by(stop);
        }
        let result = sc_executor::with_externalities_safe(
            ext,
            AssertUnwindSafe(|| crate::invoke(&form.instance, view, method, input)),
        );
        let _ = shukuzo_allocator::settle();
        match result {
            Ok(answer) => answer,
            Err(error) => Err(CallError::Unwind(Box::new(error))),
        }
    }

    /// Keeps only the current form between calls in a statement.
    pub fn replace(
        &mut self,
        hash: &[u8; form::HASH_BYTES],
        file: FormFile,
    ) -> Result<(), WasmError> {
        self.head = Some((*hash, Arc::new(self.link(file)?)));
        Ok(())
    }

    /// Asks an admission of its own for every page of each instance's linear memory. `admission`
    /// runs once a call and what it returns drops with the instance.
    pub fn with_admission<
        F: Fn() -> A + Send + Sync + 'static,
        A: FnMut(usize) -> bool + Send + 'static,
    >(
        mut self,
        admission: F,
    ) -> Self {
        self.heap = Box::new(move |_| Growing::admitted(admission()));
        self
    }
}

fn initial_memory(form: &Linked) -> usize {
    match form.instance.module().get_export("memory") {
        Some(ExternType::Memory(ty)) => ty
            .minimum()
            .checked_mul(ty.page_size())
            .and_then(|bytes| usize::try_from(bytes).ok())
            .unwrap_or(usize::MAX),
        _ => 0,
    }
}

impl ReadRuntimeVersion for Worker {
    fn read_runtime_version(
        &self,
        wasm_code: &[u8],
        ext: &mut dyn Externalities,
    ) -> sp_wasm_interface::Result<Vec<u8>> {
        Embedded.read_runtime_version(wasm_code, ext)
    }
}

// `sp-crypto-ec-utils` enables `ark-ec/parallel`, so the BLS12-381 MSM host call enters
// Rayon's global pool; pin it to the current thread so the worker never spawns threads.
fn initialize_thread() -> Result<(), WasmError> {
    rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .use_current_thread()
        .build_global()
        .map_err(|error| WasmError::Other(format!("cannot initialize worker thread: {error}")))
}

fn initialize(config: &mut wasmtime::Config) -> Result<Linker<Bound<Guest, Growing>>, WasmError> {
    let engine = crate::engine(config.enable_compiler(false))?;
    Engine::tls_eager_initialize();
    crate::linker(&engine)
}

fn attach(linker: &Linker<Bound<Guest, Growing>>, file: FormFile) -> Result<Linked, WasmError> {
    let metadata = file.file().metadata().map_err(form::access)?;
    let bytes = usize::try_from(metadata.len()).map_err(form::access)?;
    let apart = Apart::default();
    let mapping = Mapping::File { bytes, apart: &apart };
    let linked = shukuzo_allocator::try_granted(&mapping, || {
        let module =
            file.link(linker.engine()).map_err(|error| crate::format_module_error(&error))?;
        crate::instance_pre(linker, &module, MissingImports::Reject).map_err(crate::Refused::wasm)
    });
    let Some(linked) = linked else {
        return Err(WasmError::Other(format!(
            "cannot create module: {}",
            rustix::io::Errno::NOMEM
        )));
    };
    linked.map(|instance| Linked { instance, apart })
}

struct Embedded;

impl ReadRuntimeVersion for Embedded {
    fn read_runtime_version(
        &self,
        wasm_code: &[u8],
        _: &mut dyn Externalities,
    ) -> sp_wasm_interface::Result<Vec<u8>> {
        let (_, version) = crate::embedded(wasm_code)?;
        let Some(version) = version else {
            return Err(String::from("no embedded runtime version"));
        };
        Ok(version.encode())
    }
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU32;
    use std::sync::Arc;

    use sp_core::traits::Externalities as _;
    use sp_state_machine::BasicExternalities;

    use crate::{Executor, Worker};

    const MODULE_V1: &str = r#"(module
        (import "env" "memory" (memory 1))
        (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
        (global (export "__heap_base") i32 (i32.const 1024))
        (data (i32.const 0) "k")
        (func (export "echo") (param $input i32) (param $len i32) (result i64)
            (i64.or
                (i64.shl (i64.extend_i32_u (local.get $len)) (i64.const 32))
                (i64.extend_i32_u (local.get $input))))
        (func (export "read_k") (param i32 i32) (result i64)
            (call $get (i64.const 0x100000000))))"#;

    const MODULE_V2: &str = r#"(module
        (import "env" "memory" (memory 1))
        (global (export "__heap_base") i32 (i32.const 1024))
        (data (i32.const 0) "v2")
        (func (export "version_tag") (param i32 i32) (result i64)
            (i64.const 0x200000000)))"#;

    #[test]
    fn the_worker_engine_has_no_compiler() {
        shukuzo_test_utils::process::alone(|| {
            crate::worker::initialize_thread().unwrap();
            let linker = crate::worker::initialize(&mut crate::config()).unwrap();
            let error = wasmtime::Module::new(linker.engine(), crate::PROBE).unwrap_err();
            assert!(format!("{error}").contains("compiler"), "{error:#}");
            assert_eq!(rayon::current_num_threads(), 1);
            assert_eq!(rayon::current_thread_index(), Some(0));
        });
    }

    #[test]
    fn in_process_worker_runs_concurrent_calls_and_live_upgrade_forms() {
        let directory = shukuzo_test_utils::directory::scratch();
        let compiler =
            Executor::try_new(8, NonZeroU32::MIN, NonZeroU32::MIN, Some(directory.path())).unwrap();

        let wasm_v1 = wat::parse_str(MODULE_V1).unwrap();
        let hash_v1 = sp_crypto_hashing::blake2_256(&wasm_v1);
        let form_v1 = compiler
            .worker_form(&hash_v1, move || Ok(Arc::from(wasm_v1.as_slice())))
            .unwrap()
            .wait(None)
            .unwrap();

        let wasm_v2 = wat::parse_str(MODULE_V2).unwrap();
        let hash_v2 = sp_crypto_hashing::blake2_256(&wasm_v2);
        let form_v2 = compiler
            .worker_form(&hash_v2, move || Ok(Arc::from(wasm_v2.as_slice())))
            .unwrap()
            .wait(None)
            .unwrap();

        let mut worker = Worker::in_process().unwrap();
        worker.replace(&hash_v1, form_v1).unwrap();
        let worker = Arc::new(worker);
        let linked_v2 = Arc::new(worker.link(form_v2).unwrap());
        let head = Arc::clone(worker.head().unwrap().1);

        assert!(head.exports("echo"));
        assert!(!head.exports("version_tag"));
        assert!(linked_v2.exports("version_tag"));
        assert!(!linked_v2.exports("echo"));

        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(8);
            for slot in 0_u8..8 {
                let worker = Arc::clone(&worker);
                let head = Arc::clone(&head);
                let v2 = Arc::clone(&linked_v2);
                handles.push(scope.spawn(move || {
                    let mut local = BasicExternalities::new_empty();
                    local.set_storage(b"k".to_vec(), vec![slot; 16]);
                    let payload = vec![slot; 64];
                    let echoed = worker.call(&head, &mut local, "echo", &payload).unwrap();
                    assert_eq!(echoed, payload);
                    let upgraded = worker.call(&v2, &mut local, "version_tag", &[]).unwrap();
                    assert_eq!(upgraded, b"v2");
                }));
            }
            for handle in handles {
                handle.join().unwrap();
            }
        });
    }

    const HOLDING: &str = r#"(module
        (import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (import "env" "ext_storage_append_version_1" (func $append (param i64 i64)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 1024))
        (func $times (param $input i32) (param $append i32)
            (local $key i32)
            (local.set $key (i32.load8_u (local.get $input)))
            (loop $more
                (i32.store (i32.const 0) (local.get $key))
                (if (local.get $append)
                    (then (call $append (i64.const 0) (i64.const 0x1000000000000)))
                    (else (call $set (i64.const 0x400000000) (i64.const 0x1000000000000))))
                (br_if $more (local.tee $key (i32.sub (local.get $key) (i32.const 1))))))
        (func (export "set") (param $input i32) (param i32) (result i64)
            (call $times (local.get $input) (i32.const 0)) (i64.const 0))
        (func (export "append") (param $input i32) (param i32) (result i64)
            (call $times (local.get $input) (i32.const 1)) (i64.const 0)))"#;

    #[test]
    fn a_call_holds_no_more_than_it_is_admitted() {
        let directory = shukuzo_test_utils::directory::scratch();
        let compiler =
            Executor::try_new(8, NonZeroU32::MIN, NonZeroU32::MIN, Some(directory.path())).unwrap();
        let wasm = wat::parse_str(HOLDING).unwrap();
        let hash = sp_crypto_hashing::blake2_256(&wasm);
        let form = compiler
            .worker_form(&hash, move || Ok(Arc::from(wasm.as_slice())))
            .unwrap()
            .wait(None)
            .unwrap();
        let worker = Worker::in_process().unwrap().with_admission(|| |bytes| bytes <= 4 << 20);
        let linked = worker.link(form).unwrap();
        let call = |method, values: u8| {
            worker.call(&linked, &mut BasicExternalities::new_empty(), method, &[values])
        };
        for method in ["set", "append"] {
            assert_eq!(call(method, 16).unwrap(), Vec::<u8>::new());
            let error = call(method, 255).unwrap_err();
            assert!(error.to_string().contains("memory grant refused"), "{error}");
        }
    }

    #[test]
    fn already_stopped_call_and_missing_heap_do_not_panic() {
        let directory = shukuzo_test_utils::directory::scratch();
        let compiler =
            Executor::try_new(8, NonZeroU32::MIN, NonZeroU32::MIN, Some(directory.path())).unwrap();
        let wasm = wat::parse_str(
            r#"(module
                (import "env" "ext_allocator_malloc_version_1" (func $malloc (param i32) (result i32)))
                (import "env" "ext_allocator_free_version_1" (func $free (param i32)))
                (memory (export "memory") 1)
                (global (export "__heap_base") i32 (i32.const 1024))
                (func $init (drop (call $malloc (i32.const 8))))
                (start $init)
                (func (export "noop") (param i32 i32) (result i64) (i64.const 0)))"#,
        )
        .unwrap();
        let hash = sp_crypto_hashing::blake2_256(&wasm);
        let form = compiler
            .worker_form(&hash, move || Ok(Arc::from(wasm.as_slice())))
            .unwrap()
            .wait(None)
            .unwrap();
        let worker = Worker::in_process().unwrap();
        let linked = worker.link(form).unwrap();

        // Start-function malloc returns MissingHeap directly without panicking into host_panic.
        let error =
            worker.call(&linked, &mut BasicExternalities::new_empty(), "noop", &[]).unwrap_err();
        let message = error.to_string();
        assert!(message.contains(crate::NO_HEAP), "{message}");
        assert!(!message.contains("host code panicked"), "{message}");

        // Already-stopped call exits before instantiation, so the failing start function never runs.
        let stop = Arc::new(shukuzo_wasm_memory::Stop::of_calls());
        stop.stop();
        let stopped = crate::stopped_by(stop, || {
            worker.call(&linked, &mut BasicExternalities::new_empty(), "noop", &[]).unwrap_err()
        });
        assert!(stopped.to_string().contains("the call was stopped"), "{stopped}");
    }

    #[test]
    fn storage_get_accounts_for_host_allocations() {
        let mut backend =
            sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::default();
        let rows: Vec<_> = (0_u8..100).map(|key| (vec![key], Some(vec![key; 64 << 10]))).collect();
        backend.insert(core::iter::once((None, rows)), sp_storage::StateVersion::V1);
        let recorder = sp_trie::recorder::Recorder::<sp_runtime::traits::BlakeTwo256>::default();
        let recorded =
            sp_state_machine::TrieBackendBuilder::wrap(&backend).with_recorder(recorder).build();
        let mut overlay = sp_state_machine::OverlayedChanges::default();
        let mut ext = sp_state_machine::Ext::new(&mut overlay, &recorded, None);

        let directory = shukuzo_test_utils::directory::scratch();
        let compiler =
            Executor::try_new(8, NonZeroU32::MIN, NonZeroU32::MIN, Some(directory.path())).unwrap();
        let wasm = wat::parse_str(
            r#"(module
                (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
                (import "env" "ext_allocator_free_version_1" (func $free (param i32)))
                (memory (export "memory") 4)
                (global (export "__heap_base") i32 (i32.const 1024))
                (func (export "read") (param $input i32) (param i32) (result i64)
                    (local $key i32)
                    (local $packed i64)
                    (local.set $key (i32.load8_u (local.get $input)))
                    (loop $more
                        (i32.store8 (i32.const 0) (local.get $key))
                        (local.set $packed (call $get (i64.const 0x100000000)))
                        (call $free (i32.wrap_i64 (local.get $packed)))
                        (br_if $more (local.tee $key (i32.sub (local.get $key) (i32.const 1)))))
                    (i64.const 0)))"#,
        )
        .unwrap();
        let hash = sp_crypto_hashing::blake2_256(&wasm);
        let form = compiler
            .worker_form(&hash, move || Ok(Arc::from(wasm.as_slice())))
            .unwrap()
            .wait(None)
            .unwrap();
        let worker = Worker::in_process().unwrap().with_admission(|| |bytes| bytes <= 4 << 20);
        let linked = worker.link(form).unwrap();
        let error = worker.call(&linked, &mut ext, "read", &[99]).unwrap_err();
        assert!(error.to_string().contains("memory grant refused"), "{error}");
    }
}
