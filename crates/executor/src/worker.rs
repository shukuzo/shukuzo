//! Execution of the node's precompiled forms in a single-threaded worker.

use core::panic::AssertUnwindSafe;

use parity_scale_codec::Encode as _;
use sc_executor::error::WasmError;
use shukuzo_wasm_form::FormFile;
use shukuzo_wasm_memory::{Bound, Growing};
use sp_core::traits::{Externalities, ReadRuntimeVersion, ReadRuntimeVersionExt};
use wasmtime::{Engine, Linker};

use crate::{CallError, Failure, Guest, Linked, MissingImports, Worker, form};

impl Worker {
    /// Initializes the zygote's only thread and links the head, if any, before any worker forks.
    pub fn try_new(head: Option<(&[u8; form::HASH_BYTES], FormFile)>) -> Result<Self, WasmError> {
        initialize_thread()?;
        Self::link_head(head, crate::config().macos_use_mach_ports(false))
    }

    /// Initializes the linker when the process already has its own thread pool.
    pub fn in_process(
        head: Option<(&[u8; form::HASH_BYTES], FormFile)>,
    ) -> Result<Self, WasmError> {
        Self::link_head(head, &mut crate::config())
    }

    /// The extension available to a worker without a compiler.
    pub fn version_reader() -> ReadRuntimeVersionExt {
        ReadRuntimeVersionExt::new(Embedded)
    }

    /// The inherited form and its identity, even while a worker uses a different code.
    pub fn head(&self) -> Option<(&[u8; form::HASH_BYTES], &Linked)> {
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
        assert!(
            Engine::same(self.linker.engine(), form.0.module().engine()),
            "the worker calls its own linked form"
        );
        let result = sc_executor::with_externalities_safe(
            ext,
            AssertUnwindSafe(|| crate::invoke(&form.0, method, input)),
        );
        let _ = shukuzo_allocator::settle(0);
        match result {
            Ok(answer) => answer.map_err(|failure| Failure::of(failure, method)),
            Err(error) => Err(Failure::of(CallError::Unwind(Box::new(error)), method)),
        }
    }

    /// Keeps only the current form between calls in a statement.
    pub fn replace(
        &mut self,
        hash: &[u8; form::HASH_BYTES],
        file: FormFile,
    ) -> Result<(), WasmError> {
        self.head = Some((*hash, self.link(file)?));
        Ok(())
    }

    fn link_head(
        head: Option<(&[u8; form::HASH_BYTES], FormFile)>,
        config: &mut wasmtime::Config,
    ) -> Result<Self, WasmError> {
        let linker = initialize(config)?;
        let head = match head {
            Some((hash, file)) => Some((*hash, attach(&linker, file)?)),
            None => None,
        };
        Ok(Self { linker, head })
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
    let module = shukuzo_allocator::granted(bytes, || file.link(linker.engine()))
        .map_err(|error| crate::format_module_error(&error))?;
    crate::instance_pre(linker, &module, MissingImports::Reject)
        .map(Linked)
        .map_err(crate::Refused::wasm)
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
    #[test]
    fn the_worker_engine_has_no_compiler() {
        shukuzo_test_utils::process::alone(|| {
            crate::worker::initialize_thread().unwrap();
            let linker =
                crate::worker::initialize(crate::config().macos_use_mach_ports(false)).unwrap();
            let error = wasmtime::Module::new(linker.engine(), crate::PROBE).unwrap_err();
            assert!(format!("{error}").contains("compiler"), "{error:#}");
            assert_eq!(rayon::current_num_threads(), 1);
            assert_eq!(rayon::current_thread_index(), Some(0));
        });
    }
}
