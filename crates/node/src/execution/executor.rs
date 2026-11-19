use parking_lot::Mutex;
use sc_executor::RuntimeVersionOf;
use shukuzo_store::{execution::Errors, runtime::HostFunctions};
use sp_core::traits::{CallContext, CodeExecutor, Externalities, ReadRuntimeVersion, RuntimeCode};
use std::sync::Arc;

/// Preserves the native executor error before the SDK erases it at its runtime API boundary.
#[derive(Clone)]
pub struct Executor {
    wasm: shukuzo_executor::Executor<HostFunctions>,
    errors: Arc<Mutex<Errors>>,
}

impl Executor {
    pub(crate) fn new(
        wasm: shukuzo_executor::Executor<HostFunctions>,
        errors: Arc<Mutex<Errors>>,
    ) -> Self {
        Self { wasm, errors }
    }

    /// Keeps the first error, shared, and returns it for the SDK to carry.
    fn record(&self, error: sc_executor::error::Error) -> Arc<sc_executor::error::Error> {
        let error = Arc::new(error);
        let _ = self.errors.lock().executor.get_or_insert_with(|| Arc::clone(&error));
        error
    }
}

impl ReadRuntimeVersion for Executor {
    fn read_runtime_version(
        &self,
        wasm_code: &[u8],
        ext: &mut dyn Externalities,
        // claim(erased-error): the signature is fixed by the `ReadRuntimeVersion` trait
    ) -> Result<Vec<u8>, String> {
        self.wasm.read_runtime_version(wasm_code, ext)
    }
}

impl RuntimeVersionOf for Executor {
    fn runtime_version(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
    ) -> Result<sp_version::RuntimeVersion, sc_executor::error::Error> {
        self.wasm
            .runtime_version(ext, runtime_code)
            .map_err(|error| sc_executor::error::Error::ApiError(Box::new(self.record(error))))
    }
}

impl CodeExecutor for Executor {
    type Error = Arc<sc_executor::error::Error>;

    fn call(
        &self,
        ext: &mut dyn Externalities,
        runtime_code: &RuntimeCode<'_>,
        method: &str,
        data: &[u8],
        context: CallContext,
    ) -> (Result<Vec<u8>, Self::Error>, bool) {
        let (result, native) = self.wasm.call(ext, runtime_code, method, data, context);
        let result = result.map_err(|error| self.record(error));
        (result, native)
    }
}
