use datafusion::common::Result;
use shukuzo_executor::OutputAdmission;
use sp_core::H256;
use sp_core::traits::CallContext;

use crate::call::Executor;

pub(crate) type Output = Vec<u8>;

/// Invokes one export with a private consumer of its validated output.
#[expect(clippy::disallowed_types, reason = "SDK contextual calls require RefCell arguments")]
pub(crate) fn invoke(
    executor: &Executor,
    at: &(H256, u32),
    input: &(&str, &[u8]),
    admission: OutputAdmission,
) -> Result<Vec<u8>> {
    let (hash, block) = *at;
    let (method, data) = *input;
    let mut extensions = executor.execution_extensions().extensions(hash, block);
    extensions.register(admission);
    executor
        .contextual_call(
            hash,
            method,
            data,
            &core::cell::RefCell::default(),
            &None,
            CallContext::Offchain,
            &core::cell::RefCell::new(extensions),
        )
        .map_err(crate::error::external("runtime call"))
}
