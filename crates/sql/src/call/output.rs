use std::sync::Arc;

use datafusion::common::{DataFusionError, Result};
use parking_lot::Mutex;
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_executor::OutputAdmission;
use shukuzo_store::StoreError;
use sp_core::H256;
use sp_core::traits::CallContext;

use crate::call::Executor;

/// A return owns its memory reservation until after its bytes are dropped.
pub(crate) struct Output {
    bytes: Vec<u8>,
    charge: Charge,
}

impl Output {
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

struct Reservation {
    charge: Charge,
    denied: Option<(usize, MemoryError)>,
}

/// The raw result and its reservation. The native executor asks the budget before copying
/// the result. The SDK extensions and the reservation are private to this one call.
#[expect(clippy::disallowed_types, reason = "SDK contextual calls require RefCell arguments")]
pub(crate) fn call(
    executor: &Executor,
    at: &(H256, u32),
    input: &(&str, &[u8]),
    initial_charge: Charge,
    limit: usize,
) -> Result<Output> {
    let (hash, block) = *at;
    let (method, data) = *input;
    let reservation = Arc::new(Mutex::new(Reservation { charge: initial_charge, denied: None }));
    let owner = Arc::clone(&reservation);
    let mut extensions = executor.execution_extensions().extensions(hash, block);
    extensions.register(OutputAdmission::new(move |size| {
        let mut state = owner.lock();
        if let Err(error) = state.charge.grow(size) {
            state.denied = Some((size, error));
            return false;
        }
        true
    }));
    let output = executor.contextual_call(
        hash,
        method,
        data,
        &core::cell::RefCell::default(),
        &None,
        CallContext::Offchain,
        &core::cell::RefCell::new(extensions),
    );
    let Some(completed) = Arc::into_inner(reservation) else {
        return Err(DataFusionError::Internal(String::from("call retained its output admission")));
    };
    let Reservation { charge, denied } = completed.into_inner();
    if let Some((encoded, error)) = denied {
        return Err(refused(error, encoded, limit));
    }
    let mut output =
        Output { bytes: output.map_err(crate::error::external("runtime call"))?, charge };
    // Custom SDK executors can return without consulting the extension.
    let Some(uncharged) = output.bytes.capacity().checked_sub(output.charge.bytes()) else {
        return Err(DataFusionError::Internal(String::from(
            "call returned less capacity than it reserved",
        )));
    };
    output.charge.grow(uncharged).map_err(|error| refused(error, output.bytes.len(), limit))?;
    Ok(output)
}

fn refused(error: MemoryError, encoded: usize, limit: usize) -> DataFusionError {
    crate::error::external("runtime call decode")(StoreError::from(error)).context(format!(
        "runtime call result has {encoded} bytes, query memory limit is {limit} bytes"
    ))
}
