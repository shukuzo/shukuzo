//! Runtime code selected for each block from authenticated state.

use core::fmt;
use core::ops::RangeInclusive;
use std::sync::Arc;

use sp_core::H256;
use sp_storage::well_known_keys;

use crate::StoreError;
use crate::chain::Chain;
use crate::runtime::{self, Code};
use crate::state::FlatStorage;

/// The bytes of a runtime code hash.
pub(crate) const HASH_BYTES: usize = H256::len_bytes();

pub mod declared;
pub(crate) mod history;

#[cfg(test)]
pub(crate) mod tests;

/// A runtime selected from one authenticated source state and its chain input.
#[derive(Clone)]
pub struct Selection {
    code: Arc<Code>,
    substitute: Option<u32>,
}

impl fmt::Debug for Selection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Selection").field("substitute", &self.substitute).finish_non_exhaustive()
    }
}

/// The state whose `:code` types post-state `number`: the parent's, which executed the block, or
/// genesis's own.
pub fn state(number: u32) -> u32 {
    // reason: genesis was not executed, so its own `:code` types it (SHUKUZO 3.14).
    number.saturating_sub(1)
}

/// The source states typing post-states `blocks`: block n by the code that executed it, read at
/// state n-1, and genesis by its own code.
pub fn parents(blocks: &RangeInclusive<u32>) -> RangeInclusive<u32> {
    blocks.start().saturating_sub(1)..=blocks.end().saturating_sub(1)
}

impl Selection {
    pub(crate) fn new(
        chain: &Chain,
        runtimes: &runtime::Cache,
        number: u32,
        code: Arc<Code>,
    ) -> Self {
        match replaced(chain, number, code.version().spec_version) {
            None => Self { code, substitute: None },
            Some((from, replacement)) => {
                Self { code: runtimes.attach(replacement), substitute: Some(from) }
            }
        }
    }

    /// The code to run: the state's own or the chain input's substitute.
    pub fn code(&self) -> &Code {
        &self.code
    }

    /// The block from which the chain input's substitute replaces the state's code, where one does.
    pub fn substitute(&self) -> Option<u32> {
        self.substitute
    }
}

/// The chain input's substitute for stored code of spec version `spec` at source state `number`,
/// with the block it replaces from; `None` where the stored code runs.
fn replaced(chain: &Chain, number: u32, spec: u32) -> Option<(u32, &Arc<Code>)> {
    chain
        .substitutes()
        .get(&spec)
        .filter(|(from, _)| number >= *from)
        .map(|(from, code)| (*from, code))
}

pub(crate) fn select(
    chain: &Chain,
    runtimes: &runtime::Cache,
    state: &FlatStorage,
) -> Result<Selection, StoreError> {
    let (number, code) = original(runtimes, state)?;
    Ok(Selection::new(chain, runtimes, number, code))
}

pub(crate) fn execution_code(
    chain: &Chain,
    runtimes: &runtime::Cache,
    state: &FlatStorage,
) -> Result<Selection, StoreError> {
    let (number, code) = original(runtimes, state)?;
    let selected = Selection::new(chain, runtimes, number, code);
    let value = state.get(None, well_known_keys::HEAP_PAGES)?;
    selected
        .code()
        .validate_execution(heap_pages(value.as_ref().map(|value| value.bytes.as_slice())))?;
    Ok(selected)
}

/// Prepares the code admitted with a block or a warp target, and compiles ahead the one that
/// runs: itself or the replacement the chain specification selects.
pub(crate) fn prepare_blob(
    chain: &Chain,
    runtimes: &runtime::Cache,
    at: (u32, &H256),
    blob: &[u8],
    pages: Option<u64>,
) -> Result<(), StoreError> {
    let (number, identity) = at;
    let version = runtimes.prepare(identity, blob, pages)?;
    let Some((_, substitute)) = replaced(chain, number, version.spec_version) else {
        runtimes.warm(identity, Arc::from(blob));
        return Ok(());
    };
    let hash = H256(substitute.hash());
    let _ = runtimes.prepare(&hash, substitute.blob(), pages)?;
    runtimes.warm(&hash, Arc::from(substitute.blob()));
    Ok(())
}

/// Prepares the code a block writes under its new heap setting.
pub(crate) fn prepare_written(
    chain: &Chain,
    runtimes: &runtime::Cache,
    parent: &FlatStorage,
    changes: &Arc<crate::changes::Changes>,
    identity: &H256,
) -> Result<(), StoreError> {
    // reason: a changed code identity names the block's own write of `:code`.
    let bytes = history::written_code(changes).expect("the block writes its code");
    let pages = match history::heap_pages_changed(changes) {
        Some(pages) => pages,
        None => heap_pages(
            parent
                .get(None, well_known_keys::HEAP_PAGES)?
                .as_ref()
                .map(|value| value.bytes.as_slice()),
        ),
    };
    prepare_blob(chain, runtimes, (changes.number(), identity), bytes, pages)
}

/// Prepares the code held by the head, if any.
pub(crate) fn prepare_held(
    chain: &Chain,
    runtimes: &runtime::Cache,
    state: &FlatStorage,
) -> Result<(), StoreError> {
    let Some(identity) = state.code_hash()? else { return Ok(()) };
    let number = state.position()?.number;
    let bytes = blob(state)?;
    let pages = heap_pages(
        state.get(None, well_known_keys::HEAP_PAGES)?.as_ref().map(|value| value.bytes.as_slice()),
    );
    prepare_blob(chain, runtimes, (number, &identity), &bytes, pages)
}

/// A state's `:heappages` value as the SDK's `BackendRuntimeCode` reads it
/// (`substrate/primitives/state-machine/src/backend.rs:434-439`).
pub(crate) fn heap_pages(value: Option<&[u8]>) -> Option<u64> {
    value.and_then(|value| <u64 as parity_scale_codec::Decode>::decode(&mut &value[..]).ok())
}

/// Both the authenticated runtime and any configured execution replacement must lack the API.
pub(crate) fn before_ethereum(
    chain: &Chain,
    runtimes: &runtime::Cache,
    number: u32,
    code: Arc<Code>,
) -> bool {
    if crate::ethereum::api_version(&code).is_some() {
        return false;
    }
    crate::ethereum::api_version(Selection::new(chain, runtimes, number, code).code()).is_none()
}

fn source(state: &FlatStorage) -> Result<(crate::block::Key, H256), StoreError> {
    let at = state.position()?;
    // The state root authenticated the identity persisted with its :code history row.
    let Some(hash) = state.code_hash()? else {
        return Err(StoreError::MissingCodeEntry { block: at.number });
    };
    Ok((at, hash))
}

fn blob(state: &FlatStorage) -> Result<Vec<u8>, StoreError> {
    let value = state.get(None, well_known_keys::CODE)?;
    let Some(value) = value else { return Err(StoreError::RecordMismatch) };
    Ok(value.bytes)
}

pub(crate) fn original(
    runtimes: &runtime::Cache,
    state: &FlatStorage,
) -> Result<(u32, Arc<Code>), StoreError> {
    let (at, hash) = source(state)?;
    let code = runtimes.code(&hash.0, || blob(state))?;
    Ok((at.number, code))
}
