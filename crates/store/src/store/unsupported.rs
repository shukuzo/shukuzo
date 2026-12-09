//! Code this binary cannot prepare: a refusal the executor's runtimes hold in place of a runtime,
//! for this process only, so a newer binary on the same store prepares the code and continues.
use super::Store;
use crate::StoreError;
use crate::unfinalized::Materialized;
use core::fmt;
use shukuzo_executor::Unpreparable;
use std::sync::Arc;

/// This binary cannot prepare the code that runs from block `block`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsupported {
    /// The first block the code runs.
    pub block: u32,
    /// The imports of the code that this binary lacks.
    pub code: Arc<Unpreparable>,
}

impl Unsupported {
    /// The refusal of `code`, which the state of block `number` holds and the block after it
    /// runs first.
    fn after(number: u32, code: &Arc<Unpreparable>) -> Self {
        Self { block: number.saturating_add(1), code: Arc::clone(code) }
    }
}

/// `error`, met preparing the code the state of block `number` holds, with a refusal of code this
/// binary cannot prepare stated as [`StoreError::Unsupported`].
pub(crate) fn refusal(number: u32, error: StoreError) -> StoreError {
    if let StoreError::Unpreparable(code) = &error {
        return StoreError::Unsupported(Unsupported::after(number, code));
    }
    error
}

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "block #{} runs ", grouped(self.block))?;
        lacking(f, &self.code)
    }
}

/// The statement of `code`, which this binary cannot prepare, wherever it reaches an operator.
pub(crate) fn lacking(out: &mut fmt::Formatter<'_>, code: &Unpreparable) -> fmt::Result {
    let imports = code.imports();
    let functions = if imports.len() == 1 { "function" } else { "functions" };
    write!(
        out,
        "code that needs host {functions} {}, which this Shukuzo lacks; a newer Shukuzo runs it",
        imports.join(", ")
    )
}

/// `number` with a comma between each group of three digits.
pub(crate) fn grouped(number: u32) -> String {
    let digits = format!("{number}");
    let mut text = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the store's methods are split by concern into the modules of the store, each with its own impl"
)]
impl Store {
    /// `built`, block `number` as an import materialized it, its refusal of code this binary
    /// cannot prepare kept as the store's hold.
    pub(crate) fn admitted(
        &self,
        number: u32,
        built: Result<Materialized, StoreError>,
    ) -> Result<Materialized, StoreError> {
        if let Err(StoreError::Unpreparable(code)) = &built {
            self.holding.unsupported(Unsupported::after(number, code));
        }
        built
    }

    /// Prepares the code of the finalized head's state, refused as [`StoreError::Unsupported`]
    /// where this binary cannot: an importer's open yields no store whose head runs code it lacks.
    pub(crate) fn prepare_head(&self) -> Result<(), StoreError> {
        let Some(number) = self.core.published.load().published.committed.map(|head| head.number())
        else {
            return Ok(());
        };
        self.state()?.prepare_code().map_err(|error| refusal(number, error))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn grouped_separates_thousands() {
        for (number, text) in [(0, "0"), (999, "999"), (1_000, "1,000"), (8_867_448, "8,867,448")] {
            assert_eq!(super::grouped(number), text);
        }
    }
}
