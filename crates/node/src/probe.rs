//! The points of the node that its tests observe. A value that the tests count holds a
//! [`Counted`] field and reaches these points through its own `count` and `reach` methods, whose
//! bodies are empty outside the tests, where the field holds nothing.

/// A point of this crate that the tests observe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Site {
    /// BABE's verifier and block import built for a configuration no earlier header named.
    BabeBuilt,
    /// The live chain's BABE engine selected, restored or after its first import.
    BabeChained,
    /// A call memo ran an execution or built a pending prefix.
    Executed,
    /// A validation about to run, once its output's workspace is charged.
    Validating,
    /// A validation's call of the runtime's validation method, once its arguments are encoded.
    ValidationCall,
}

#[cfg(test)]
pub(crate) mod tests;
