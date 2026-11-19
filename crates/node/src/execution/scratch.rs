//! What an unusable execution scratch lacks.

pub(crate) const UNDECODABLE: &str = "has BABE metadata that does not decode";
pub(crate) const UNREADABLE: &str = "has BABE metadata the client cannot read";
pub(crate) const CONFIGURATION: &str = "has no saved BABE configuration";
pub(crate) const WEIGHT: &str = "has no current BABE weight";
pub(crate) const EPOCHS: &str = "has no BABE epoch tree";
