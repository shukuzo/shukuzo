mod export;
pub mod session;
pub mod support;

pub(crate) const OPEN_FILES: u32 = 1024;

const RANDOMNESS: shukuzo_store::Randomness = shukuzo_store::Randomness { identity: [0x73; 32] };
