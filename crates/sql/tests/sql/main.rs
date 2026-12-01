mod export;
pub mod session;
pub mod support;

pub(crate) const OPEN_FILES: core::num::NonZeroU32 = core::num::NonZeroU32::new(1024).unwrap();

const RANDOMNESS: shukuzo_store::Randomness = shukuzo_store::Randomness { identity: [0x73; 32] };
