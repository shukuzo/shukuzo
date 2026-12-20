use std::fs::File;

use parity_scale_codec::{Decode, Encode};
use shukuzo_core::memory::Charge;
pub use shukuzo_store::frame::ReadGate;
use shukuzo_store::runtime::{Code, RecordedVersion};
use sp_core::H256;

use crate::boundary::{self, Failure, Handle};

/// Opens the selected code's compiled form within the call's lifetime, outside the reads gate.
pub type Forms = dyn Fn(&Code, &Charge) -> Result<File, Failure> + Send + Sync;

/// One state and the code selected at that state, including chain substitutes.
#[derive(Debug, Decode, Encode)]
pub struct Opened {
    /// The only state handle valid on this connection.
    pub handle: Handle,
    /// The header's commitment to this state.
    pub root: H256,
    /// Identity of the compiled code.
    pub hash: [u8; boundary::HASH_BYTES],
    /// The selected runtime's version.
    pub version: RecordedVersion,
    /// Sent as a descriptor only when the worker lacks this code.
    #[codec(skip)]
    pub form: Option<File>,
}
