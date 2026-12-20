use parity_scale_codec::Decode;

/// The length of a `twox_128` hash, in bytes.
const TWOX128_BYTES: usize = 16;

/// `frame_support::view_functions::ViewFunctionId`, which the runtime returns inside its dispatch error.
#[derive(Debug, Decode)]
#[expect(dead_code, reason = "read only by the error's Debug form")]
pub(crate) struct ViewFunctionId {
    prefix: [u8; TWOX128_BYTES],
    suffix: [u8; TWOX128_BYTES],
}

/// `frame_support::view_functions::ViewFunctionDispatchError`, the error a `RuntimeViewFunction`
/// call returns.
#[derive(Debug, Decode)]
pub(crate) enum ViewFunctionDispatchError {
    #[codec(index = 2)]
    Codec,
    #[codec(index = 1)]
    NotFound(#[expect(dead_code, reason = "read only by the error's Debug form")] ViewFunctionId),
    #[codec(index = 0)]
    NotImplemented,
}
