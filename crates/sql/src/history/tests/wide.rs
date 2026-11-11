use parity_scale_codec::Encode;
use scale_info::TypeInfo;

/// A value whose decoded row holds every variant's array, eight times its SCALE bytes.
#[derive(Encode, TypeInfo)]
#[expect(dead_code, reason = "the declared variants widen each decoded row")]
pub(crate) enum Wide {
    One([u64; 512]),
    Two([u64; 512]),
    Three([u64; 512]),
    Four([u64; 512]),
    Five([u64; 512]),
    Six([u64; 512]),
    Seven([u64; 512]),
    Eight([u64; 512]),
}
