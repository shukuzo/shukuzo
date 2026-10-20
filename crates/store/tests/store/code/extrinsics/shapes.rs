use parity_scale_codec::Encode;
use scale_info::TypeInfo;

// The two enums nest each other, so derived bounds would recurse without end.
/// A runtime's call enum: one pallet's calls at that pallet's index.
#[derive(Encode, TypeInfo)]
#[codec(encode_bound(T: Encode))]
#[scale_info(bounds(T: TypeInfo + 'static))]
pub(crate) enum Call<T> {
    Example(ExampleCall<T>),
}

#[derive(Encode, TypeInfo)]
#[codec(encode_bound(T: Encode))]
#[scale_info(bounds(T: TypeInfo + 'static))]
pub(crate) enum ExampleCall<T> {
    Empty,
    Value(T),
    Nested(Vec<Call<T>>),
}
