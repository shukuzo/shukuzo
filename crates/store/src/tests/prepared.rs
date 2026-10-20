use frame_metadata::RuntimeMetadataPrefixed;

pub(crate) fn decoded(metadata: RuntimeMetadataPrefixed) -> crate::runtime::Metadata {
    crate::runtime::Metadata::new(&parity_scale_codec::Encode::encode(&metadata)).unwrap()
}
