use std::sync::Arc;

use frame_metadata::v14::{ExtrinsicMetadata, RuntimeMetadataV14};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use scale_info::PortableRegistry;

pub fn metadata(registry: Arc<PortableRegistry>) -> Arc<RuntimeMetadataPrefixed> {
    Arc::new(RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V14(RuntimeMetadataV14 {
            types: PortableRegistry::clone(&registry),
            pallets: Vec::new(),
            extrinsic: ExtrinsicMetadata {
                ty: 0.into(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            ty: 0.into(),
        }),
    ))
}
