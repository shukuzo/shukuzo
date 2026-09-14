pub mod metadata;

use crate::support::schema::metadata::metadata;
use scale_info::{PortableRegistry, Registry, TypeInfo, meta_type};
use shukuzo_core::schema::Schema;
use std::sync::Arc;

/// The identity of metadata whose outer enum values no assertion reads.
pub const IDENTITY: [u8; 32] = [0; 32];

pub fn schema<T: TypeInfo + 'static>() -> Schema {
    let mut registry = Registry::new();
    let id = registry.register_type(&meta_type::<T>()).id;
    from_registry(registry.into(), id)
}

pub fn from_registry(registry: PortableRegistry, root: u32) -> Schema {
    Schema::new(metadata(Arc::new(registry)), &IDENTITY, &[("value", root)]).unwrap()
}
