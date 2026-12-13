pub mod metadata;

use std::sync::Arc;

use scale_info::{PortableRegistry, Registry, TypeInfo};
use shukuzo_core::schema::Schema;

/// The identity of metadata whose outer enum values no assertion reads.
pub const IDENTITY: [u8; 32] = [0; 32];

pub fn schema<T: TypeInfo + 'static>() -> Schema {
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    from_registry(registry.into(), id)
}

pub fn from_registry(registry: PortableRegistry, root: u32) -> Schema {
    Schema::try_new(metadata::metadata(Arc::new(registry)), &IDENTITY, &[("value", root)]).unwrap()
}
