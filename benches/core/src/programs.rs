//! Compiled program bytes for every type in Finney's portable registry.

use std::sync::Arc;

use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::DecodeAll as _;

use crate::columns::Declared;

pub(crate) fn run() {
    let bytes = shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale");
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney's metadata is V16") };
    let programs: Vec<_> = native
        .types
        .types
        .iter()
        .map(|ty| (ty.id, Declared::from_metadata(Arc::clone(&metadata), ty.id).program()))
        .collect();
    for (id, program) in &programs {
        println!("Finney program {id}: {} bytes", program.retained_bytes());
    }
    let bytes: usize = programs.iter().map(|(_, program)| program.retained_bytes()).sum();
    println!("Finney programs: {} programs, {bytes} bytes", programs.len());
    shukuzo_test_utils::bench::bench("read compiled Finney program sizes", 256, || {
        programs.iter().map(|(_, program)| program.retained_bytes()).sum::<usize>()
    });
}
