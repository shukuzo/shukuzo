//! Compiled program bytes for every type in Finney's portable registry.

use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::DecodeAll as _;
use shukuzo_core::decode::program::Program;
use shukuzo_core::schema::Schema;
use shukuzo_test_utils::bench::bench;
use shukuzo_test_utils::vectors::protected;
use std::sync::Arc;

pub(crate) fn run() {
    let bytes = protected("shapes/finney/metadata.scale");
    let identity = sp_crypto_hashing::blake2_256(&bytes);
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney's metadata is V16") };
    let names = native.types.types.iter().map(|ty| format!("type_{}", ty.id)).collect::<Vec<_>>();
    let roots = native
        .types
        .types
        .iter()
        .zip(&names)
        .map(|(ty, name)| (name.as_str(), ty.id))
        .collect::<Vec<_>>();
    let schema = Schema::try_new(Arc::clone(&metadata), &identity, &roots).unwrap();
    let programs = (0..roots.len())
        .map(|column| Program::try_new(&schema, column).unwrap())
        .collect::<Vec<_>>();
    for ((_, id), program) in roots.iter().zip(&programs) {
        println!("Finney program {id}: {} bytes", program.retained_bytes());
    }
    let bytes: usize = programs.iter().map(Program::retained_bytes).sum();
    println!("Finney programs: {} programs, {bytes} bytes", programs.len());
    bench("read compiled Finney program sizes", 256, || {
        programs.iter().map(Program::retained_bytes).sum::<usize>()
    });
}
