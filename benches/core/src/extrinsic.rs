//! Decoding an extrinsic into its typed row: the first signed extrinsic of the committed Finney
//! slice's first block, typed by Finney's metadata.

use frame_metadata::RuntimeMetadataPrefixed;
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode};
use shukuzo_core::block::Header;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use shukuzo_test_utils::bench::bench;
use shukuzo_test_utils::vectors::protected;
use sp_runtime::OpaqueExtrinsic;
use std::sync::Arc;

/// One slice block: its header, body and justification.
type Block = (Header, Vec<OpaqueExtrinsic>, Option<Vec<u8>>);

pub(crate) fn run() {
    let encoded = protected("shapes/finney/metadata.scale");
    let identity = sp_crypto_hashing::blake2_256(&encoded);
    let metadata = RuntimeMetadataPrefixed::decode_all(&mut encoded.as_slice()).unwrap();
    let table = Table::try_new(Arc::new(metadata), &identity).unwrap().unwrap();
    let blocks = zstd::decode_all(protected("slice/blocks.scale.zst").as_slice()).unwrap();
    let blocks = Vec::<Block>::decode_all(&mut blocks.as_slice()).unwrap();
    let extrinsic = blocks[0]
        .1
        .iter()
        .map(Encode::encode)
        .find(|encoded| {
            // After the compact length, the version byte's top bit marks a signed extrinsic.
            let mut payload = encoded.as_slice();
            let _ = Compact::<u32>::decode(&mut payload).unwrap();
            payload[0] & 0b1000_0000 != 0
        })
        .unwrap();

    bench("decode a signed extrinsic", 1_000, || {
        table.rows(&[Some(&extrinsic)], &mut Charge::default()).unwrap()
    });
}
