//! Decoding an extrinsic into its typed row: the first signed extrinsic of the recorded Finney
//! slice's first block, typed by Finney's metadata.

use parity_scale_codec::{Compact, Decode as _, Encode};
use shukuzo_core::memory::Charge;

use crate::support::extrinsic::Body;
use crate::{columns, finney, payload_cases};

pub(crate) fn run() {
    let body = Body::try_new(&finney::metadata().1).unwrap();
    let blocks: Vec<finney::Block> = finney::slice("blocks");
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
    for count in payload_cases::BATCHES {
        let inputs = vec![Some(extrinsic.as_slice()); count];
        let decode = || body.decode(&inputs, &mut Charge::default()).unwrap();
        assert_eq!(body.encode(&decode(), count - 1).unwrap(), extrinsic);
        shukuzo_test_utils::bench::bench(
            &format!("decode {count} signed extrinsics"),
            columns::iterations(count),
            decode,
        );
    }
}
