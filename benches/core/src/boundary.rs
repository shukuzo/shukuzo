//! Header and opaque-body decoding, exact and from a prefix, beside the codec on identical
//! bytes. Input encoding and trailing bytes are prepared once per size.

use core::fmt::Debug;

use parity_scale_codec::{Decode, DecodeAll as _, Encode};
use shukuzo_core::block::Header;
use sp_runtime::{Digest, DigestItem, OpaqueExtrinsic};

pub(crate) fn run() {
    let header = Header {
        number: 1_000_000,
        parent_hash: [1; 32].into(),
        state_root: [2; 32].into(),
        extrinsics_root: [3; 32].into(),
        digest: Digest::default(),
    };
    value("a header", &header, 4096);
    for bytes in [0, 32, 4096] {
        let mut header = header.clone();
        header.digest.logs.push(DigestItem::Other(vec![0xAB; bytes]));
        value(&format!("a header with {bytes} digest bytes"), &header, 4096);
    }
    for bytes in [0, 32, 4096] {
        let payload = vec![0xAB; bytes];
        let extrinsic = OpaqueExtrinsic::from_bytes(&payload.encode()).unwrap();
        let body = vec![extrinsic; 256];
        for count in [1, 16, 256] {
            value(
                &format!("{count} body extrinsics of {bytes} bytes"),
                &body[..count].to_vec(),
                (4096 / count) as u32,
            );
        }
    }
}

fn value<T: Decode + Encode + PartialEq + Debug>(name: &str, value: &T, iterations: u32) {
    let bytes = value.encode();
    let prefix = [&bytes[..], &[0xFD, 0xFC]].concat();
    let exact = || shukuzo_core::scale::decode_all::<T>(&bytes).unwrap();
    let codec = || T::decode_all(&mut bytes.as_slice()).unwrap();
    let first = || {
        let mut input = prefix.as_slice();
        (shukuzo_core::scale::decode_prefix::<T>(&mut input).unwrap(), input)
    };
    let codec_first = || {
        let mut input = prefix.as_slice();
        (T::decode(&mut input).unwrap(), input)
    };
    assert_eq!(&exact(), value);
    assert_eq!(first(), codec_first());

    shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, exact);
    shukuzo_test_utils::bench::bench(
        &format!("decode {name} with parity-scale-codec"),
        iterations,
        codec,
    );
    let name = format!("decode a prefix holding {name}");
    shukuzo_test_utils::bench::bench(&name, iterations, first);
    shukuzo_test_utils::bench::bench(
        &format!("{name} with parity-scale-codec"),
        iterations,
        codec_first,
    );
}
