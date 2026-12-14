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
    let mut prefix = bytes.clone();
    let tail = [0xFD, 0xFC];
    prefix.extend_from_slice(&tail);
    assert_eq!(&shukuzo_core::scale::decode_all::<T>(&bytes).unwrap(), value);
    assert_eq!(&T::decode_all(&mut bytes.as_slice()).unwrap(), value);
    let mut input = prefix.as_slice();
    assert_eq!(&shukuzo_core::scale::decode_prefix::<T>(&mut input).unwrap(), value);
    assert_eq!(input, tail);
    let mut input = prefix.as_slice();
    assert_eq!(&T::decode(&mut input).unwrap(), value);
    assert_eq!(input, tail);

    shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, || {
        shukuzo_core::scale::decode_all::<T>(&bytes).unwrap()
    });
    shukuzo_test_utils::bench::bench(
        &format!("decode {name} with parity-scale-codec"),
        iterations,
        || T::decode_all(&mut bytes.as_slice()).unwrap(),
    );
    shukuzo_test_utils::bench::bench(
        &format!("decode a prefix holding {name}"),
        iterations,
        || {
            let mut input = prefix.as_slice();
            let value = shukuzo_core::scale::decode_prefix::<T>(&mut input).unwrap();
            (value, input)
        },
    );
    shukuzo_test_utils::bench::bench(
        &format!("decode a prefix holding {name} with parity-scale-codec"),
        iterations,
        || {
            let mut input = prefix.as_slice();
            let value = T::decode(&mut input).unwrap();
            (value, input)
        },
    );
}
