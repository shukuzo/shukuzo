//! Classifying storage keys into the entries that hold them, and the entries' own encoding, by
//! key length and kind of entry.

use core::{hint, iter};

use parity_scale_codec::{Decode as _, Encode as _};
use scale_info::Path;
use scale_info::form::PortableForm;
use shukuzo_core::merkle::{Entry, Key};
use sp_storage::well_known_keys;

use crate::{columns, payload_cases};

pub(crate) fn run() {
    for bytes in [0, 8, 31, 32, 64, 4096] {
        let keys: Vec<_> = (0..payload_cases::MAX_ROWS).map(|row| vec![row as u8; bytes]).collect();
        classify(&format!("ordinary storage keys of {bytes} bytes"), &keys);
    }
    for suffix in [0, 8, 4096] {
        let keys: Vec<_> = (0..payload_cases::MAX_ROWS)
            .map(|row| {
                let mut key = well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX.to_vec();
                key.extend(iter::repeat_n(row as u8, suffix));
                key
            })
            .collect();
        classify(&format!("child storage keys with {suffix} suffix bytes"), &keys);
    }
    for bytes in [0, 8, 31] {
        let values: Vec<_> = (0..payload_cases::MAX_ROWS)
            .map(|row| Entry::Main(Key::Short(vec![row as u8; bytes].into())))
            .collect();
        serialization(&format!("short entries of {bytes} key bytes"), &values);
    }
    serialization(
        "prefix entries",
        &(0..payload_cases::MAX_ROWS)
            .map(|row| Entry::Main(Key::Prefix([row as u8; 32])))
            .collect::<Vec<_>>(),
    );
    serialization(
        "child-root entries",
        &vec![Entry::Main(Key::ChildRoots); payload_cases::MAX_ROWS],
    );
    serialization("extrinsic entries", &vec![Entry::Extrinsics; payload_cases::MAX_ROWS]);
    for bytes in [0, 32, 4096] {
        let values: Vec<_> = (0..payload_cases::MAX_ROWS)
            .map(|row| Entry::Child(vec![row as u8; bytes].into()))
            .collect();
        serialization(&format!("child entries of {bytes} key bytes"), &values);
    }
    for (segments, bytes) in [(0, 0), (1, 4), (4, 4), (4, 64)] {
        let values: Vec<_> = (0..payload_cases::MAX_ROWS)
            .map(|row| {
                Entry::Index(Path::<PortableForm> {
                    segments: (0..segments)
                        .map(|segment| {
                            iter::repeat_n(char::from(b'a' + ((row + segment) % 26) as u8), bytes)
                                .collect()
                        })
                        .collect(),
                })
            })
            .collect();
        serialization(
            &format!("index entries of {segments} path segments of {bytes} bytes"),
            &values,
        );
    }
}

fn classify(shape: &str, keys: &[Vec<u8>]) {
    for count in payload_cases::BATCHES {
        let keys = &keys[..count];
        let iterations = columns::iterations(count);
        let name = format!("{count} {shape}");
        shukuzo_test_utils::bench::bench(&format!("classify {name}"), iterations, || {
            keys.iter().map(|key| Entry::of(hint::black_box(key))).collect::<Vec<_>>()
        });
        shukuzo_test_utils::bench::bench(&format!("classify and own {name}"), iterations, || {
            keys.iter().map(|key| Entry::of(hint::black_box(key)).into_owned()).collect::<Vec<_>>()
        });
    }
}

fn serialization(shape: &str, values: &[Entry]) {
    for count in payload_cases::BATCHES {
        let values = &values[..count];
        let encode = || values.iter().map(|entry| entry.encode()).collect::<Vec<_>>();
        let encoded = encode().concat();
        let decode = || {
            let mut input = encoded.as_slice();
            (0..count).map(|_| Entry::decode(&mut input).unwrap()).collect::<Vec<_>>()
        };
        assert_eq!(decode(), values);
        let iterations = columns::iterations(count);
        let name = format!("{count} {shape}");
        shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, encode);
        shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, decode);
    }
}
