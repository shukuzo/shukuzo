//! Entry classification and owned serialization across key lengths and entry kinds, beside
//! direct slice operations and parity-scale-codec fields on identical bytes.

use core::hint;

use parity_scale_codec::{Decode as _, Encode};
use scale_info::Path;
use scale_info::form::PortableForm;
use shukuzo_core::merkle::{Entry, Key};
use sp_storage::well_known_keys;

const COUNT: usize = 256;
const WORK: usize = 1024;

pub(crate) fn run() {
    for bytes in [0, 8, 31, 32, 64, 4096] {
        let keys: Vec<_> = (0..COUNT).map(|row| vec![row as u8; bytes]).collect();
        classify(&format!("ordinary storage keys of {bytes} bytes"), &keys);
    }
    for suffix in [0, 8, 4096] {
        let keys: Vec<_> = (0..COUNT)
            .map(|row| {
                let mut key = well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX.to_vec();
                key.extend(core::iter::repeat_n(row as u8, suffix));
                key
            })
            .collect();
        classify(&format!("child storage keys with {suffix} suffix bytes"), &keys);
    }
    for bytes in [0, 8, 31] {
        let values: Vec<_> =
            (0..COUNT).map(|row| Entry::Main(Key::Short(vec![row as u8; bytes].into()))).collect();
        serialization(&format!("short entries of {bytes} key bytes"), &values);
    }
    serialization(
        "prefix entries",
        &(0..COUNT).map(|row| Entry::Main(Key::Prefix([row as u8; 32]))).collect::<Vec<_>>(),
    );
    serialization("child-root entries", &vec![Entry::Main(Key::ChildRoots); COUNT]);
    serialization("extrinsic entries", &vec![Entry::Extrinsics; COUNT]);
    for bytes in [0, 32, 4096] {
        let values: Vec<_> =
            (0..COUNT).map(|row| Entry::Child(vec![row as u8; bytes].into())).collect();
        serialization(&format!("child entries of {bytes} key bytes"), &values);
    }
    for (segments, bytes) in [(0, 0), (1, 4), (4, 4), (4, 64)] {
        let values: Vec<_> = (0..COUNT)
            .map(|row| {
                Entry::Index(Path::<PortableForm> {
                    segments: (0..segments)
                        .map(|segment| {
                            core::iter::repeat_n(
                                char::from(b'a' + ((row + segment) % 26) as u8),
                                bytes,
                            )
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
    for count in [1, 16, COUNT] {
        let keys: Vec<_> = keys[..count].iter().map(Vec::as_slice).collect();
        let ours = || keys.iter().map(|key| Entry::of(hint::black_box(key))).collect::<Vec<_>>();
        let fields =
            || keys.iter().map(|key| classify_fields(hint::black_box(key))).collect::<Vec<_>>();
        assert_eq!(ours(), fields());
        let classified = ours();
        let own = || {
            classified
                .iter()
                .cloned()
                .map(|key| hint::black_box(key).into_owned())
                .collect::<Vec<_>>()
        };
        let copy = || {
            classified
                .iter()
                .cloned()
                .map(|key| own_fields(hint::black_box(key)))
                .collect::<Vec<_>>()
        };
        assert_eq!(own(), copy());
        let iterations = (WORK / count) as u32;
        let name = format!("{count} {shape}");
        shukuzo_test_utils::bench::bench(&format!("classify {name}"), iterations, ours);
        shukuzo_test_utils::bench::bench(
            &format!("classify {name} with slices"),
            iterations,
            fields,
        );
        shukuzo_test_utils::bench::bench(&format!("own entry keys of {name}"), iterations, own);
        shukuzo_test_utils::bench::bench(
            &format!("copy entry keys of {name} with slices"),
            iterations,
            copy,
        );
    }
}

fn classify_fields(key: &[u8]) -> Key<&[u8]> {
    if key.starts_with(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX) {
        Key::ChildRoots
    } else if key.len() < 32 {
        Key::Short(key)
    } else {
        Key::Prefix(key[..32].try_into().unwrap())
    }
}

fn own_fields(key: Key<&[u8]>) -> Key<Box<[u8]>> {
    match key {
        Key::Prefix(prefix) => Key::Prefix(prefix),
        Key::Short(bytes) => Key::Short(bytes.to_vec().into_boxed_slice()),
        Key::ChildRoots => Key::ChildRoots,
    }
}

fn serialization(shape: &str, values: &[Entry]) {
    let rows: Vec<_> = values.iter().map(Encode::encode).collect();
    for count in [1, 16, COUNT] {
        let values = &values[..count];
        let encoded = rows[..count].concat();
        let encode = || values.iter().map(Encode::encode).collect::<Vec<_>>();
        let fields = || values.iter().map(encode_fields).collect::<Vec<_>>();
        assert_eq!(encode(), fields());
        let decode = || {
            let mut input = encoded.as_slice();
            let values = (0..count).map(|_| Entry::decode(&mut input).unwrap()).collect::<Vec<_>>();
            assert_eq!(input, [0_u8; 0]);
            values
        };
        let read = || {
            let mut input = encoded.as_slice();
            let values = (0..count).map(|_| decode_fields(&mut input)).collect::<Vec<_>>();
            assert_eq!(input, [0_u8; 0]);
            values
        };
        assert_eq!(decode(), values);
        assert_eq!(read(), values);
        let name = format!("{count} {shape}");
        let iterations = (WORK / count) as u32;
        shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, encode);
        shukuzo_test_utils::bench::bench(
            &format!("encode {name} with codec fields"),
            iterations,
            fields,
        );
        shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, decode);
        shukuzo_test_utils::bench::bench(
            &format!("decode {name} with codec fields"),
            iterations,
            read,
        );
        shukuzo_test_utils::bench::bench(&format!("skip {name}"), iterations, || {
            let mut input = encoded.as_slice();
            for _ in 0..count {
                Entry::skip(&mut input).unwrap();
            }
            assert_eq!(input, [0_u8; 0]);
        });
        shukuzo_test_utils::bench::bench(
            &format!("decode and discard {name} with codec fields"),
            iterations,
            || {
                let mut input = encoded.as_slice();
                for _ in 0..count {
                    let _ = hint::black_box(decode_fields(&mut input));
                }
                assert_eq!(input, [0_u8; 0]);
            },
        );
        if matches!(&values[0], Entry::Main(_)) {
            let decode = || {
                let mut input = encoded.as_slice();
                let keys = (0..count).map(|_| Key::decode(&mut input).unwrap()).collect::<Vec<_>>();
                assert_eq!(input, [0_u8; 0]);
                keys
            };
            let fields = || {
                let mut input = encoded.as_slice();
                let keys = (0..count)
                    .map(|_| match decode_fields(&mut input) {
                        Entry::Main(key) => key,
                        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => {
                            unreachable!("main entry bytes")
                        }
                    })
                    .collect::<Vec<_>>();
                assert_eq!(input, [0_u8; 0]);
                keys
            };
            assert_eq!(decode(), fields());
            shukuzo_test_utils::bench::bench(&format!("decode keys of {name}"), iterations, decode);
            shukuzo_test_utils::bench::bench(
                &format!("decode keys of {name} with codec fields"),
                iterations,
                fields,
            );
        }
    }
}

fn encode_fields(entry: &Entry) -> Vec<u8> {
    match entry {
        Entry::Main(Key::Prefix(prefix)) => (0_u8, prefix).encode(),
        Entry::Main(Key::Short(key)) => (1_u8, key).encode(),
        Entry::Main(Key::ChildRoots) => 2_u8.encode(),
        Entry::Child(key) => (3_u8, key).encode(),
        Entry::Extrinsics => 4_u8.encode(),
        Entry::Index(path) => (5_u8, path).encode(),
    }
}

fn decode_fields(input: &mut &[u8]) -> Entry {
    match u8::decode(input).unwrap() {
        0 => {
            let key = <[u8; 32]>::decode(input).unwrap();
            assert!(!key.starts_with(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX));
            Entry::Main(Key::Prefix(key))
        }
        1 => {
            let key = Vec::<u8>::decode(input).unwrap();
            assert!(
                key.len() < 32
                    && !key.starts_with(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
            );
            Entry::Main(Key::Short(key.into()))
        }
        2 => Entry::Main(Key::ChildRoots),
        3 => Entry::Child(Vec::<u8>::decode(input).unwrap().into()),
        4 => Entry::Extrinsics,
        5 => Entry::Index(Path::<PortableForm>::decode(input).unwrap()),
        _ => unreachable!("six entry variants"),
    }
}
