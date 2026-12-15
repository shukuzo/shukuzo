//! Storage suffixes decoded into Arrow and reconstructed, beside frame-decode, native hashing,
//! the codec and Arrow on identical keys. Opaque hashes are copied without decoding a value.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, BinaryViewArray, FixedSizeBinaryArray};
use arrow::datatypes::{DataType, FieldRef};
use frame_decode::storage::{StorageHasher, StorageInfo, StorageKeyInfo};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use scale_info::{PortableRegistry, Registry};
use shukuzo_core::memory::Charge;
use shukuzo_core::storage::{self, KeyBatch};

use crate::columns::Declared;

const COUNT: usize = 256;
const ROWS: usize = 4096;

pub(crate) fn run() {
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<Vec<u8>>()).id;
    let declared = crate::columns::portable(registry.into(), id);
    let programs = [declared.program()];
    let prefix = frame_decode::storage::encode_storage_key_prefix("Pallet", "Map");
    for hasher in [
        StorageHasher::Identity,
        StorageHasher::Twox64Concat,
        StorageHasher::Blake2_128Concat,
        StorageHasher::Blake2_128,
        StorageHasher::Blake2_256,
        StorageHasher::Twox128,
        StorageHasher::Twox256,
    ] {
        let info = StorageInfo {
            keys: vec![StorageKeyInfo { hasher, key_id: id }].into(),
            value_id: id,
            default_value: None,
            use_old_v9_storage_hashers: false,
        };
        let widths: &[usize] = if hasher.ends_with_key() { &[0, 32, 4096] } else { &[32] };
        for &width in widths {
            let keys: Vec<_> = (0..COUNT)
                .map(|row| {
                    let value = vec![row as u8; width];
                    let suffix = if hasher.ends_with_key() {
                        suffix(hasher, &value)
                    } else {
                        hash(hasher, &value.encode())[..hasher.len_excluding_key()].to_vec()
                    };
                    [prefix.as_slice(), &suffix].concat()
                })
                .collect();
            for count in [1, 16, COUNT] {
                let keys = &keys[..count];
                let suffixes: Vec<_> = keys.iter().map(|key| &key[32..]).collect();
                let name = if hasher.ends_with_key() {
                    format!("{count} storage keys of {width} bytes with {hasher:?}")
                } else {
                    format!("{count} opaque storage keys with {hasher:?}")
                };
                let decode = || {
                    KeyBatch::try_new(&programs, &[hasher], &suffixes, &mut Charge::default())
                        .unwrap()
                };
                let batch = decode();
                let (field, column) = batch.columns().next().unwrap();
                let (expected_field, expected) = library(keys, &info, &declared);
                assert_eq!(field.as_ref(), expected_field.as_ref(), "{name}");
                assert_eq!(column.as_ref(), expected.as_ref(), "{name}");
                let encode = || {
                    if hasher.ends_with_key() {
                        (0..count)
                            .map(|index| {
                                let encoded = declared.encode(column.as_ref(), index);
                                let mut output =
                                    Vec::with_capacity(hasher.len_excluding_key() + encoded.len());
                                storage::append_reversible_key(hasher, &encoded, &mut output)
                                    .unwrap();
                                output
                            })
                            .collect::<Vec<_>>()
                    } else {
                        let hashes = column.as_fixed_size_binary();
                        (0..count).map(|row| hashes.value(row).to_vec()).collect::<Vec<_>>()
                    }
                };
                assert!(encode().iter().map(Vec::as_slice).eq(suffixes.iter().copied()), "{name}");
                let iterations = (ROWS / count) as u32;
                shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, decode);
                shukuzo_test_utils::bench::bench(
                    &format!("parse {name} with frame-decode and Arrow"),
                    iterations,
                    || library(keys, &info, &declared),
                );
                shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, encode);
                let floor = if hasher.ends_with_key() {
                    format!("reconstruct {name} with the codec and hashing")
                } else {
                    format!("copy {name} from Arrow")
                };
                shukuzo_test_utils::bench::bench(&floor, iterations, || {
                    if hasher.ends_with_key() {
                        let values = column.as_binary_view();
                        (0..count).map(|row| suffix(hasher, values.value(row))).collect::<Vec<_>>()
                    } else {
                        let hashes = column.as_fixed_size_binary();
                        (0..count).map(|row| hashes.value(row).to_vec()).collect::<Vec<_>>()
                    }
                });
            }
        }
    }
}

fn library(
    keys: &[Vec<u8>],
    info: &StorageInfo<'_, u32>,
    declared: &Declared,
) -> (FieldRef, ArrayRef) {
    let hasher = info.keys[0].hasher;
    let values = keys.iter().map(|key| part(key, info, declared.registry()));
    let field = &declared.field;
    if hasher.ends_with_key() {
        (Arc::clone(field), Arc::new(BinaryViewArray::from_iter_values(values)))
    } else {
        (
            Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::FixedSizeBinary(hasher.len_excluding_key() as i32))
                    .with_nullable(false),
            ),
            Arc::new(FixedSizeBinaryArray::try_from_iter(values).unwrap()),
        )
    }
}

fn part<'a>(key: &'a [u8], info: &StorageInfo<'_, u32>, registry: &PortableRegistry) -> &'a [u8] {
    let mut input = key;
    let parsed =
        frame_decode::storage::decode_storage_key_with_info(&mut input, info, registry).unwrap();
    assert_eq!(input, <&[u8]>::default());
    let part = parsed.parts().next().unwrap();
    match part.value() {
        Some(value) => {
            let encoded = &key[value.range()];
            let width = part.hasher().len_excluding_key();
            assert_eq!(&hash(part.hasher(), encoded)[..width], &key[part.hash_range()]);
            let mut input = encoded;
            let length = Compact::<u32>::decode(&mut input).unwrap().0;
            assert_eq!(input.len(), length as usize);
            input
        }
        None => &key[part.hash_range()],
    }
}

fn suffix(hasher: StorageHasher, value: &[u8]) -> Vec<u8> {
    let width = hasher.len_excluding_key();
    let mut suffix = vec![0; width];
    value.encode_to(&mut suffix);
    let digest = hash(hasher, &suffix[width..]);
    suffix[..width].copy_from_slice(&digest[..width]);
    suffix
}

fn hash(hasher: StorageHasher, bytes: &[u8]) -> [u8; 32] {
    let mut digest = [0; 32];
    match hasher {
        StorageHasher::Identity => {}
        StorageHasher::Twox64Concat => {
            digest[..8].copy_from_slice(&sp_crypto_hashing::twox_64(bytes))
        }
        StorageHasher::Blake2_128Concat | StorageHasher::Blake2_128 => {
            digest[..16].copy_from_slice(&sp_crypto_hashing::blake2_128(bytes));
        }
        StorageHasher::Twox128 => digest[..16].copy_from_slice(&sp_crypto_hashing::twox_128(bytes)),
        StorageHasher::Blake2_256 => digest.copy_from_slice(&sp_crypto_hashing::blake2_256(bytes)),
        StorageHasher::Twox256 => digest.copy_from_slice(&sp_crypto_hashing::twox_256(bytes)),
    }
    digest
}
