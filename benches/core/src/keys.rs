//! Storage key suffixes decoded into Arrow and rebuilt from it, beside frame-decode, the codec
//! and native hashing on identical keys. A hash alone decodes to its own bytes and is never rebuilt.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, BinaryArray, FixedSizeBinaryArray};
use frame_decode::storage::{StorageHasher, StorageInfo, StorageKeyInfo};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use scale_info::PortableRegistry;
use shukuzo_core::memory::Charge;
use shukuzo_core::storage::{self, KeyBatch};

use crate::support::schema;
use crate::{columns, payload_cases};

pub(crate) fn run() {
    let declared = schema::schema::<Vec<u8>>();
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
            keys: vec![StorageKeyInfo { hasher, key_id: declared.id }].into(),
            value_id: declared.id,
            default_value: None,
            use_old_v9_storage_hashers: false,
        };
        let widths: &[usize] = if hasher.ends_with_key() { &[0, 32, 4096] } else { &[32] };
        for &width in widths {
            let keys: Vec<_> = (0..payload_cases::MAX_ROWS)
                .map(|row| [&prefix[..], &suffix(hasher, &vec![row as u8; width])].concat())
                .collect();
            for count in payload_cases::BATCHES {
                let keys = &keys[..count];
                let suffixes: Vec<_> = keys.iter().map(|key| &key[prefix.len()..]).collect();
                let decode = || {
                    KeyBatch::try_new(&programs, &[hasher], &suffixes, &mut Charge::default())
                        .unwrap()
                };
                let library = || library(keys, &info, declared.registry());
                let batch = decode();
                let (_, column) = batch.columns().next().unwrap();
                let name = format!("{count} storage keys of {width} bytes with {hasher:?}");
                assert_eq!(column.as_ref(), library().as_ref(), "{name}");
                let iterations = columns::iterations(count);
                shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, decode);
                shukuzo_test_utils::bench::bench(
                    &format!("parse {name} with frame-decode and Arrow"),
                    iterations,
                    library,
                );
                if !hasher.ends_with_key() {
                    continue;
                }

                let encode = || {
                    (0..count)
                        .map(|row| {
                            let encoded = declared.encode(column.as_ref(), row).unwrap().unwrap();
                            let mut output =
                                Vec::with_capacity(hasher.len_excluding_key() + encoded.len());
                            storage::append_reversible_key(hasher, &encoded, &mut output).unwrap();
                            output
                        })
                        .collect::<Vec<_>>()
                };
                let hash = || {
                    let values = column.as_binary::<i32>();
                    (0..count).map(|row| suffix(hasher, values.value(row))).collect::<Vec<_>>()
                };
                assert_eq!(encode(), suffixes, "{name}");
                assert_eq!(hash(), suffixes, "{name}");
                shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, encode);
                shukuzo_test_utils::bench::bench(
                    &format!("encode {name} with the codec and hashing"),
                    iterations,
                    hash,
                );
            }
        }
    }
}

fn library(keys: &[Vec<u8>], info: &StorageInfo<'_, u32>, registry: &PortableRegistry) -> ArrayRef {
    let values = keys.iter().map(|key| part(key, info, registry));
    if info.keys[0].hasher.ends_with_key() {
        Arc::new(BinaryArray::from_iter_values(values))
    } else {
        Arc::new(FixedSizeBinaryArray::try_from_iter(values).unwrap())
    }
}

fn part<'a>(key: &'a [u8], info: &StorageInfo<'_, u32>, registry: &PortableRegistry) -> &'a [u8] {
    let mut input = key;
    let parsed =
        frame_decode::storage::decode_storage_key_with_info(&mut input, info, registry).unwrap();
    let part = parsed.parts().next().unwrap();
    match part.value() {
        Some(value) => {
            let encoded = &key[value.range()];
            let mut input = encoded;
            let _ = Compact::<u32>::decode(&mut input).unwrap();
            input
        }
        None => &key[part.hash_range()],
    }
}

/// What follows the prefix in the key of `value`.
fn suffix(hasher: StorageHasher, value: &[u8]) -> Vec<u8> {
    let width = hasher.len_excluding_key();
    let mut suffix = vec![0; width];
    value.encode_to(&mut suffix);
    let digest = hash(hasher, &suffix[width..]);
    suffix[..width].copy_from_slice(&digest[..width]);
    if !hasher.ends_with_key() {
        suffix.truncate(width);
    }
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
