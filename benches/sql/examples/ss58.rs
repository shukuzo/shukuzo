//! Compares the SDK and core encoders on a complete, frozen account-key export.

use std::io::Read as _;

use arrow::array::StringBuilder;
use hex::FromHex as _;
use shukuzo_core::ss58::{self, Format};
use shukuzo_test_utils::bench::{self, Scope};
use sp_core::crypto::{AccountId32, Ss58Codec as _};

#[path = "../../allocator.rs"]
mod allocator;

const FORMATS: [u16; 5] = [42, 0, 63, 64, 16383];

fn main() {
    #[expect(clippy::disallowed_methods, reason = "main reads the path of the account export")]
    let path = std::env::args_os().nth(1).expect("supply the account CSV path");
    let mut file = std::fs::File::open(path).unwrap();
    let mut csv = vec![0; usize::try_from(file.metadata().unwrap().len()).unwrap()];
    file.read_exact(&mut csv).unwrap();
    let mut lines = str::from_utf8(&csv).unwrap().lines();
    assert_eq!(lines.next(), Some("\"k\""));
    let mut keys = Vec::new();
    for line in lines {
        let key = line.strip_prefix('"').unwrap().strip_suffix('"').unwrap();
        keys.push(<[u8; 32]>::from_hex(key).unwrap());
    }
    let count = keys.len();
    assert_ne!(count, 0);
    keys.sort_unstable();
    assert!(keys.array_windows().all(|[left, right]| left != right));
    println!("csv sha256 {}", hex::encode(sp_crypto_hashing::sha2_256(&csv)));
    println!("keys sha256 {}", hex::encode(sp_crypto_hashing::sha2_256(keys.as_flattened())));
    drop(csv);

    let mut leading = [255; 32];
    leading[..5].fill(0);
    let additional = [[0; 32], leading];
    for number in FORMATS {
        let format = Format::bind(number).unwrap();
        for key in keys.iter().chain(&additional) {
            let expected = AccountId32::new(*key).to_ss58check_with_version(number.into());
            let mut output = [0; ss58::MAX_TEXT];
            let encoded = format.encode(key, &mut output);
            assert_eq!(encoded, expected);
            assert_eq!(format.decode(encoded), Ok(*key));
        }
        println!("format {number}: {count} keys and {} leading-zero cases agree", additional.len());
    }

    bench::subject("ss58", Scope::Direct, || {
        for number in FORMATS {
            let format = Format::bind(number).unwrap();
            let version = number.into();
            bench::bench(&format!("SDK {number}"), 1, || {
                let mut output = StringBuilder::with_capacity(count, count * ss58::MAX_TEXT);
                for key in &keys {
                    output.append_value(AccountId32::new(*key).to_ss58check_with_version(version));
                }
                output.finish()
            });
            bench::bench(&format!("core {number}"), 1, || {
                let mut output = StringBuilder::with_capacity(count, count * ss58::MAX_TEXT);
                for key in &keys {
                    output.append_value(format.encode(key, &mut [0; ss58::MAX_TEXT]));
                }
                output.finish()
            });
        }
    });
}
