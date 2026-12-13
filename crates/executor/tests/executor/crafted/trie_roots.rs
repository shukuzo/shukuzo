//! Versioned trie-root hosts over keyed and ordered values.

use parity_scale_codec::Encode as _;
use sp_core::storage::StateVersion;
use sp_core::traits::CallContext;
use sp_core::{Blake2Hasher, H256, Hasher, KeccakHasher};
use sp_trie::{LayoutV0, LayoutV1, TrieConfiguration as _};

use crate::crafted::Pair;

#[test]
fn trie_root_hosts_answer_as_the_sdk() {
    let mut imports = String::new();
    let mut exports = String::new();
    for algorithm in ["blake2_256", "keccak_256"] {
        for kind in ["root", "ordered_root"] {
            for version in [1, 2] {
                let version_parameter = if version == 1 { "" } else { " i32" };
                imports.push_str(&format!(
                    r#"(import "env" "ext_trie_{algorithm}_{kind}_version_{version}"
                        (func ${algorithm}_{kind}_{version} (param i64{version_parameter}) (result i32)))"#
                ));
            }
            for (host_version, state_version) in [(1, 0), (2, 0), (2, 1)] {
                let version_argument = if host_version == 1 {
                    String::new()
                } else {
                    format!("(i32.const {state_version})")
                };
                exports.push_str(&format!(
                    r#"(func (export "{algorithm}_{kind}_{host_version}_{state_version}")
                        (param $input i32) (param $length i32) (result i64)
                        (i64.or (i64.const 137438953472)
                            (i64.extend_i32_u (call ${algorithm}_{kind}_{host_version}
                                (i64.or (i64.extend_i32_u (local.get $input))
                                    (i64.shl (i64.extend_i32_u (local.get $length)) (i64.const 32)))
                                {version_argument}))))"#
                ));
            }
        }
    }
    let wasm =
        crate::wasm::runtime(&[&imports, crate::wasm::MEMORY, crate::wasm::HEAP_BASE, &exports]);
    let pair = Pair::new();
    roots::<Blake2Hasher>(&pair, &wasm, "blake2_256");
    roots::<KeccakHasher>(&pair, &wasm, "keccak_256");
}

fn roots<H: Hasher<Out = H256>>(pair: &Pair, wasm: &[u8], algorithm: &str) {
    for count in [0, 1, 16, 256] {
        for bytes in [0, 32, 4096] {
            if count == 0 && bytes != 32 {
                continue;
            }
            let values: Vec<_> = (0..count).map(|index| vec![index as u8 ^ 0x5A; bytes]).collect();
            let mut rows: Vec<_> = values
                .iter()
                .enumerate()
                .map(|(index, value)| ((index as u32).to_le_bytes().to_vec(), value.clone()))
                .collect();
            rows.reverse();
            for ordered in [false, true] {
                let input = if ordered { values.encode() } else { rows.encode() };
                let kind = if ordered { "ordered_root" } else { "root" };
                for (host_version, version) in
                    [(1, StateVersion::V0), (2, StateVersion::V0), (2, StateVersion::V1)]
                {
                    let method = format!("{algorithm}_{kind}_{host_version}_{}", version as u8);
                    let expected = match (ordered, version) {
                        (false, StateVersion::V0) => {
                            LayoutV0::<H>::trie_root(rows.iter().map(|(key, value)| (key, value)))
                        }
                        (false, StateVersion::V1) => {
                            LayoutV1::<H>::trie_root(rows.iter().map(|(key, value)| (key, value)))
                        }
                        (true, StateVersion::V0) => LayoutV0::<H>::ordered_trie_root(values.iter()),
                        (true, StateVersion::V1) => LayoutV1::<H>::ordered_trie_root(values.iter()),
                    }
                    .as_bytes()
                    .to_vec();
                    let [sdk, ours] = pair.call(wasm, None, CallContext::Offchain, &method, &input);
                    assert_eq!(
                        sdk.expect("SDK trie root"),
                        expected,
                        "{method}, {count} rows of {bytes} bytes"
                    );
                    assert_eq!(
                        ours.expect("executor trie root"),
                        expected,
                        "{method}, {count} rows of {bytes} bytes"
                    );
                }
            }
        }
    }
}
