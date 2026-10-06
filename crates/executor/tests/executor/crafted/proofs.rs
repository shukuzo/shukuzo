//! Versioned trie-proof hosts accept valid proofs and refuse invalid ones.

use super::Pair;
use crate::wasm::{HEAP_BASE, MEMORY, runtime};
use parity_scale_codec::Encode as _;
use sp_core::storage::StateVersion;
use sp_core::traits::CallContext;
use sp_core::{Blake2Hasher, H256, Hasher, KeccakHasher};
use sp_trie::{
    LayoutV0, LayoutV1, MemoryDB, TrieConfiguration, TrieDBMutBuilder, TrieMut as _,
    generate_trie_proof,
};

#[test]
fn trie_proof_hosts_answer_as_the_sdk() {
    let mut imports = String::new();
    let mut exports = String::new();
    for algorithm in ["blake2_256", "keccak_256"] {
        for version in [1, 2] {
            let parameter = if version == 1 { "" } else { " i32" };
            imports.push_str(&format!(
                r#"(import "env" "ext_trie_{algorithm}_verify_proof_version_{version}"
                (func ${algorithm}_{version} (param i32 i64 i64 i64{parameter}) (result i32)))"#
            ));
        }
        for (host_version, state_version) in [(1, 0), (2, 0), (2, 1)] {
            let version_argument = if host_version == 1 {
                String::new()
            } else {
                format!("(i32.const {state_version})")
            };
            exports.push_str(&format!(r#"(func (export "{algorithm}_{host_version}_{state_version}")
                (param $input i32) (param i32) (result i64)
                (local $proof i32) (local $key i32) (local $value i32)
                (local.set $proof (i32.add (local.get $input) (i32.const 44)))
                (local.set $key (i32.add (local.get $proof) (i32.load offset=32 (local.get $input))))
                (local.set $value (i32.add (local.get $key) (i32.load offset=36 (local.get $input))))
                (i32.store (i32.const 0) (call ${algorithm}_{host_version}
                    (local.get $input)
                    (call $span (local.get $proof) (i32.load offset=32 (local.get $input)))
                    (call $span (local.get $key) (i32.load offset=36 (local.get $input)))
                    (call $span (local.get $value) (i32.load offset=40 (local.get $input)))
                    {version_argument}))
                (i64.const 17179869184))"#));
        }
    }
    let wasm = runtime(&[
        &imports,
        MEMORY,
        HEAP_BASE,
        "(func $span (param $pointer i32) (param $length i32) (result i64)
                (i64.or (i64.extend_i32_u (local.get $pointer))
                    (i64.shl (i64.extend_i32_u (local.get $length)) (i64.const 32))))",
        &exports,
    ]);
    let pair = Pair::new();
    proofs::<Blake2Hasher>(&pair, &wasm, "blake2_256");
    proofs::<KeccakHasher>(&pair, &wasm, "keccak_256");
}

fn proofs<H: Hasher<Out = H256>>(pair: &Pair, wasm: &[u8], algorithm: &str) {
    for count in [1, 16, 256] {
        for bytes in [0, 32, 4096] {
            let rows: Vec<_> = (0..count)
                .map(|index| {
                    ((index as u32).to_be_bytes().to_vec(), vec![index as u8 ^ 0x5A; bytes])
                })
                .collect();
            let (key, value) = &rows[count / 2];
            for (host_version, version) in
                [(1, StateVersion::V0), (2, StateVersion::V0), (2, StateVersion::V1)]
            {
                let (root, nodes) = match version {
                    StateVersion::V0 => proof::<H, LayoutV0<H>>(&rows, key),
                    StateVersion::V1 => proof::<H, LayoutV1<H>>(&rows, key),
                };
                let method = format!("{algorithm}_{host_version}_{}", version as u8);
                for case in ["valid", "wrong value", "wrong root", "truncated"] {
                    let mut root = root;
                    let mut nodes = nodes.clone();
                    let mut value = value.clone();
                    match case {
                        "valid" => {}
                        "wrong value" => value.push(0xA5),
                        "wrong root" => root.as_bytes_mut()[0] ^= 1,
                        "truncated" => {
                            let _ = nodes.pop().expect("a nonempty trie proof");
                        }
                        _ => unreachable!("four proof outcomes"),
                    }
                    let encoded = nodes.encode();
                    let mut input = root.as_bytes().to_vec();
                    for length in [encoded.len(), key.len(), value.len()] {
                        input.extend_from_slice(&(length as u32).to_le_bytes());
                    }
                    input.extend_from_slice(&encoded);
                    input.extend_from_slice(key);
                    input.extend_from_slice(&value);
                    let expected = u32::from(case == "valid").to_le_bytes().to_vec();
                    let [sdk, ours] = pair.call(wasm, None, CallContext::Offchain, &method, &input);
                    assert_eq!(
                        sdk.expect("SDK proof answer"),
                        expected,
                        "{method}, {case}, {count} rows of {bytes} bytes"
                    );
                    assert_eq!(
                        ours.expect("executor proof answer"),
                        expected,
                        "{method}, {case}, {count} rows of {bytes} bytes"
                    );
                }
            }
        }
    }
}

fn proof<H: Hasher<Out = H256>, L: TrieConfiguration<Hash = H>>(
    rows: &[(Vec<u8>, Vec<u8>)],
    key: &[u8],
) -> (H256, Vec<Vec<u8>>) {
    let mut db = MemoryDB::<H>::default();
    let mut root = H256::default();
    {
        let mut trie = TrieDBMutBuilder::<L>::new(&mut db, &mut root).build();
        for (key, value) in rows {
            let _ = trie.insert(key, value).unwrap();
        }
    }
    let nodes = generate_trie_proof::<L, _, _, _>(&db, root, &[key]).unwrap();
    (root, nodes)
}
