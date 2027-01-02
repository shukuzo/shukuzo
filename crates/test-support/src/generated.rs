//! The generated chain: runtimes with fixed SCALE API results, whose genesis
//! holds only that runtime, and whose Aura, BABE and GRANDPA authority is the one from `SEED`.

use parity_scale_codec::Encode as _;
use shukuzo_core::block::{Block, Header};
use sp_consensus_babe::{AllowedSlots, BabeConfiguration};
use sp_core::{H256, Pair as _};
use sp_inherents::CheckInherentsResult;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{StateVersion, well_known_keys};

use crate::{history, runtime, spec};

pub mod development;

/// The generated block replays writes and checks the SDK-encoded header's root.
pub fn replaying(changes: &[runtime::Changes], version: StateVersion, number: u32) -> Vec<u8> {
    runtime::build(
        &[
            (
                "Core_version",
                runtime::version("historical", 1, version as u8, &[("Core", 4), ("Metadata", 1)])
                    .encode(),
            ),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ],
        runtime::Write::Changes(changes),
        Some((version, number)),
        None,
        None,
    )
}

pub const SEED: [u8; 32] = [2; 32];

static GENERATED_CODE: std::sync::LazyLock<Vec<u8>> =
    std::sync::LazyLock::new(|| runtime::module(&exports("generated", 1)));

/// A runtime of the generated chain: `Core_execute_block` changes no state, and the consensus
/// APIs name the one authority from `SEED`.
pub fn code() -> Vec<u8> {
    GENERATED_CODE.clone()
}

/// A generated runtime whose first slot is authored with the tagged Aura key `authority`.
pub fn post_quantum_aura(authority: Vec<u8>) -> Vec<u8> {
    let mut exports = exports("generated", 1);
    let mut version = version("generated", 1);
    version.apis.to_mut().push((sp_crypto_hashing::blake2_64(b"PqConsensusApi"), 3));
    exports[0].1 = version.encode();
    exports.extend([
        ("PqConsensusApi_pq_aura_from_slot", Some(1_u64).encode()),
        ("PqConsensusApi_pending_aura_authorities", None::<(u64, Vec<Vec<u8>>)>.encode()),
        ("PqConsensusApi_aura_authorities", vec![authority].encode()),
    ]);
    runtime::module(&exports)
}

/// The generated consensus APIs, an account nonce and transaction validity selected by nonce.
pub fn transactions(
    account: sp_core::crypto::AccountId32,
    sequence: u32,
    offset: usize,
) -> Vec<u8> {
    let mut exports = exports("generated", 1);
    let mut version = version("generated", 1);
    version.apis.to_mut().extend([
        (sp_crypto_hashing::blake2_64(b"AccountNonceApi"), 1),
        (sp_crypto_hashing::blake2_64(b"TaggedTransactionQueue"), 3),
    ]);
    exports[0].1 = version.encode();
    exports.extend([
        ("AccountNonceApi_account_nonce", sequence.encode()),
        ("BlockBuilder_apply_extrinsic", sp_runtime::ApplyExtrinsicResult::Ok(Ok(())).encode()),
    ]);
    let results = (sequence..sequence + 4)
        .map(|next| {
            let validity = sp_runtime::transaction_validity::ValidTransaction {
                priority: 1,
                requires: if next == sequence {
                    Vec::new()
                } else {
                    vec![(account.clone(), next - 1).encode()]
                },
                provides: vec![(account.clone(), next).encode()],
                longevity: 64,
                propagate: true,
            };
            (
                u8::try_from(next).unwrap(),
                sp_runtime::transaction_validity::TransactionValidity::Ok(validity).encode(),
            )
        })
        .collect::<Vec<_>>();
    runtime::selecting(&exports, "TaggedTransactionQueue_validate_transaction", offset, &results)
}

/// The generated consensus APIs and declared runtime calls checking their complete input.
pub fn runtime_calls(apis: &[(&str, u32)], calls: &[(&str, Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut exports = exports("generated", 1);
    let mut version = version("generated", 1);
    let declared = apis
        .iter()
        .map(|(name, version)| (sp_crypto_hashing::blake2_64(name.as_bytes()), *version));
    version.apis.to_mut().extend(declared);
    exports.push((
        "Core_initialize_block",
        sp_runtime::ExtrinsicInclusionMode::AllExtrinsics.encode(),
    ));
    exports[0].1 = version.encode();
    runtime::checking(&exports, calls)
}

/// The generated consensus APIs with `execute_block` copying a stored four-byte input.
pub fn copying(input: &[u8], output: &[u8]) -> Vec<u8> {
    runtime::copying(&exports("generated", 1), input, output)
}

/// The first code installs the second, and the second writes the marker. Both keep exactly
/// the generated chain's consensus/runtime API exports; only `execute_block` changes storage.
pub fn upgrading(marker: &[u8], value: &[u8]) -> [Vec<u8>; 2] {
    let next = runtime::writing(&exports("generated", 2), marker, value);
    let first = runtime::writing(&exports("generated", 1), well_known_keys::CODE, &next);
    [first, next]
}

/// An Aura runtime whose `BabeApi_configuration` answers as Subtensor's runtime does before it
/// authors BABE blocks: zero slot duration, zero epoch length and no authorities.
/// `Core_execute_block` installs `next` as the chain's code.
pub fn before_babe(next: &[u8]) -> Vec<u8> {
    let mut exports = exports("generated", 1);
    for (method, result) in &mut exports {
        if *method == "BabeApi_configuration" {
            let epoch = sp_consensus_babe::BabeEpochConfiguration::default();
            *result = BabeConfiguration {
                slot_duration: 0,
                epoch_length: 0,
                c: epoch.c,
                authorities: Vec::new(),
                randomness: [0; 32],
                allowed_slots: epoch.allowed_slots,
            }
            .encode();
        }
    }
    runtime::writing(&exports, well_known_keys::CODE, next)
}

/// The generated consensus APIs with a counted Aura response and an optional `execute_block` write.
pub fn aura_counting(
    spec_version: u32,
    duration: u64,
    target: &str,
    write: Option<(&[u8], &[u8])>,
) -> Vec<u8> {
    aura_facts(
        ("generated", spec_version),
        Some(duration.encode()),
        runtime::empty_metadata(),
        target,
        write,
    )
}

/// Distinct runtime facts for SDK selection and persistence comparisons.
pub fn aura_facts(
    (name, spec_version): (&'static str, u32),
    duration: Option<Vec<u8>>,
    metadata: frame_metadata::RuntimeMetadataPrefixed,
    target: &str,
    write: Option<(&[u8], &[u8])>,
) -> Vec<u8> {
    let mut exports = exports(name, spec_version);
    exports.retain(|(method, _)| *method != "AuraApi_slot_duration");
    exports.extend(duration.map(|bytes| ("AuraApi_slot_duration", bytes)));
    for (method, result) in &mut exports {
        if *method == "Metadata_metadata" {
            *result = metadata.encode().encode();
        }
    }
    runtime::counting(&exports, write, "AuraApi_slot_duration", target)
}

/// The generated consensus APIs at `spec_version` with `execute_block` writing every `writes` value,
/// carrying the version sections an SDK-built runtime embeds
/// (`substrate/client/executor/src/wasm_runtime.rs:355-382`), so reading its version prepares no
/// runtime instance.
pub fn versioned(spec_version: u32, writes: &[(&[u8], &[u8])]) -> Vec<u8> {
    let writes =
        [(None, writes.iter().map(|(key, value)| (key.to_vec(), Some(value.to_vec()))).collect())];
    writing(spec_version, &writes)
}

fn version(name: &'static str, spec_version: u32) -> sp_version::RuntimeVersion {
    runtime::version(
        name,
        spec_version,
        1,
        &[
            ("Core", 5),
            ("Metadata", 1),
            ("BlockBuilder", 6),
            ("AuraApi", 1),
            ("BabeApi", 2),
            ("GrandpaApi", 3),
        ],
    )
}

fn exports(name: &'static str, spec_version: u32) -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("Core_version", version(name, spec_version).encode()),
        ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ("Core_execute_block", Vec::new()),
        ("BlockBuilder_check_inherents", CheckInherentsResult::new().encode()),
        ("AuraApi_slot_duration", sp_consensus_aura::SlotDuration::from_millis(6000).encode()),
        (
            "AuraApi_authorities",
            vec![sp_consensus_aura::sr25519::AuthorityPair::from_seed(&SEED).public()].encode(),
        ),
        (
            "BabeApi_configuration",
            BabeConfiguration {
                slot_duration: 6000,
                epoch_length: 10,
                c: (1, 4),
                authorities: vec![(sp_consensus_babe::AuthorityPair::from_seed(&SEED).public(), 1)],
                randomness: [0; 32],
                allowed_slots: AllowedSlots::PrimaryAndSecondaryPlainSlots,
            }
            .encode(),
        ),
        ("BabeApi_current_epoch", epoch(0, 3).encode()),
        ("BabeApi_next_epoch", epoch(1, 13).encode()),
        (
            "GrandpaApi_grandpa_authorities",
            vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&SEED).public(), 1_u64)].encode(),
        ),
    ]
}

/// BABE's epoch `index` from slot `start`, ten slots long, with the one authority from `SEED`.
pub fn epoch(index: u64, start: u64) -> sp_consensus_babe::Epoch {
    sp_consensus_babe::Epoch {
        epoch_index: index,
        start_slot: start.into(),
        duration: 10,
        authorities: vec![(sp_consensus_babe::AuthorityPair::from_seed(&SEED).public(), 1)],
        randomness: [0; 32],
        config: sp_consensus_babe::BabeEpochConfiguration {
            c: (1, 4),
            allowed_slots: AllowedSlots::PrimaryAndSecondaryPlainSlots,
        },
    }
}

/// The genesis header, whose state holds only `code()`.
pub fn genesis() -> Header {
    genesis_holding(&code())
}

/// The genesis header, whose state holds only `code`.
pub fn genesis_holding(code: &[u8]) -> Header {
    history::header(
        0,
        H256::zero(),
        BlakeTwo256::trie_root(
            vec![(well_known_keys::CODE.to_vec(), code.to_vec())],
            StateVersion::V1,
        ),
    )
}

/// The chain input: its genesis holds `code()`, and the GRANDPA authority from `SEED` finalizes
/// it from each hard fork of `forks`, set 0 throughout.
pub fn document(forks: &[(H256, u32)]) -> Vec<u8> {
    document_holding(&code(), forks)
}

/// [`document`] with a genesis that holds `code`.
pub fn document_holding(code: &[u8], forks: &[(H256, u32)]) -> Vec<u8> {
    let authorities: sp_consensus_grandpa::AuthorityList =
        vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&SEED).public().into(), 1)];
    let forks: Vec<_> = forks
        .iter()
        .map(|block| {
            let mut fork = spec::fork(0, *block);
            fork.authorities = authorities.clone();
            fork
        })
        .collect();
    serde_json::to_vec(&spec::document(
        "generated",
        [(well_known_keys::CODE.to_vec(), code.to_vec())],
        &forks,
    ))
    .unwrap()
}

/// Hard forks and each header's signed justification, with one generated authority and a new set
/// per header.
pub fn finality(
    headers: &[&Header],
) -> (
    Vec<sc_consensus_grandpa::AuthoritySetHardFork<Block>>,
    Vec<sp_consensus_grandpa::GrandpaJustification<Header>>,
) {
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&SEED);
    let forks = headers
        .iter()
        .enumerate()
        .map(|(index, header)| {
            let mut fork = spec::fork(index as u64, (header.hash(), header.number));
            fork.authorities = vec![(signer.public().into(), 1)];
            fork
        })
        .collect();
    let justifications = headers
        .iter()
        .enumerate()
        .map(|(index, header)| {
            crate::justification::justification(
                header,
                core::slice::from_ref(&signer),
                1,
                index as u64,
            )
        })
        .collect();
    (forks, justifications)
}

/// The flat SDK rows as `Row` rows of the store crate `$store`, with the hashed flags written by the
/// selected layout.
#[macro_export]
macro_rules! rows {
    ($store:ident, $sdk:expr, $children:expr, $version:expr) => {{
        let mut rows = Vec::new();
        for child in std::iter::once(None).chain($children.iter().cloned().map(Some)) {
            let mut args = sp_state_machine::IterArgs::default();
            args.child_info = child.clone();
            for pair in sp_state_machine::Backend::pairs($sdk, args).unwrap() {
                let (key, value) = pair.unwrap();
                let hashed = $version
                    .state_value_threshold()
                    .is_some_and(|threshold| value.len() >= threshold as usize);
                let value = shukuzo_core::merkle::StorageBytes { hashed, bytes: value };
                rows.push(Ok($store::Row { child: child.clone(), key, value }));
            }
        }
        rows
    }};
}

/// The SDK state's main pairs and children, ready for state import.
#[macro_export]
macro_rules! storage {
    ($sdk:expr, $children:expr) => {{
        $crate::generated::storage(
            sp_state_machine::Backend::pairs($sdk, Default::default())
                .unwrap()
                .map(Result::unwrap)
                .filter(|(key, _)| !sp_storage::well_known_keys::is_child_storage_key(key)),
            $children.iter().map(|child| {
                let mut args = sp_state_machine::IterArgs::default();
                args.child_info = Some(child.clone());
                (
                    child.clone(),
                    sp_state_machine::Backend::pairs($sdk, args).unwrap().map(Result::unwrap),
                )
            }),
        )
    }};
}

/// Storage from main pairs and child-trie pairs, preserving their native SDK owners.
pub fn storage(
    top: impl IntoIterator<Item = (Vec<u8>, Vec<u8>)>,
    children: impl IntoIterator<
        Item = (sp_storage::ChildInfo, impl IntoIterator<Item = (Vec<u8>, Vec<u8>)>),
    >,
) -> sp_storage::Storage {
    sp_storage::Storage {
        top: top.into_iter().collect(),
        children_default: children
            .into_iter()
            .map(|(child_info, data)| {
                (
                    child_info.storage_key().to_vec(),
                    sp_storage::StorageChild { child_info, data: data.into_iter().collect() },
                )
            })
            .collect(),
    }
}

/// Bootstraps and closes the first authenticated header, then commits its following transitions,
/// each materialized over its parent by `$materialize`.
#[macro_export]
macro_rules! commit_history {
    ($crate_path:ident, $store:expr, $headers:expr, $justifications:expr, $rows:expr, $transitions:expr, $materialize:expr) => {{
        let headers = $headers;
        let justifications = $justifications;
        let finalized = $store
            .authority_set()
            .advance(
                std::slice::from_ref(headers[0]),
                Some(&parity_scale_codec::Encode::encode(&justifications[0])),
            )
            .unwrap()
            .unwrap();
        if headers[0].number > 0 {
            let justification: &sp_consensus_grandpa::GrandpaJustification<
                shukuzo_core::block::Header,
            > = core::borrow::Borrow::borrow(&justifications[0]);
            $store
                .warp(&[$crate_path::finality::WarpSyncFragment {
                    header: headers[0].clone(),
                    justification: justification.clone(),
                }])
                .unwrap();
        }
        $store.bootstrap($rows.into_iter(), finalized.header(), None).unwrap();
        $store.close_all().unwrap();
        for ((header, justification), changes) in
            headers[1..].iter().zip(&justifications[1..]).zip($transitions)
        {
            let justification = parity_scale_codec::Encode::encode(justification);
            let (mut main, mut children) = (Vec::new(), Vec::new());
            for (child, changes) in changes {
                match child {
                    None => main.extend(changes),
                    Some(child) => children.push((child.storage_key().to_vec(), changes)),
                }
            }
            let state = $store.state().unwrap();
            let block = ($materialize)(&state, (*header).clone(), main, children).unwrap();
            $store.commit(block, $crate::history::empty_body(), Some(&justification)).unwrap();
        }
    }};
}

/// The generated consensus APIs and embedded version, with `execute_block` applying main and child changes.
pub fn writing(spec_version: u32, changes: &[runtime::Changes]) -> Vec<u8> {
    runtime::embedded(
        runtime::build(
            &exports("generated", spec_version),
            runtime::Write::Changes(changes),
            None,
            None,
            None,
        ),
        &version("generated", spec_version),
    )
}

/// The generated consensus APIs and a storage-read export; `execute_block` applies `changes`.
pub fn reading(spec_version: u32, method: &str, changes: &[runtime::Changes]) -> Vec<u8> {
    runtime::build(
        &exports("generated", spec_version),
        runtime::Write::Changes(changes),
        None,
        None,
        Some(method),
    )
}

/// The generated consensus APIs and an export that always executes `unreachable`.
pub fn trapping_call(method: &str) -> Vec<u8> {
    runtime::selecting(&exports("generated", 1), method, 0, &[])
}
