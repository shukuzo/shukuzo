use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, StructArray};
use arrow::datatypes::{DataType, UInt32Type};
use frame_metadata::RuntimeMetadata;
use frame_metadata::v14::StorageEntryType;
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _};
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_core::extrinsic::table::Payload;
use shukuzo_store::chain::Request;
use shukuzo_test_support::raw_signer;
use sp_consensus_grandpa::LegacyAuthorityList;
use sp_core::crypto::{AccountId32, Ss58Codec as _};
use sp_runtime::generic::DigestItem;
use sp_runtime::traits::Header as _;

#[test]
fn finney_vectors_fold() {
    let mut inputs = BTreeMap::new();
    let mut read = |path: &str| {
        let bytes = shukuzo_test_utils::vectors::protected(path);
        let _ = inputs.insert(path.to_owned(), sp_crypto_hashing::sha2_256(&bytes));
        serde_json::from_slice::<Value>(&bytes).unwrap()
    };
    let provenance = read("chain/finney/provenance.json");
    let source = read("chain/finney/source.json");
    let expected = read("chain/finney/checkpoint.json");
    let manifest = read("finality/finney/provenance.json");
    let checkpoint = &source["grandpaWarpSyncCheckpoint"];
    let decode = |field: &str| {
        hex::decode(checkpoint[field].as_str().unwrap().strip_prefix("0x").unwrap()).unwrap()
    };
    let header = Header::decode_all(&mut decode("finalizedBlockHeader").as_slice()).unwrap();
    assert_eq!(header.number, expected["number"].as_u64().unwrap() as u32);
    assert_eq!(hex::encode(header.hash()), expected["hash"].as_str().unwrap());
    let (signing_set, signing_authorities) =
        <(u64, LegacyAuthorityList)>::decode_all(&mut decode("grandpaAuthoritySet").as_slice())
            .unwrap();
    assert_eq!(signing_set, expected["signing_set_id"].as_u64().unwrap());
    let mut document = source.clone();
    document["shukuzo"] = json!({"hardForks": []});
    let (chain, _) = Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(4096),
        None,
    )
    .unwrap();
    let [fork] = chain.extension().hard_forks() else {
        panic!("one hard fork");
    };
    assert_eq!(fork.set_id, signing_set);
    assert_eq!(fork.block, (header.hash(), header.number));
    assert_eq!(sp_consensus_grandpa::legacy_authority_list(&fork.authorities), signing_authorities);
    assert_eq!(fork.last_finalized, None);
    let mut headers = BTreeMap::new();
    let mut proofs = BTreeMap::<_, Vec<_>>::new();
    for file in [
        "finality-initial.json",
        "finality-8868352.json",
        "finality-8870400-8870401.json",
        "finality-8872448.json",
        "finality-headers-8867449-8868352.json",
        "finality-headers-8868353-8870401.json",
        "finality-headers-8868381-8870400.json",
        "finality-headers-8870401-8872448.json",
    ] {
        let recording = read(&format!("finality/finney/{file}"));
        for node in recording["nodes"].as_array().unwrap() {
            for record in node["records"].as_array().unwrap() {
                let result = &record["response"]["result"];
                if result.is_null() {
                    continue;
                }
                let value = match record["request"]["method"].as_str().unwrap() {
                    "chain_getHeader" => result,
                    "chain_getBlock" => &result["block"]["header"],
                    _ => continue,
                };
                let captured: Header = serde_json::from_value(value.clone()).unwrap();
                if !(header.number + 1..=8_872_448).contains(&captured.number) {
                    continue;
                }
                assert_eq!(
                    format!("{:#x}", captured.hash()),
                    record["request"]["params"][0].as_str().unwrap()
                );
                if let Some(previous) = headers.insert(captured.number, captured.clone()) {
                    assert_eq!(previous, captured);
                }
                if let Some(justifications) = result["justifications"].as_array() {
                    for justification in justifications {
                        let id: [u8; 4] = serde_json::from_value(justification[0].clone()).unwrap();
                        if id == sp_consensus_grandpa::GRANDPA_ENGINE_ID {
                            let bytes: Vec<u8> =
                                serde_json::from_value(justification[1].clone()).unwrap();
                            proofs.entry(captured.number).or_default().push(bytes);
                        }
                    }
                }
            }
        }
    }
    assert_eq!(headers.len(), 5_000);

    let directory = shukuzo_test_utils::directory::scratch();
    let store = shukuzo_store::Store::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 8 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let mut state = store.authority_set();
    assert_eq!(state.set_id(), signing_set);
    let _ = state.advance(core::slice::from_ref(&header), None).unwrap().unwrap();
    // reason: the checkpoint header schedules the next set with no delay, enacted at its block.
    assert_eq!(state.set_id(), signing_set + 1);
    let mut previous = header.number;
    for target in [8_867_840, 8_868_352, 8_870_400, 8_872_448] {
        let path =
            (previous + 1..=target).map(|number| headers[&number].clone()).collect::<Vec<_>>();
        let alternatives = &proofs[&target];
        assert_eq!(alternatives.len(), 3);
        for proof in alternatives {
            let mut branch = state.clone();
            let finalized = branch.advance(&path, Some(proof)).unwrap().unwrap();
            assert_eq!(finalized.header(), &headers[&target]);
            assert_eq!(branch.set_id(), 6);
        }
        let _ = state.advance(&path, Some(&alternatives[0])).unwrap().unwrap();
        previous = target;
    }
    assert_eq!(
        hex::encode(state.head().unwrap().header().hash()),
        "29897144682e08ec5f577bd4fc92a8b564cad082bc4322d904eb69a0b796d06a"
    );
    for (path, hash) in &inputs {
        if path == "chain/finney/source.json" {
            assert_eq!(hex::encode(hash), provenance["sha256"].as_str().unwrap());
        } else if let Some(file) = path.strip_prefix("finality/finney/")
            && file != "provenance.json"
        {
            assert_eq!(hex::encode(hash), manifest["records"][file]["sha256"].as_str().unwrap());
        }
    }
}

/// The recording of the forward test's Finney inputs, under `vectors/`.
const FORWARD: &str = "finality/finney/finality-forward-5614592-8867349.json";

/// Finney's history below its trusted checkpoint finalizes forward from genesis through the
/// store's own fold, `AuthoritySet::advance`, at set 0 with the voters its chain spec's genesis
/// state holds: the justification at 5,614,592, then the six handoffs Finney's GRANDPA digests
/// schedule, at 5,614,872 and 5,614,891 after the changes 5,614,869 and 5,614,888 signal with delay
/// 3, whose signalling blocks carry no justification, and at 5,615,167, 8,867,015, 8,867,349 and
/// 8,867,448 with delay 0, each verified by the set enacted before it. Without the checkpoint the
/// fold derives set 5 at block 8,867,448 and verifies the checkpoint's own justification by it;
/// with it, as Subtensor's chain spec ships, the fold adopts the checkpoint's set there to the same
/// head and set 6. The four earliest justifications were received over the SDK block protocol.
#[test]
fn finney_finalizes_forward_from_genesis_across_its_set_changes() {
    let manifest: Value = serde_json::from_slice(&shukuzo_test_utils::vectors::protected(
        "finality/finney/provenance.json",
    ))
    .unwrap();
    let bytes = shukuzo_test_utils::vectors::protected(FORWARD);
    assert_eq!(
        hex::encode(sp_crypto_hashing::sha2_256(&bytes)),
        manifest["records"]["finality-forward-5614592-8867349.json"]["sha256"].as_str().unwrap()
    );
    let recording: Value = serde_json::from_slice(&bytes).unwrap();
    let unhex =
        |value: &Value| hex::decode(value.as_str().unwrap().strip_prefix("0x").unwrap()).unwrap();
    let mut headers = BTreeMap::new();
    let mut proofs = BTreeMap::new();
    for (number, stream) in recording["stream"]["justifications"].as_object().unwrap() {
        let _ = proofs.insert(number.parse::<u32>().unwrap(), unhex(&stream["justification"]));
    }
    for record in recording["nodes"][0]["records"].as_array().unwrap() {
        let result = &record["response"]["result"];
        let value = match record["request"]["method"].as_str().unwrap() {
            "chain_getHeader" => result,
            "chain_getBlock" => &result["block"]["header"],
            _ => continue,
        };
        let header: Header = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(
            format!("{:#x}", header.hash()),
            record["request"]["params"][0].as_str().unwrap()
        );
        if let Some(justifications) = result["justifications"].as_array() {
            for justification in justifications {
                let id: [u8; 4] = serde_json::from_value(justification[0].clone()).unwrap();
                if id == sp_consensus_grandpa::GRANDPA_ENGINE_ID
                    && !proofs.contains_key(&header.number)
                {
                    let _ = proofs.insert(
                        header.number,
                        serde_json::from_value(justification[1].clone()).unwrap(),
                    );
                }
            }
        }
        let _ = headers.insert(header.number, header);
    }
    let source: Value =
        serde_json::from_slice(&shukuzo_test_utils::vectors::protected("chain/finney/source.json"))
            .unwrap();
    let checkpoint = shukuzo_test_support::spec::checkpoint(&source);
    let _ = proofs.insert(
        checkpoint.number,
        shukuzo_test_support::justification::recorded(&shukuzo_test_utils::vectors::protected(
            shukuzo_test_support::justification::RECORDING,
        )),
    );
    let _ = headers.insert(checkpoint.number, checkpoint.clone());
    let path = |numbers: core::ops::RangeInclusive<u32>| {
        numbers.map(|number| headers[&number].clone()).collect::<Vec<_>>()
    };
    let steps = [
        (path(5_614_592..=5_614_592), 0),
        (path(5_614_593..=5_614_872), 1),
        (path(5_614_873..=5_614_891), 2),
        (path(5_615_167..=5_615_167), 3),
        (path(8_867_015..=8_867_015), 4),
        (path(8_867_349..=8_867_349), 5),
        (path(8_867_448..=8_867_448), 6),
    ];
    let mut heads = Vec::new();
    for checkpointed in [false, true] {
        let mut document = source.clone();
        if !checkpointed {
            let _ = document.as_object_mut().unwrap().remove("grandpaWarpSyncCheckpoint").unwrap();
        }
        let (chain, _) = Request::try_new(
            &serde_json::to_vec(&document).unwrap(),
            &shukuzo_test_support::runtime::executor(),
            core::num::NonZeroU32::new(4096),
            None,
        )
        .unwrap();
        assert_eq!(chain.first_hard_fork(), (chain.genesis_hash(), 0));
        assert_eq!(chain.extension().hard_forks().len(), 1 + usize::from(checkpointed));
        let directory = shukuzo_test_utils::directory::scratch();
        let store = shukuzo_store::Store::open(
            directory.path(),
            chain,
            None,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::testing::observed,
                budgets: shukuzo_store::Budgets { cache_bytes: 8 << 20 },
            },
            None,
            &crate::RANDOMNESS,
        )
        .unwrap();
        let mut state = store.authority_set();
        let genesis = store.chain().genesis().clone();
        let _ = state.advance(core::slice::from_ref(&genesis), None).unwrap().unwrap();
        assert_eq!(state.set_id(), 0);
        for (headers, set_id) in &steps {
            let target = headers.last().unwrap();
            let finalized = state
                .advance(headers, Some(&proofs[&target.number]))
                .map_err(|error| format!("block {}: {error}", target.number))
                .unwrap()
                .unwrap();
            assert_eq!(finalized.header(), target);
            assert_eq!(state.set_id(), *set_id, "block {}", target.number);
        }
        heads.push(state.head().unwrap().clone());
    }
    assert_eq!(heads[0], heads[1]);
}

/// Each account-typed value under the selected variants of `array`'s `row`, with the names
/// of the variants and the field leading to it.
fn accounts(
    array: &StructArray,
    row: usize,
    names: &mut Vec<String>,
    found: &mut Vec<(Vec<String>, Vec<u8>)>,
) {
    for (field, column) in array.fields().iter().zip(array.columns()) {
        if column.is_null(row) {
            continue;
        }
        let named = !matches!(field.name().as_str(), "variants" | "_0");
        if named {
            names.push(field.name().clone());
        }
        if let DataType::Struct(_) = column.data_type() {
            accounts(column.as_struct(), row, names, found);
        } else if column.data_type() == &DataType::Utf8
            && let Ok((decoded, version)) =
                AccountId32::from_ss58check_with_version(column.as_string::<i32>().value(row))
            && version == 42_u16.into()
        {
            found.push((names.clone(), AsRef::<[u8]>::as_ref(&decoded).to_vec()));
        }
        if named {
            let _ = names.pop();
        }
    }
}

fn raw_signer_decoder(
    runtime: &shukuzo_core::schema::declaration::Runtime<'_>,
    charge: &mut shukuzo_core::memory::Charge,
) -> shukuzo_core::extrinsic::table::Signer {
    let envelope = shukuzo_core::extrinsic::table::envelope(runtime).unwrap();
    let mut compiler = shukuzo_core::schema::declaration::Compiler::new(runtime);
    let (address_tree, address) = compiler.address(envelope.components[0]).unwrap();
    let address_wire = compiler.finish(address_tree).unwrap();
    let declared = shukuzo_core::extrinsic::Envelope {
        general: envelope.general,
        components: [
            address_wire.root.clone(),
            shukuzo_core::schema::declaration::Tree::Bytes(None),
            shukuzo_core::schema::declaration::Tree::OuterCall,
        ],
        versions: envelope.versions.iter().map(|(version, _)| (*version, Vec::new())).collect(),
    };
    let address_binding = shukuzo_core::decode::program::declared::Binding::from(&address_wire);
    shukuzo_core::extrinsic::table::Signer::try_new(
        &declared,
        address.signer().map(|_| &address_binding),
        charge,
    )
    .unwrap()
}

fn decode_one(
    binding: shukuzo_core::decode::program::declared::Binding<'_>,
    bytes: &[u8],
    format: Option<shukuzo_core::ss58::Format>,
    charge: &mut shukuzo_core::memory::Charge,
) -> arrow::array::ArrayRef {
    let declared =
        shukuzo_core::schema::alignment::Declaration::bound("value", &binding, charge).unwrap();
    let domain = shukuzo_core::schema::alignment::Domain::new_charged(&[declared], charge).unwrap();
    let selection = domain.selection().with_ss58(format);
    let program =
        shukuzo_core::decode::program::Program::declared(&binding, &selection, charge).unwrap();
    let (builder, rest) = program.decoder(1, charge).unwrap().append(bytes, charge).unwrap();
    assert_eq!(rest, b"");
    Arc::clone(builder.finish(charge).unwrap().value())
}

/// Finney's own events hold the account at the start of a `Raw` address. Block
/// 9,495,815's `System.Events`, proven under its state root, name the account of extrinsic 9's
/// address, its first 32 bytes, as that extrinsic's payer and sender.
#[test]
fn finney_events_name_the_raw_signers_account() {
    let (header, extrinsics, metadata) = raw_signer::block();
    // reason: the parent's runtime executed the block, so the parent's metadata types its events.
    assert!(
        !header
            .digest()
            .logs()
            .iter()
            .any(|log| matches!(log, DigestItem::RuntimeEnvironmentUpdated))
    );
    let events = raw_signer::events(&header);
    let RuntimeMetadata::V14(declared) = &metadata.1 else {
        panic!("Finney spec 490 serves metadata V14")
    };
    let system = declared.pallets.iter().find(|pallet| pallet.name == "System");
    let entries = &system.unwrap().storage.as_ref().unwrap().entries;
    let entry = entries.iter().find(|entry| entry.name == "Events").unwrap();
    let StorageEntryType::Plain(ty) = &entry.ty else { panic!("System.Events is a value") };
    let runtime = shukuzo_core::schema::declaration::Runtime::read(&metadata.1).unwrap();
    let mut charge = shukuzo_core::memory::Charge::default();
    let signer = raw_signer_decoder(&runtime, &mut charge);
    let encoded = &extrinsics[raw_signer::RAW];
    assert_eq!(signer.account(&mut Payload::encoded(encoded).unwrap(), &mut charge).unwrap(), None);
    let mut input = &encoded[..];
    let _ = Compact::<u32>::decode(&mut input).unwrap();
    assert_eq!(input[..2], [0x84, 2]);
    input = &input[2..];
    assert_eq!(Compact::<u32>::decode(&mut input).unwrap().0, 3_179);
    let account = &input[..32];
    assert_eq!(account, raw_signer::ACCOUNT);

    let wire = runtime.tree(ty.id).unwrap();
    let outer_bytes = shukuzo_core::decode::program::walk::encode(
        shukuzo_core::schema::OuterEnum::Event,
        &runtime.outer_tree(runtime.outer()[1].unwrap()).unwrap(),
        |_| Ok(Vec::new()),
    )
    .unwrap();
    let outer_event =
        shukuzo_core::decode::program::walk::Stored::read(&outer_bytes, &mut charge).unwrap();
    let binding = shukuzo_core::decode::program::declared::Binding {
        tree: &wire.root,
        definitions: &wire.definitions,
        outer: [None, Some(&outer_event)],
    };
    let column = decode_one(binding, &events, None, &mut charge);
    let records = column.as_list::<i32>().value(0);
    let records = records.as_struct();
    let phase = records.column_by_name("phase").unwrap().as_struct();
    let positions = phase.column_by_name("ApplyExtrinsic").unwrap().as_primitive::<UInt32Type>();
    // Each event is an opaque value: its bytes after the pallet index decode as that pallet's
    // event enum, which the metadata declares beside the pallet.
    let event = records.column_by_name("event").unwrap().as_struct();
    let pallets = event.column_by_name("pallet").unwrap().as_string::<i32>();
    let encoded = event.column_by_name("encoded").unwrap().as_binary::<i32>();
    let mut named = Vec::new();
    let format = shukuzo_core::ss58::Format::bind(42).unwrap();
    for record in 0..records.len() {
        if positions.is_valid(record) && positions.value(record) == raw_signer::RAW as u32 {
            let pallet = pallets.value(record);
            let wrapped = declared
                .pallets
                .iter()
                .find(|declared| declared.name == pallet)
                .and_then(|declared| declared.event.as_ref())
                .unwrap()
                .ty
                .id;
            let wire = runtime.tree(wrapped).unwrap();
            let column =
                decode_one((&wire).into(), &encoded.value(record)[1..], Some(format), &mut charge);
            accounts(column.as_struct(), 0, &mut vec![pallet.to_owned()], &mut named);
        }
    }
    let named: Vec<_> = named
        .iter()
        .filter(|(_, value)| value[..] == *account)
        .map(|(names, _)| names.join("."))
        .collect();
    assert_eq!(
        named,
        [
            "Balances.Withdraw.who",
            "Balances.Transfer.from",
            "Balances.Deposit.who",
            "TransactionPayment.TransactionFeePaid.who",
        ]
    );
}
