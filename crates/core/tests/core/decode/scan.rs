use core::ops::ControlFlow;
use std::sync::Arc;

use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::{Binding, Report, Site};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::declaration::{Runtime, Tree};

/// The account values in the event records of Finney blocks 8,870,129, 8,870,204 and 8,874,603,
/// as `state_getStorage` of `System.Events` at each block returns them. Per block: its records,
/// the reports and the BLAKE2-256 of each record's position and reports, SCALE encoded.
#[test]
fn finney_event_scans_report_every_value_of_their_types() {
    let metadata = Arc::new(
        RuntimeMetadataPrefixed::decode_all(
            &mut shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale").as_slice(),
        )
        .unwrap(),
    );
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney V16") };
    let id = native.storage_info("System", "Events").unwrap().value_id;
    let scale_info::TypeDef::Sequence(sequence) = &native.types.resolve(id).unwrap().type_def
    else {
        panic!("events sequence")
    };
    let runtime = Runtime::read(&metadata.1).unwrap();
    let wire = Arc::new(runtime.tree(sequence.type_param.id).unwrap());
    let outer = [
        runtime.outer()[0].map(|id| {
            crate::support::schema::store_outer(
                OuterEnum::Call,
                &runtime.outer_tree(id).unwrap(),
                |_| Ok(Vec::new()),
            )
        }),
        runtime.outer()[1].map(|id| {
            crate::support::schema::store_outer(
                OuterEnum::Event,
                &runtime.outer_tree(id).unwrap(),
                |site| {
                    Ok(if matches!(site.tree, Tree::Account) {
                        vec![("account".into(), 0)]
                    } else {
                        Vec::new()
                    })
                },
            )
        }),
    ];
    let binding = Binding {
        tree: &wire.root,
        definitions: &wire.definitions,
        outer: [outer[0].as_ref(), outer[1].as_ref()],
    };
    let account_id = native
        .types
        .types
        .iter()
        .find(|ty| ty.ty.path.segments.last().is_some_and(|name| name == "AccountId32"))
        .unwrap()
        .id;
    let program = Program::reporting(
        &binding,
        &crate::support::schema::scan_selection(),
        Report::Members(&mut |site| match site {
            Site::Local(site) => Ok(matches!(site.tree, Tree::Account).then_some(account_id)),
            Site::Stored(aliases) => {
                Ok(aliases.iter().any(|(path, _)| path == "account").then_some(account_id))
            }
        }),
        &mut Charge::default(),
    )
    .unwrap();
    let recorded = [
        (8_870_129, 186, 148, "ee2cef8b6b509b683702932f80ad124437c023bc24f5b20adefcf89648ee6de2"),
        (8_870_204, 174, 164, "70917506882ede1ec90c4bd4cb24833b42eeb860f88d600d80b34afad66aba86"),
        (8_874_603, 128, 124, "ad1db88cc943688f472a0a47f96b32a82d78804ef0ee42f72fbe6020a81c6abd"),
    ];
    for (number, records, reported, digest) in recorded {
        let block: serde_json::Value = serde_json::from_slice(
            &shukuzo_test_utils::vectors::protected(format!("shapes/finney/{number}.json")),
        )
        .unwrap();
        let bytes = hex::decode(block["events"].as_str().unwrap()).unwrap();
        let mut input = bytes.as_slice();
        let count = Compact::<u32>::decode(&mut input).unwrap().0;
        let mut encoded = Compact(count).encode();
        let (mut records_seen, mut reports) = (0, 0);
        let mut cursor = input;
        let _ = program
            .scan_members::<(), _>(
                &mut cursor,
                count,
                &mut Charge::default(),
                |position, record, found| {
                    assert_eq!(position, records_seen);
                    assert!(found.iter().all(|member| member.range().end <= record.len()));
                    let found: Vec<(u32, u32, u32)> = found
                        .iter()
                        .map(|member| {
                            (
                                member.ty(),
                                u32::try_from(member.range().start).unwrap(),
                                u32::try_from(member.range().end).unwrap(),
                            )
                        })
                        .collect();
                    (position, &found).encode_to(&mut encoded);
                    records_seen += 1;
                    reports += found.len();
                    ControlFlow::Continue(())
                },
            )
            .unwrap();
        assert_eq!(cursor, [0_u8; 0]);
        assert_eq!(
            (records_seen, reports, hex::encode(sp_crypto_hashing::blake2_256(&encoded))),
            (records, reported, digest.to_owned())
        );
    }
}
