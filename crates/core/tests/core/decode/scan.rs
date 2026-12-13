use core::ops::ControlFlow;
use std::collections::BTreeSet;
use std::sync::Arc;

use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;

/// The account values and the values of every type in the event records of Finney blocks
/// 8,870,129, 8,870,204 and 8,874,603, as `state_getStorage` of `System.Events` at each block
/// returns them. The recorded reports are the upstream visitor's: each type's value in walk
/// order, a value before the values inside it, compacts and their integers at one range, nested
/// calls and events walked as their types declare them. Per block: its records, the reports and
/// the BLAKE2-256 of each record's position and reports, SCALE encoded.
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
    let schema = Schema::try_new(
        Arc::clone(&metadata),
        &crate::support::schema::IDENTITY,
        &[("record", sequence.type_param.id)],
    )
    .unwrap();
    let accounts: BTreeSet<u32> = native
        .types
        .types
        .iter()
        .filter(|ty| ty.ty.path.segments.last().is_some_and(|name| name == "AccountId32"))
        .map(|ty| ty.id)
        .collect();
    let every: BTreeSet<u32> = native.types.types.iter().map(|ty| ty.id).collect();
    let recorded = [
        (
            &accounts,
            [
                (
                    8_870_129,
                    186,
                    148,
                    "ee2cef8b6b509b683702932f80ad124437c023bc24f5b20adefcf89648ee6de2",
                ),
                (
                    8_870_204,
                    174,
                    164,
                    "70917506882ede1ec90c4bd4cb24833b42eeb860f88d600d80b34afad66aba86",
                ),
                (
                    8_874_603,
                    128,
                    124,
                    "ad1db88cc943688f472a0a47f96b32a82d78804ef0ee42f72fbe6020a81c6abd",
                ),
            ],
        ),
        (
            &every,
            [
                (
                    8_870_129,
                    186,
                    6896,
                    "c71c35ec8f3e7ec4ebf37e0250656d94acdab55652d7002e23f0bb94d6050d6c",
                ),
                (
                    8_870_204,
                    174,
                    7273,
                    "950fb712e099c9e71af711ae198cb0a43f7d5abddae22b910c86c904a56ad900",
                ),
                (
                    8_874_603,
                    128,
                    5148,
                    "342cd9ff27e70b572a08b1c599d5c8acfc7b1656218362f798838c18a393c0a8",
                ),
            ],
        ),
    ];
    assert_eq!((accounts.len(), every.len()), (1, 783));
    for (types, blocks) in recorded {
        let program = Program::scanner(&schema, 0, types, &mut Charge::default()).unwrap();
        for (number, records, reported, digest) in blocks {
            let block: serde_json::Value = serde_json::from_slice(
                &shukuzo_test_utils::vectors::protected(format!("shapes/finney/{number}.json")),
            )
            .unwrap();
            let bytes = hex::decode(block["events"].as_str().unwrap()).unwrap();
            let mut input = bytes.as_slice();
            let count = Compact::<u32>::decode(&mut input).unwrap().0;
            // The records' positions and reports, SCALE encoded as one sequence.
            let mut encoded = Compact(count).encode();
            let (mut records_seen, mut reports) = (0, 0);
            let mut cursor = input;
            let _ = program
                .scan::<(), _>(
                    &mut cursor,
                    count,
                    &mut Charge::default(),
                    |position, record, found| {
                        assert_eq!(position, records_seen);
                        assert!(found.iter().all(|(_, range)| range.end <= record.len()));
                        let found: Vec<(u32, u32, u32)> = found
                            .iter()
                            .map(|(ty, range)| (*ty, range.start as u32, range.end as u32))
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
                (records_seen, reports, hex::encode(sp_crypto_hashing::blake2_256(&encoded)),),
                (records, reported, digest.to_owned())
            );
        }
    }
}
