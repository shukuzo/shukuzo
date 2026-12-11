use crate::rpc::eth::tests::occurrences::index::records::{
    Event, EventRecord, Phase, RuntimeEvent,
};
use crate::rpc::eth::tests::occurrences::scan;
use crate::rpc::tests::runtime_client_at_fork;
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14::{
    PalletMetadata, PalletStorageMetadata, StorageEntryMetadata, StorageEntryModifier,
    StorageEntryType, StorageHasher,
};
use parity_scale_codec::{Compact, DecodeAll as _, Encode as _};
use sc_client_api::Finalizer as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use scale_info::{Path, TypeInfo as _, meta_type};
use shukuzo_core::block::Header;
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::import::{Index, Occurrence};
use shukuzo_test_support::{history, runtime};
use sp_core::H256;
use sp_runtime::DigestItem;
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeSet;
use std::sync::Arc;

#[expect(trivial_numeric_casts, reason = "the Encode derive casts each variant index to usize")]
mod records;

fn code() -> Vec<u8> {
    let mut entries: Vec<_> = ["First", "Second"]
        .into_iter()
        .map(|name| StorageEntryMetadata {
            name,
            modifier: StorageEntryModifier::Default,
            ty: StorageEntryType::Map {
                hashers: vec![StorageHasher::Identity],
                key: meta_type::<H256>(),
                value: meta_type::<u32>(),
            },
            default: 0_u32.encode(),
            docs: Vec::new(),
        })
        .collect();
    entries.push(StorageEntryMetadata {
        name: "Events",
        modifier: StorageEntryModifier::Default,
        ty: StorageEntryType::Plain(meta_type::<Vec<EventRecord>>()),
        default: vec![0],
        docs: Vec::new(),
    });
    runtime::metadata_code(
        2,
        1,
        runtime::pallets_metadata(vec![PalletMetadata {
            name: "System",
            storage: Some(PalletStorageMetadata { prefix: "System", entries }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 0,
        }]),
    )
}

fn append(
    store: &Store,
    parent: &Header,
    changes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    transactions: Vec<H256>,
) -> Header {
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, parent.hash()).unwrap();
    let (root, transaction) = operation.state().unwrap().unwrap().storage_root(
        changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    let mut header = history::child(parent, root);
    header.digest.push(DigestItem::Consensus(
        *b"fron",
        (1_u8, H256::from_low_u64_be(u64::from(header.number) << 32), transactions).encode(),
    ));
    operation.update_db_storage(transaction).unwrap();
    operation.update_storage(changes, Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    store.commit_operation(operation).unwrap();
    header
}

type Located = (u32, u8, u8, u32);

fn lookup(complete: &Arc<Index>, target: H256) -> (BTreeSet<Located>, usize) {
    let mut result = BTreeSet::new();
    let mut decoded = 0;
    let prefix = target.as_bytes().encode();
    let mut admission = Arc::new(Budget::new(32 << 20).unwrap()).charge(0).unwrap();
    for row in complete.rows(&prefix, usize::MAX, &mut admission, &|| true).unwrap() {
        let row = row.unwrap();
        decoded += 1;
        let (member, source, suffix) =
            <(Vec<u8>, Entry, Vec<u8>)>::decode_all(&mut row.key()).unwrap();
        assert_eq!(member, target.as_bytes());
        assert_eq!(
            source,
            Entry::Main(Entry::of(&encode_storage_key_prefix("System", "Events")).into_owned())
        );
        if shukuzo_store::file::storage(row.payload()).unwrap().is_some() {
            let (pallet, variant, Compact(position)) =
                <(u8, u8, Compact<u32>)>::decode_all(&mut &suffix[..]).unwrap();
            assert!(result.insert((row.block, pallet, variant, position)));
        }
    }
    (result, decoded)
}

#[tokio::test]
async fn typed_hash_index_counts_preparation_lookup_and_event_positions() {
    for count in [1, 16, 256] {
        let (_directory, store, client, finalized) = runtime_client_at_fork();
        shukuzo_store::testing::commit_empty(&store, &finalized).unwrap();
        let mut parent =
            append(&store, finalized.header(), vec![(CODE.to_vec(), Some(code()))], Vec::new());
        let first = parent.number + 1;
        let repeated = H256::repeat_byte(0x99);
        let noise = H256::repeat_byte(0xAA);
        for _ in 0..count {
            let unique = H256::from_low_u64_be(u64::from(parent.number + 1));
            let records = vec![
                EventRecord {
                    phase: Phase::Initialization,
                    event: RuntimeEvent::Other(Event::Executed(noise)),
                    topics: Vec::new(),
                },
                EventRecord {
                    phase: Phase::ApplyExtrinsic(7),
                    event: RuntimeEvent::Ethereum(Event::Executed(unique)),
                    topics: Vec::new(),
                },
                EventRecord {
                    phase: Phase::ApplyExtrinsic(9),
                    event: RuntimeEvent::Ethereum(Event::Executed(repeated)),
                    topics: Vec::new(),
                },
                EventRecord {
                    phase: Phase::Finalization,
                    event: RuntimeEvent::Other(Event::Executed(noise)),
                    topics: Vec::new(),
                },
            ];
            parent = append(
                &store,
                &parent,
                vec![(
                    encode_storage_key_prefix("System", "Events").to_vec(),
                    Some(records.encode()),
                )],
                vec![unique, repeated],
            );
        }
        client.finalize_block(parent.hash(), None, true).unwrap();
        let finalized = store.finalized(None).unwrap().unwrap();
        let range = first..=parent.number;
        let index = Entry::Index(Path {
            segments: H256::type_info().path.segments.into_iter().map(str::to_owned).collect(),
        });
        let budget = Arc::new(Budget::new(32 << 20).unwrap());
        let capture = || {
            Arc::new(
                store
                    .history(
                        &finalized,
                        &[shukuzo_store::import::Requested {
                            entries: Some(BTreeSet::from([index.clone()])),
                            blocks: range.clone(),
                        }],
                        Some(&budget),
                    )
                    .unwrap(),
            )
        };
        let captured = capture();
        let mut prepared_rows = 0;
        captured
            .index_rows(
                &index,
                Occurrence::Events,
                range.clone(),
                64,
                Some(&budget),
                &mut |rows, _charge| {
                    prepared_rows += rows.len();
                    Ok(true)
                },
            )
            .unwrap();
        assert_eq!(prepared_rows, 4 * count);
        drop(captured);
        store.close_all().unwrap();
        let captured = capture();
        let complete = Arc::new(
            store
                .prepare_lookup(
                    Arc::clone(&captured),
                    index,
                    Occurrence::Events,
                    range.clone(),
                    &[&[]],
                    &budget,
                    &|| true,
                )
                .unwrap(),
        );
        let blocks_per_file = store.chain().blocks_per_file();
        let closed = (first / blocks_per_file..=parent.number / blocks_per_file)
            .filter(|file| (file + 1) * blocks_per_file - 1 <= parent.number)
            .count();
        assert_eq!(complete.files().count(), closed, "closed ranges are read from their files");
        let last = H256::from_low_u64_be(u64::from(parent.number));
        for (hash, expected) in [
            (last, BTreeSet::from([(parent.number, 21, 0, 1)])),
            (H256::zero(), BTreeSet::new()),
            (repeated, range.clone().map(|block| (block, 21, 0, 2)).collect()),
            (
                noise,
                range.clone().flat_map(|block| [(block, 22, 0, 0), (block, 22, 0, 3)]).collect(),
            ),
        ] {
            let (actual, decoded) = lookup(&complete, hash);
            assert_eq!(actual, expected);
            assert_eq!(decoded, actual.len());
            let ethereum = actual.iter().filter(|(_, pallet, _, _)| *pallet == 21);
            let mut verified = 0;
            for (block, _, _, _) in ethereum {
                let (occurrences, headers, hashes) =
                    scan(&captured, *block..=*block, hash, 1).unwrap();
                assert_eq!((headers, hashes), (1, 2));
                assert_eq!(occurrences.len(), 1);
                assert_eq!(occurrences[0].2, u32::from(hash == repeated));
                verified += 1;
            }
            assert_eq!(
                verified,
                if hash == last {
                    1
                } else if hash == repeated {
                    count
                } else {
                    0
                }
            );
        }
    }
}
