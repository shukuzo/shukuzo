use crate::code::metadata_code;
use crate::code::written::open;
use crate::support::executor;
use core::assert_matches;
use std::sync::Arc;

use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode as _;
use rayon::ThreadPoolBuilder;
use scale_info::meta_type;
use serde_json::json;

use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::chain::Request;
use shukuzo_store::file::{Kind, Storage};
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{ErrorKind, Store, Unfinalized, genesis};
use shukuzo_test_support::spec;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::well_known_keys::{CODE, DEFAULT_CHILD_STORAGE_KEY_PREFIX, HEAP_PAGES};
use sp_storage::{ChildInfo, StateVersion};
use std::collections::{BTreeMap, BTreeSet};

#[test]
fn bootstrap_is_first_snapshot() {
    for (version, number) in [(0, 0), (1, 0), (1, 29)] {
        let metadata: RuntimeMetadataPrefixed =
            shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
                name: "Physical",
                storage: Some(v14::PalletStorageMetadata {
                    prefix: "Physical",
                    entries: ["Rows", "Absent"]
                        .into_iter()
                        .map(|name| v14::StorageEntryMetadata {
                            name,
                            modifier: v14::StorageEntryModifier::Optional,
                            ty: v14::StorageEntryType::Plain(meta_type::<u32>()),
                            default: Vec::new(),
                            docs: Vec::new(),
                        })
                        .collect(),
                }),
                calls: None,
                event: None,
                constants: Vec::new(),
                error: None,
                index: 0,
            }]);
        let code = metadata_code(1, version, metadata);
        let prefix = encode_storage_key_prefix("Physical", "Rows");
        let main = BTreeMap::from([
            (CODE.to_vec(), code),
            (prefix.to_vec(), 42_u32.encode()),
            (b"short".to_vec(), vec![9; 80]),
        ]);
        let top: BTreeMap<_, _> = main
            .iter()
            .map(|(key, value)| {
                (format!("0x{}", hex::encode(key)), format!("0x{}", hex::encode(value)))
            })
            .collect();
        let mut document = json!({
            "name": "generated", "id": "generated", "bootNodes": [],
            "genesis": {"raw": {"top": top, "childrenDefault": {
                "0x6368696c64": {"0x": format!("0x{}", hex::encode([3; 80])), "0x6b6579": "0x"},
                "0x656d707479": {}
            }}}
        });
        spec::extension(&mut document, &[spec::fork(0, (H256::zero(), 1))]);
        let chain = Request::new(
            &serde_json::to_vec(&document).unwrap(),
            &executor(),
            core::num::NonZeroU32::new(32),
        )
        .unwrap()
        .0;
        let mut header = chain.genesis().clone();
        header.number = number;
        let mut next = header.clone();
        next.number += 1;
        next.parent_hash = header.hash();
        let mut last = next.clone();
        last.number += 1;
        last.parent_hash = next.hash();
        spec::extension(
            &mut document,
            &[
                spec::fork(0, (header.hash(), number)),
                spec::fork(1, (next.hash(), next.number)),
                spec::fork(2, (last.hash(), last.number)),
            ],
        );
        let document = serde_json::to_vec(&document).unwrap();
        let (chain, storage) =
            Request::new(&document, &executor(), core::num::NonZeroU32::new(32)).unwrap();
        let child = ChildInfo::new_default(b"child");
        let entries = vec![
            Entry::Main(Entry::of(CODE).into_owned()),
            Entry::Main(Entry::of(HEAP_PAGES).into_owned()),
            Entry::Main(Entry::of(&prefix).into_owned()),
            Entry::Main(Entry::of(b"short").into_owned()),
            Entry::Main(Entry::of(DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned()),
            Entry::Child(child.storage_key().into()),
        ];
        let child_values =
            BTreeMap::from([(Vec::new(), vec![3; 80]), (b"key".to_vec(), Vec::new())]);
        let state_version = if version == 0 { StateVersion::V0 } else { StateVersion::V1 };
        let child_root =
            BlakeTwo256::trie_root(child_values.clone().into_iter().collect(), state_version);
        let mut contents = main
            .iter()
            .map(|(key, value)| {
                ((None, key.clone()), (version == 1 && value.len() > 32, value.clone()))
            })
            .collect::<BTreeMap<_, _>>();
        let _ = contents.insert(
            (None, child.prefixed_storage_key().to_vec()),
            (false, child_root.as_bytes().to_vec()),
        );
        contents.extend(child_values.into_iter().map(|(key, value)| {
            ((Some(child.storage_key().to_vec()), key), (version == 1 && value.len() > 32, value))
        }));
        let snapshots = |store: &Arc<Store>, point: u32| {
            let mut actual = BTreeMap::new();
            for entry in &entries {
                let namespace = match entry {
                    Entry::Main(_) => None,
                    Entry::Child(child) => Some(child.to_vec()),
                    Entry::Extrinsics | Entry::Index(_) => unreachable!("main or child snapshot"),
                };
                let changes =
                    store.changes(&Kind::Storage(Storage::Snapshot(entry.clone())), point).unwrap();
                for row in crate::code::native_rows(&changes).unwrap() {
                    assert_eq!(row.block, point);
                    let StorageBytes { hashed, bytes: value } =
                        shukuzo_store::file::storage(row.payload()).unwrap().unwrap();
                    assert!(
                        actual
                            .insert(
                                (namespace.clone(), row.key().to_vec()),
                                (hashed, value.to_vec()),
                            )
                            .is_none()
                    );
                }
            }
            assert_eq!(actual, contents, "version {version}, block {point}");
            let mut restored = sp_state_machine::new_in_mem::<BlakeTwo256>();
            for hashed in [false, true] {
                let mut changes = BTreeMap::<_, Vec<_>>::new();
                for ((namespace, key), (stored, value)) in &actual {
                    if *stored == hashed {
                        changes
                            .entry(namespace.clone())
                            .or_default()
                            .push((key.clone(), Some(value.clone())));
                    }
                }
                restored.insert(
                    changes.into_iter().map(|(namespace, rows)| {
                        (namespace.map(|key| ChildInfo::new_default(&key)), rows)
                    }),
                    if hashed { StateVersion::V1 } else { StateVersion::V0 },
                );
            }
            assert_eq!(*restored.root(), header.state_root);
        };

        let rows =
            genesis::rows(storage, chain.code().version().state_version()).collect::<Vec<_>>();
        assert_eq!(rows.len(), 6);
        assert!(rows.iter().any(
            |shukuzo_store::Row {
                 child: at,
                 key,
                 value: StorageBytes { hashed, bytes: value },
             }| at.as_ref() == Some(&child)
                && key.is_empty()
                && *hashed == (version == 1)
                && value == &[3; 80]
        ));
        assert!(rows.iter().any(|shukuzo_store::Row { child: at, key, value: _ }| at.is_none()
            && key == child.prefixed_storage_key().as_slice()));
        assert!(!rows.iter().any(|shukuzo_store::Row { child: at, key, value: _ }| {
            at.as_ref() == Some(&ChildInfo::new_default(b"empty"))
                || key == ChildInfo::new_default(b"empty").prefixed_storage_key().as_slice()
        }));
        let directory = shukuzo_test_utils::directory::scratch();
        let pruning = Pruning { states: None, blocks: None };
        let store = Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(pruning.clone()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: shukuzo_store::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    sync: shukuzo_store::sync::testing::observed,
                },
                budgets: shukuzo_store::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::OPEN_FILES,
                },
            },
            None,
            &crate::RANDOMNESS,
        )
        .unwrap();
        let mut authority = store.authority_set();
        let finalized = authority.advance(core::slice::from_ref(&header), None).unwrap().unwrap();
        assert_eq!(crate::code::close(&store).unwrap(), None);
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(rows.into_iter().map(Ok), &finalized, None)
        }
        .unwrap();
        assert_eq!(
            store.availability(number..=number).unwrap().as_slice()[0].available.as_slice(),
            []
        );
        assert_eq!(crate::code::close(&store).unwrap(), Some(number..=number));
        let commit = |store: &Store,
                      block: &shukuzo_core::block::Header,
                      authority: &mut shukuzo_store::finality::AuthoritySet| {
            let finalized = authority.advance(core::slice::from_ref(block), None).unwrap().unwrap();
            let version = store.chain().code().version();
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    shukuzo_store::Candidate {
                        changes: Unfinalized::new(
                            block.clone(),
                            Vec::new(),
                            Vec::new(),
                            version.state_version(),
                            shukuzo_store::Parents::seeded(
                                shukuzo_store::SeedableRandomState::fixed(),
                            ),
                        ),
                        body: shukuzo_test_support::history::empty_body(),
                        version: version.extrinsics_root_state_version(),
                    },
                    &finalized,
                )
                .unwrap();
        };
        // reason: above genesis the bootstrap closing keeps the bootstrap state raw, because the
        // code typing it executed the bootstrap block, which the store does not hold; its
        // `:code` types the first history point, its successor.
        let point = if number == 0 {
            number
        } else {
            for entry in &entries {
                let changes = store
                    .changes(&Kind::Storage(Storage::Snapshot(entry.clone())), number)
                    .unwrap();
                assert!(crate::code::declaration(&store, number).unwrap().is_none());
                assert_eq!(changes.range(), number..=number);
            }
            commit(&store, &next, &mut authority);
            assert_eq!(crate::code::close(&store).unwrap(), Some(next.number..=next.number));
            next.number
        };
        let head = store.head();
        let mut files = BTreeMap::new();
        for entry in &entries {
            let kind = Kind::Storage(Storage::Snapshot(entry.clone()));
            let pin = store.pin(&kind, point).unwrap();
            let _ = files.insert((kind.clone(), point), pin.file());
            let changes = store.changes(&kind, point).unwrap();
            assert_eq!(changes.range(), point..=point);
            let rows = crate::code::native_rows(&changes).unwrap();
            assert_eq!(
                rows.len(),
                if *entry == Entry::Main(Entry::of(HEAP_PAGES).into_owned()) {
                    0
                } else if *entry == Entry::Child(child.storage_key().into()) {
                    2
                } else {
                    1
                }
            );
            assert!(rows.iter().all(|row| row.block == point));
            if *entry == Entry::Main(Entry::of(&prefix).into_owned()) {
                let metadata = crate::code::declaration(&store, point).unwrap().unwrap();
                assert!(store.storage(&metadata, entry).unwrap().is_some());
            }
        }
        snapshots(&store, point);
        if number < point {
            snapshots(&store, number);
            for entry in &entries {
                let kind = Kind::Storage(Storage::Snapshot(entry.clone()));
                let _ =
                    files.insert((kind.clone(), number), store.pin(&kind, number).unwrap().file());
            }
        }
        assert_matches!(
            store.pin(&Kind::Storage(Storage::Snapshot(Entry::Extrinsics)), point),
            Err(ref error) if error.kind() == ErrorKind::Unavailable
        );
        let expected: BTreeSet<_> = entries.iter().cloned().collect();
        let availability = store.availability(0..=point + 1).unwrap();
        for block in 0..=point + 1 {
            let shukuzo_store::availability::Row { available, at: _, absent: _ } =
                availability.as_slice().iter().rev().find(|row| row.at <= block).unwrap();
            if block == point || block == number {
                let mut expected = expected.clone();
                if block == point && point > number {
                    let _ = expected.insert(Entry::Extrinsics);
                }
                assert_eq!(&**available, &expected);
            } else {
                assert_eq!(available.as_slice(), []);
            }
        }
        let received = shukuzo_test_utils::directory::scratch();
        let remote = open(received.path(), &document);
        // reason: the snapshots at the bootstrap block keep its state, and its `:code` types the
        // first history point.
        let mut ordered: Vec<_> = files.iter().collect();
        ordered.sort_by_key(|((_, from), _)| *from);
        for ((kind, from), _) in ordered {
            let imported = shukuzo_store::close::testing::copy_test(
                &store,
                &remote,
                kind,
                *from,
                &crate::budget(),
            )
            .unwrap()
            .unwrap();
            assert_eq!(imported.kind(), &Storage::try_from(kind.clone()).unwrap());
        }
        // reason: a standalone proof checks each storage file; inventory stays unknown until its Merkle file is kept.
        let received = remote.availability(0..=point + 1).unwrap();
        for block in 0..=point + 1 {
            let shukuzo_store::availability::Row { available: kept, absent, at: _ } =
                received.as_slice().iter().rev().find(|row| row.at <= block).unwrap();
            let shukuzo_store::availability::Row { available: expected_kept, at: _, absent: _ } =
                availability.as_slice().iter().rev().find(|row| row.at <= block).unwrap();
            let mut expected_kept =
                expected_kept.as_slice().iter().cloned().collect::<BTreeSet<_>>();
            let _ = expected_kept.remove(&Entry::Extrinsics);
            assert_eq!(&**kept, &expected_kept, "block {block}");
            assert_eq!(absent.as_slice(), []);
        }
        // reason: each region is recorded alone, so its file is not the closed file its source
        // shares with the other entries of the point; its range and rows are the same.
        for (kind, from) in files.keys() {
            let imported = remote.changes(kind, *from).unwrap();
            assert_eq!(imported.range(), *from..=*from);
            assert_eq!(
                crate::code::native_rows(&imported).unwrap(),
                crate::code::native_rows(&store.changes(kind, *from).unwrap()).unwrap()
            );
        }
        snapshots(&remote, point);
        if number < point {
            snapshots(&remote, number);
        }
        assert_eq!(crate::code::close(&store).unwrap(), None);
        drop(store);
        let store = crate::code::open(directory.path(), &document, Some(pruning));
        assert_eq!(store.head(), head);
        assert_eq!(store.availability(0..=point + 1).unwrap(), availability);
        for ((kind, from), file) in files {
            assert_eq!(store.changes(&kind, from).unwrap().file(), file);
        }
        snapshots(&store, point);
        if number < point {
            snapshots(&store, number);
        }
        if number > 0 {
            // The first range keeps the merkle values and body of the first history point.
            commit(&store, &last, &mut authority);
            assert_eq!(crate::code::close(&store).unwrap(), Some(last.number..=last.number));
            let available = store.availability(point..=last.number).unwrap();
            assert!(
                available
                    .as_slice()
                    .iter()
                    .all(|row| expected.iter().all(|entry| row.available.contains(entry)))
            );
            let _ = store.pin(&Kind::Chain(shukuzo_store::file::Chain::Merkle), point).unwrap();
            let _ = store.pin(&Kind::Chain(shukuzo_store::file::Chain::Block), number).unwrap();
            let _ = store.pin(&Kind::Storage(Storage::Changes(Entry::Extrinsics)), point).unwrap();
            assert_eq!(store.head(), Some((last.number, last.hash())));
        }
    }
}
