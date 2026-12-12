use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::{v14, v15};
use parity_scale_codec::{Encode, Output};
use rayon::ThreadPoolBuilder;
use redb::TableHandle as _;
use scale_info::{MetaType, TypeInfo, meta_type};
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_test_support::runtime::metadata_code;
use shukuzo_test_support::spec;
use shukuzo_test_utils::directory::{Scratch, scratch};
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::{LayoutV1, TrieConfiguration as _};

use crate::availability::Provenance;
use crate::chain::Request;
use crate::file::{File, Kind, Storage};
use crate::pruning::Pruning;
use crate::store::FILES;
use crate::{ErrorKind, Store, StoreError, Unfinalized};

/// A runtime's call enum: one pallet's calls at that pallet's index.
#[derive(TypeInfo)]
enum Call {
    Kept(KeptCall),
}

impl Encode for Call {
    fn encode_to<W: Output + ?Sized>(&self, dest: &mut W) {
        let Self::Kept(call) = self;
        dest.push_byte(0);
        call.encode_to(dest);
    }
}

#[derive(TypeInfo)]
enum KeptCall {
    Read(u32),
}

impl Encode for KeptCall {
    fn encode_to<W: Output + ?Sized>(&self, dest: &mut W) {
        let Self::Read(count) = self;
        dest.push_byte(0);
        count.encode_to(dest);
    }
}

fn entry(name: &str) -> Entry {
    Entry::Main(Entry::of(&encode_storage_key_prefix("Kept", name)).into_owned())
}

fn key(name: &str, account: u8) -> Vec<u8> {
    [encode_storage_key_prefix("Kept", name).as_slice(), &[account; 32]].concat()
}

pub(crate) fn runtime(raw: bool) -> Vec<u8> {
    runtime_for(
        raw,
        &[("Written", meta_type::<AccountId32>()), ("Second", meta_type::<AccountId32>())],
    )
}

pub(crate) fn runtime_with_padding() -> Vec<u8> {
    let mut code = runtime(false);
    let padding =
        wat::parse_str(format!(r#"(module (@custom "padding" "{}"))"#, "\\00".repeat(64 << 10)))
            .unwrap();
    code.extend_from_slice(&padding[8..]);
    code
}

pub(crate) fn runtime_for(raw: bool, entries: &[(&'static str, MetaType)]) -> Vec<u8> {
    let entries: Vec<_> = entries
        .iter()
        .map(|&(name, key)| (name, key, vec![v14::StorageHasher::Identity]))
        .collect();
    runtime_keyed(raw, &entries)
}

/// A runtime whose `Kept` pallet declares `entries`: maps with their key types and one hasher
/// per key part.
pub(crate) fn runtime_keyed(
    raw: bool,
    entries: &[(&'static str, MetaType, Vec<v14::StorageHasher>)],
) -> Vec<u8> {
    let pallets = vec![v14::PalletMetadata {
        name: "Kept",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Kept",
            entries: entries
                .iter()
                .map(|(name, key, hashers)| v14::StorageEntryMetadata {
                    name: *name,
                    modifier: v14::StorageEntryModifier::Default,
                    ty: v14::StorageEntryType::Map {
                        hashers: hashers.clone(),
                        key: *key,
                        value: meta_type::<u32>(),
                    },
                    default: 0_u32.encode(),
                    docs: Vec::new(),
                })
                .collect(),
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 0,
    }];
    let metadata = if raw {
        shukuzo_test_support::runtime::pallets_metadata(pallets)
    } else {
        v15::RuntimeMetadataV15::new(
            pallets
                .into_iter()
                .map(|pallet| v15::PalletMetadata {
                    name: pallet.name,
                    storage: pallet.storage,
                    calls: pallet.calls,
                    event: pallet.event,
                    constants: pallet.constants,
                    error: pallet.error,
                    index: pallet.index,
                    docs: Vec::new(),
                })
                .collect(),
            v15::ExtrinsicMetadata {
                version: 4,
                address_ty: meta_type::<MultiAddress<AccountId32, u32>>(),
                call_ty: meta_type::<Call>(),
                signature_ty: meta_type::<[u8; 64]>(),
                extra_ty: meta_type::<()>(),
                signed_extensions: Vec::new(),
            },
            meta_type::<()>(),
            Vec::new(),
            v15::OuterEnums {
                call_enum_ty: meta_type::<Call>(),
                event_enum_ty: meta_type::<()>(),
                error_enum_ty: meta_type::<()>(),
            },
            v15::CustomMetadata { map: BTreeMap::new() },
        )
        .into()
    };
    metadata_code(1, 1, metadata)
}

/// A store holding a closed bootstrap and first history point and the three blocks after them,
/// with the chain spec document that opens it again.
pub(crate) fn history(codes: [Vec<u8>; 4]) -> (Scratch, Arc<Store>, Vec<u8>) {
    history_with_child_values(codes, [vec![0; 64], vec![1; 64]])
}

pub(crate) fn history_with_child_values(
    codes: [Vec<u8>; 4],
    values: [Vec<u8>; 2],
) -> (Scratch, Arc<Store>, Vec<u8>) {
    let child = ChildInfo::new_default(b"kept");
    let children: Vec<_> = (0..4)
        .map(|index| {
            if index < 2 {
                BTreeMap::from([(b"key".to_vec(), values[index].clone())])
            } else {
                BTreeMap::new()
            }
        })
        .collect();
    let states: Vec<_> = (0..4)
        .map(|index| {
            let mut state = BTreeMap::from([
                (CODE.to_vec(), codes[index].clone()),
                (b"raw".to_vec(), vec![index as u8; 64]),
                (key("Written", index as u8), (index as u32).encode()),
                (key("Second", 9), 9_u32.encode()),
            ]);
            if !children[index].is_empty() {
                let _ = state.insert(
                    child.prefixed_storage_key().to_vec(),
                    LayoutV1::<BlakeTwo256>::trie_root(&children[index]).as_bytes().to_vec(),
                );
            }
            state
        })
        .collect();
    let raw = runtime(true);
    let bodies: Vec<_> = (0..4)
        .map(|index| {
            if index == 0 || index == 2 {
                return Vec::new();
            }
            let preamble = if codes[(index - 1) as usize] == raw {
                Preamble::Bare(4)
            } else {
                Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Signed(
                    MultiAddress::Id(AccountId32::new([index as u8; 32])),
                    [7; 64],
                    (),
                )
            };
            let mut bytes = preamble.encode();
            bytes.extend(Call::Kept(KeptCall::Read(index)).encode());
            vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()]
        })
        .collect();
    // reason: history begins after the bootstrap block, so block 4091 bootstraps the state the
    // first history point 4092 leaves unchanged.
    let states: Vec<_> = core::iter::once(states[0].clone()).chain(states).collect();
    let children: Vec<_> = core::iter::once(children[0].clone()).chain(children).collect();
    let bodies: Vec<_> = core::iter::once(Vec::new()).chain(bodies).collect();
    let headers = shukuzo_test_support::history::headers(
        4091,
        sp_core::H256::zero(),
        states.iter().enumerate().map(|(index, state)| {
            (
                LayoutV1::<BlakeTwo256>::trie_root(state),
                BlakeTwo256::ordered_trie_root(
                    bodies[index].iter().map(Encode::encode).collect(),
                    StateVersion::V1,
                ),
            )
        }),
    );
    let forks: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
        .collect();
    let document = serde_json::to_vec(&spec::document(
        "generated",
        [(CODE.to_vec(), codes[0].clone())],
        &forks,
    ))
    .unwrap();
    let chain = Request::new(
        &document,
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0;
    let mut authority = chain.authority_set();
    let directory = scratch();
    let pruning = Pruning::default();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(pruning),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: crate::sync::testing::observed,
            },
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let finalized = authority.advance(&headers[..1], None).unwrap().unwrap();
    let mut rows: Vec<_> = states[0]
        .iter()
        .map(|(key, value)| {
            Ok(crate::Row {
                child: None,
                key: key.clone(),
                value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
            })
        })
        .collect();
    rows.extend(children[0].iter().map(|(key, value)| {
        Ok(crate::Row {
            child: Some(child.clone()),
            key: key.clone(),
            value: StorageBytes::hashed(value.clone()),
        })
    }));
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(rows.into_iter(), &finalized, None)
    }
    .unwrap();
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(4091..=4091));
    }
    for index in 1..5 {
        let changes = shukuzo_test_support::history::changes(&states[index - 1], &states[index]);
        let finalized = authority.advance(&headers[index..=index], None).unwrap().unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.commit(
                crate::Candidate {
                    changes: Unfinalized::new(
                        headers[index].clone(),
                        changes,
                        if children[index] == children[index - 1] {
                            Vec::new()
                        } else {
                            vec![(
                                child.storage_key().to_vec(),
                                vec![(
                                    b"key".to_vec(),
                                    children[index].get(b"key".as_slice()).cloned(),
                                )],
                            )]
                        },
                        StateVersion::V1,
                    ),
                    body: bodies[index].encode(),
                    version: StateVersion::V1,
                },
                &finalized,
            )
        }
        .unwrap();
        if index == 1 {
            let _closing = store.import_lock().upgradable_read();
            assert_eq!(store.close().unwrap(), Some(4092..=4092));
        }
    }
    (directory, store, document)
}

fn replace(store: &Store, kind: &Kind, from: u32, file: Option<File>) -> Option<File> {
    let _files = store.core().files.write();
    let write = store.core().db.begin_write().unwrap();
    let mut publication = store.core().facts();
    let previous = {
        let mut table = crate::store::tests::advance(&write, FILES).unwrap();
        let key = (kind.clone(), from);
        if let Some(file) = file {
            let record = crate::file::tests::record(store, file, kind, from);
            publication.insert(store.core(), &key, &record).unwrap();
            table.insert(key, record).unwrap().map(|previous| previous.value().file)
        } else {
            publication.remove(&key);
            table.remove(key).unwrap().map(|previous| previous.value().file)
        }
    };
    store.commit_flushed(write, publication).unwrap();
    previous
}

#[test]
fn unknown_block_names_the_block() {
    let code = runtime(false);
    let (_directory, store, _) = history(core::array::from_fn(|_| code.clone()));
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(4093..=4095)))
    }
    .unwrap();
    let head = store.authority_set().head().unwrap().clone();
    let entries = BTreeSet::from([entry("Written"), Entry::Main(Entry::of(CODE).into_owned())]);
    let history = |range: core::ops::RangeInclusive<u32>| {
        store
            .history(
                &head,
                &[crate::import::Requested {
                    entries: Some(entries.clone()),
                    blocks: range.clone(),
                }],
                None,
            )
            .and_then(|history| {
                let rows = history.rows(&entries, range, None)?;
                crate::availability::require(&rows, &entries)?;
                Ok(rows)
            })
    };
    let _ = history(4092..=4095).unwrap();
    let _ = history(4091..=4095).unwrap();
    let published = store.core().published.load();
    assert_eq!(published.published.states(4095), core::iter::once(4091..=4095).collect::<Vec<_>>());
    assert_eq!(published.published.unvalidated, Some(0..=4090));
    drop(published);
    let bootstrap =
        store.finalized(Some(&sp_runtime::generic::BlockId::Number(4091))).unwrap().unwrap();
    let state = sc_client_api::backend::Backend::state_at(
        &*store,
        bootstrap.hash(),
        sc_client_api::backend::TrieCacheContext::Untrusted,
    )
    .unwrap();
    let (row, _) = store.require_point(&head, &entry("Written"), 4091).unwrap().row(
        &key("Written", 0),
        Provenance::Applied,
        &mut shukuzo_core::memory::Charge::default(),
    );
    assert_eq!(
        row.unwrap().map(|row| crate::file::storage(row.payload())
            .unwrap()
            .unwrap()
            .bytes
            .to_vec()),
        sp_state_machine::Backend::storage(&state, &key("Written", 0)).unwrap()
    );
    for range in [4092..=4096, 4096..=4097] {
        let error = history(range).err().unwrap();
        assert!(matches!(error, StoreError::MissingHistory { block: 4096 }), "{error:?}");
        assert_eq!(error.kind(), ErrorKind::Unavailable);
    }
}

/// Admitting a point leases its block and names its entry without materializing availability
/// inventories, for an entry in closed files and for one the store has never written.
#[test]
fn point_admission_allocates_no_availability_inventory() {
    let code = runtime(false);
    let (_directory, store, _) = history(core::array::from_fn(|_| code.clone()));
    let head = store.authority_set().head().unwrap().clone();
    for entry in [entry("Written"), entry("Absent")] {
        let held = store.require_point(&head, &entry, 4092).unwrap();
        let (sources, _) =
            crate::tests::allocated(|| store.require_point(&head, &entry, 4092).unwrap());
        let calls = crate::tests::calls();
        // reason: the block already has a lease; only its kept intervals allocate.
        assert_eq!(calls, 1);
        drop((sources, held));
    }
}

#[test]
fn captured_reads_before_an_entrys_first_file_equal_the_sdk() {
    use crate::store::tests::{Signed, finalize, import};
    use sc_client_api::backend::{Backend as _, NewBlockState, TrieCacheContext};
    use sp_state_machine::Backend as _;

    let mut chain = Signed::new();
    chain.blocks_per_file = 32;
    chain.headers[0].number = 1;
    let directory = scratch();
    let store = chain.open(directory.path(), None);
    let key = [vec![0x91; 32], vec![1]].concat();
    let entry = Entry::Main(Entry::of(&key).into_owned());
    for number in 2..=63 {
        let parent = chain.headers.last().unwrap();
        let (header, changes) = if number == 50 {
            chain.child(&store, parent, (&key, vec![7; 64]), &[])
        } else {
            (shukuzo_test_support::history::child(parent, parent.state_root), Vec::new())
        };
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        chain.headers.push(header);
        store.close_all().unwrap();
    }
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::store::METADATA)
        .unwrap()
        .insert(crate::store::VALIDATED, 63)
        .unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    let head = store.finalized(None).unwrap().unwrap();
    let published = store.core().published.load_full();
    assert_eq!(published.published.complete, Some(1));
    assert_eq!(published.published.validated, Some(63));
    assert_eq!(published.published.states(63), vec![1..=63]);
    assert_eq!(published.published.drained(), 63);
    assert_eq!(published.published.first_kept, 0);
    assert!(published.published.catalogue.keys().any(|(kind, from)| {
        matches!(kind, Kind::Storage(Storage::Changes(current)) if current == &entry) && *from > 2
    }));
    let expected = store
        .state_at(chain.headers[1].hash(), TrieCacheContext::Untrusted)
        .unwrap()
        .storage(&key)
        .unwrap();
    assert_eq!(expected, None);
    let (ordinary, _) = store.require_point(&head, &entry, 2).unwrap().row(
        &key,
        Provenance::Applied,
        &mut shukuzo_core::memory::Charge::default(),
    );
    assert!(ordinary.unwrap().is_none());
    for requested in [Some(BTreeSet::from([entry.clone()])), None] {
        let captured = store
            .history(&head, &[crate::import::Requested { entries: requested, blocks: 1..=2 }], None)
            .unwrap();
        let mut rows = Vec::new();
        for (batch, _) in captured
            .point_rows(
                entry.clone(),
                2,
                key[..32].to_vec(),
                16,
                1 << 20,
                Provenance::Applied,
                shukuzo_core::memory::Charge::default(),
            )
            .unwrap()
        {
            rows.extend(batch.unwrap());
        }
        assert_eq!(rows, []);
        let (exact, _) = captured.point_row(
            &entry,
            2,
            &key,
            Provenance::Applied,
            &mut shukuzo_core::memory::Charge::default(),
        );
        assert!(exact.unwrap().is_none());
    }
}

#[test]
fn captured_entry_sets_keep_their_charges_until_drop() {
    let code = runtime(false);
    let (_directory, store, _) = history(core::array::from_fn(|_| code.clone()));
    let head = store.finalized(None).unwrap().unwrap();
    let budget = super::budget();
    let blocks = 4092..=4095;
    let captured = store
        .history(
            &head,
            &[crate::import::Requested { entries: None, blocks: blocks.clone() }],
            Some(&budget),
        )
        .unwrap();
    // reason: initialize the shared captured source selection before measuring the
    // allocation charged to each returned entry set.
    drop(captured.entries(&blocks).unwrap());
    let before = budget.remaining();
    let (first, first_charge) = captured.entries(&blocks).unwrap();
    assert!(!first.is_empty());
    let after_first = budget.remaining();
    assert!(after_first < before, "the first set retains its charge");
    let second = captured.entries(&blocks).unwrap();
    assert!(first.iter().eq(second.0.iter()));
    let after_second = budget.remaining();
    assert_eq!(before - after_first, after_first - after_second);
    let mut first = first.into_iter();
    assert_eq!(first.next().as_ref(), second.0.first());
    assert_eq!(budget.remaining(), after_second);
    drop((first, first_charge));
    assert_eq!(budget.remaining(), after_first);
    drop(captured);
    assert!(budget.remaining() < budget.limit(), "the second set lives");
    drop(second);
    assert_eq!(budget.remaining(), budget.limit());
}

#[test]
fn captured_history_keeps_its_original_sources() {
    let code = runtime(false);
    let (directory, store, _) = history(core::array::from_fn(|_| code.clone()));
    let head = store.authority_set().head().unwrap().clone();
    let entries = BTreeSet::from([entry("Written")]);
    let absent = BTreeSet::from([entry("Absent")]);
    let range = 4092..=4095;
    let snapshots: Vec<_> = [CODE]
        .into_iter()
        .map(|key| {
            let kind = Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(key).into_owned())));
            let file = replace(&store, &kind, 4092, None).unwrap();
            (kind, file)
        })
        .collect();
    let open = store
        .history(
            &head,
            &[crate::import::Requested { entries: Some(absent.clone()), blocks: 4095..=4095 }],
            None,
        )
        .unwrap();
    let rows = open.rows(&absent, 4095..=4095, None).unwrap();
    assert!(rows.iter().all(|row| absent.iter().all(|entry| row.absent.contains(entry))));
    drop(open);
    for (kind, file) in snapshots {
        let _ = replace(&store, &kind, 4092, Some(file));
    }
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(4093..=4095)))
    }
    .unwrap();
    super::record_written(
        &store,
        Storage::Snapshot(Entry::Extrinsics),
        crate::file::Range::Snapshot(4095),
    );
    let expected = store.availability(range.clone()).unwrap();
    let captured = store
        .history(
            &head,
            &[
                crate::import::Requested { entries: None, blocks: range.clone() },
                crate::import::Requested { entries: Some(absent.clone()), blocks: 4093..=4095 },
            ],
            None,
        )
        .unwrap();
    assert_eq!(captured.rows(&BTreeSet::new(), range.clone(), None).unwrap(), expected);
    let rows = captured.rows(&absent, 4093..=4095, None).unwrap();
    crate::availability::require(&rows, &absent).unwrap();
    assert!(rows.as_slice().iter().all(
        |crate::availability::Row { available, absent: empty, .. }| {
            absent.iter().all(|entry| available.contains(entry) && empty.contains(entry))
        }
    ));
    let read = || {
        let rows = captured.rows(&entries, range.clone(), None).unwrap();
        let mut input = captured
            .scan(&Kind::Storage(Storage::Changes(entry("Written"))), range.clone())
            .unwrap();
        let mut values = Vec::new();
        while let Some(page) = input
            .read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)
            .unwrap()
        {
            values.extend(
                page.into_iter().map(|row| (row.key().to_vec(), row.block, row.payload().to_vec())),
            );
        }
        (rows, values)
    };
    let expected = read();
    let kind = Kind::Storage(Storage::Changes(entry("Written")));
    let file = replace(&store, &kind, 4092, None).unwrap();
    let _ = store.prune().unwrap();
    assert!(directory.path().join(file.name()).exists());
    assert_eq!(read(), expected);
    let _ = replace(&store, &kind, 4092, Some(file));
    assert_eq!(read(), expected);
    let retiring = crate::pin::identity(store.core(), &(kind.clone(), 4092), &file).unwrap();
    let _ = replace(&store, &kind, 4092, None);
    drop(captured);
    {
        let _files = store.core().files.write();
        retiring.retire();
    }
    drop(retiring);
    let _ = store.prune().unwrap();
    // reason: a packed file is deleted once no catalogue row names it; other entries' regions
    // of the same closing keep it.
    let named = store
        .core()
        .published
        .load()
        .published
        .catalogue
        .iter()
        .any(|(_, record)| record.record().file == file);
    assert_eq!(directory.path().join(file.name()).exists(), named);
}

#[test]
fn point_read_counters_survive_admission_failure_and_empty_output() {
    let code = runtime(false);
    let (_directory, store, _) = history(core::array::from_fn(|_| code.clone()));
    {
        let _closing = store.import_lock().upgradable_read();
        let _ = store.close().unwrap();
    }
    let head = store.authority_set().head().unwrap().clone();
    let entry = entry("Written");
    let captured = store
        .history(
            &head,
            &[crate::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: 4092..=4093,
            }],
            None,
        )
        .unwrap();
    // Each refusal after a point's reader exists records that reader: the refusals that record
    // one are a suffix of the point's admissions.
    let refusals = |block, query: &[u8]| {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let mut admit = crate::tests::observed_charge(move |_| {
            let _ = count.fetch_add(1, Ordering::Relaxed);
            true
        });
        store.core().cache.clear();
        let (value, reads) =
            captured.point_row(&entry, block, query, Provenance::Applied, &mut admit);
        let row = value.unwrap().unwrap();
        assert_eq!(admit.bytes(), row.bytes(), "the readers' workspace ends with the read");
        assert!(reads.iter().any(
            |crate::import::cursor::FileReads {
                 file: _,
                 bytes,
                 payloads: _,
                 metadata: _,
                 cached: _,
             }| *bytes > 0
        ));
        assert_eq!(
            reads
                .iter()
                .map(
                    |crate::import::cursor::FileReads {
                         file: _,
                         bytes: _,
                         payloads: pages,
                         metadata: _,
                         cached: _,
                     }| pages
                )
                .sum::<u64>(),
            1,
            "a point decodes the one page holding its run and its value"
        );
        assert!(calls.load(Ordering::Relaxed) > 0);
        let recorded: Vec<bool> = (1..=calls.load(Ordering::Relaxed))
            .map(|refusal| {
                let calls = AtomicUsize::new(0);
                let mut admit = crate::tests::observed_charge(move |_| {
                    calls.fetch_add(1, Ordering::Relaxed) + 1 != refusal
                });
                let (value, reads) =
                    captured.point_row(&entry, block, query, Provenance::Applied, &mut admit);
                let error = value.unwrap_err();
                assert_eq!(error.kind(), ErrorKind::Exhausted);
                assert!(matches!(error, StoreError::InsufficientMemory), "{error:?}");
                assert!(
                    reads.len() <= 1
                        && reads.iter().all(
                            |crate::import::cursor::FileReads {
                                 file: _,
                                 bytes: _,
                                 payloads: pages,
                                 metadata: _,
                                 cached: _,
                             }| *pages <= 1
                        ),
                    "a refused point decodes at most the page holding its run: its value is on \
                     that page, so no page is decoded after the search's charges: {reads:?}"
                );
                !reads.is_empty()
            })
            .collect();
        let first = recorded.partition_point(|recorded| !recorded);
        assert!(recorded[first..].iter().all(|recorded| *recorded), "{recorded:?}");
        recorded.len() - first
    };
    // The snapshot point's reader exists only for its search charge.
    assert_eq!(refusals(4092, &key("Written", 0)), 1);
    // A recorded changes point gets its flat row, then reads its range's Keys run: the two
    // charges after its reader exists, the search and the run, each record that reader.
    assert_eq!(refusals(4093, &key("Written", 1)), 2);
    // reason: the files' identities keep their checked PageIndex, so an empty output records
    // each file whose kept fences hold its prefix, and a file whose fences do not is never opened.
    let searched = |block, prefix: Vec<u8>| {
        store.core().cache.clear();
        let rows = captured
            .point_rows(
                entry.clone(),
                block,
                prefix,
                8,
                1 << 20,
                Provenance::Applied,
                shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
        let mut files = Vec::new();
        for (rows, reads) in rows {
            assert_eq!(rows.unwrap(), []);
            files.extend(reads.into_iter().map(
                |crate::import::cursor::FileReads {
                     file,
                     bytes,
                     payloads: _,
                     metadata: _,
                     cached: _,
                 }| (file, bytes),
            ));
        }
        files
    };
    let mut between = key("Written", 1);
    between.extend_from_slice(b"absent point counter control");
    assert_ne!(searched(4093, between), []);
    let mut past = encode_storage_key_prefix("Kept", "Written").to_vec();
    past.extend_from_slice(b"absent point counter control");
    let skipped = searched(4092, past);
    assert!(skipped.is_empty(), "{skipped:?}");
}

/// A direct block capture waits for its lease before taking the files lock. A client History
/// takes the immutable publication without joining the lease queue.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test holds the removal claim while each capture waits for its lease"
)]
fn captures_lease_before_the_files_lock() {
    let code = runtime(false);
    let (_directory, store, _) = history(core::array::from_fn(|_| code.clone()));
    let head = store.authority_set().head().unwrap().clone();
    let blocks = 4092..=head.header().number;
    let inputs = [crate::import::Requested {
        entries: Some(BTreeSet::from([entry("Written")])),
        blocks: blocks.clone(),
    }];
    let capture = || drop(store.blocks(&head, blocks.clone(), None).unwrap());
    std::thread::scope(|scope| {
        let claim = store.core().claim_below(u32::MAX).expect("no lease exists");
        let capturing = scope.spawn(|| store.history(&head, &inputs, None));
        let started = std::time::Instant::now();
        while !capturing.is_finished()
            && crate::store::tests::waiting(&store) == 0
            && started.elapsed() < Duration::from_secs(10)
        {
            std::thread::yield_now();
        }
        let finished = capturing.is_finished();
        drop(claim);
        drop(capturing.join().unwrap().unwrap());
        assert!(finished, "a client history waited for a lease");
    });
    std::thread::scope(|scope| {
        let claim = store.core().claim_below(u32::MAX).expect("no lease exists");
        let capturing = scope.spawn(capture);
        let started = std::time::Instant::now();
        while crate::store::tests::waiting(&store) != 1 {
            if capturing.is_finished() {
                capturing.join().unwrap();
                panic!("capture completed without waiting for its lease");
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "capture did not wait for its lease"
            );
            std::thread::yield_now();
        }
        assert!(
            store.core().files.try_write().is_some(),
            "a capture waiting for its lease holds no files lock"
        );
        drop(claim);
        capturing.join().unwrap();
    });
}

/// Headers, bodies, history points and point cursors use their captured sources while closing
/// or pruning holds the files lock, before and after closing has moved the open rows into files.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the thread that reads while it holds the files lock."
)]
fn captured_reads_take_no_files_lock() {
    let code = runtime(false);
    let (_directory, store, _) = history(core::array::from_fn(|_| code.clone()));
    let head = store.authority_set().head().unwrap().clone();
    let blocks = 4092..=head.header().number;
    let written = entry("Written");
    let captured = store.blocks(&head, blocks.clone(), None).unwrap();
    let history = store
        .history(
            &head,
            &[crate::import::Requested {
                entries: Some(BTreeSet::from([written.clone()])),
                blocks: blocks.clone(),
            }],
            None,
        )
        .unwrap();
    let read = || {
        let mut admit = shukuzo_core::memory::Charge::default();
        let headers = captured
            .headers(blocks.clone(), crate::import::Direction::Forward, &mut admit, None)
            .map(|row| row.unwrap().header.number)
            .collect::<Vec<_>>();
        assert_eq!(headers, blocks.clone().collect::<Vec<_>>());
        assert!(!captured.bodies(blocks.clone(), &mut admit).unwrap().is_empty());
        for (block, account) in [(4093, 1), (*blocks.end(), 3)] {
            let (value, _) = history.point_row(
                &written,
                block,
                &key("Written", account),
                Provenance::Reported,
                &mut admit,
            );
            assert!(value.unwrap().is_some(), "point at {block}");
        }
        let mut prefix = encode_storage_key_prefix("Kept", "Written").to_vec();
        prefix.extend_from_slice(b"absent point counter control");
        for (rows, _) in history
            .point_rows(
                written.clone(),
                4093,
                prefix,
                8,
                1 << 20,
                Provenance::Reported,
                shukuzo_core::memory::Charge::default(),
            )
            .unwrap()
        {
            assert_eq!(rows.unwrap(), []);
        }
    };
    let unlocked = |closed: bool| {
        // reason: the receiver outlives the scope's join, so a reader released after the timeout
        // still delivers its result.
        let (sent, received) = std::sync::mpsc::sync_channel(1);
        std::thread::scope(|scope| {
            // reason: the guard lives inside the scope, so a timed-out reader is released by the
            // unwinding guard before the scope joins it.
            let guard = store.core().files.write();
            let _ = scope.spawn(|| {
                read();
                sent.send(()).unwrap();
            });
            let read = received.recv_timeout(Duration::from_secs(10));
            drop(guard);
            read
        })
        .unwrap_or_else(|_| {
            panic!("captured reads complete while the files lock is held, closed: {closed}")
        });
    };
    unlocked(false);
    {
        let _closing = store.import_lock().upgradable_read();
        let _ = store.close().unwrap();
    }
    assert!(
        store
            .core()
            .published
            .load()
            .published
            .catalogue
            .keys()
            .any(|(kind, _)| matches!(kind, Kind::Chain(crate::file::Chain::Block))),
        "closing moves the captured blocks into files"
    );
    unlocked(true);
}

/// A historical point read of closed history borrows its publication's identities and shares
/// none; a diff, which scans the changes after a block and then reads the block's old values,
/// shares each file it reads once: the changes cursor's retained opened-region pin, and the
/// snapshot selection and the point-file reader of the old values. SQL's point reads and
/// `storage_diff` read through these.
#[test]
fn point_reads_share_no_identity_and_value_reads_share_each_file_once() {
    use core::ops::ControlFlow;

    use crate::probe::Site;
    use crate::probe::tests::counted;

    let code = runtime(false);
    let (_directory, store, _) = history(core::array::from_fn(|_| code.clone()));
    {
        let _closing = store.import_lock().upgradable_read();
        let _ = store.close().unwrap();
    }
    let head = store.authority_set().head().unwrap().clone();
    let blocks = 4092..=head.header().number;
    let written = entry("Written");
    let history = store
        .history(
            &head,
            &[crate::import::Requested {
                entries: Some(BTreeSet::from([written.clone()])),
                blocks: blocks.clone(),
            }],
            None,
        )
        .unwrap();
    let mut admit = shukuzo_core::memory::Charge::default();
    let mut shared = Vec::new();
    for account in [1, 2] {
        let clones = counted(Site::IdentityShared);
        let (value, _) = history.point_row(
            &written,
            4093,
            &key("Written", account),
            Provenance::Reported,
            &mut admit,
        );
        let _ = value.unwrap();
        shared.push(counted(Site::IdentityShared) - clones);
    }
    let mut requested = [(Box::<[u8]>::from(key("Written", 1)), None::<Option<Box<[u8]>>>)];
    let clones = counted(Site::IdentityShared);
    let mut changes =
        history.scan(&Kind::Storage(Storage::Changes(written.clone())), 4094..=4094).unwrap();
    while changes
        .read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)
        .unwrap()
        .is_some()
    {}
    let visited = history
        .values(
            &written,
            4093,
            &mut requested,
            Option::is_none,
            |row, value| {
                *row = Some(value.map(Box::from));
                ControlFlow::<()>::Continue(())
            },
            &mut admit,
        )
        .unwrap();
    shared.push(counted(Site::IdentityShared) - clones);
    assert_eq!(visited, ControlFlow::Continue(()));
    assert!(requested[0].1.is_some());
    assert_eq!(shared, [0, 0, 3], "the identities each read shares");
}

#[test]
fn open_row_count_decodes_nothing() {
    let code = runtime(false);
    let (_directory, store, _) = history(core::array::from_fn(|_| code.clone()));
    let head = store.authority_set().head().unwrap().clone();
    let written = entry("Written");
    let captured = store
        .history(
            &head,
            &[crate::import::Requested {
                entries: Some(BTreeSet::from([written.clone()])),
                blocks: 4093..=4095,
            }],
            None,
        )
        .unwrap();
    let metadata =
        crate::runtime::Code::new(&code, store.chain().executor()).unwrap().metadata().unwrap();
    let crate::schema::FileSchema::Storage(storage) =
        captured.declaration(&written, &metadata, &(4093..=4095)).unwrap().unwrap()
    else {
        panic!("storage declaration")
    };
    let Entry::Main(key) = &written else { panic!("main storage entry") };
    let read = |prefix: &[u8], columns: Option<&[usize]>| {
        crate::probe::tests::clear(crate::probe::Site::ChangesDecoded);
        let mut reader =
            captured.scan(&Kind::Storage(Storage::Changes(written.clone())), 4093..=4095).unwrap();
        let mut count = 0;
        while let Some(mut rows) = reader
            .read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)
            .unwrap()
        {
            rows.retain(|row| {
                row.key().strip_prefix(key.bytes()).is_some_and(|suffix| suffix.starts_with(prefix))
            });
            if rows.is_empty() {
                continue;
            }
            let versions = crate::tests::versions(&rows);
            let batch = crate::import::batch(
                &written,
                &versions,
                crate::import::Keys::Suffix,
                crate::import::Empty::Include,
            )
            .unwrap();
            if columns.is_some_and(<[usize]>::is_empty) {
                count += crate::import::count(&written, &versions, crate::import::Empty::Include)
                    .unwrap();
            } else {
                let admit = shukuzo_core::memory::Charge::default();
                count += storage
                    .decode_batches(batch, admit)
                    .unwrap()
                    .map(|batch| batch.unwrap().num_rows())
                    .sum::<usize>();
            }
        }
        (count, crate::probe::tests::counted(crate::probe::Site::ChangesDecoded))
    };
    // reason: each open block deletes the previous account's row and writes the next one.
    assert_eq!(read(&[], Some(&[])), (6, 0));
    assert_eq!(read(&[], None), (6, 6));
    assert_eq!(read(&[2; 32], None), (2, 2));
    assert_eq!(read(&[2; 32], Some(&[])), (2, 0));
}

#[test]
fn history_point_reads_refuse_invalid_limits_entries_and_keys() {
    let chain = crate::store::tests::Signed::new();
    let directory = scratch();
    let store = chain.open(directory.path(), None);
    let head = store.finalized(None).unwrap().unwrap();
    let number = head.header().number;
    let code = Entry::Main(Entry::of(CODE).into_owned());
    let captured = store
        .history(
            &head,
            &[crate::import::Requested {
                entries: Some(BTreeSet::from([code.clone()])),
                blocks: number..=number,
            }],
            None,
        )
        .unwrap();
    let (value, _) = captured.point_row(
        &code,
        number,
        CODE,
        Provenance::Applied,
        &mut shukuzo_core::memory::Charge::default(),
    );
    assert!(value.unwrap().is_some());
    let before = crate::store::tests::finalization::snapshot(&store);
    let published = store.core().published.load_full();
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let mut admit = crate::tests::observed_charge(move |_| {
        let _ = counted.fetch_add(1, Ordering::Relaxed);
        true
    });
    let refused = |error: StoreError, expected: StoreError| {
        assert_eq!(error.kind(), ErrorKind::Request);
        assert_eq!(core::mem::discriminant(&error), core::mem::discriminant(&expected), "{error}");
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
        assert!(Arc::ptr_eq(&store.core().published.load_full(), &published));
    };
    for (entry, prefix, rows, bytes, cause) in [
        (code.clone(), CODE.to_vec(), 0, 1024, StoreError::InvalidLimit),
        (code.clone(), CODE.to_vec(), 1, 0, StoreError::InvalidLimit),
        (code.clone(), b":other".to_vec(), 1, 1024, StoreError::InvalidPrefix),
        (code.clone(), Vec::new(), 1, 1024, StoreError::InvalidPrefix),
        (Entry::Extrinsics, Vec::new(), 1, 1024, StoreError::InvalidSource),
        (
            Entry::Index(scale_info::Path::from_segments_unchecked(["Example".into()])),
            Vec::new(),
            1,
            1024,
            StoreError::InvalidSource,
        ),
    ] {
        let error = captured
            .point_rows(entry, number, prefix, rows, bytes, Provenance::Applied, admit.split(0))
            .map(|_| ())
            .unwrap_err();
        refused(error, cause);
    }
    let (value, reads) =
        captured.point_row(&code, number, b":other", Provenance::Applied, &mut admit);
    refused(value.unwrap_err(), StoreError::InvalidPrefix);
    assert_eq!(reads, []);
    for kind in [Kind::Chain(crate::file::Chain::Block), Kind::Chain(crate::file::Chain::Merkle)] {
        let error = captured.scan(&kind, number..=number).map(|_| ()).unwrap_err();
        refused(error, StoreError::InvalidSource);
    }
}

/// What the store serves from [`history`]: each block's header and body, and each kept block's
/// state, iterated and read key by key.
fn served(store: &Arc<Store>) -> Vec<String> {
    let mut served = Vec::new();
    for number in 4091..=4095 {
        let hash = store.hash(number).unwrap().unwrap();
        let header = store.header(hash).unwrap().unwrap();
        served.push(format!("{header:?} {:?}", store.body(hash).unwrap()));
        if number == 4095 {
            continue;
        }
        let state = sc_client_api::Backend::state_at(
            &**store,
            hash,
            sc_client_api::TrieCacheContext::Untrusted,
        )
        .unwrap();
        let merkle = state.merkle().unwrap();
        assert_eq!(merkle.root(), header.state_root);
        let genesis = store.chain().genesis_hash();
        let rows = crate::state::kept::HistoryRows::<crate::file::Row>::new(
            &Arc::new(crate::state::kept::Publication::current(store.core())),
            &genesis,
            Some(number),
            crate::state::kept::Entries::Listed(merkle.clone()),
            None,
            &(core::ops::Bound::Unbounded, core::ops::Bound::Unbounded),
        )
        .unwrap()
        .map(Result::unwrap)
        .collect::<Vec<_>>();
        for (key, value) in &rows {
            assert_eq!(
                crate::state::kept::get(
                    &crate::state::kept::Publication::current(store.core()),
                    &genesis,
                    Some(number),
                    Some(merkle),
                    None,
                    None,
                    key,
                )
                .unwrap()
                .map(|found| found.value)
                .as_ref(),
                Some(value)
            );
        }
        served.push(format!("{number} {rows:?}"));
    }
    served
}

/// A store that reopens without its runtime facts, which commit unflushed, prepares them on
/// their first use and then serves, keeps and derives what the store that prepared them did.
#[test]
fn lazy_runtime_preparation_serves_what_the_store_served() {
    let code = runtime(false);
    let (directory, store, _document) =
        history([code.clone(), code.clone(), code.clone(), code.clone()]);
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(4093..=4095));
    }
    let kept = |store: &Store| store.files(None, 0, u32::MAX).unwrap();
    let (kept_before, served_before, derived_before) =
        (kept(&store), served(&store), crate::store::tests::derived(&store));
    let prepared = crate::runtime::PREPARED.name();
    assert!(!derived_before[prepared].is_empty(), "the history prepared its runtime");
    let chain = Arc::clone(store.chain());
    drop(store);
    let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    write.open_table(crate::runtime::PREPARED).unwrap().retain(|_, _| false).unwrap();
    write.open_table(crate::runtime::METADATA_IDENTITIES).unwrap().retain(|_, _| false).unwrap();
    write.commit().unwrap();
    drop(db);
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        None,
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    assert_eq!(crate::store::tests::derived(&store)[prepared], Vec::<String>::new());
    let _ = store.runtime(&code).unwrap().metadata().unwrap();
    assert_eq!(kept(&store), kept_before);
    assert_eq!(served(&store), served_before);
    assert_eq!(crate::store::tests::derived(&store), derived_before);
}
