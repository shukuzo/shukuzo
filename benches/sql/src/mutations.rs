//! Generated main/child storage histories with SDK roots and snapshots at every block.
//! A persistent key outside the selected prefix keeps each entry nonempty, so closing changes
//! physical placement without adding whole-entry absence facts. Selected values distinguish
//! deletions, literal empty bytes and ordinary bytes. Earlier ranges close during import; the
//! complete range 32..=63 remains open for subsequent closing.
use core::num::NonZeroU32;
use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use frame_decode::storage::encode_storage_key_prefix;
use parity_scale_codec::Encode as _;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::availability::Provenance;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::BATCH_BYTES;
use shukuzo_store::runtime::HostFunctions;
use shukuzo_store::{Store, Unfinalized, file};
use shukuzo_test_support::spec;
use shukuzo_test_utils::directory::Scratch;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::well_known_keys::{CODE, HEAP_PAGES};
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::{LayoutV1, TrieConfiguration as _};

use crate::{memory, small};

pub(crate) const LAST: u32 = 63;
const CHILD: &[u8] = b"generated";

pub(crate) struct Built {
    pub store: Arc<Store>,
    pub states: Vec<BTreeMap<Vec<u8>, Vec<u8>>>,
    pub prefix: Vec<u8>,
    pub trie: Vec<u8>,
    pub entry: Entry,
    _directory: Scratch,
}

pub(crate) fn build(count: u32, child: bool) -> Built {
    let entry_prefix = encode_storage_key_prefix("Measure", "Raw");
    let prefix = [entry_prefix.as_slice(), &[0]].concat();
    let mut data = (0..count)
        .map(|id| ([prefix.as_slice(), &id.to_be_bytes()].concat(), (100 + id).encode()))
        .collect::<BTreeMap<_, _>>();
    let _ = data.insert([entry_prefix.as_slice(), &[1]].concat(), b"anchor".to_vec());
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::empty_metadata(),
    );
    let mut main = BTreeMap::from([(CODE.to_vec(), code), (HEAP_PAGES.to_vec(), 64_u64.encode())]);
    let child_info = ChildInfo::new_default(CHILD);
    let root_key = child_info.prefixed_storage_key().to_vec();
    if child {
        let _ = main.insert(
            root_key.clone(),
            LayoutV1::<BlakeTwo256>::trie_root(&data).as_bytes().to_vec(),
        );
    } else {
        main.extend(data.clone());
    }
    let initial_main = main.clone();
    let initial_data = data.clone();
    let mut states = vec![data.clone()];
    let mut roots = vec![LayoutV1::<BlakeTwo256>::trie_root(&main)];
    let mut changes = Vec::new();
    for number in 1..=LAST {
        let mut writes = Vec::new();
        for id in 0..count {
            let key = [prefix.as_slice(), &id.to_be_bytes()].concat();
            let value = if (number + id) % 3 == 1 {
                None
            } else if number % 5 == 0 {
                Some(Vec::new())
            } else {
                Some((1000 + number * count + id).encode())
            };
            match &value {
                Some(value) => {
                    let _ = data.insert(key.clone(), value.clone());
                }
                None => {
                    let _ = data.remove(&key);
                }
            }
            if !child {
                match &value {
                    Some(value) => {
                        let _ = main.insert(key.clone(), value.clone());
                    }
                    None => {
                        let _ = main.remove(&key);
                    }
                }
            }
            writes.push((key, value));
        }
        if child {
            let _ = main.insert(
                root_key.clone(),
                LayoutV1::<BlakeTwo256>::trie_root(&data).as_bytes().to_vec(),
            );
        }
        roots.push(LayoutV1::<BlakeTwo256>::trie_root(&main));
        states.push(data.clone());
        changes.push(writes);
    }
    let headers = shukuzo_test_support::history::chain(0, Default::default(), roots);
    let forks = headers
        .iter()
        .enumerate()
        .map(|(set, header)| spec::fork(set as u64, (header.hash(), header.number)))
        .collect::<Vec<_>>();
    let mut top = initial_main.clone();
    if child {
        let _ = top.remove(&root_key);
    }
    let mut document = spec::document("generated", top, &forks);
    if child {
        let values = initial_data
            .iter()
            .map(|(key, value)| {
                (
                    format!("0x{}", hex::encode(key)),
                    serde_json::Value::String(format!("0x{}", hex::encode(value))),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        document["genesis"]["raw"]["childrenDefault"][format!("0x{}", hex::encode(CHILD))] =
            serde_json::Value::Object(values);
    }
    let executor = shukuzo_test_support::runtime::executor::<HostFunctions>(
        sc_executor::DEFAULT_HEAP_ALLOC_PAGES,
    );
    let (chain, _) =
        Request::new(&serde_json::to_vec(&document).unwrap(), &executor, NonZeroU32::new(32))
            .unwrap();
    let (directory, store) = small::open(chain);
    let mut authorities = store.authority_set();
    let mut finalized = headers
        .iter()
        .map(|header| authorities.advance(core::slice::from_ref(header), None).unwrap().unwrap());
    let body = shukuzo_test_support::history::empty_body();
    {
        let mut rows = initial_main
            .into_iter()
            .map(|(key, value)| {
                Ok(shukuzo_store::Row {
                    child: None,
                    key,
                    value: StorageBytes { hashed: value.len() >= 33, bytes: value },
                })
            })
            .collect::<Vec<_>>();
        if child {
            rows.extend(initial_data.into_iter().map(|(key, value)| {
                Ok(shukuzo_store::Row {
                    child: Some(child_info.clone()),
                    key,
                    value: StorageBytes { hashed: value.len() >= 33, bytes: value },
                })
            }));
        }
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows.into_iter(), &finalized.next().unwrap(), Some(&body)).unwrap();
    }
    for ((header, writes), finalized) in headers[1..].iter().zip(changes).zip(finalized) {
        store.close_each(|| (), |(), _| {}).unwrap();
        let (main, children) =
            if child { (Vec::new(), vec![(CHILD.to_vec(), writes)]) } else { (writes, Vec::new()) };
        let _import = store.import_lock().write();
        let _ = store
            .commit(
                shukuzo_store::Candidate {
                    changes: Unfinalized::new(
                        header.clone(),
                        main,
                        children,
                        StateVersion::V1,
                        shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                    ),
                    body: body.clone(),
                    version: StateVersion::V1,
                },
                &finalized,
            )
            .unwrap();
    }
    let trie = if child { root_key } else { Vec::new() };
    let entry = if child {
        Entry::Child(CHILD.to_vec().into_boxed_slice())
    } else {
        Entry::Main(Entry::of(&prefix).into_owned())
    };
    Built { store, states, prefix, trie, entry, _directory: directory }
}

impl Built {
    /// Initial values followed by native changes, keeping their read charge through the fold.
    pub(crate) fn versions(
        &self,
        head: &Finalized,
        through: u32,
        pool: &Arc<dyn MemoryPool>,
    ) -> (Vec<file::Row>, Arc<MemoryReservation>) {
        let captured = self
            .store
            .history(
                head,
                &[shukuzo_store::import::Requested {
                    entries: None,
                    blocks: 0..=head.header().number,
                }],
                Some(&memory::budget(pool)),
            )
            .unwrap();
        let reading = Arc::new(MemoryConsumer::new("raw versions").register(pool));
        let mut rows = Vec::new();
        {
            let admit = memory::admission("initial raw point", pool);
            for (batch, _) in captured
                .point_rows(
                    self.entry.clone(),
                    0,
                    self.prefix.clone(),
                    8192,
                    BATCH_BYTES,
                    Provenance::Reported,
                    admit,
                )
                .unwrap()
            {
                let batch = batch.unwrap();
                reading
                    .try_grow(
                        batch.iter().map(file::Row::capacity).sum::<usize>()
                            + batch.len() * size_of::<file::Row>() * 2,
                    )
                    .unwrap();
                rows.extend(batch);
            }
        }
        if through != 0 {
            let mut scan = captured
                .scan(
                    &file::Kind::Storage(file::Storage::Changes(self.entry.clone())),
                    1..=through,
                    0,
                )
                .unwrap();
            scan.restrict_prefix(self.prefix.clone()).unwrap();
            let current = MemoryConsumer::new("raw cursor output").register(pool);
            loop {
                let batch = {
                    let mut workspace = memory::admission("cursor workspace", pool);
                    scan.read_with(
                        &mut workspace,
                        &|bytes| {
                            current.try_resize(bytes).map_err(|err| {
                                shukuzo_store::StoreError::MemoryAdmission(Box::new(err))
                            })
                        },
                        None,
                    )
                    .unwrap()
                };
                let Some(batch) = batch else { break };
                // The saved versions outlive this cursor batch; its own reservation then
                // keeps only the cursor's retained metadata, not temporary workspace.
                reading
                    .try_grow(
                        batch.iter().map(file::Row::capacity).sum::<usize>()
                            + batch.len() * size_of::<file::Row>() * 2,
                    )
                    .unwrap();
                rows.extend(batch);
                current.try_resize(scan.retained_output_bytes().unwrap()).unwrap();
            }
        }
        (rows, reading)
    }

    /// Compare complete native versions, including deletions and empty values, to SDK states.
    pub(crate) fn verify(&self, head: &Finalized) -> Vec<file::Row> {
        let (mut rows, _reading) = self.versions(head, LAST, &memory::pool());
        rows.sort_by(|left, right| left.key().cmp(right.key()).then(left.block.cmp(&right.block)));
        let actual = rows
            .iter()
            .map(|row| {
                let value = file::storage(row.payload()).unwrap().map(
                    |StorageBytes { hashed, bytes: value }| {
                        assert!(!hashed);
                        value.to_vec()
                    },
                );
                (row.key().to_vec(), row.block, value)
            })
            .collect::<Vec<_>>();
        let mut expected = Vec::new();
        for key in self.states[0].keys().filter(|key| key.starts_with(&self.prefix)) {
            expected.push((key.clone(), 0, self.states[0].get(key).cloned()));
            for block in 1..=LAST as usize {
                if self.states[block - 1].get(key) != self.states[block].get(key) {
                    expected.push((
                        key.clone(),
                        block as u32,
                        self.states[block].get(key).cloned(),
                    ));
                }
            }
        }
        expected.sort_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
        assert_eq!(actual, expected);
        rows
    }
}
