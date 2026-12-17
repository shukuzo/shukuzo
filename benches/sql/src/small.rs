use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, FixedSizeBinaryBuilder, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use frame_metadata::v14::StorageHasher;
use shukuzo_core::block::Header;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::code::declared::{self, Held};
use shukuzo_store::import::Requested;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::spec;
use shukuzo_test_utils::directory::Scratch;

pub(crate) fn store() -> (Scratch, Arc<Store>) {
    let executor = shukuzo_test_support::runtime::executor();
    let files = NonZeroU32::new(32).unwrap();
    let (genesis, storage) =
        Request::try_new(&spec::small(&[spec::small_genesis()]), &executor, Some(files), None)
            .unwrap();
    let header = Header {
        number: 100,
        parent_hash: Default::default(),
        state_root: genesis.genesis().state_root,
        extrinsics_root: genesis.genesis().extrinsics_root,
        digest: Default::default(),
    };
    let forks = [spec::fork(0, (header.hash(), header.number))];
    let (chain, _) = Request::try_new(&spec::small(&forks), &executor, Some(files), None).unwrap();
    let (directory, store) = open(chain);
    let finalized = store.authority_set().advance(&[header], None).unwrap().unwrap();
    {
        let _import = store.import_lock().write();
        let rows = storage.top.into_iter().map(|(key, value)| {
            Ok(shukuzo_store::Row {
                child: None,
                key,
                value: StorageBytes { hashed: value.len() >= 33, bytes: value },
            })
        });
        let _ = store.bootstrap(rows, finalized.header(), None).unwrap();
    }
    (directory, store)
}

pub(crate) fn open(chain: Request) -> (Scratch, Arc<Store>) {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::issue,
            budgets: shukuzo_store::Budgets { cache_bytes: 8 << 20 },
        },
        None,
        &shukuzo_store::testing::RANDOMNESS,
    )
    .unwrap();
    (directory, store)
}

pub(crate) fn places<F: Fn(&str)>(store: &Arc<Store>, range: RangeInclusive<u32>, run: F) {
    let head = store.finalized(None).unwrap().unwrap();
    let blocks = store.first_complete_block().unwrap()..=*range.end();
    let sources = || {
        let entries: BTreeSet<Entry> = store
            .availability(blocks.clone(), head.header().number)
            .unwrap()
            .iter()
            .flat_map(|row| row.available.iter())
            .filter(|entry| matches!(entry, Entry::Main(_) | Entry::Child(_)))
            .cloned()
            .collect();
        let requested = [Requested { entries: entries.clone(), blocks: blocks.clone() }];
        let history = store.history(&head, &requested, None).unwrap();
        let mut files = 0;
        for entry in &entries {
            history
                .scan_sources(entry, blocks.clone(), |_, _| {
                    files += 1;
                    Ok(())
                })
                .unwrap();
        }
        files
    };
    let files = sources();
    assert!(files > 0);
    run("open");
    assert_eq!(store.close().unwrap(), Some(range));
    store.close_all().unwrap();
    assert_eq!(store.unclosed().unwrap(), None);
    assert!(sources() > files);
    run("closed");
}

pub(crate) struct DeclaredStorage {
    fields: SchemaRef,
    hashers: Vec<StorageHasher>,
    keys: Vec<Option<Program>>,
    value: Program,
}

impl DeclaredStorage {
    pub(crate) fn load(store: &Arc<Store>, pallet: &str, name: &str, block: u32) -> Self {
        let mut charge = Charge::default();
        let ss58 = store
            .chain()
            .ss58_format()
            .and_then(|format| shukuzo_core::ss58::Format::bind(u16::from(format)));
        let view = store.read_view();
        let state = shukuzo_store::code::state(block).0;
        let rows =
            view.declarations(declared::Kind::Storage, pallet, name, state, &mut charge).unwrap();
        let Some((_, Held::Typed { declared: Some((definition, _)), retained: _ })) = rows.last()
        else {
            panic!("expected typed storage declaration for {pallet}.{name} at {block}");
        };
        let declared::Definition::Storage { entry: storage, prefix: _ } = definition.as_ref()
        else {
            panic!("expected storage entry for {pallet}.{name}");
        };
        let mut fields = Vec::new();
        let mut keys = Vec::new();
        for (position, hasher) in storage.root.hashers.iter().enumerate() {
            let key_name = format!("key_{position}");
            let (hash_len, reversible) = hasher_shape(hasher);
            if reversible {
                let key_tree = &storage.root.keys[position];
                let (_, outers) =
                    view.outers_at(state, &[key_tree], &storage.definitions, &mut charge).unwrap();
                let binding = shukuzo_core::decode::program::declared::Binding {
                    tree: key_tree,
                    definitions: &storage.definitions,
                    outer: outers.each_ref().map(Option::as_ref),
                };
                let decl = Declaration::bound(&key_name, &binding, &mut charge).unwrap();
                let domain = Domain::new_charged(&[decl], &mut charge).unwrap();
                let program =
                    Program::declared(&binding, &domain.selection().with_ss58(ss58), &mut charge)
                        .unwrap();
                fields.push(domain.field().as_ref().clone());
                keys.push(Some(program));
            } else {
                fields.push(Field::new(
                    key_name,
                    DataType::FixedSizeBinary(i32::try_from(hash_len).unwrap()),
                    false,
                ));
                keys.push(None);
            }
        }
        fields.push(Field::new("block", DataType::UInt32, false));
        fields.push(Field::new("hashed", DataType::Boolean, true));
        let (_, outers) = view
            .outers_at(state, &[&storage.root.value], &storage.definitions, &mut charge)
            .unwrap();
        let binding = shukuzo_core::decode::program::declared::Binding {
            tree: &storage.root.value,
            definitions: &storage.definitions,
            outer: outers.each_ref().map(Option::as_ref),
        };
        let decl = Declaration::bound("value", &binding, &mut charge).unwrap();
        let domain = Domain::new_charged(&[decl], &mut charge).unwrap();
        let value =
            Program::declared(&binding, &domain.selection().with_ss58(ss58), &mut charge).unwrap();
        fields.push(domain.field().as_ref().clone().with_nullable(true));
        Self {
            fields: Arc::new(Schema::new(fields)),
            hashers: storage.root.hashers.clone(),
            keys,
            value,
        }
    }

    pub(crate) fn fields(&self) -> &SchemaRef {
        &self.fields
    }

    pub(crate) fn hashers(&self) -> &[StorageHasher] {
        &self.hashers
    }

    pub(crate) fn value(&self) -> &Program {
        &self.value
    }

    pub(crate) fn decode_versions(
        &self,
        versions: &[shukuzo_store::file::Version<'_>],
        columns: &[usize],
        admit: &mut Charge,
    ) -> RecordBatch {
        let key_count = self.hashers.len();
        let block_col = key_count;
        let hashed_col = key_count + 1;
        let value_col = key_count + 2;
        let count = versions.len();
        let mut decoded_keys: Vec<Option<ArrayRef>> = vec![None; key_count];
        if columns.iter().any(|&col| col < key_count) {
            let mut slices: Vec<&[u8]> = versions.iter().map(|row| &row.key[32..]).collect();
            for (position, hasher) in self.hashers.iter().enumerate() {
                let (hash_len, reversible) = hasher_shape(hasher);
                if reversible {
                    let program = self.keys[position].as_ref().unwrap();
                    let mut decoder = program.decoder(count, admit).unwrap();
                    for slice in &mut slices {
                        let (_, tail) = slice.split_at(hash_len);
                        let (next, rest) = decoder.append(tail, admit).unwrap();
                        *slice = rest;
                        decoder = next;
                    }
                    let col = decoder.finish(admit).unwrap();
                    decoded_keys[position] = Some(Arc::clone(col.value()));
                } else {
                    let mut builder = FixedSizeBinaryBuilder::with_capacity(
                        count,
                        i32::try_from(hash_len).unwrap(),
                    );
                    for slice in &mut slices {
                        let (head, tail) = slice.split_at(hash_len);
                        builder.append_value(head).unwrap();
                        *slice = tail;
                    }
                    decoded_keys[position] = Some(Arc::new(builder.finish()));
                }
            }
        }
        let mut selected_fields = Vec::with_capacity(columns.len());
        let mut selected_arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());
        for &col in columns {
            selected_fields.push(self.fields.field(col).clone());
            if col < key_count {
                selected_arrays.push(Arc::clone(decoded_keys[col].as_ref().unwrap()));
            } else if col == block_col {
                selected_arrays.push(Arc::new(UInt32Array::from_iter_values(
                    versions.iter().map(|row| row.block),
                )));
            } else if col == hashed_col {
                selected_arrays.push(Arc::new(BooleanArray::from_iter(
                    versions.iter().map(|row| row.value.as_ref().map(|value| value.hashed)),
                )));
            } else if col == value_col {
                let mut decoder = self.value.decoder(count, admit).unwrap();
                for row in versions {
                    match &row.value {
                        Some(value) => {
                            let (next, rest) = decoder.append(value.bytes, admit).unwrap();
                            assert_eq!(rest, [0_u8; 0]);
                            decoder = next;
                        }
                        None => decoder.append_null(admit).unwrap(),
                    }
                }
                let col = decoder.finish(admit).unwrap();
                selected_arrays.push(Arc::clone(col.value()));
            } else {
                panic!("column index {col} out of range");
            }
        }
        RecordBatch::try_new(Arc::new(Schema::new(selected_fields)), selected_arrays).unwrap()
    }
}

pub(crate) fn hash_suffix(hasher: &StorageHasher, encoded: &[u8]) -> Vec<u8> {
    match hasher {
        StorageHasher::Identity => encoded.to_vec(),
        StorageHasher::Twox64Concat => {
            [sp_crypto_hashing::twox_64(encoded).as_slice(), encoded].concat()
        }
        StorageHasher::Blake2_128Concat => {
            [sp_crypto_hashing::blake2_128(encoded).as_slice(), encoded].concat()
        }
        StorageHasher::Blake2_128 => sp_crypto_hashing::blake2_128(encoded).to_vec(),
        StorageHasher::Blake2_256 => sp_crypto_hashing::blake2_256(encoded).to_vec(),
        StorageHasher::Twox128 => sp_crypto_hashing::twox_128(encoded).to_vec(),
        StorageHasher::Twox256 => sp_crypto_hashing::twox_256(encoded).to_vec(),
    }
}

fn hasher_shape(hasher: &StorageHasher) -> (usize, bool) {
    match hasher {
        StorageHasher::Identity => (0, true),
        StorageHasher::Twox64Concat => (8, true),
        StorageHasher::Blake2_128Concat => (16, true),
        StorageHasher::Blake2_128 | StorageHasher::Twox128 => (16, false),
        StorageHasher::Blake2_256 | StorageHasher::Twox256 => (32, false),
    }
}
