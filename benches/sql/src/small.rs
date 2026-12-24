use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{ArrayRef, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use frame_decode::storage::StorageHasher;
use shukuzo_core::block::Header;
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::storage::KeyBatch;
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::code::declared::{self, Held};
use shukuzo_store::file::Version;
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
    run("open");
    assert_eq!(store.close().unwrap(), Some(range));
    store.close_all().unwrap();
    run("closed");
}

/// One storage entry's declared key and value programs. Its columns are the key's parts, then
/// `block` and `value`.
pub(crate) struct DeclaredStorage {
    fields: SchemaRef,
    hashers: Vec<StorageHasher>,
    keys: Vec<Program>,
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
        let state = shukuzo_store::code::state(block);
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
        let mut compile = |name: &str, tree| {
            let (_, outers) = view
                .outers(
                    state,
                    declared::References::required(&[tree], &storage.definitions),
                    &mut charge,
                )
                .unwrap();
            let binding = Binding {
                tree,
                definitions: &storage.definitions,
                outer: outers.each_ref().map(Option::as_ref),
            };
            let declaration = Declaration::bound(name, &binding, &mut charge).unwrap();
            let domain = Domain::new_charged(&[declaration], &mut charge).unwrap();
            let selection = domain.selection().with_ss58(ss58);
            let program = Program::declared(&binding, &selection, &mut charge).unwrap();
            (domain.field().as_ref().clone(), program)
        };
        let (mut fields, keys): (Vec<_>, Vec<_>) = storage
            .root
            .keys
            .iter()
            .enumerate()
            .map(|(part, tree)| compile(&format!("key_{part}"), tree))
            .unzip();
        let (field, value) = compile("value", &storage.root.value);
        fields.push(Field::new("block", DataType::UInt32, false));
        fields.push(field.with_nullable(true));
        Self {
            fields: Arc::new(Schema::new(fields)),
            hashers: storage.root.hashers().collect(),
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
        versions: &[Version<'_>],
        columns: &[usize],
        admit: &mut Charge,
    ) -> RecordBatch {
        let parts = self.keys.len();
        let selected = (0..parts).map(|part| columns.contains(&part)).collect::<Vec<_>>();
        let suffixes = versions.iter().map(|row| &row.key[32..]).collect::<Vec<_>>();
        let keys = KeyBatch::selected_with(
            &self.keys,
            &self.hashers,
            &suffixes,
            Some(&selected),
            None,
            admit,
        )
        .unwrap();
        let arrays = columns
            .iter()
            .map(|&column| -> ArrayRef {
                if column < parts {
                    return Arc::clone(keys.column(column).unwrap());
                }
                if column == parts {
                    let blocks = versions.iter().map(|row| row.block);
                    return Arc::new(UInt32Array::from_iter_values(blocks));
                }
                let mut decoder = self.value.decoder(versions.len(), admit).unwrap();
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
                decoder.finish(admit).unwrap()
            })
            .collect();
        RecordBatch::try_new(Arc::new(self.fields.project(columns).unwrap()), arrays).unwrap()
    }
}
