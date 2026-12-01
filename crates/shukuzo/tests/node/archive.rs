//! SDK archive databases the archive import reads: the slice written by the SDK's backend and
//! imported into the store its verified commits build, and generated archives.

use crate::setup;
use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use shukuzo_sql::session::{Head, Session};
use shukuzo_store::Store;
use shukuzo_test_support::slice;
use sp_state_machine::{Backend as _, IterArgs};
use sp_storage::ChildInfo;
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
use std::collections::HashMap;
use std::fs;
use std::sync::Arc;

/// One trie's pairs in `state`, the main trie's where `child` is `None`.
fn pairs<'a>(
    state: &'a shukuzo_store::BlockTrie<shukuzo_store::FlatStorage>,
    child: Option<&[u8]>,
) -> impl Iterator<Item = (Vec<u8>, Vec<u8>)> + 'a {
    let mut args = IterArgs::default();
    args.child_info = child.map(ChildInfo::new_default);
    state.pairs(args).unwrap().map(Result::unwrap)
}

/// The slice written into an SDK archive database imports through the archive import into the
/// store the slice's verified commits build: the same head, every header with its justification,
/// every body, so the same state root at every block, the same kept files after closing and the
/// same state at the head.
/// Returns the imported store and the directory holding it as `store`.
pub(crate) async fn slice_archive_imports_as_its_commits_build(
    built: &crate::committed::Built,
) -> (Arc<Store>, shukuzo_test_utils::directory::Scratch) {
    const BLOCKS_PER_FILE: u32 = 32;
    let (chain, storage) = crate::committed::chain(BLOCKS_PER_FILE);
    let directory = shukuzo_test_utils::directory::scratch();
    let archive = directory.path().join("archive");
    shukuzo_test_support::archive::write(
        &archive,
        slice::slice(),
        chain.genesis(),
        crate::committed::state_version(),
    );
    let imported = setup::store_chain(&directory.path().join("store"), chain.clone());
    fs::create_dir(directory.path().join("secondary")).unwrap();
    let source = Arc::new(
        shukuzo_node::archive::Db::open(
            &archive,
            &directory.path().join("secondary"),
            imported.chain(),
        )
        .unwrap(),
    );
    shukuzo_test_utils::wait::completed(
        "the archive import returns",
        shukuzo_node::import::run(Arc::clone(&imported), source, storage.clone()),
    )
    .await
    .unwrap();
    let stores = [Arc::clone(built.store()), imported];
    let (first, head) = (built.headers()[0].number, built.headers().last().unwrap().number);
    let history = stores.each_ref().map(|store| {
        assert_eq!(store.head(), Some((head, built.headers().last().unwrap().hash())));
        let finalized = store.finalized(None).unwrap().unwrap();
        let blocks = store.blocks(&finalized, first..=head, None).unwrap();
        let mut charge = shukuzo_core::memory::Charge::default();
        let headers = blocks
            .headers(first..=head, shukuzo_store::import::Direction::Forward, &mut charge, None)
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        assert_eq!(headers.len() as u32, head - first + 1);
        (headers, store.files(None, 0, u32::MAX).unwrap())
    });
    let [built_history, archived] = &history;
    assert_eq!(built_history.0, archived.0, "headers and justifications");
    bodies_equal(&stores, first + 1..=head);
    assert_ne!(built_history.1, []);
    assert_eq!(built_history.1, archived.1, "kept files");
    let states = stores.each_ref().map(|store| store.state().unwrap());
    assert_eq!(states[0].merkle().unwrap().root(), built.headers().last().unwrap().state_root);
    assert_eq!(states[0].merkle().unwrap().root(), states[1].merkle().unwrap().root());
    let mut children = Vec::new();
    let (mut kept, mut archived) = (pairs(&states[0], None), pairs(&states[1], None));
    loop {
        let pair = kept.next();
        assert_eq!(pair, archived.next(), "main trie");
        let Some((key, _)) = pair else {
            break;
        };
        if let Some(child) = key.strip_prefix(DEFAULT_CHILD_STORAGE_KEY_PREFIX) {
            children.push(child.to_vec());
        }
    }
    for child in &children {
        let (mut kept, mut archived) =
            (pairs(&states[0], Some(child.as_slice())), pairs(&states[1], Some(child.as_slice())));
        loop {
            let pair = kept.next();
            assert_eq!(pair, archived.next(), "child trie {child:?}");
            if pair.is_none() {
                break;
            }
        }
    }
    let [_, imported] = stores;
    (imported, directory)
}

fn bodies_equal(stores: &[Arc<Store>; 2], range: core::ops::RangeInclusive<u32>) {
    let kind = shukuzo_store::file::Kind::Storage(shukuzo_store::file::Storage::Changes(
        shukuzo_core::merkle::Entry::Extrinsics,
    ));
    for number in range {
        let range = number..=number;
        let read = stores.each_ref().map(|store| {
            // reason: a refusal names the kept body files it read from; a match needs none.
            let files = || {
                store
                    .files(None, *range.start(), range.end() + 1)
                    .unwrap()
                    .into_iter()
                    .filter(|shukuzo_store::testing::KeptFile { kind: kept, from: _, file: _ }| *kept == kind)
                    .map(|shukuzo_store::testing::KeptFile { kind, from, file }| {
                        let source = store.changes(&kind, from).unwrap();
                        (kind, source.range(), file)
                    })
                    .collect::<Vec<_>>()
            };
            let head = store.finalized(None).unwrap().unwrap();
            let blocks = store.blocks(&head, range.clone(), None).unwrap();
            let mut charge = shukuzo_core::memory::Charge::default();
            let bodies = match blocks.bodies(range.clone(), &mut charge) {
                Ok(bodies) => bodies,
                Err(error) => panic!(
                    "read bodies: kind={kind:?}, blocks={range:?}, files={:?}, output_retained={}; error={error:?}",
                    files(),
                    charge.bytes(),
                ),
            };
            assert_eq!(bodies.len() as u32, range.end() - range.start() + 1);
            (bodies, charge)
        });
        assert_eq!(read[0].0, read[1].0, "bodies at {range:?}");
    }
}

/// An archive whose justifications lie further apart than the blocks a store holds unfinalized
/// imports every block through its last justification, each final as that block's ancestor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn justifications_further_apart_than_the_held_limit_import() {
    let directory = shukuzo_test_utils::directory::scratch();
    let last = 31 + shukuzo_store::UNFINALIZED_BLOCKS as u32 + 500;
    let generated = shukuzo_test_utils::directory::scratch();
    let archive = generated.path().join("archive");
    let (document, headers) = setup::justified_to(&archive, last, 3, &[last]);
    let source = setup::store(&directory.path().join("source"), &document, 32);
    fs::create_dir(directory.path().join("secondary")).unwrap();
    let archive = Arc::new(
        shukuzo_node::archive::Db::open(
            &archive,
            &directory.path().join("secondary"),
            source.chain(),
        )
        .unwrap(),
    );
    let storage = shukuzo_store::chain::Request::new(
        &document,
        source.chain().executor(),
        Some(core::num::NonZeroU32::new(source.chain().blocks_per_file()).unwrap()),
    )
    .unwrap()
    .1;
    shukuzo_test_utils::wait::completed(
        "the archive import returns",
        shukuzo_node::import::run(Arc::clone(&source), archive, storage),
    )
    .await
    .unwrap();
    assert_eq!(source.head(), Some((last, headers.last().unwrap().hash())));
}

/// An archive whose blocks after its last justification carry none imports through that
/// justification and leaves the blocks after it, which no proof makes final, unimported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocks_after_the_last_justification_stay_unimported() {
    let directory = shukuzo_test_utils::directory::scratch();
    let justified = 31 + shukuzo_store::UNFINALIZED_BLOCKS as u32 + 100;
    let last = justified + 400;
    let generated = shukuzo_test_utils::directory::scratch();
    let archive = generated.path().join("archive");
    let (document, headers) = setup::justified_to(&archive, last, 3, &[justified]);
    let source = setup::store(&directory.path().join("source"), &document, 32);
    fs::create_dir(directory.path().join("secondary")).unwrap();
    let archive = Arc::new(
        shukuzo_node::archive::Db::open(
            &archive,
            &directory.path().join("secondary"),
            source.chain(),
        )
        .unwrap(),
    );
    let storage = shukuzo_store::chain::Request::new(
        &document,
        source.chain().executor(),
        Some(core::num::NonZeroU32::new(source.chain().blocks_per_file()).unwrap()),
    )
    .unwrap()
    .1;
    shukuzo_test_utils::wait::completed(
        "the archive import returns",
        shukuzo_node::import::run(Arc::clone(&source), archive, storage),
    )
    .await
    .unwrap();
    let proven = usize::try_from(justified - 29).unwrap();
    assert_eq!(source.head(), Some((justified, headers[proven].hash())));
    assert_eq!(values(&source, 30).await.last(), Some(&(justified, (justified - 28) * 10)));
}

async fn values(store: &Arc<Store>, first_held: u32) -> Vec<(u32, u32)> {
    shukuzo_test_utils::wait::completed("the archive history query returns its rows", async {
        let imported = store.finalized(None).unwrap().unwrap();
        let last = imported.header().number;
        let output = Session::new(&Head::new(Arc::clone(store)), imported, 64 << 20)
            .await
            .unwrap()
            .execute(
                &format!(
                    "SELECT block, value FROM table_changes('Public.Item', {first_held}, {last}) ORDER BY block"
                ),
                HashMap::<String, _>::new().into(),
            )
            .await
            .unwrap();
        tokio::task::spawn_blocking(move || {
            output
                .flat_map(|batch| {
                    let batch = batch.unwrap();
                    let block = batch.column(0).as_primitive::<UInt32Type>();
                    let value = batch.column(1).as_primitive::<UInt32Type>();
                    (0..batch.num_rows())
                        .map(|row| (block.value(row), value.value(row)))
                        .collect::<Vec<_>>()
                })
                .collect()
        })
        .await
        .unwrap()
    })
    .await
}
