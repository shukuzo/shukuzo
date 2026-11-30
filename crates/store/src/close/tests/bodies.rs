//! The closing writer's body files over native committed blocks, at blocks and
//! over ranges closing alone never reaches.

use core::ops::RangeInclusive;
use std::sync::Arc;

use parity_scale_codec::{DecodeAll as _, Encode};
use rayon::ThreadPoolBuilder;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_test_utils::directory::Scratch;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;
use sp_trie::{LayoutV1, MemoryDB};
use trie_db::TrieConfiguration as _;

use crate::Store;
use crate::block::BLOCKS;
use crate::chain::Spec;
use crate::close::tests::{native, written};
use crate::file::{self, Kind};
use crate::pruning::Pruning;
use crate::store::{DRAINED, RESUME};

type Row = (u32, u32, bool, Vec<u8>);

/// Encoded test headers bind each supplied body's actual version and ordered root.
fn encoded(
    bodies: &[(u32, StateVersion, Vec<OpaqueExtrinsic>)],
    chain: &Spec<impl Sized>,
) -> Vec<(Header, Vec<u8>)> {
    let mut parent = chain.genesis_hash();
    bodies
        .iter()
        .map(|(number, version, body)| {
            let header = Header {
                number: *number,
                parent_hash: parent,
                state_root: chain.genesis().state_root,
                extrinsics_root: BlakeTwo256::ordered_trie_root(
                    body.iter().map(Encode::encode).collect(),
                    *version,
                ),
                digest: Default::default(),
            };
            parent = header.hash();
            (header, (*version, body).encode())
        })
        .collect()
}

/// A committed native test block; recorded inputs keep their original headers.
fn stored(rows: &[(Header, Vec<u8>)], chain: crate::chain::Request) -> (Scratch, Arc<Store>) {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                sync: crate::sync::testing::observed,
            },
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let write = store.core().db.begin_write().unwrap();
    {
        let mut table = write.open_table(BLOCKS).unwrap();
        for (header, body) in rows {
            let (version, body): (StateVersion, Vec<OpaqueExtrinsic>) =
                shukuzo_core::scale::decode_all(body).unwrap();
            crate::block::insert(
                &mut table,
                &mut write.open_table(crate::block::BODIES).unwrap(),
                &header.hash(),
                header,
                Some(&(version, &body.encode())),
                [],
                0,
            )
            .unwrap();
        }
    }
    let (head, _) = rows.last().unwrap();
    let _ = write.open_table(RESUME).unwrap().insert(0, (head.number, head.hash().0)).unwrap();
    let _ = write.open_table(DRAINED).unwrap().insert((), (head.number, 0)).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    (directory, store)
}

fn write(store: &Store, kind: &Kind, range: RangeInclusive<u32>) -> Vec<u8> {
    written(store, kind, range).unwrap().unwrap()
}

fn rows(output: Vec<u8>) -> Vec<Row> {
    let (kind, range, native) = native(&output);
    assert!(matches!(
        kind,
        Kind::Storage(
            file::Storage::Changes(Entry::Extrinsics) | file::Storage::Snapshot(Entry::Extrinsics)
        )
    ));
    let mut rows = Vec::new();
    for row in native {
        assert!(range.blocks().contains(&row.block));
        assert_eq!(row.key(), row.block.to_be_bytes());
        for extrinsic in file::extrinsics(row.key(), row.payload()).unwrap() {
            let file::Extrinsic { ordinal: index, hashed, encoded: value } = extrinsic.unwrap();
            let Some(index) = index else {
                assert!(!hashed && value.is_empty());
                assert_eq!(&row.payload()[1..], [0]);
                continue;
            };
            rows.push((index, row.block, hashed, value.to_vec()));
        }
    }
    assert!(rows.windows(2).all(|pair| (pair[0].1, pair[0].0) < (pair[1].1, pair[1].0)));
    rows
}

#[test]
fn raw_extrinsics_preserve() {
    let bodies = [
        (
            1,
            StateVersion::V0,
            (0..2055)
                .map(|index| {
                    OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![index as u8; 64])).unwrap()
                })
                .collect::<Vec<_>>(),
        ),
        (2, StateVersion::V1, Vec::new()),
        (
            3,
            StateVersion::V1,
            [0, 31, 32, 64]
                .map(|length| {
                    OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![9; length])).unwrap()
                })
                .to_vec(),
        ),
    ];
    let chain = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let (_directory, store) = stored(&encoded(&bodies, &chain), chain);
    let kind = Kind::Storage(file::Storage::Changes(Entry::Extrinsics));
    let actual = rows(write(&store, &kind, 1..=3));
    assert_eq!(actual.len(), 2059);
    for (number, version, body) in &bodies {
        let rows = actual.iter().filter(|(_, block, _, _)| block == number).collect::<Vec<_>>();
        let decoded = rows
            .iter()
            .enumerate()
            .map(|(expected, (index, _, hashed, bytes))| {
                assert_eq!(*index as usize, expected);
                assert_eq!(
                    *hashed,
                    version
                        .state_value_threshold()
                        .is_some_and(|threshold| bytes.len() >= threshold as usize)
                );
                OpaqueExtrinsic::decode_all(&mut bytes.as_slice()).unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(&decoded, body);
        let mut trie = rows
            .into_iter()
            .map(|(index, _, hashed, bytes)| shukuzo_core::merkle::RawRow {
                key: LayoutV1::<BlakeTwo256>::encode_index(*index),
                value: StorageBytes { hashed: *hashed, bytes: bytes.clone() },
            })
            .collect::<Vec<_>>();
        trie.sort_unstable_by(|first, second| first.key.cmp(&second.key));
        let mut nodes = MemoryDB::<BlakeTwo256>::default();
        assert_eq!(
            shukuzo_core::merkle::rebuild(&mut nodes, &trie).unwrap(),
            BlakeTwo256::ordered_trie_root(body.iter().map(Encode::encode).collect(), *version)
        );
    }
    let snapshot =
        rows(write(&store, &Kind::Storage(file::Storage::Snapshot(Entry::Extrinsics)), 3..=3));
    assert_eq!(
        snapshot,
        actual.into_iter().filter(|(_, block, _, _)| *block == 3).collect::<Vec<_>>()
    );
    let chain = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let (_directory, last) =
        stored(&encoded(&[(u32::MAX, StateVersion::V1, bodies[2].2.clone())], &chain), chain);
    assert_eq!(rows(write(&last, &kind, u32::MAX..=u32::MAX))[0].1, u32::MAX);
}

#[test]
fn empty_bodies_keep_their_markers() {
    let chain = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let (_directory, store) = stored(&encoded(&[(1, StateVersion::V0, Vec::new())], &chain), chain);
    let output = write(&store, &Kind::Storage(file::Storage::Changes(Entry::Extrinsics)), 1..=1);
    let snapshot = write(&store, &Kind::Storage(file::Storage::Snapshot(Entry::Extrinsics)), 1..=1);
    for bytes in [output, snapshot] {
        let (_, _, native) = native(&bytes);
        assert_eq!(native.len(), 1);
        assert_eq!(native[0].key(), 1_u32.to_be_bytes());
        assert_eq!(native[0].payload(), [1, 0]);
        assert_eq!(rows(bytes), []);
    }
}

#[test]
fn a_closed_body_is_one_run_per_block() {
    let extrinsic =
        |length: usize| OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![5; length])).unwrap();
    let bodies = [
        (1, StateVersion::V0, vec![extrinsic(0), extrinsic(40)]),
        (2, StateVersion::V1, Vec::new()),
        (3, StateVersion::V1, vec![extrinsic(31), extrinsic(32), extrinsic(70_000)]),
    ];
    let chain = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let (_directory, store) = stored(&encoded(&bodies, &chain), chain);
    let (_, _, native) =
        native(&write(&store, &Kind::Storage(file::Storage::Changes(Entry::Extrinsics)), 1..=3));
    let runs: Vec<_> =
        native.iter().map(|row| (row.key().to_vec(), row.block, row.payload().to_vec())).collect();
    let expected: Vec<_> = bodies
        .iter()
        .map(|(number, version, body)| {
            let tag = 1 + u8::from(*version == StateVersion::V1);
            (number.to_be_bytes().to_vec(), *number, [vec![tag], body.encode()].concat())
        })
        .collect();
    assert_eq!(runs, expected);
}

#[test]
fn missing_body_rows_refuse_closing_without_recording() {
    use crate::store::tests::finalization::snapshot;
    use crate::store::tests::{Signed, finalize, import};
    use redb::ReadableDatabase as _;
    use sc_client_api::backend::NewBlockState;

    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let body = vec![OpaqueExtrinsic::from_bytes(&vec![7_u8].encode()).unwrap()];
    let (first, changes) = chain.child(&store, &chain.headers[0], (b"first", vec![1; 4]), &body);
    import(&store, &first, changes, body.clone(), NewBlockState::Best).unwrap();
    let (last, changes) = chain.child(&store, &first, (b"last", vec![2; 4]), &[]);
    import(&store, &last, changes, Vec::new(), NewBlockState::Best).unwrap();
    finalize(&store, &[&first, &last], chain.justify(&last), Vec::new()).unwrap();
    crate::store::tests::freeze(&store);
    crate::store::drain::tests::drain_frozen(&store);
    let key = crate::block::Key { number: first.number, hash: first.hash().0 };
    let original = body.encode();
    {
        let read = store.core().db.begin_read().unwrap();
        let blocks = read.open_table(BLOCKS).unwrap();
        let bodies = read.open_table(crate::block::BODIES).unwrap();
        let row = crate::close::extrinsics::rows(
            &blocks,
            &bodies,
            first.number..=first.number,
            last.number,
            &[],
            1024,
        )
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
        assert_eq!(&row.payload()[1..], original);
    }
    let write = store.core().db.begin_write().unwrap();
    let _ = write.open_table(crate::block::BODIES).unwrap().remove(key).unwrap();
    write.commit().unwrap();
    store.core().install(store.core().opened(store.core().facts()).unwrap());
    let before = snapshot(&store);
    let revision = store.revision();
    let published = store.core().published.load_full();
    let files = published
        .published
        .catalogue
        .values()
        .map(|record| record.record().file)
        .collect::<Vec<_>>();
    {
        let read = store.core().db.begin_read().unwrap();
        let blocks = read.open_table(BLOCKS).unwrap();
        let bodies = read.open_table(crate::block::BODIES).unwrap();
        let mut input = crate::close::extrinsics::rows(
            &blocks,
            &bodies,
            first.number..=first.number,
            last.number,
            &[],
            1024,
        )
        .unwrap();
        let error = input.next().unwrap().unwrap_err();
        assert!(
            crate::availability::tests::same(&error, &crate::StoreError::MissingRecord),
            "{error:?}"
        );
        assert!(input.next().is_none());
    }
    let error = crate::close::gap::bodies(&store, first.number..=last.number).unwrap_err();
    assert!(
        crate::availability::tests::same(&error, &crate::StoreError::MissingRecord),
        "{error:?}"
    );
    assert_eq!(snapshot(&store), before);
    assert_eq!(store.revision(), revision);
    assert!(Arc::ptr_eq(&store.core().published.load_full(), &published));
    assert!(files.iter().all(|file| store.core().directory.join(file.name()).is_file()));
    let write = store.core().db.begin_write().unwrap();
    let _ =
        write.open_table(crate::block::BODIES).unwrap().insert(key, original.as_slice()).unwrap();
    write.commit().unwrap();
    store.core().install(store.core().opened(store.core().facts()).unwrap());
    crate::close::gap::bodies(&store, first.number..=last.number).unwrap();
    assert!(
        store.files(Some(&[Entry::Extrinsics]), first.number, last.number + 1).unwrap().iter().any(
            |crate::testing::KeptFile { kind, from: _, file: _ }| {
                matches!(kind, Kind::Storage(file::Storage::Changes(Entry::Extrinsics)))
            }
        )
    );
}
