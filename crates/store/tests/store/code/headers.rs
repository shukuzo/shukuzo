use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use std::collections::BTreeMap;

use frame_metadata::v14;
use parity_scale_codec::Encode;
use serde_json::json;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{ErrorKind, StoreError};
use sp_storage::{StateVersion, well_known_keys};

use crate::code::extrinsics::{self, Call, ExampleCall};

/// Every header row a capture keeps.
fn rows(blocks: &shukuzo_store::import::Blocks) -> Vec<shukuzo_store::finality::Row> {
    blocks
        .headers(
            0..=u32::MAX,
            shukuzo_store::import::Direction::Forward,
            shukuzo_store::import::HeaderProof::Held,
            None,
        )
        .map(|step| step.map(|(row, _)| row))
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

#[test]
fn captured_headers_preserve_head() {
    let bytes = crate::code::metadata_runtime(
        1,
        scale_info::meta_type::<u32>(),
        v14::StorageHasher::Identity,
    );
    let states: Vec<_> =
        (0..5).map(|_| BTreeMap::from([(well_known_keys::CODE.to_vec(), bytes.clone())])).collect();
    let (directory, store, headers, mut authority, document) = crate::code::history_pruned(
        &states,
        4092,
        json!({}),
        Pruning { states: NonZeroU32::new(1), blocks: NonZeroU32::new(1) },
    );
    {
        let head = authority.head().unwrap().clone();
        let captured = store.blocks(&head, 4092..=4092, None).unwrap();
        assert_eq!(crate::support::close(&store).unwrap(), Some(4092..=4092));
        assert_eq!(
            rows(&captured),
            [shukuzo_store::finality::Row {
                header: headers[0].clone(),
                proof: None,
                encoded: headers[0].encode()
            }]
        );
    }
    crate::code::advance_through(&store, &mut authority, &headers[..4], &states[..4]);
    {
        let head = authority.head().unwrap().clone();
        let captured = store.blocks(&head, 0..=4095, None).unwrap();
        assert_eq!(crate::support::close(&store).unwrap(), Some(4094..=4095));
        crate::code::advance(&store, &mut authority, &headers[4], &states[3], &states[4]);
        let expected: Vec<_> = core::iter::once(shukuzo_store::finality::Row {
            header: store.chain().genesis().clone(),
            proof: None,
            encoded: store.chain().genesis().encode(),
        })
        .chain(headers[..4].iter().map(|header| shukuzo_store::finality::Row {
            header: header.clone(),
            proof: None,
            encoded: header.encode(),
        }))
        .collect();
        for _ in 0..2 {
            assert_eq!(rows(&captured), expected);
        }
        let closed = store.blocks(&head, 0..=4095, None).unwrap();
        assert_eq!(rows(&closed), expected);
        let part = store.blocks(&head, 4093..=4094, None).unwrap();
        assert_eq!(
            rows(&part),
            [
                shukuzo_store::finality::Row {
                    header: headers[1].clone(),
                    proof: None,
                    encoded: headers[1].encode()
                },
                shukuzo_store::finality::Row {
                    header: headers[2].clone(),
                    proof: None,
                    encoded: headers[2].encode()
                }
            ]
        );
        assert_eq!(rows(&store.blocks(&head, 1..=4091, None).unwrap()), []);
        assert!(matches!(
            store.blocks(&head, 0..=4096, None),
            Err(StoreError::MissingHistory { block: 4096 })
        ));
        assert!(matches!(
            store.blocks(&head, RangeInclusive::new(2, 1), None),
            Err(ref error) if error.kind() == ErrorKind::Request
        ));

        let file = store.pin(&Kind::Chain(file::Chain::Block), 4092).unwrap().file();
        let path = directory.path().join(file.name());
        // reason: physical damage happens in place, where the store's open descriptor reads it
        // once the process no longer keeps the file's checked descriptors (SHUKUZO 3.11).
        let original = std::fs::read(&path).unwrap();
        let footer = original.len() - 1;
        let damaged = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        std::os::unix::fs::FileExt::write_all_at(&damaged, &[original[footer] ^ 1], footer as u64)
            .unwrap();
        store.uncheck_test(&file);
        let refused = closed
            .headers(
                0..=u32::MAX,
                shukuzo_store::import::Direction::Forward,
                shukuzo_store::import::HeaderProof::Held,
                None,
            )
            .collect::<Result<Vec<_>, _>>()
            .unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::Damaged);
        std::os::unix::fs::FileExt::write_all_at(&damaged, &original[footer..], footer as u64)
            .unwrap();
        assert_eq!(rows(&closed), expected);
        #[expect(
            clippy::disallowed_methods,
            reason = "the test owns the threads that read one captured value concurrently."
        )]
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let _ = scope.spawn(|| {
                    for _ in 0..4 {
                        assert_eq!(rows(&closed), expected);
                    }
                });
            }
        });
        assert_eq!(rows(&closed), expected);
    }
    drop(store);
    let store = crate::code::open(directory.path(), &document, None);
    let head = authority.head().unwrap().clone();
    let captured = store.blocks(&head, 0..=4096, None).unwrap();
    let file = store.pin(&Kind::Chain(file::Chain::Block), 4092).unwrap().file();
    let expected = rows(&captured);
    let _ = store.prune().unwrap();
    assert!(directory.path().join(file.name()).exists());
    assert_eq!(rows(&captured), expected);
    drop(captured);
    let _ = store.prune().unwrap();
    assert!(directory.path().join(file.name()).exists());
    assert_eq!(rows(&store.blocks(&head, 0..=4096, None).unwrap()), expected);
}

#[test]
fn captured_bodies_preserve_bytes_and_availability() {
    for typed in [false, true] {
        let code = if typed {
            extrinsics::runtime(1, 1, scale_info::meta_type::<Call<u32>>())
        } else {
            crate::code::metadata_runtime(
                1,
                scale_info::meta_type::<u32>(),
                v14::StorageHasher::Identity,
            )
        };
        let states = vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]); 5];
        let bodies = vec![
            (StateVersion::V0, Vec::new()),
            (
                StateVersion::V1,
                (0..70_u32)
                    .map(|value| extrinsics::bare(Call::Example(ExampleCall::Value(value))))
                    .collect(),
            ),
            (StateVersion::V0, Vec::new()),
            (
                StateVersion::V0,
                vec![extrinsics::bare(Call::Example(ExampleCall::Nested(vec![
                    Call::Example(ExampleCall::Value(123_u32)),
                    Call::Example(ExampleCall::Empty),
                ])))],
            ),
            (StateVersion::V1, vec![extrinsics::bare(Call::Example(ExampleCall::Value(29_u32)))]),
        ];
        let (directory, store, headers, mut authority, document) = crate::code::history_from(
            &states,
            4092,
            json!({}),
            &bodies,
            Pruning {
                states: Some(NonZeroU32::new(3).unwrap()),
                blocks: Some(NonZeroU32::new(3).unwrap()),
            },
            crate::code::hard_forks,
        );
        {
            let head = authority.head().unwrap().clone();
            let bootstrap = store.blocks(&head, 0..=4092, None).unwrap();
            assert_eq!(crate::support::close(&store).unwrap(), Some(4092..=4092));
            assert!(
                bootstrap.bodies(bootstrap.blocks(), &mut crate::admission()).unwrap().is_empty()
            );
        }
        for point in 1..4 {
            crate::code::advance_body(
                &store,
                &mut authority,
                &headers[point],
                &states[point - 1],
                &states[point],
                &bodies[point].1,
            );
        }
        let expected: BTreeMap<_, _> = (1..4)
            .map(|index| {
                (
                    4092 + index as u32,
                    bodies[index].1.iter().map(Encode::encode).collect::<Vec<_>>(),
                )
            })
            .collect();
        // reason: once the head reaches 4096 the pruning window of three blocks no longer keeps
        // 4093's body, though a capture taken before keeps reading it.
        let kept: BTreeMap<_, _> = expected
            .iter()
            .filter(|(number, _)| **number >= 4094)
            .map(|(number, body)| (*number, body.clone()))
            .collect();
        {
            let head = authority.head().unwrap().clone();
            let captured = store.blocks(&head, 0..=4095, None).unwrap();
            assert_eq!(
                captured.bodies(captured.blocks(), &mut crate::admission()).unwrap(),
                expected
            );
            assert_eq!(crate::support::close(&store).unwrap(), Some(4094..=4095));
            crate::code::advance_body(
                &store,
                &mut authority,
                &headers[4],
                &states[3],
                &states[4],
                &bodies[4].1,
            );
            for _ in 0..2 {
                assert_eq!(
                    captured.bodies(captured.blocks(), &mut crate::admission()).unwrap(),
                    expected
                );
            }
            let closed = store.blocks(&head, 0..=4095, None).unwrap();
            assert_eq!(closed.bodies(closed.blocks(), &mut crate::admission()).unwrap(), kept);
            assert_eq!(
                store
                    .blocks(&head, 4094..=4094, None)
                    .unwrap()
                    .bodies(4094..=4094, &mut crate::admission())
                    .unwrap(),
                BTreeMap::from([(4094, Vec::new())])
            );
            assert!(
                store
                    .blocks(&head, 0..=4092, None)
                    .unwrap()
                    .bodies(0..=4092, &mut crate::admission())
                    .unwrap()
                    .is_empty()
            );
            let file = store
                .pin(&Kind::Storage(file::Storage::Changes(Entry::Extrinsics)), 4093)
                .unwrap()
                .file();
            let path = directory.path().join(file.name());
            // reason: physical damage happens in place, where the store's open descriptor reads it
            // once the process no longer keeps the file's checked descriptors (SHUKUZO 3.11).
            let original = std::fs::read(&path).unwrap();
            let footer = original.len() - 1;
            let damaged = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            std::os::unix::fs::FileExt::write_all_at(
                &damaged,
                &[original[footer] ^ 1],
                footer as u64,
            )
            .unwrap();
            store.uncheck_test(&file);
            let refused = closed.bodies(closed.blocks(), &mut crate::admission()).unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::Damaged);
            std::os::unix::fs::FileExt::write_all_at(&damaged, &original[footer..], footer as u64)
                .unwrap();
            assert_eq!(closed.bodies(closed.blocks(), &mut crate::admission()).unwrap(), kept);
            #[expect(
                clippy::disallowed_methods,
                reason = "the test owns the threads that read one captured value concurrently."
            )]
            std::thread::scope(|scope| {
                for _ in 0..4 {
                    let _ = scope.spawn(|| {
                        for _ in 0..4 {
                            assert_eq!(
                                closed.bodies(closed.blocks(), &mut crate::admission()).unwrap(),
                                kept
                            );
                            assert_eq!(rows(&closed).len(), 5);
                        }
                    });
                }
            });
            assert_eq!(rows(&closed).len(), 5);
        }
        drop(store);
        let store = crate::code::open(directory.path(), &document, None);
        let head = authority.head().unwrap().clone();
        let captured = store.blocks(&head, 0..=4095, None).unwrap();
        let file = store
            .pin(&Kind::Storage(file::Storage::Changes(Entry::Extrinsics)), 4093)
            .unwrap()
            .file();
        let _ = store.prune().unwrap();
        assert!(directory.path().join(file.name()).exists());
        assert_eq!(captured.bodies(captured.blocks(), &mut crate::admission()).unwrap(), kept);
        drop(captured);
        let _ = store.prune().unwrap();
        assert!(directory.path().join(file.name()).exists());
        assert_eq!(
            store
                .blocks(&head, 0..=4095, None)
                .unwrap()
                .bodies(0..=4095, &mut crate::admission())
                .unwrap(),
            kept
        );
    }
}
