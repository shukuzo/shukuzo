use parity_scale_codec::{DecodeAll as _, Encode};
use redb::{Database, ReadableDatabase as _, ReadableTable as _, ReadableTableMetadata as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;

use crate::block;

type Previous =
    (&'static [u8], Option<&'static [u8]>, Option<&'static [u8]>, u32, Option<&'static [u8]>);

pub(crate) fn body(
    table: &redb::ReadOnlyTable<block::Key, &'static [u8]>,
    key: &block::Key,
) -> Result<Option<Vec<OpaqueExtrinsic>>, crate::StoreError> {
    let Some(row) = table.get(*key)? else { return Ok(None) };
    Ok(Some(shukuzo_core::scale::decode_all(row.value())?))
}

pub(crate) fn key(header: &Header) -> block::Key {
    block::Key { number: header.number, hash: header.hash().0 }
}

pub(crate) fn encode<E: AsRef<[u8]>>(
    extrinsics: impl ExactSizeIterator<Item = E>,
) -> Result<Vec<u8>, core::num::TryFromIntError> {
    let mut value = parity_scale_codec::Compact(u32::try_from(extrinsics.len())?).encode();
    for extrinsic in extrinsics {
        value.extend_from_slice(extrinsic.as_ref());
    }
    Ok(value)
}

pub(crate) fn justification(
    bytes: Option<&[u8]>,
    appended: u64,
) -> Result<Option<Vec<u8>>, crate::StoreError> {
    Ok(block::justifications(bytes, appended)?
        .and_then(|proofs| proofs.into_justification(sp_consensus_grandpa::GRANDPA_ENGINE_ID)))
}

#[test]
fn block_rows_keep_the_tuple_encoding() {
    for row in [
        block::Row { header: b"header", body: None, proofs: None, revision: 0 },
        block::Row { header: b"header", body: Some(true), proofs: Some(b"proofs"), revision: 7 },
    ] {
        let bytes = <block::Row<'_> as redb::Value>::as_bytes(&row);
        let tuple = (row.header, row.body, row.proofs, row.revision);
        let written =
            <(&'static [u8], Option<bool>, Option<&'static [u8]>, u32) as redb::Value>::as_bytes(
                &tuple,
            );
        assert_eq!(bytes, written);
        assert_eq!(<block::Row<'_> as redb::Value>::from_bytes(&bytes), row);
    }
    let name =
        <(&'static [u8], Option<bool>, Option<&'static [u8]>, u32) as redb::Value>::type_name();
    assert_eq!(<block::Row<'_> as redb::Value>::type_name(), name);
}

#[test]
fn block_keys_keep_the_tuple_encoding() {
    let keys = [
        block::Key { number: 7, hash: [1; block::HASH_BYTES] },
        block::Key { number: 256, hash: [0; block::HASH_BYTES] },
    ];
    let mut encoded = Vec::new();
    for key in keys {
        let bytes = <block::Key as redb::Value>::as_bytes(&key);
        let written =
            <(u32, [u8; block::HASH_BYTES]) as redb::Value>::as_bytes(&(key.number, key.hash));
        assert_eq!(bytes, written);
        assert_eq!(<block::Key as redb::Value>::from_bytes(&bytes), key);
        encoded.push(bytes);
    }
    let [first, second] = encoded.as_slice() else { unreachable!("two keys were encoded") };
    assert_eq!(
        <block::Key as redb::Key>::compare(first, second),
        <(u32, [u8; block::HASH_BYTES]) as redb::Key>::compare(first, second)
    );
    assert_eq!(
        <block::Key as redb::Value>::fixed_width(),
        <(u32, [u8; block::HASH_BYTES]) as redb::Value>::fixed_width()
    );
    let name = <(u32, [u8; block::HASH_BYTES]) as redb::Value>::type_name();
    assert_eq!(<block::Key as redb::Value>::type_name(), name);
}

#[test]
fn raw_justifications_select_kept_proofs_and_preserve_scale_errors() {
    let bytes = vec![(1_u64, (sp_consensus_grandpa::GRANDPA_ENGINE_ID, vec![7_u8; 12]))].encode();
    assert!(block::justifications(Some(&bytes), 0).unwrap().is_none());
    assert_eq!(justification(Some(&bytes), 1).unwrap(), Some(vec![7_u8; 12]));
    for bytes in [&bytes[..bytes.len() - 1], &[bytes.as_slice(), &[0]].concat()] {
        let error = block::justifications(Some(bytes), 0).unwrap_err();
        assert!(matches!(error, crate::StoreError::Decode(_)), "{error:?}");
    }
}

#[test]
fn body_writes_persist_and_previous_layout_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::create(directory.path().join("db")).unwrap();
    let header = Header {
        number: 1,
        parent_hash: sp_core::H256::zero(),
        state_root: sp_core::H256::zero(),
        extrinsics_root: sp_core::H256::zero(),
        digest: Default::default(),
    };
    let extrinsics = [OpaqueExtrinsic::from_bytes(&vec![7_u8; 128].encode()).unwrap()];
    let encoded = (StateVersion::V1, extrinsics.as_slice()).encode();
    let write = db.begin_write().unwrap();
    for _ in 0..2 {
        block::insert(
            &mut write.open_table(block::BLOCKS).unwrap(),
            &mut write.open_table(block::BODIES).unwrap(),
            &header.hash(),
            &header,
            Some(&(StateVersion::V1, extrinsics.as_slice().encode().as_slice())),
            [],
            0,
        )
        .unwrap();
    }
    write.commit().unwrap();
    drop(db);
    let db = Database::open(directory.path().join("db")).unwrap();
    let read = db.begin_read().unwrap();
    let old: redb::TableDefinition<'_, block::Key, Previous> = redb::TableDefinition::new("blocks");
    assert!(matches!(
        read.open_table(old),
        Err(redb::TableError::TableTypeMismatch { table: _, key: _, value: _ })
    ));
    let rows: redb::TableDefinition<'_, (block::Key, u32), &'static [u8]> =
        redb::TableDefinition::new("bodies");
    assert!(matches!(
        read.open_table(rows),
        Err(redb::TableError::TableTypeMismatch { table: _, key: _, value: _ })
    ));
    let row = read
        .open_table(block::BLOCKS)
        .unwrap()
        .get(block::Key { number: 1, hash: header.hash().0 })
        .unwrap()
        .unwrap();
    assert_eq!(row.value().body, Some(true));
    let previous = Database::create(directory.path().join("previous")).unwrap();
    let write = previous.begin_write().unwrap();
    let _ = write.open_table(old).unwrap();
    write.commit().unwrap();
    drop(previous);
    let previous = Database::open(directory.path().join("previous")).unwrap();
    assert!(matches!(
        previous.begin_read().unwrap().open_table(block::BLOCKS),
        Err(redb::TableError::TableTypeMismatch { table: _, key: _, value: _ })
    ));

    let restored = body(
        &read.open_table(block::BODIES).unwrap(),
        &block::Key { number: 1, hash: header.hash().0 },
    )
    .unwrap()
    .unwrap();
    assert_eq!((StateVersion::V1, restored).encode(), encoded);
}

#[test]
fn later_facts_preserve_body_and_captured_justifications() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::create(directory.path().join("db")).unwrap();
    let header = Header {
        number: 1,
        parent_hash: sp_core::H256::zero(),
        state_root: sp_core::H256::zero(),
        extrinsics_root: sp_core::H256::zero(),
        digest: Default::default(),
    };
    let hash = header.hash();
    let extrinsics = [OpaqueExtrinsic::from_bytes(&vec![1_u8, 2, 3].encode()).unwrap()];
    let encoded_body = (StateVersion::V1, extrinsics.as_slice()).encode();
    let write = db.begin_write().unwrap();
    block::insert(
        &mut write.open_table(block::BLOCKS).unwrap(),
        &mut write.open_table(block::BODIES).unwrap(),
        &hash,
        &header,
        None,
        [],
        0,
    )
    .unwrap();
    write.commit().unwrap();
    let captured = db.begin_read().unwrap();
    let write = db.begin_write().unwrap();
    block::insert(
        &mut write.open_table(block::BLOCKS).unwrap(),
        &mut write.open_table(block::BODIES).unwrap(),
        &hash,
        &header,
        Some(&(StateVersion::V1, extrinsics.as_slice().encode().as_slice())),
        [(sp_consensus_grandpa::GRANDPA_ENGINE_ID, &[4, 5][..])],
        1,
    )
    .unwrap();
    write.commit().unwrap();
    let read = db.begin_read().unwrap();
    let row = read
        .open_table(block::BLOCKS)
        .unwrap()
        .get(block::Key { number: 1, hash: hash.0 })
        .unwrap()
        .unwrap();
    let block::Row { body: stored, proofs, revision, header: _ } = row.value();
    assert_eq!(revision, 1);
    assert_eq!(stored, Some(true));
    let stored_body =
        body(&read.open_table(block::BODIES).unwrap(), &block::Key { number: 1, hash: hash.0 })
            .unwrap()
            .unwrap();
    assert_eq!((StateVersion::V1, stored_body).encode(), encoded_body);
    assert_eq!(justification(proofs, 0).unwrap(), None);
    assert_eq!(justification(proofs, 1).unwrap(), Some(vec![4, 5]));
    let original = captured
        .open_table(block::BLOCKS)
        .unwrap()
        .get(block::Key { number: 1, hash: hash.0 })
        .unwrap()
        .unwrap();
    assert_eq!(original.value().body, None);
    assert_eq!(original.value().revision, 0);
    drop((row, read, original, captured));
    let write = db.begin_write().unwrap();
    block::insert(
        &mut write.open_table(block::BLOCKS).unwrap(),
        &mut write.open_table(block::BODIES).unwrap(),
        &hash,
        &header,
        Some(&(StateVersion::V1, extrinsics.as_slice().encode().as_slice())),
        [(sp_consensus_grandpa::GRANDPA_ENGINE_ID, &[4, 5][..])],
        2,
    )
    .unwrap();
    write.commit().unwrap();
    let competing = [OpaqueExtrinsic::from_bytes(&vec![9_u8, 8, 7, 6].encode()).unwrap()];
    let write = db.begin_write().unwrap();
    block::insert(
        &mut write.open_table(block::BLOCKS).unwrap(),
        &mut write.open_table(block::BODIES).unwrap(),
        &hash,
        &header,
        Some(&(StateVersion::V0, competing.as_slice().encode().as_slice())),
        [(sp_consensus_grandpa::GRANDPA_ENGINE_ID, &[4, 5][..])],
        3,
    )
    .unwrap();
    write.commit().unwrap();
    drop(db);
    let db = Database::open(directory.path().join("db")).unwrap();
    let read = db.begin_read().unwrap();
    let row = read
        .open_table(block::BLOCKS)
        .unwrap()
        .get(block::Key { number: 1, hash: hash.0 })
        .unwrap()
        .unwrap();
    assert_eq!(row.value().body, Some(true));
    let stored_body =
        body(&read.open_table(block::BODIES).unwrap(), &block::Key { number: 1, hash: hash.0 })
            .unwrap()
            .unwrap();
    assert_eq!((StateVersion::V1, stored_body).encode(), encoded_body);
    assert_eq!(row.value().revision, 1);
    assert_eq!(
        justification(row.value().proofs, 1).unwrap(),
        Some(vec![4, 5]),
        "a held proof keeps the revision it was added at"
    );
}

#[test]
fn proof_appends_keep_first_engines_and_count_payload_copies() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::create(directory.path().join("db")).unwrap();
    let header = Header {
        number: 1,
        parent_hash: sp_core::H256::zero(),
        state_root: sp_core::H256::zero(),
        extrinsics_root: sp_core::H256::zero(),
        digest: Default::default(),
    };
    let key = block::Key { number: header.number, hash: header.hash().0 };
    let held = [vec![3; 8191], vec![5; 12_347]];
    let added = [7; 17];
    let write = db.begin_write().unwrap();
    let mut blocks = write.open_table(block::BLOCKS).unwrap();
    let mut bodies = write.open_table(block::BODIES).unwrap();
    block::insert(
        &mut blocks,
        &mut bodies,
        &header.hash(),
        &header,
        None,
        [
            (sp_consensus_grandpa::GRANDPA_ENGINE_ID, held[0].as_slice()),
            (*b"BABE", held[1].as_slice()),
        ],
        1,
    )
    .unwrap();
    let ((), copies) = crate::tests::allocations_of_each(held.each_ref().map(Vec::len), || {
        block::insert(
            &mut blocks,
            &mut bodies,
            &header.hash(),
            &header,
            None,
            [
                (sp_consensus_grandpa::GRANDPA_ENGINE_ID, &[9][..]),
                (*b"aura", added.as_slice()),
                (*b"aura", &[8][..]),
                (*b"BABE", &[6][..]),
            ],
            2,
        )
        .unwrap();
    });
    assert_eq!(copies, [0, 0]);
    let expected = vec![
        (1_u64, (sp_consensus_grandpa::GRANDPA_ENGINE_ID, held[0].clone())),
        (1, (*b"BABE", held[1].clone())),
        (2, (*b"aura", added.to_vec())),
    ];
    let row = blocks.get(key).unwrap().unwrap();
    assert_eq!(row.value().header, header.encode());
    assert_eq!(row.value().proofs, Some(expected.encode().as_slice()));
    assert_eq!(row.value().revision, 1);
    for (appended, count) in [(0, 0), (1, 2), (2, 3)] {
        let proofs = block::justifications(row.value().proofs, appended).unwrap();
        assert_eq!(proofs.into_iter().flat_map(IntoIterator::into_iter).count(), count);
    }
    drop(row);
    block::insert(
        &mut blocks,
        &mut bodies,
        &header.hash(),
        &header,
        None,
        [(sp_consensus_grandpa::GRANDPA_ENGINE_ID, &[4][..]), (*b"aura", &[2][..])],
        3,
    )
    .unwrap();
    let row = blocks.get(key).unwrap().unwrap();
    assert_eq!(row.value().proofs, Some(expected.encode().as_slice()));
    assert_eq!(row.value().revision, 1, "duplicate engines add no fact");
}

#[test]
fn body_reads_allocate_only_the_returned_extrinsics() {
    let cases = [16, 32]
        .into_iter()
        .flat_map(|count| [0, 63, 64, 16_383, 16_384, 65_536].map(move |length| (count, length)))
        .collect::<Vec<_>>();
    let observations = cases.iter().enumerate().map(|(case, &(count, length))| {
        let payload = vec![case as u8; length];
        let encoded = payload.encode();
        let expected = OpaqueExtrinsic::from_bytes(&encoded).unwrap();
        let expected_body = vec![expected.clone(); count];
        let encoded_body = expected_body.encode();
        let mut chain = crate::store::backend::tests::Signed::new();
        chain.headers[0].extrinsics_root = BlakeTwo256::ordered_trie_root(
            expected_body.iter().map(Encode::encode).collect(),
            StateVersion::V0,
        );
        let directory = tempfile::tempdir().unwrap();
        let store = chain.open(directory.path(), None);
        let header = &chain.headers[0];
        let hash = header.hash();
        let mut operation = store.begin_operation().unwrap();
        operation.set_block_data(header.clone(), Some(expected_body.clone()), None, None, NewBlockState::Normal).unwrap();
        store.commit_operation(operation).unwrap();
        let read = || sp_blockchain::Backend::body(&*store, hash).unwrap().unwrap();
        assert_eq!(read(), expected_body);
        let (sdk, output_bytes) = crate::tests::allocated_bytes(|| {
            Vec::<OpaqueExtrinsic>::decode_all(&mut encoded_body.as_slice()).unwrap()
        });
        assert_eq!(sdk, expected_body);
        let (walked, read_bytes) = crate::tests::allocated_bytes(|| {
            store.extrinsics(&hash,|_| ()).unwrap().unwrap()
        });
        assert_eq!(walked.len(), count);
        let (body, allocated_bytes) = crate::tests::allocated_bytes(read);
        assert_eq!(body, expected_body);
        assert_eq!(allocated_bytes, output_bytes + read_bytes, "count={count}, length={length}");
        let encoding_capacity = payload.as_slice().size_hint();
        let (_, control) = crate::tests::allocations_of(encoding_capacity, || payload.as_slice().encode());
        let (body, allocations) = crate::tests::allocations_of(encoding_capacity, read);
        let matches = body.len() == count && body.iter().all(|value| value == &expected);
        println!("body-read count={count} payload_bytes={length} encoded_bytes={} encoding_capacity={encoding_capacity} control_allocations={control} expected_control=1 temporary_allocations={allocations} expected_allocations=0 values_match={matches}", encoded.len());
        if length <= 64 {
            crate::close::gap::bodies(&store, header.number..=header.number).unwrap();
            let published = store.core().published.load_full();
            assert!(published.bodies().unwrap().get(block::Key { number: header.number, hash: hash.0 }).unwrap().is_none());
            assert_eq!(read(), expected_body);
            let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(
                shukuzo_core::merkle::Entry::Extrinsics,
            ));
            let pin = store.pin(&kind, header.number).unwrap();
            let mut pages = pin.sized().unwrap();
            let mut decoding = crate::file::raw::paged::Decoding::default();
            assert_eq!(pages.index().len(), 1);
            assert_eq!(
                pages.written(&mut decoding, &header.number.to_be_bytes(), header.number, |stored| {
                    assert_eq!(&stored[1..], encoded_body.as_slice());
                    Ok(())
                }).unwrap(),
                Some(())
            );
            let ((), copied_bytes) = crate::tests::allocated_bytes(|| {
                block::file_body(&mut pages, &mut decoding, header.number, |bytes, _| {
                    assert_eq!(bytes, encoded_body.as_slice());
                    Ok(())
                }).unwrap()
            });
            assert_eq!(copied_bytes, 0, "count={count}, length={length}");
            let (body, decoded_bytes) = crate::tests::allocated_bytes(|| {
                block::file_body(&mut pages, &mut decoding, header.number, |bytes, _| {
                    Ok(shukuzo_core::scale::decode_all::<Vec<OpaqueExtrinsic>>(bytes)?)
                }).unwrap()
            });
            assert_eq!(body, expected_body);
            assert_eq!(decoded_bytes, output_bytes, "count={count}, length={length}");
        }
        (allocations, control, matches)
    }).collect::<Vec<_>>();
    assert!(
        observations
            .iter()
            .all(|&(allocations, control, matches)| allocations == 0 && control == 1 && matches),
        "body read allocation matrix: {observations:?}"
    );
}

#[test]
fn body_rows_follow_forks_and_transaction_lifetimes() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::create(directory.path().join("db")).unwrap();
    let headers = [1, 2].map(|byte| Header {
        number: 1,
        parent_hash: sp_core::H256::zero(),
        state_root: sp_core::H256::repeat_byte(byte),
        extrinsics_root: sp_core::H256::zero(),
        digest: Default::default(),
    });
    let payloads = [vec![3_u8; 32], vec![7_u8; 64]];
    let extrinsics = payloads
        .iter()
        .map(|bytes| OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap())
        .collect::<Vec<_>>();
    let write = db.begin_write().unwrap();
    {
        let mut blocks = write.open_table(block::BLOCKS).unwrap();
        let mut bodies = write.open_table(block::BODIES).unwrap();
        for header in &headers {
            block::insert(
                &mut blocks,
                &mut bodies,
                &header.hash(),
                header,
                Some(&(StateVersion::V1, extrinsics.as_slice().encode().as_slice())),
                [],
                0,
            )
            .unwrap();
        }
    }
    write.commit().unwrap();
    let captured = db.begin_read().unwrap();
    let write = db.begin_write().unwrap();
    block::remove(
        &mut write.open_table(block::BLOCKS).unwrap(),
        &mut write.open_table(block::BODIES).unwrap(),
        &block::Key { number: 1, hash: headers[0].hash().0 },
    )
    .unwrap();
    write.commit().unwrap();
    let read = db.begin_read().unwrap();
    assert!(
        read.open_table(block::BLOCKS)
            .unwrap()
            .get(block::Key { number: 1, hash: headers[0].hash().0 })
            .unwrap()
            .is_none()
    );
    assert!(
        read.open_table(block::BODIES)
            .unwrap()
            .get(block::Key { number: 1, hash: headers[0].hash().0 })
            .unwrap()
            .is_none()
    );
    for (read, header) in [(&captured, &headers[0]), (&read, &headers[1])] {
        let restored = body(
            &read.open_table(block::BODIES).unwrap(),
            &block::Key { number: 1, hash: header.hash().0 },
        )
        .unwrap()
        .unwrap();
        assert_eq!(restored, extrinsics);
    }
    let write = db.begin_write().unwrap();
    block::remove(
        &mut write.open_table(block::BLOCKS).unwrap(),
        &mut write.open_table(block::BODIES).unwrap(),
        &block::Key { number: 1, hash: headers[1].hash().0 },
    )
    .unwrap();
    drop(write);
    let read = db.begin_read().unwrap();
    let restored = body(
        &read.open_table(block::BODIES).unwrap(),
        &block::Key { number: 1, hash: headers[1].hash().0 },
    )
    .unwrap()
    .unwrap();
    assert_eq!(restored, extrinsics);
}

#[test]
fn finalized_ranges_do_not_choose_unfinalized_forks() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::create(directory.path().join("db")).unwrap();
    let write = db.begin_write().unwrap();
    for (number, hashes) in [(1, vec![1]), (2, vec![2, 3])] {
        for byte in hashes {
            let header = Header {
                number,
                parent_hash: sp_core::H256::zero(),
                state_root: sp_core::H256::repeat_byte(byte),
                extrinsics_root: sp_core::H256::zero(),
                digest: Default::default(),
            };
            block::insert(
                &mut write.open_table(block::BLOCKS).unwrap(),
                &mut write.open_table(block::BODIES).unwrap(),
                &header.hash(),
                &header,
                None,
                [],
                0,
            )
            .unwrap();
        }
    }
    let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (1, [1; 32])).unwrap();
    write.commit().unwrap();
    let read = db.begin_read().unwrap();
    let numbers = block::rows(&read, 0..=2, 1)
        .unwrap()
        .map(|row| row.unwrap().0.value().number)
        .collect::<Vec<_>>();
    assert_eq!(numbers, [1]);
    assert!(
        block::at(
            &read.open_table(block::BLOCKS).unwrap(),
            2,
            crate::store::resume(&read).unwrap().committed.map(|head| head.number())
        )
        .unwrap()
        .is_none()
    );
    assert!(block::rows(&read, 2..=2, 1).unwrap().next().is_none());
}

/// A block's open body is one row holding the network encoding of its extrinsics, as
/// `sc-client-db` keeps one BODY value per block; an empty body is the zero-count row.
#[test]
fn a_body_is_one_row_holding_its_encoded_extrinsics() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::create(directory.path().join("db")).unwrap();
    let headers = [1, 2].map(|byte| Header {
        number: 1,
        parent_hash: sp_core::H256::zero(),
        state_root: sp_core::H256::repeat_byte(byte),
        extrinsics_root: sp_core::H256::zero(),
        digest: Default::default(),
    });
    let body = [vec![3_u8; 32], vec![7_u8; 300]]
        .map(|payload| OpaqueExtrinsic::from_bytes(&payload.encode()).unwrap());
    let write = db.begin_write().unwrap();
    for (header, body) in headers.iter().zip([&body[..], &[]]) {
        block::insert(
            &mut write.open_table(block::BLOCKS).unwrap(),
            &mut write.open_table(block::BODIES).unwrap(),
            &header.hash(),
            header,
            Some(&(StateVersion::V1, body.encode().as_slice())),
            [],
            0,
        )
        .unwrap();
    }
    write.commit().unwrap();
    let read = db.begin_read().unwrap();
    let rows: redb::TableDefinition<'_, block::Key, &'static [u8]> =
        redb::TableDefinition::new("bodies");
    let rows = read.open_table(rows).unwrap();
    let row = |header: &Header| {
        rows.get(block::Key { number: 1, hash: header.hash().0 }).unwrap().unwrap().value().to_vec()
    };
    assert_eq!(row(&headers[0]), body.to_vec().encode());
    assert_eq!(row(&headers[1]), [0]);
    assert_eq!(rows.len().unwrap(), 2);
}

/// A body row's walk yields each extrinsic's encoding and payload, and refuses a row its count
/// does not describe: no count, an extrinsic or a length beyond the row, or bytes after the last.
#[test]
fn a_body_row_walk_refuses_a_row_its_count_does_not_describe() {
    let extrinsics = [vec![1_u8; 3], vec![2_u8; 70]].map(|payload| payload.encode());
    let mut value = parity_scale_codec::Compact(2_u32).encode();
    value.extend(extrinsics.concat());
    let walked =
        block::extrinsics(&value, block::damaged).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(
        walked,
        [(&extrinsics[0][..], &extrinsics[0][1..]), (&extrinsics[1][..], &extrinsics[1][2..])]
    );
    let more = [&[3 << 2][..], &value[1..]].concat();
    let fewer = [&[1 << 2][..], &value[1..]].concat();
    for damaged in [&[][..], &value[..value.len() - 1], &value[..4], &more, &fewer] {
        let error = block::extrinsics(damaged, block::damaged)
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .unwrap_err();
        assert!(matches!(error, crate::StoreError::MalformedRecord), "{damaged:?}");
    }
    assert!(block::extrinsics(&[0], block::damaged).unwrap().next().is_none());
}

#[test]
fn impossible_body_counts_are_refused_before_iteration() {
    let cases = [parity_scale_codec::Compact(u32::MAX).encode(), vec![12, 0, 0], vec![1], vec![3]];
    for bytes in cases {
        let error = match block::extrinsics(&bytes, block::damaged) {
            Err(error) => error,
            Ok(_) => panic!("body count was accepted before iteration: {bytes:?}"),
        };
        assert!(matches!(error, crate::StoreError::MalformedRecord), "{error:?}");
    }

    let mut exact = block::extrinsics(&[8, 0, 0], block::damaged).unwrap();
    assert_eq!(exact.left(), 2);
    for left in [1, 0] {
        assert_eq!(exact.next().unwrap().unwrap(), (&[0][..], &[][..]));
        assert_eq!(exact.left(), left);
    }
    assert!(exact.next().is_none());

    let mut truncated = block::extrinsics(&[4, 4], block::damaged).unwrap();
    assert_eq!(truncated.left(), 1);
    let error = truncated.next().unwrap().unwrap_err();
    assert!(matches!(error, crate::StoreError::MalformedRecord), "{error:?}");
    assert_eq!(truncated.left(), 0);
    assert!(truncated.next().is_none());
}
