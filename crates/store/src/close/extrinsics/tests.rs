use parity_scale_codec::Encode as _;
use redb::ReadableDatabase as _;
use sp_runtime::OpaqueExtrinsic;
use sp_storage::StateVersion;

use crate::close::extrinsics;

#[test]
fn raw_bodies_copy_each_body_row_with_its_version_tag() {
    let directory = shukuzo_test_utils::directory::scratch();
    let database = redb::Database::create(directory.path().join("body.redb")).unwrap();
    let body = [vec![7_u8], vec![9_u8; 64]]
        .map(|bytes| OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap());
    let transaction = database.begin_write().unwrap();
    {
        let mut table = transaction.open_table(crate::block::BLOCKS).unwrap();
        for (number, version, body) in [
            (1, StateVersion::V0, body.as_slice()),
            (2, StateVersion::V1, body.as_slice()),
            (3, StateVersion::V1, &[]),
        ] {
            let header = shukuzo_core::block::Header {
                number,
                parent_hash: Default::default(),
                state_root: Default::default(),
                extrinsics_root: Default::default(),
                digest: Default::default(),
            };
            crate::block::insert(
                &mut table,
                &mut transaction.open_table(crate::block::BODIES).unwrap(),
                &sp_core::H256::zero(),
                &header,
                Some(&(version, body.encode().as_slice())),
                [],
                0,
            )
            .unwrap();
        }
    }
    transaction.commit().unwrap();
    let read = database.begin_read().unwrap();
    let blocks = read.open_table(crate::block::BLOCKS).unwrap();
    let bodies = read.open_table(crate::block::BODIES).unwrap();
    let first: Vec<_> = extrinsics::rows(&blocks, &bodies, 1..=3, 3, &[], 1024)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let replay: Vec<_> = extrinsics::rows(&blocks, &bodies, 1..=3, 3, &[], 1024)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(first, replay);
    let written: Vec<_> =
        first.iter().map(|row| (row.key().to_vec(), row.block, row.payload().to_vec())).collect();
    let encoded = body.to_vec().encode();
    assert_eq!(
        written,
        [
            (1_u32, 1_u8, encoded.clone()),
            (2, 2, encoded),
            (3, 2, Vec::<OpaqueExtrinsic>::new().encode()),
        ]
        .map(|(number, tag, body)| {
            (number.to_be_bytes().to_vec(), number, [vec![tag], body].concat())
        })
    );
    let error =
        extrinsics::rows(&blocks, &bodies, 2..=2, 3, &[], 1).unwrap().next().unwrap().unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Exhausted);
}

/// A header-only row's body comes from a closed body file; with none or a non-covering pin, the
/// closing is refused, and a covering pin skips the header-only row while open body rows stream.
#[test]
fn header_only_rows_need_a_closed_body_source() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::Signed::new().open(directory.path(), None);
    let body = [OpaqueExtrinsic::from_bytes(&vec![7_u8].encode()).unwrap()];
    let transaction = store.core().db.begin_write().unwrap();
    {
        let mut blocks = transaction.open_table(crate::block::BLOCKS).unwrap();
        let mut bodies = transaction.open_table(crate::block::BODIES).unwrap();
        for (number, row_body) in [(1, None), (2, Some((StateVersion::V1, body.encode())))] {
            let header = shukuzo_core::block::Header {
                number,
                parent_hash: Default::default(),
                state_root: Default::default(),
                extrinsics_root: Default::default(),
                digest: Default::default(),
            };
            crate::block::insert(
                &mut blocks,
                &mut bodies,
                &sp_core::H256::zero(),
                &header,
                row_body.as_ref().map(|(version, bytes)| (*version, bytes.as_slice())).as_ref(),
                [],
                0,
            )
            .unwrap();
        }
    }
    transaction.commit().unwrap();
    let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(
        shukuzo_core::merkle::Entry::Extrinsics,
    ));
    let record = |from: u32| {
        let row = crate::file::raw::Row::try_new(
            &from.to_be_bytes(),
            from,
            &[2_u8, 0],
            crate::file::READ_BYTES,
        )
        .unwrap();
        let _ = crate::close::testing::record_rows(
            &store,
            &kind,
            &crate::file::Range::Changes(from..=from),
            &[row],
            &crate::store::tests::budget(),
        )
        .unwrap();
        (from, store.pin(&kind, from).unwrap())
    };
    let read = store.core().db.begin_read().unwrap();
    let blocks = read.open_table(crate::block::BLOCKS).unwrap();
    let bodies = read.open_table(crate::block::BODIES).unwrap();
    let non_covering = record(3);
    for pins in [&[][..], &[non_covering][..]] {
        let error = extrinsics::rows(&blocks, &bodies, 1..=2, 2, pins, 1024)
            .unwrap()
            .next()
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, crate::StoreError::MissingRecord), "{error:?}");
    }
    let covering = record(1);
    let streamed: Vec<_> = extrinsics::rows(&blocks, &bodies, 1..=2, 2, &[covering], 1024)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(streamed.len(), 1);
    assert_eq!(streamed[0].block, 2);
}
