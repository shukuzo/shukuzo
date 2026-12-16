//! The bytes the file layer writes, pinned independently of its encoders and its writer: the
//! catalogue codecs, the redb values and whole packed files.

use parity_scale_codec::Encode as _;
use scale_info::Path;
use shukuzo_core::merkle::{Entry, Key, StorageBytes};

use crate::File;
use crate::file::packed::{self, RegionKey, RegionRole};
use crate::file::{Chain, Kind, LogicalWrites, Range, Record, Storage};

/// The cases whose bytes differ from the pinned hex, by name.
fn wrong<'cases>(cases: &'cases [(&'cases str, Vec<u8>, &'cases str)]) -> Vec<String> {
    cases
        .iter()
        .filter(|(_, actual, expected)| hex::encode(actual) != *expected)
        .map(|(name, actual, _)| format!("{name}: {}", hex::encode(actual)))
        .collect()
}

fn prefix() -> Entry {
    Entry::Main(Key::Prefix([7; 32]))
}

fn index() -> Entry {
    Entry::Index(Path { segments: vec!["types".into(), "Account".into()] })
}

#[test]
fn catalogue_codecs_keep_their_bytes() {
    let prefix_hex = "07".repeat(32);
    let index_hex = "05081474797065731c4163636f756e74";
    let cases = [
        ("changes", Storage::Changes(prefix()).encode(), &*format!("0000{prefix_hex}")),
        ("snapshot", Storage::Snapshot(Entry::Extrinsics).encode(), "0104"),
        ("merkle", Chain::Merkle.encode(), "02"),
        ("block", Chain::Block.encode(), "03"),
        (
            "kind changes",
            Kind::Storage(Storage::Changes(prefix())).encode(),
            &*format!("0000{prefix_hex}"),
        ),
        (
            "kind index changes",
            Kind::Storage(Storage::Changes(index())).encode(),
            &*format!("00{index_hex}"),
        ),
        (
            "kind index snapshot",
            Kind::Storage(Storage::Snapshot(index())).encode(),
            &*format!("01{index_hex}"),
        ),
        ("kind merkle", Kind::Chain(Chain::Merkle).encode(), "02"),
        ("kind block", Kind::Chain(Chain::Block).encode(), "03"),
        ("range snapshot", Range::Snapshot(7).encode(), "0007000000"),
        ("range changes", Range::Changes(42..=45).encode(), "012a0000002d000000"),
        ("range segment", Range::Segment(42..=45).encode(), "022a0000002d000000"),
        (
            "logical writes",
            LogicalWrites::try_new(vec![(prefix(), 3)]).unwrap().encode(),
            &*format!("0400{prefix_hex}0300000000000000"),
        ),
    ];
    let wrong = wrong(&cases);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn region_codecs_keep_their_bytes() {
    let kinds = [
        packed::Kind::Changes,
        packed::Kind::Snapshot,
        packed::Kind::Merkle,
        packed::Kind::Bodies,
        packed::Kind::Block,
        packed::Kind::Index,
    ];
    assert_eq!(kinds.map(|kind| kind.encode()), [[0], [1], [2], [3], [4], [5]].map(Vec::from));
    let roles = [
        RegionRole::Changes,
        RegionRole::Snapshot,
        RegionRole::Merkle,
        RegionRole::Bodies,
        RegionRole::Block,
        RegionRole::IndexChanges,
        RegionRole::IndexSnapshot,
        RegionRole::Dictionary,
    ];
    assert_eq!(
        roles.map(|role| role.encode()),
        [[0], [1], [2], [3], [4], [5], [6], [7]].map(Vec::from)
    );
    let prefix_hex = "07".repeat(32);
    let chain_hex = "03".repeat(32);
    let cases = [
        (
            "region key",
            RegionKey { entry: Some(prefix()), role: RegionRole::Changes, from: 42 }.encode(),
            &*format!("0100{prefix_hex}002a000000"),
        ),
        (
            "dictionary key",
            RegionKey { entry: None, role: RegionRole::Dictionary, from: 42 }.encode(),
            "00072a000000",
        ),
        (
            "index binding",
            packed::Binding {
                chain: sp_core::H256::repeat_byte(3),
                kind: packed::Kind::Index,
                range: Range::Changes(32..=63),
            }
            .bytes(32),
            &*format!("{chain_hex}0501200000003f00000020000000"),
        ),
        (
            "segment binding",
            packed::Binding {
                chain: sp_core::H256::repeat_byte(3),
                kind: packed::Kind::Merkle,
                range: Range::Segment(32..=47),
            }
            .bytes(32),
            &*format!("{chain_hex}0201200000002f00000020000000"),
        ),
        (
            "snapshot binding",
            packed::Binding {
                chain: sp_core::H256::repeat_byte(3),
                kind: packed::Kind::Bodies,
                range: Range::Snapshot(7),
            }
            .bytes(32),
            &*format!("{chain_hex}03000700000020000000"),
        ),
    ];
    let wrong = wrong(&cases);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn catalogue_values_keep_their_redb_bytes_and_names() {
    let file = File::import(&mut b"immutable bytes".as_slice()).unwrap();
    let writes = LogicalWrites::try_new(vec![(prefix(), 3)]).unwrap();
    let record = Record { file, range: Range::Changes(42..=45), crc: 7, writes: writes.clone() };
    let kind = Kind::Storage(Storage::Changes(index()));
    let key = crate::block::Key { number: 5, hash: [9; 32] };
    let row = crate::block::Row {
        header: &[1, 2, 3],
        body: Some(true),
        proofs: Some(&[4, 5]),
        revision: 6,
    };
    let cases = [
        (
            "file",
            <File as redb::Value>::as_bytes(&file).clone(),
            "39b1e5118543e4c6f7730390d8cf0ebc7c916238ca720ba3f4890892189f20570f00000000000000",
        ),
        (
            "record",
            <Record as redb::Value>::as_bytes(&record),
            "0939b1e5118543e4c6f7730390d8cf0ebc7c916238ca720ba3f4890892189f20570f00000000000000012a0000002d00000007000000040007070707070707070707070707070707070707070707070707070707070707070300000000000000",
        ),
        ("kind", <Kind as redb::Value>::as_bytes(&kind), "0005081474797065731c4163636f756e74"),
        ("range", <Range as redb::Value>::as_bytes(&Range::Segment(42..=45)), "022a0000002d000000"),
        (
            "writes",
            <LogicalWrites as redb::Value>::as_bytes(&writes),
            "040007070707070707070707070707070707070707070707070707070707070707070300000000000000",
        ),
        (
            "block key",
            <crate::block::Key as redb::Value>::as_bytes(&key),
            "050000000909090909090909090909090909090909090909090909090909090909090909",
        ),
        (
            "block row",
            <crate::block::Row<'_> as redb::Value>::as_bytes(&row),
            "0303010203010101040506000000",
        ),
    ];
    let wrong = wrong(&cases);
    assert!(wrong.is_empty(), "{wrong:#?}");
    let names = [
        <File as redb::Value>::type_name(),
        <Record as redb::Value>::type_name(),
        <Kind as redb::Value>::type_name(),
        <Range as redb::Value>::type_name(),
        <LogicalWrites as redb::Value>::type_name(),
        <crate::block::Key as redb::Value>::type_name(),
        <crate::block::Row<'_> as redb::Value>::type_name(),
    ];
    let names = names.iter().map(|name| format!("{name:?}")).collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            r#"TypeName { classification: UserDefined, name: "shukuzo::File", legacy_classification: None }"#,
            r#"TypeName { classification: UserDefined, name: "(shukuzo::File,shukuzo::file::Range,u32,shukuzo::file::LogicalWrites)", legacy_classification: Some(Internal2) }"#,
            r#"TypeName { classification: UserDefined, name: "shukuzo::file::Kind", legacy_classification: None }"#,
            r#"TypeName { classification: UserDefined, name: "shukuzo::file::Range", legacy_classification: None }"#,
            r#"TypeName { classification: UserDefined, name: "shukuzo::file::LogicalWrites", legacy_classification: None }"#,
            r#"TypeName { classification: Internal3, name: "(u32,[u8;32])", legacy_classification: Some(Internal) }"#,
            r#"TypeName { classification: Internal3, name: "(&[u8],Option<bool>,Option<&[u8]>,u32)", legacy_classification: Some(Internal2) }"#,
        ]
    );
}

/// Each pinned packed file: its kind, range, rows and bytes.
fn files() -> [(Kind, Range, Vec<crate::file::Row>, &'static str); 3] {
    let allowance = 32 << 20;
    let storage = |key: &[u8], block: u32, value: Option<StorageBytes<&[u8]>>| {
        crate::file::raw::storage(key, block, value, allowance).unwrap()
    };
    [
        (
            Kind::Storage(Storage::Changes(Entry::Main(Entry::of(b"entry").into_owned()))),
            Range::Changes(4..=7),
            vec![
                storage(b"k1", 4, Some(StorageBytes::inline(b"one"))),
                storage(b"k1", 6, None),
                storage(b"k2", 5, Some(StorageBytes::hashed(&[2; 40]))),
            ],
            concat!(
                "03030303030303030303030303030303030303030303030303030303030303030001040000000700",
                "00002000000028b52ffd20516d01004402020006001c00086b3100080400000200040000016f6e65",
                "086b32000404010029000000020200e3cabae0c200000000000000003600000051000000d8178397",
                "0000000002000000000000000002000000000000006b316b32000100000099000000010114656e74",
                "727900040000002e0000000000000063000000000000000400000007000000030000000000000002",
                "00000000000000010000000000000000000000000000000000000000000000020000002900000000",
                "000000000000000000000000000000000000003600000000000000c09f38fd2d00000000000000a1",
                "4a1c7b000000000000000000000000000000000000000000000000535a504b443030310400000007",
                "0000002e00000000000000cfbd0a006300000000000000a200000000000000010000000000000099",
                "0000000000000000000000a2000000495bd220010000000000000000000000000000000000000000",
                "000000000000000000000000000000000000000000000000000000000000003a80cc4c",
            ),
        ),
        (
            Kind::Chain(Chain::Merkle),
            Range::Changes(1..=31),
            vec![
                storage(b":code", 0, Some(StorageBytes::inline(b"zero"))),
                storage(b":code", 2, Some(StorageBytes::inline(b"two"))),
                storage(b":other", 3, None),
            ],
            concat!(
                "03030303030303030303030303030303030303030303030303030303030303030201010000001f00",
                "00002000000028b52ffd2034a10100020006002400143a636f646500080400000200050000000900",
                "0000017a65726f0174776f183a6f7468657200040403000000000000000000000000003d00000034",
                "0000001c39b0190000000003000000000000000005000000000000003a636f64653a6f7468657200",
                "01000000920000000002010000002e000000000000007100000000000000000000001f0000000300",
                "00000000000002000000000000000100000000000000000000000000000000000000000000000600",
                "00000500000000000000000000000000000000000000000000003d00000000000000acc0f6783400",
                "000000000000f4712756000000000000000000000000000000000000000000000000535a504b4430",
                "3031000000001f0000002e00000000000000dd9eff9a71000000000000009b000000000000000100",
                "0000000000009200000000000000000000009b0000005a2b24900100000000000000000000000000",
                "00000000000000000000000000000000000000000000000000000000000000000000000000004472",
                "585d",
            ),
        ),
        (
            Kind::Storage(Storage::Snapshot(Entry::Extrinsics)),
            Range::Snapshot(7),
            vec![
                crate::file::raw::body(
                    7,
                    sp_storage::StateVersion::V1,
                    &[&[8], &[0], &[4, 9]],
                    allowance,
                )
                .unwrap(),
            ],
            concat!(
                "03030303030303030303030303030303030303030303030303030303030303030300070000002000",
                "000028b52ffd2017b900000100040010000000070004040000050000000208000409000000000000",
                "00002000000017000000f57a7e1b0000000000000000000000000004000000000000000000000700",
                "0000070001000000920000000003070000002a000000000000005100000000000000070000000700",
                "00000100000000000000010000000000000001000000000000000000000000000000000000000000",
                "00000400000005000000000000000000000000000000000000000000000020000000000000004120",
                "dcaa31000000000000000d2d7a8f000000000000000000000000000000000000000000000000535a",
                "504b4430303107000000070000002a00000000000000ab639d8e51000000000000009b0000000000",
                "000001000000000000009200000000000000000000009b0000000fbf8c2101000000000000000000",
                "00000000000000000000000000000000000000000000000000000000000000000000000000000000",
                "0000721697c9",
            ),
        ),
    ]
}

/// The writer writes the pinned bytes, and the reader reads the pinned bytes as their rows.
#[test]
fn packed_files_keep_their_bytes() {
    let scratch = tempfile::tempfile().unwrap();
    for (kind, range, rows, pinned) in files() {
        assert_eq!(hex::encode(written(&kind, &range, &rows)), pinned, "{kind:?}");
        let pinned = hex::decode(pinned).unwrap();
        let from = *range.blocks().start();
        assert_eq!(read_all(&scratch, &pinned, &kind, from).unwrap(), by_block(&rows), "{kind:?}");
    }
}

/// `rows` in the order a block-order read yields them: by block, each block's by key.
fn by_block(rows: &[crate::file::Row]) -> Vec<crate::file::Row> {
    let mut sorted = rows.to_vec();
    sorted.sort_by(|left, right| (left.block, left.key()).cmp(&(right.block, right.key())));
    sorted
}

/// The bytes of a file of `kind` over `range` holding `rows`.
fn written(kind: &Kind, range: &Range, rows: &[crate::file::Row]) -> Vec<u8> {
    let mut output = tempfile::tempfile().unwrap();
    let _ = crate::file::testing::write_test_claim(
        &mut output,
        tempfile::tempdir().unwrap().path(),
        &crate::file::testing::Declared {
            chain: sp_core::H256::repeat_byte(3),
            kind,
            range,
            blocks_per_file: 32,
        },
        rows,
        32 << 20,
    )
    .unwrap();
    let mut bytes = Vec::new();
    std::io::Seek::rewind(&mut output).unwrap();
    let _ = std::io::Read::read_to_end(&mut output, &mut bytes).unwrap();
    bytes
}

/// Opens `bytes` as an authenticated file of `kind` from `from` and reads every row, through
/// `scratch`: damaged bytes are refused with an error, never a panic.
fn read_all(
    scratch: &std::fs::File,
    bytes: &[u8],
    kind: &Kind,
    from: u32,
) -> Result<Vec<crate::file::Row>, crate::StoreError> {
    scratch.set_len(0).unwrap();
    std::os::unix::fs::FileExt::write_all_at(scratch, bytes, 0).unwrap();
    let identity = File::import(&mut &*bytes).unwrap();
    let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(32 << 20).unwrap());
    let mut charge = budget.charge(0)?;
    let (reader, (_, range, _)) = crate::file::testing::native_at(
        scratch.try_clone().unwrap(),
        &identity,
        &sp_core::H256::repeat_byte(3),
        &mut charge,
        32,
        Some((kind, from)),
    )?;
    let mut rows = crate::file::raw::paged::rows::BlockRows::new(
        reader,
        crate::file::domain(kind, &range).blocks(),
        None,
        crate::generation::Direction::Forward,
    );
    let workspace = rows.block_scan_bytes()?;
    let mut read = Vec::new();
    while let Some(next) = rows.next_bytes(&|| false)? {
        let Some(page) = rows.read(workspace.saturating_add(next))? else { break };
        read.extend(page);
    }
    Ok(read)
}

#[test]
fn damaged_files_are_refused_without_panicking() {
    let scratch = tempfile::tempfile().unwrap();
    for (kind, range, rows, _) in files() {
        let bytes = written(&kind, &range, &rows);
        let from = *range.blocks().start();
        assert_eq!(read_all(&scratch, &bytes, &kind, from).unwrap(), by_block(&rows));
        let step = (bytes.len() / 256).max(1);
        for at in (0..bytes.len()).step_by(step) {
            for flip in [0x01, 0x80, 0xFF] {
                let mut damaged = bytes.clone();
                damaged[at] ^= flip;
                let _ = read_all(&scratch, &damaged, &kind, from);
            }
            let _ = read_all(&scratch, &bytes[..at], &kind, from);
        }
    }
}
