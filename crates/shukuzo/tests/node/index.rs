//! Independent local Index derivation and complete-domain comparison.
use crate::committed;
use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use core::ops::RangeInclusive;
use parity_scale_codec::Encode as _;
use redb::ReadableDatabase as _;
use shukuzo_core::merkle::Entry;
use shukuzo_store::File;
use shukuzo_store::file::{self, Kind};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::sync::Arc;
fn slice_chain() -> &'static shukuzo_store::chain::Chain {
    static CHAIN: std::sync::LazyLock<Arc<shukuzo_store::chain::Chain>> =
        std::sync::LazyLock::new(|| Arc::clone(committed::build(32).store().chain()));
    &CHAIN
}

type IndexFiles = BTreeMap<(Kind, u32), (File, file::Range)>;

/// The files-table rows of `index` in the store at `path`.
fn index_files(path: &std::path::Path, index: &Entry) -> IndexFiles {
    const FILES: redb::TableDefinition<'_, (Kind, u32), file::Record> =
        redb::TableDefinition::new("files");
    let db = redb::Database::open(path.join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let files = read.open_table(FILES).unwrap();
    let mut held = BTreeMap::new();
    for kind in [
        Kind::Storage(file::Storage::Changes(index.clone())),
        Kind::Storage(file::Storage::Snapshot(index.clone())),
    ] {
        for row in files.range((kind.clone(), 0)..=(kind, u32::MAX)).unwrap() {
            let (key, record) = row.unwrap();
            let record = record.value();
            let _ = held.insert(key.value(), (record.file, record.range));
        }
    }
    held
}

type IndexDomains = BTreeMap<(Kind, u32, u32), File>;

fn index_availability(files: &IndexDomains, blocks: &RangeInclusive<u32>) -> Result<(), String> {
    let mut next = *blocks.start();
    for (kind, first, last) in files.keys() {
        if !matches!(kind, Kind::Storage(file::Storage::Changes(_))) || *last < next {
            continue;
        }
        if *first > next {
            return Err(format!(
                "Index availability missing at {next}; next domain={first}..={last}"
            ));
        }
        if *last >= *blocks.end() {
            return Ok(());
        }
        next = last + 1;
    }
    Err(format!("Index availability missing at {next} through {}", blocks.end()))
}

/// A store directory and the Index files it holds.
#[derive(Clone, Copy)]
struct Indexed<'files> {
    /// The directory the files are read from.
    path: &'files std::path::Path,
    /// The files, by kind and first block.
    files: &'files IndexFiles,
}

fn compare_index_files(
    source: Indexed<'_>,
    target: Indexed<'_>,
    chain: &shukuzo_store::chain::Chain,
    blocks: RangeInclusive<u32>,
) -> Result<(), String> {
    let blocks_per_file = chain.blocks_per_file();
    let domains = |files: &IndexFiles| {
        files
            .iter()
            .filter_map(|((kind, first), (file, range))| {
                let last = match range {
                    file::Range::Snapshot(point) => *point,
                    file::Range::Changes(blocks) | file::Range::Segment(blocks) => *blocks.end(),
                };
                let relevant = *first <= *blocks.end()
                    && (matches!(range, file::Range::Snapshot(_)) || last >= *blocks.start());
                if relevant { Some(((kind.clone(), *first, last), *file)) } else { None }
            })
            .collect::<IndexDomains>()
    };
    let (served, derived) = (domains(source.files), domains(target.files));
    index_availability(&served, &blocks).map_err(|error| format!("source: {error}"))?;
    index_availability(&derived, &blocks).map_err(|error| format!("receiver: {error}"))?;
    for (domain, file) in &served {
        if let Some(other) = derived.get(domain)
            && file != other
        {
            return Err(format!(
                "equal Index domain {domain:?} has different bytes: source={file:?}; receiver={other:?}"
            ));
        }
    }
    let different: BTreeSet<_> = served
        .keys()
        .filter(|key| !derived.contains_key(*key))
        .chain(derived.keys().filter(|key| !served.contains_key(*key)))
        .map(|(kind, first, _)| (kind.clone(), first / blocks_per_file))
        .collect();
    let budget = Arc::new(shukuzo_core::memory::Budget::new(256 << 20).unwrap());
    for (kind, interval) in different {
        let read = |path: &std::path::Path, files: &IndexDomains| {
            let mut logical = BTreeSet::new();
            for ((held, first, last), file) in files.iter().filter(|((held, first, _), _)| {
                *held == kind && first / blocks_per_file == interval
            }) {
                let mut input = fs::File::open(path.join(file.name())).unwrap();
                let file::ReadFile { kind: found, range, rows, charge: _charge } =
                    file::read_selected_test(&mut input, chain, &budget, (held, *first)).unwrap();
                assert_eq!(found, *held);
                let declared = match range {
                    file::Range::Snapshot(point) => point..=point,
                    file::Range::Changes(blocks) | file::Range::Segment(blocks) => blocks,
                };
                assert_eq!(declared, *first..=*last);
                for row in rows.iter().filter(|row| blocks.contains(&row.block)) {
                    let _ = logical.insert((row.key().to_vec(), row.block, row.payload().to_vec()));
                }
            }
            logical
        };
        let (left, right) = (read(source.path, &served), read(target.path, &derived));
        if left != right {
            return Err(format!(
                "Index logical rows differ for {kind:?} over {blocks:?}; source_rows={}; receiver_rows={}; first differing source row={:?}; first differing receiver row={:?}",
                left.len(),
                right.len(),
                left.difference(&right).next(),
                right.difference(&left).next()
            ));
        }
    }
    Ok(())
}

fn index_file_case(
    path: &std::path::Path,
    blocks: RangeInclusive<u32>,
    members: &[(u8, u32, bool)],
) -> IndexFiles {
    fs::create_dir_all(path).unwrap();
    let index = Entry::Index(scale_info::Path::from_segments_unchecked(
        ["sp_core", "crypto", "AccountId32"].map(str::to_owned),
    ));
    let kind = Kind::Storage(file::Storage::Changes(index));
    let range = file::Range::Changes(blocks.clone());
    let mut rows = members
        .iter()
        .map(|&(account, block, present)| {
            let key =
                (vec![account; 32], Entry::Main(Entry::of(&[7; 32]).into_owned()), vec![9_u8])
                    .encode();
            file::Row::new(&key, block, if present { &[1, 0, 0, 0, 0] } else { &[0] }, 32 << 20)
                .unwrap()
        })
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| (left.key(), left.block).cmp(&(right.key(), right.block)));
    let mut output = tempfile::NamedTempFile::new_in(path).unwrap();
    let claim =
        file::write_test(output.as_file_mut(), path, slice_chain(), &kind, &range, &rows, 32 << 20)
            .unwrap();
    let _ = output.persist(path.join(claim.name())).unwrap();
    BTreeMap::from([((kind, *blocks.start()), (claim, range))])
}

#[test]
fn index_files_compare_complete_common_rows_with_different_ends() {
    let directory = shukuzo_test_utils::directory::scratch();
    let source_path = directory.path().join("source");
    let target_path = directory.path().join("target");
    let source = index_file_case(&source_path, 2..=5, &[(3, 2, true), (4, 3, true), (3, 4, false)]);
    let target = index_file_case(&target_path, 2..=3, &[(3, 2, true), (4, 3, true)]);
    let reports = [
        compare_index_files(
            Indexed { path: &source_path, files: &source },
            Indexed { path: &target_path, files: &target },
            slice_chain(),
            2..=3,
        ),
        compare_index_files(
            Indexed { path: &target_path, files: &target },
            Indexed { path: &source_path, files: &source },
            slice_chain(),
            2..=3,
        ),
    ];
    assert!(
        reports.iter().all(Result::is_ok),
        "longer complete ranges preserve every common member: {reports:#?}"
    );
}

#[test]
fn index_file_comparison_requires_every_member_and_equal_domain_identity() {
    let directory = shukuzo_test_utils::directory::scratch();
    let source_path = directory.path().join("source");
    let source = index_file_case(&source_path, 2..=5, &[(3, 2, true), (4, 3, true), (3, 4, false)]);
    let mut reports = Vec::new();
    for (name, end, members, expected) in [
        ("same", 5, vec![(3, 2, true), (4, 3, true), (3, 4, false)], true),
        ("missing-member", 3, vec![(3, 2, true)], false),
        ("same-domain-outside-change", 5, vec![(3, 2, true), (4, 3, true)], false),
    ] {
        let target_path = directory.path().join(name);
        let target = index_file_case(&target_path, 2..=end, &members);
        let result = compare_index_files(
            Indexed { path: &source_path, files: &source },
            Indexed { path: &target_path, files: &target },
            slice_chain(),
            2..=3,
        );
        reports.push((name, expected, result));
    }
    assert!(
        reports.iter().all(|(_, expected, result)| *expected == result.is_ok()),
        "all-member and whole-domain comparison: {reports:#?}"
    );
}

#[test]
fn index_rows_agree_across_complete_file_partitions() {
    let directory = shukuzo_test_utils::directory::scratch();
    let source_path = directory.path().join("source");
    let target_path = directory.path().join("target");
    let source = index_file_case(&source_path, 2..=5, &[(3, 2, true), (4, 3, true), (3, 4, false)]);
    let mut target = index_file_case(&target_path, 2..=2, &[(3, 2, true)]);
    target.extend(index_file_case(&target_path, 3..=3, &[(4, 3, true)]));
    compare_index_files(
        Indexed { path: &source_path, files: &source },
        Indexed { path: &target_path, files: &target },
        slice_chain(),
        2..=3,
    )
    .unwrap();
}

#[test]
fn empty_index_files_still_require_complete_common_availability() {
    let directory = shukuzo_test_utils::directory::scratch();
    let source_path = directory.path().join("source");
    let target_path = directory.path().join("target");
    let complete_path = directory.path().join("complete");
    let source = index_file_case(&source_path, 2..=5, &[]);
    let target = index_file_case(&target_path, 2..=2, &[]);
    let complete = index_file_case(&complete_path, 2..=3, &[]);
    let reports = [
        (
            "missing-receiver-availability",
            false,
            compare_index_files(
                Indexed { path: &source_path, files: &source },
                Indexed { path: &target_path, files: &target },
                slice_chain(),
                2..=3,
            ),
        ),
        (
            "equal-but-incomplete-domains",
            false,
            compare_index_files(
                Indexed { path: &target_path, files: &target },
                Indexed { path: &target_path, files: &target },
                slice_chain(),
                2..=3,
            ),
        ),
        (
            "different-complete-empty-domains",
            true,
            compare_index_files(
                Indexed { path: &source_path, files: &source },
                Indexed { path: &complete_path, files: &complete },
                slice_chain(),
                2..=3,
            ),
        ),
    ];
    assert!(
        reports.iter().all(|(_, expected, result)| *expected == result.is_ok()),
        "empty Index availability: {reports:#?}"
    );
}

/// The Index derived over each of two stores holding the slice's kept history answers the same
/// between `first` and `head`, and holds the same files over the ranges closing has closed:
/// derivation reads only the kept history. The open blocks at the head answer from memory, so no
/// file holds them.
pub(crate) async fn index_derives_alike(
    stores: [(Arc<shukuzo_store::Store>, &std::path::Path); 2],
    first: u32,
    head: u32,
) {
    // The recorded System.Account key is absent before 8,870,584 and inserted there.
    let account = "fe72cf3000ee3e66c6d592a76ad140e80996406d30e64b3bdc540e401884f3a2";
    let key = hex::decode(format!(
        "26aa394eea5630e07c48ae0c9558cef7b99d880ec681799c0cf30e8886371da9400de092688939fca13665eba784507d{account}"
    ))
    .unwrap();
    let query = format!(
        "SELECT * FROM index('sp_core::crypto::AccountId32', X'{account}', {first}, {head}) ORDER BY pallet, entry, key, block"
    );
    let mut answers = Vec::new();
    for (store, _) in &stores {
        answers.push(committed::query(store, query.clone()).await);
    }
    assert!(
        answers[0].iter().any(|batch| {
            let blocks = batch.column(0).as_primitive::<UInt32Type>();
            let pallets = batch.column(1).as_string_view();
            let entries = batch.column(2).as_string_view();
            let keys = batch.column(3).as_binary_view();
            let present = batch.column(4).as_boolean();
            (0..batch.num_rows()).any(|row| {
                blocks.value(row) == 8_870_584
                    && pallets.value(row) == "System"
                    && entries.value(row) == "Account"
                    && keys.value(row) == key.as_slice()
                    && present.value(row)
            })
        }),
        "the account insertion from the recorded slice was absent"
    );
    assert_eq!(answers[0], answers[1]);
    let closed = stores.each_ref().map(|(store, _)| {
        assert_eq!(store.unclosed().unwrap(), None, "a complete range awaits closing");
        let finalized = store.finalized(None).unwrap().unwrap();
        let requested = shukuzo_store::import::Requested { entries: None, blocks: first..=head };
        let history = store.history(&finalized, &[requested], None).unwrap();
        history.open_blocks().map_or(head, |open| *open.start() - 1)
    });
    assert_eq!(closed[0], closed[1], "the stores closed different ranges");
    let chain = Arc::clone(stores[0].0.chain());
    // reason: the files table is read from each store's database, which its open Store holds.
    let directories = stores.map(|(store, directory)| {
        assert!(Arc::try_unwrap(store).is_ok(), "a query retained its Store");
        directory
    });
    let logical = scale_info::Path::from_segments_unchecked(
        ["sp_core", "crypto", "AccountId32"].map(str::to_owned),
    );
    let mut physical = chain.extension().index_path(&logical).clone();
    // reason: this fixture has no runtime overrides, and index() writes the keys occurrence.
    physical.segments.insert(0, String::from("keys"));
    let index = Entry::Index(physical);
    let [source, target] = directories;
    compare_index_files(
        Indexed { path: source, files: &index_files(source, &index) },
        Indexed { path: target, files: &index_files(target, &index) },
        &chain,
        first..=closed[0],
    )
    .unwrap();
}
