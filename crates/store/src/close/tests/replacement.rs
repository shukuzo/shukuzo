//! Range replacement over the flat rows while readers hold earlier publications.

use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;
use sp_storage::well_known_keys;

use crate::Store;
use crate::file::{File, Kind, Range, Row};
use crate::import::history::point::{self, Seed};
use crate::store::Committed;

const WORK: usize = 32 << 20;

/// Each key's versions by block, a deletion as `None`.
type Versions = BTreeMap<(Entry, Vec<u8>), BTreeMap<u32, Option<Vec<u8>>>>;

/// One key's version at one block, as its block and value.
type Resolved = Option<(u32, Option<Vec<u8>>)>;

/// A changes source's versions: each key, block and value.
type Source<'a> = &'a [(&'a [u8], u32, Option<&'a str>)];

fn main_key(suffix: u8) -> Vec<u8> {
    [&[0x10; 32][..], &[suffix]].concat()
}

/// The rows of `versions`, in key and block order.
fn rows(versions: Source<'_>) -> Vec<Row> {
    let mut rows: Vec<_> = versions
        .iter()
        .map(|(key, block, value)| {
            crate::file::raw::storage(
                key,
                *block,
                value.map(|value| StorageBytes::inline(value.as_bytes())),
                WORK,
            )
            .unwrap()
        })
        .collect();
    rows.sort_unstable_by(|left, right| {
        left.key().cmp(right.key()).then(left.block.cmp(&right.block))
    });
    rows
}

/// Records `entry`'s changes over `blocks` through closing's catalogue replacement, adding its
/// versions to `model`.
fn recorded(
    store: &Arc<Store>,
    model: &mut Versions,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    versions: Source<'_>,
) -> File {
    for (key, block, value) in versions {
        let _ = model
            .entry((entry.clone(), key.to_vec()))
            .or_default()
            .insert(*block, value.map(|value| value.as_bytes().to_vec()));
    }
    crate::import::tests::points::record(
        store,
        &Kind::Storage(crate::file::Storage::Changes(entry.clone())),
        Range::Changes(blocks),
        &rows(versions),
    )
    .file()
}

/// Writes `entry`'s changes over `blocks` into the store's directory as closing persists an
/// output, without its catalogue transaction.
fn persisted(
    store: &Arc<Store>,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    versions: Source<'_>,
) -> File {
    let pending = store.pending().unwrap();
    let mut output = tempfile::NamedTempFile::new_in(pending.path()).unwrap();
    let file = crate::file::write_test(
        output.as_file_mut(),
        pending.path(),
        store.chain(),
        &Kind::Storage(crate::file::Storage::Changes(entry.clone())),
        &Range::Changes(blocks),
        &rows(versions),
        WORK,
    )
    .unwrap();
    let _ = std::fs::copy(output.path(), store.core().shared.directory.join(file.name())).unwrap();
    file
}

/// Each key's version at each block that `model` holds.
fn expected(model: &Versions, keys: &[(Entry, Vec<u8>)]) -> Vec<Resolved> {
    keys.iter()
        .flat_map(|key| {
            (1..=63).map(move |block| {
                model
                    .get(key)
                    .and_then(|versions| versions.range(..=block).next_back())
                    .map(|(block, value)| (*block, value.clone()))
            })
        })
        .collect()
}

/// Each key's version at each block that `published` resolves through its flat rows, and the
/// files it read.
fn resolved(
    store: &Arc<Store>,
    published: &Arc<Committed>,
    keys: &[(Entry, Vec<u8>)],
) -> (Vec<Resolved>, BTreeSet<H256>) {
    let captured = crate::state::kept::Publication::new(store.core(), Arc::clone(published));
    let mut reads = Vec::new();
    let mut found = Vec::new();
    for (entry, key) in keys {
        for block in 1..=63 {
            let facts = &published.published;
            let at = Seed::at(facts, block, crate::availability::Provenance::Reported);
            let seed = Seed::files(facts, entry, at);
            let (row, point_reads) = point::exact_in(
                store.core(),
                Arc::clone(captured.at(block).unwrap()),
                &store.chain().genesis_hash(),
                entry,
                key,
                block,
                (crate::availability::Provenance::Reported, seed),
                &mut shukuzo_core::memory::Charge::default(),
            );
            reads.extend(point_reads);
            let row = row.unwrap();
            found.push(row.map(|row| {
                let value = crate::file::storage(row.payload()).unwrap();
                (row.block, value.map(|value| value.bytes.to_vec()))
            }));
        }
    }
    (
        found,
        reads
            .into_iter()
            .map(
                |crate::import::cursor::FileReads {
                     file,
                     bytes: _,
                     payloads: _,
                     metadata: _,
                     cached: _,
                 }| file.hash(),
            )
            .collect(),
    )
}

/// The files `published` names.
fn named(published: &Committed) -> BTreeSet<H256> {
    published.published.catalogue.iter().map(|(_, kept)| kept.record().file.hash()).collect()
}

/// The store's `:code` identities.
fn identities(store: &Store) -> Vec<(u32, Option<H256>)> {
    crate::code::history::tests::identities(store, 0..=63)
}

/// A later range closes first, two segments of the earlier range follow and a merge of that
/// range then retires both while a reader holds the publication naming them; the later range
/// is replaced too. The holding reader resolves its own values from the retired segments, and a
/// new capture resolves the same values from the merge. A crash after the merged output
/// persists and before its catalogue transaction, and one after that transaction and before
/// the replaced files are unlinked, reopen to the same rows and values, and `:code` identities
/// keep the upgrade, revert and absence across it all.
#[test]
fn range_replacement_keeps_captured_readers() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path();
    // reason: the store executed none of the blocks it reads: it warps to 64 with the state the
    // last of its files describe, its code upgraded at 64 to a runtime the state import compiles,
    // and backfills the headers below, which its files then cover.
    let state = |value: &str| value.as_bytes().to_vec();
    let store = crate::store::tests::warped(
        path,
        64,
        sp_storage::Storage {
            top: BTreeMap::from([
                (main_key(0), state("k0 at 10")),
                (main_key(1), state("k1 at 50")),
                (main_key(2), state("k2 at 41")),
                (
                    well_known_keys::CODE.to_vec(),
                    shukuzo_test_support::runtime::metadata_code(
                        1,
                        1,
                        shukuzo_test_support::runtime::empty_metadata(),
                    ),
                ),
            ]),
            children_default: std::collections::HashMap::from([(
                b"other".to_vec(),
                sp_storage::StorageChild {
                    data: BTreeMap::from([(main_key(0), state("child k0 at 45"))]),
                    child_info: sp_storage::ChildInfo::new_default(b"other"),
                },
            )]),
        },
    );
    // The test reads the physical rows of every range directly, including those before 64.
    let write = store.core().db.begin_write().unwrap();
    crate::store::tests::seed_slots(&store, &write, 0..=64);
    write.commit().unwrap();
    let main = Entry::Main(Entry::of(&main_key(0)).into_owned());
    let child = Entry::Child(b"other".as_slice().into());
    let code = Entry::Main(Entry::of(well_known_keys::CODE).into_owned());
    let suffixed = [main_key(0), main_key(1), main_key(2)];
    let [k0, k1, k2] = suffixed.each_ref().map(Vec::as_slice);
    let keys = [
        (main.clone(), k0.to_vec()),
        (main.clone(), k1.to_vec()),
        (main.clone(), k2.to_vec()),
        (child.clone(), k0.to_vec()),
        (code.clone(), well_known_keys::CODE.to_vec()),
    ];
    let hash = crate::code::history::hash;
    let (zero, one) = ("code zero", "code one");
    let mut model = Versions::new();
    let later = [
        recorded(
            &store,
            &mut model,
            &main,
            32..=47,
            &[(k1, 40, Some("k1 at 40")), (k2, 41, Some("k2 at 41"))],
        ),
        recorded(&store, &mut model, &child, 32..=47, &[(k0, 45, Some("child k0 at 45"))]),
        recorded(&store, &mut model, &code, 32..=47, &[(well_known_keys::CODE, 40, Some(one))]),
    ];
    let merged_main: Source<'_> =
        &[(k2, 3, Some("k2 at 3")), (k0, 10, Some("k0 at 10")), (k2, 12, None)];
    let merged_code: Source<'_> = &[
        (well_known_keys::CODE, 2, Some(zero)),
        (well_known_keys::CODE, 3, Some(one)),
        (well_known_keys::CODE, 12, Some(zero)),
        (well_known_keys::CODE, 14, None),
    ];
    let segments = [
        recorded(&store, &mut model, &main, 1..=8, &merged_main[..1]),
        recorded(&store, &mut model, &code, 1..=8, &merged_code[..2]),
        recorded(&store, &mut model, &main, 9..=16, &merged_main[1..]),
        recorded(&store, &mut model, &code, 9..=16, &merged_code[2..]),
    ];
    let mut codes = vec![
        (2, Some(hash(zero.as_bytes()))),
        (3, Some(hash(one.as_bytes()))),
        (12, Some(hash(zero.as_bytes()))),
        (14, None),
        (40, Some(hash(one.as_bytes()))),
    ];
    let before = expected(&model, &keys);
    assert_eq!(resolved(&store, &store.core().published.load_full(), &keys).0, before);
    assert_eq!(identities(&store), codes);

    // A crash after the merged output persists, before its catalogue transaction.
    let unrecorded = persisted(&store, &main, 1..=31, merged_main);
    let derived = crate::store::tests::derived(&store);
    drop(store);
    assert!(path.join(unrecorded.name()).exists());
    let store = crate::store::tests::open(path, &[crate::store::tests::keyed_genesis()]);
    assert!(
        !path.join(unrecorded.name()).exists(),
        "an output its catalogue transaction never named is removed at open"
    );
    assert_eq!(crate::store::tests::derived(&store), derived);
    assert_eq!(resolved(&store, &store.core().published.load_full(), &keys).0, before);

    let held = store.core().published.load_full();
    let merged = [
        recorded(&store, &mut model, &main, 1..=31, merged_main),
        recorded(&store, &mut model, &code, 1..=31, merged_code),
    ];
    assert_eq!(merged[0], unrecorded);
    let replacing = [
        recorded(
            &store,
            &mut model,
            &main,
            32..=63,
            &[(k1, 40, Some("k1 at 40")), (k2, 41, Some("k2 at 41")), (k1, 50, Some("k1 at 50"))],
        ),
        recorded(&store, &mut model, &child, 32..=63, &[(k0, 45, Some("child k0 at 45"))]),
        recorded(
            &store,
            &mut model,
            &code,
            32..=63,
            &[(well_known_keys::CODE, 40, Some(one)), (well_known_keys::CODE, 60, Some(zero))],
        ),
    ];
    codes.push((60, Some(hash(zero.as_bytes()))));
    let after = expected(&model, &keys);
    let replaced: BTreeSet<H256> = segments.iter().chain(&later).map(File::hash).collect();
    let (values, read) = resolved(&store, &held, &keys);
    assert_eq!(values, before, "the holding reader resolves its own values");
    assert!(read.is_subset(&named(&held)));
    assert!(!read.is_disjoint(&replaced), "the holding reader reads the replaced sources");
    let current = store.core().published.load_full();
    let (values, read) = resolved(&store, &current, &keys);
    assert_eq!(values, after, "a new capture resolves the same values");
    assert!(read.is_disjoint(&replaced));
    assert!(merged.iter().chain(&replacing).all(|file| read.contains(&file.hash())));
    assert_eq!(identities(&store), codes);
    for file in segments.iter().chain(&later) {
        assert!(path.join(file.name()).exists(), "the holding reader keeps {file:?}");
    }
    drop(current);
    let derived = crate::store::tests::derived(&store);

    // A crash after the catalogue transaction, before the replaced files are unlinked.
    drop(store);
    drop(held);
    for file in segments.iter().chain(&later) {
        assert!(path.join(file.name()).exists());
    }
    let store = crate::store::tests::open(path, &[crate::store::tests::keyed_genesis()]);
    for file in segments.iter().chain(&later) {
        assert!(!path.join(file.name()).exists(), "a replaced file is removed at open");
    }
    assert_eq!(crate::store::tests::derived(&store), derived);
    assert_eq!(resolved(&store, &store.core().published.load_full(), &keys).0, after);
    assert_eq!(identities(&store), codes);
}
