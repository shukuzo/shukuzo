//! Region reads of packed files a store keeps: through its checked directory facts, its byte
//! cache and its descriptors.

use std::borrow::Cow;
use std::io::{Seek as _, SeekFrom, Write as _};
use std::sync::Arc;

use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_test_support::spec;

use crate::file::packed::tests::claim;
use crate::file::packed::{Directory, Footer, Location, Packed, RegionKey, RegionRole};
use crate::file::raw::paged::rows::{BlockRows, KeyRows};
use crate::file::raw::{self, Claim, Pages, Row};
use crate::file::{Chain, Domain, Input, Kind, Storage};
use crate::generation::Direction;
use crate::pin::Identity;
use crate::{Store, StoreError};

type Result<T> = core::result::Result<T, StoreError>;

/// The directory footer the store's checked facts keep for `claim`'s file.
fn checked_footer(store: &Store, claim: &Claim) -> Footer {
    store
        .core()
        .shared
        .checked
        .lock()
        .rows()
        .get(&claim.file.hash())
        .and_then(|row| row.directory().map(|(footer, _)| footer.clone()))
        .expect("checked directory")
}

fn selected<'a>(
    store: &Store,
    identity: &'a Arc<Identity>,
    claim: &Claim,
    key: &RegionKey,
) -> Result<Option<Pages<'a>>> {
    Pages::from_region_cached(
        Input::Identity(Cow::Borrowed(identity)),
        claim,
        Location {
            footer: checked_footer(store, claim),
            domain: Domain { first: 1, last: 7 },
            key,
            bound: core::ops::Bound::Included(&[]),
        },
        crate::file::packed::tests::BUDGET,
        Arc::clone(&store.core().shared.cache),
        Arc::clone(&store.core().shared.checked),
    )
}

fn source(entry: u8) -> Vec<Row> {
    let mut keys = (0_u32..40).map(|number| number.to_be_bytes().to_vec()).collect::<Vec<_>>();
    keys.extend([Vec::new(), b"fragment".to_vec(), vec![128; 70_000], b"z".to_vec()]);
    keys.sort();
    keys.into_iter()
        .flat_map(|key| {
            let value = vec![entry; if key == b"fragment" { 100_000 } else { 2048 }];
            [1, 2, 4, 6].into_iter().map(move |block| {
                raw::storage(
                    &key,
                    block,
                    if block != 4 {
                        Some(StorageBytes { hashed: entry == 2, bytes: value.as_slice() })
                    } else {
                        None
                    },
                    crate::file::packed::tests::BUDGET,
                )
                .unwrap()
            })
        })
        .collect()
}

fn key(entry: u8) -> RegionKey {
    RegionKey { entry: Some(Entry::Child(vec![entry].into())), role: RegionRole::Changes, from: 1 }
}

/// A packed file over (1, 7) of two storage regions and an empty one, and their rows.
fn write(store: &Store) -> (Vec<u8>, Vec<Vec<Row>>) {
    let mut output = tempfile::tempfile_in(&store.core().shared.directory).unwrap();
    let mut writer = Packed::try_new(
        &store.core().shared.directory,
        crate::file::packed::tests::BINDING,
        Domain { first: 1, last: 7 },
        crate::file::packed::tests::BUDGET,
        &mut output,
    )
    .unwrap();
    let sources = vec![source(1), source(2), Vec::new()];
    for (entry, rows) in (1_u8..).zip(&sources) {
        writer = writer.push(key(entry), Domain { first: 1, last: 7 }, rows).unwrap();
    }
    let (written, _, _) = writer.finish().unwrap();
    let _ = Directory::open(
        &output,
        written.file,
        written.footer_crc,
        crate::file::packed::tests::BINDING,
        crate::file::packed::tests::BUDGET,
    )
    .unwrap();
    let bytes = crate::file::packed::tests::bytes_of(&mut output);
    assert_eq!(claim(&bytes).file, written.file);
    (bytes, sources)
}

/// Keeps `bytes` in the store's directory under their identity, with their directory checked.
fn kept(store: &Store, bytes: &[u8], binding: &[u8]) -> (Claim, Arc<Identity>) {
    let claim = claim(bytes);
    std::fs::write(store.core().shared.directory.join(claim.file.name()), bytes).unwrap();
    let input = std::fs::File::open(store.core().shared.directory.join(claim.file.name())).unwrap();
    store.core().shared.checked.lock().insert(&claim.file.hash());
    Directory::check(
        &input,
        claim.file,
        claim.footer_crc,
        binding,
        crate::file::packed::tests::BUDGET,
        &store.core().shared.checked,
    )
    .unwrap();
    let _files = store.core().files.write();
    let identity =
        crate::pin::identity(store.core(), &(Kind::Chain(Chain::Block), 1), &claim.file).unwrap();
    (claim, identity)
}

/// A packed file over (1, 7) of 256 empty regions under `binding`, whose directory has more than
/// one level, and its footer.
fn wide_directory(store: &Store, binding: &[u8]) -> (Vec<u8>, Footer) {
    let mut output = tempfile::tempfile_in(&store.core().shared.directory).unwrap();
    let mut writer = Packed::try_new(
        &store.core().shared.directory,
        binding,
        Domain { first: 1, last: 7 },
        crate::file::packed::tests::BUDGET,
        &mut output,
    )
    .unwrap();
    for ordinal in 0_u32..256 {
        writer = writer
            .push(crate::file::packed::tests::child(ordinal), Domain { first: 1, last: 7 }, &[])
            .unwrap();
    }
    let (_, directory, _) = writer.finish().unwrap();
    assert!(directory.footer.height >= 2);
    (crate::file::packed::tests::bytes_of(&mut output), directory.footer)
}

/// A packed file over (1, 7) whose two storage regions decode with the file's trained Keys
/// dictionary, and their rows.
fn trained(store: &Store) -> (Vec<u8>, Vec<Vec<Row>>) {
    let mut output = tempfile::tempfile_in(&store.core().shared.directory).unwrap();
    let large = |entry: u8| -> Vec<Row> {
        (0_u32..1_200)
            .map(|key| {
                let value = (0..3_000_u32)
                    .map(|at| ((at.wrapping_mul(2_654_435_761) ^ key) >> 7) as u8 % 26 + entry)
                    .collect::<Vec<_>>();
                raw::storage(
                    &key.to_be_bytes(),
                    1,
                    Some(StorageBytes::inline(&value)),
                    crate::file::packed::tests::BUDGET,
                )
                .unwrap()
            })
            .collect()
    };
    let sources = vec![large(b'a'), large(b'b')];
    let mut sample =
        |sink: &mut raw::paged::Sink<'_>| sources[0].iter().cloned().try_for_each(&mut *sink);
    let mut writer = Packed::try_new(
        &store.core().shared.directory,
        crate::file::packed::tests::BINDING,
        Domain { first: 1, last: 7 },
        crate::file::packed::tests::BUDGET,
        &mut output,
    )
    .unwrap()
    .train_keys(|sampling| {
        sampling.region(
            raw::PayloadKind::Storage,
            Domain { first: 1, last: 7 },
            raw::paged::Source::Rows(&mut sample),
        )
    })
    .unwrap();
    for (entry, rows) in (1_u8..).zip(&sources) {
        writer = writer.push(key(entry), Domain { first: 1, last: 7 }, rows).unwrap();
    }
    let _ = writer.finish().unwrap();
    (crate::file::packed::tests::bytes_of(&mut output), sources)
}

/// A file's Keys dictionary is read, checked and prepared for decoding once while the store's
/// cache holds it: every later reader of any region binding it, here readers of one region held
/// together and a reader of another, decodes with the cached prepared dictionary and reads none
/// of its bytes. The cache's bytes bound what is kept: a cache too small for it keeps none, and
/// each reader prepares its own, which it holds no longer than itself.
#[test]
fn a_file_dictionary_is_prepared_once_per_process() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::open(directory.path(), &[spec::small_genesis()]);
    let (bytes, sources) = trained(&store);
    let (claim, identity) = kept(&store, &bytes, crate::file::packed::tests::BINDING);
    let read = |cache: &Arc<crate::cache::Cache>, entry: u8| {
        let mut reader = Pages::from_region_cached(
            Input::Identity(Cow::Borrowed(&identity)),
            &claim,
            Location {
                footer: checked_footer(&store, &claim),
                domain: Domain { first: 1, last: 7 },
                key: &key(entry),
                bound: core::ops::Bound::Included(&[]),
            },
            crate::file::packed::tests::BUDGET,
            Arc::clone(cache),
            Arc::clone(&store.core().shared.checked),
        )
        .unwrap()
        .unwrap();
        let binding = reader.descriptor().dictionary.0;
        assert_ne!(binding, 0, "the region decodes with the file's dictionary");
        let opened = reader.reads().requested_bytes;
        let wanted = &sources[usize::from(entry - 1)][600];
        assert_eq!(
            reader.point_at(wanted.key(), 1, |_| Ok(())).unwrap(),
            Some((1, wanted.payload().to_vec()))
        );
        (reader, opened, binding)
    };
    let mut held = Vec::new();
    for (index, entry) in [1_u8, 1, 1, 2].into_iter().enumerate() {
        let (reader, opened, binding) = read(&store.core().shared.cache, entry);
        if index > 0 {
            assert!(
                opened < binding,
                "a later reader reads none of the dictionary's {binding} bytes: {opened}"
            );
        }
        held.push(reader);
    }
    drop(held);
    drop(read(&store.core().shared.cache, 2));
    let small = Arc::new(crate::cache::Cache::new(64 << 10));
    for entry in [1_u8, 1, 2] {
        drop(read(&small, entry));
        assert!(small.allocated() <= 64 << 10);
    }
}

#[test]
fn moved_packed_regions_preserve_encoded_content() {
    let read_paths = |store: &Store, bytes: &[u8], binding: &[u8], sources: &[Vec<Row>]| {
        let (claim, identity) = kept(store, bytes, binding);
        let owners = Arc::strong_count(&identity);
        let footer = checked_footer(store, &claim);
        assert_eq!(footer.height, 1);
        for (entry, expected) in (1_u8..).zip(sources) {
            let open = || selected(store, &identity, &claim, &key(entry)).unwrap().unwrap();
            let mut reader = open();
            // Opening reads only the directory, as the checked footer is kept, then the region's
            // PageIndex, any ArrayIndex and the file's Keys dictionary the region binds.
            let sections = reader.sections();
            let opened = [
                sections[1].end - sections[1].start,
                sections[3].end - sections[3].start,
                reader.descriptor().dictionary.0,
            ]
            .into_iter()
            .filter(|bytes| *bytes != 0);
            assert_eq!(
                reader.reads().span_requests,
                u64::from(footer.height) + opened.clone().count() as u64
            );
            assert_eq!(reader.reads().requested_bytes, footer.directory + opened.sum::<u64>());
            assert_eq!(
                Arc::strong_count(&identity),
                owners,
                "region reads borrow the physical identity"
            );
            for key in [b"fragment".as_slice(), b"z", b"missing"] {
                for point in 0..=8 {
                    let wanted = expected
                        .iter()
                        .rev()
                        .find(|row| row.key() == key && row.block <= point)
                        .map(|row| (row.block, row.payload().to_vec()));
                    assert_eq!(reader.point_at(key, point, |_| Ok(())).unwrap(), wanted);
                }
            }
            for blocks in [0..=u32::MAX, 2..=5, 3..=3] {
                for prefix in
                    [None, Some(vec![0]), Some(b"fragment".to_vec()), Some(b"missing".to_vec())]
                {
                    let mut wanted = expected
                        .iter()
                        .filter(|row| {
                            blocks.contains(&row.block)
                                && prefix
                                    .as_ref()
                                    .is_none_or(|prefix| row.key().starts_with(prefix))
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    let keys = KeyRows::new(open(), blocks.clone(), prefix.clone());
                    assert_eq!(crate::tests::read_rows(keys).unwrap(), wanted);
                    wanted.sort_by(|left, right| {
                        left.block.cmp(&right.block).then_with(|| left.key().cmp(right.key()))
                    });
                    for direction in [Direction::Forward, Direction::Reverse] {
                        if direction == Direction::Reverse {
                            wanted.reverse();
                        }
                        let rows =
                            BlockRows::new(open(), blocks.clone(), prefix.clone(), direction);
                        assert_eq!(crate::tests::read_rows(rows).unwrap(), wanted);
                    }
                }
            }
            assert_eq!(Arc::strong_count(&identity), owners);
        }
        assert!(selected(store, &identity, &claim, &key(4)).unwrap().is_none());
    };

    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::open(directory.path(), &[spec::small_genesis()]);
    let (bytes, sources) = write(&store);
    read_paths(&store, &bytes, crate::file::packed::tests::BINDING, &sources);
    let mut file = tempfile::tempfile_in(directory.path()).unwrap();
    file.write_all(&bytes).unwrap();
    let original = claim(&bytes);
    let mut opened = Directory::open(
        &file,
        original.file,
        original.footer_crc,
        crate::file::packed::tests::BINDING,
        crate::file::packed::tests::BUDGET,
    )
    .unwrap();
    assert_eq!(opened.footer.height, 1);
    let binding = b"a different, longer outer binding moves every encoded region";
    let delta = (binding.len() - crate::file::packed::tests::BINDING.len()) as u64;
    let mut leaf = vec![0_u8];
    leaf.extend((opened.len() as u32).to_le_bytes());
    opened
        .visit(&file, |region| {
            let mut region = region.clone();
            region.base += delta;
            let mut encoded = Vec::new();
            region.encode_to(&mut encoded);
            leaf.extend((encoded.len() as u32).to_le_bytes());
            leaf.extend(encoded);
            Ok(())
        })
        .unwrap();
    let payload_end = crate::file::packed::tests::BINDING.len() + opened.footer.payload as usize;
    let mut moved = binding.to_vec();
    moved.extend_from_slice(&bytes[crate::file::packed::tests::BINDING.len()..payload_end]);
    moved.extend_from_slice(&leaf);
    let mut footer = opened.footer;
    footer.binding = (binding.len() as u64, raw::checksum(binding));
    footer.root.crc = raw::checksum(&leaf);
    moved.extend(footer.encode().0);
    assert_ne!(original.file, claim(&moved).file);
    read_paths(&store, &moved, binding, &sources);
}

#[test]
fn packed_region_reads_keep_domain_resource_and_damage_errors_distinct() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::open(directory.path(), &[spec::small_genesis()]);
    let (bytes, _) = write(&store);
    let (claim, identity) = kept(&store, &bytes, crate::file::packed::tests::BINDING);
    for (binding, crc) in [
        (b"wrong binding".as_slice(), claim.footer_crc),
        (crate::file::packed::tests::BINDING, claim.footer_crc ^ 1),
    ] {
        store.core().shared.checked.lock().remove(&claim.file.hash());
        let input =
            std::fs::File::open(store.core().shared.directory.join(claim.file.name())).unwrap();
        let error = Directory::check(
            &input,
            claim.file,
            crc,
            binding,
            crate::file::packed::tests::BUDGET,
            &store.core().shared.checked,
        )
        .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Damaged);
        assert!(
            matches!(error, StoreError::MalformedFile { file } if file == claim.file),
            "{error:?}"
        );
        assert!(
            store.core().shared.checked.lock().rows().get(&claim.file.hash()).unwrap().damaged()
        );
    }
    for ((first, last), budget, kind) in [
        ((2, 7), crate::file::packed::tests::BUDGET, crate::ErrorKind::Damaged),
        ((1, 7), crate::file::packed::directory::PACKED_FOOTER - 1, crate::ErrorKind::Exhausted),
    ] {
        store.core().shared.checked.lock().remove(&claim.file.hash());
        let input =
            std::fs::File::open(store.core().shared.directory.join(claim.file.name())).unwrap();
        Directory::check(
            &input,
            claim.file,
            claim.footer_crc,
            crate::file::packed::tests::BINDING,
            crate::file::packed::tests::BUDGET,
            &store.core().shared.checked,
        )
        .unwrap();
        let footer = checked_footer(&store, &claim);
        let error = Pages::from_region_cached(
            Input::Identity(Cow::Borrowed(&identity)),
            &claim,
            Location {
                footer,
                domain: Domain { first, last },
                key: &key(1),
                bound: core::ops::Bound::Included(&[]),
            },
            budget,
            Arc::clone(&store.core().shared.cache),
            Arc::clone(&store.core().shared.checked),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), kind);
        if kind == crate::ErrorKind::Damaged {
            assert!(
                matches!(error, StoreError::MalformedFile { file } if file == claim.file),
                "{error:?}"
            );
            assert!(
                store
                    .core()
                    .shared
                    .checked
                    .lock()
                    .rows()
                    .get(&claim.file.hash())
                    .unwrap()
                    .damaged()
            );
        } else {
            assert!(matches!(error, StoreError::InsufficientMemory), "{error:?}");
            assert!(
                store
                    .core()
                    .shared
                    .checked
                    .lock()
                    .rows()
                    .get(&claim.file.hash())
                    .is_none_or(|file| !file.damaged())
            );
        }
    }
    let mut reader = selected(&store, &identity, &claim, &key(1)).unwrap().unwrap();
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(store.core().shared.directory.join(claim.file.name()))
        .unwrap();
    let _ = file.seek(SeekFrom::Start(crate::file::packed::tests::BINDING.len() as u64)).unwrap();
    file.write_all(&[bytes[crate::file::packed::tests::BINDING.len()] ^ 128]).unwrap();
    let error = reader.point_at(b"", 1, |_| Ok(())).unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Damaged);
    assert!(matches!(error, StoreError::MalformedFile { file } if file == claim.file), "{error:?}");
    assert!(store.core().shared.checked.lock().rows().get(&claim.file.hash()).unwrap().damaged());
}

#[test]
fn checked_packed_region_reads_only_its_directory_path() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::open(directory.path(), &[spec::small_genesis()]);
    let (bytes, footer) = wide_directory(&store, crate::file::packed::tests::BINDING);
    let (claim, identity) = kept(&store, &bytes, crate::file::packed::tests::BINDING);
    for ordinal in [0_u32, 127, 255, 0] {
        let reader =
            selected(&store, &identity, &claim, &crate::file::packed::tests::child(ordinal))
                .unwrap()
                .unwrap();
        assert!(
            reader.reads().span_requests <= u64::from(footer.height),
            "{} spans for a height-{} directory",
            reader.reads().span_requests,
            footer.height
        );
        assert!(
            reader.reads().requested_bytes < footer.directory,
            "a selected read traversed the full directory"
        );
    }
}

#[test]
fn checked_packed_directory_checks_only_selected_damage() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::open(directory.path(), &[spec::small_genesis()]);
    let (bytes, footer) = wide_directory(&store, crate::file::packed::tests::BINDING);
    let (claim, identity) = kept(&store, &bytes, crate::file::packed::tests::BINDING);
    let path = store.core().shared.directory.join(claim.file.name());
    let mut output = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    let first_page = footer.binding.0 + footer.payload;
    let _ = output.seek(SeekFrom::Start(first_page)).unwrap();
    output.write_all(&[bytes[first_page as usize] ^ 128]).unwrap();
    let input = std::fs::File::open(&path).unwrap();
    Directory::check(
        &input,
        claim.file,
        claim.footer_crc,
        crate::file::packed::tests::BINDING,
        crate::file::packed::tests::BUDGET,
        &store.core().shared.checked,
    )
    .unwrap();
    assert!(
        selected(&store, &identity, &claim, &crate::file::packed::tests::child(255))
            .unwrap()
            .is_some()
    );
    let error =
        selected(&store, &identity, &claim, &crate::file::packed::tests::child(0)).err().unwrap();
    assert!(matches!(error, StoreError::MalformedFile { file } if file == claim.file));
    assert!(
        store
            .core()
            .shared
            .checked
            .lock()
            .rows()
            .get(&claim.file.hash())
            .unwrap()
            .directory()
            .is_none()
    );
}

#[test]
fn packed_directory_facts_require_full_validation() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::open(directory.path(), &[spec::small_genesis()]);
    let (mut bytes, footer) = wide_directory(&store, crate::file::packed::tests::BINDING);
    let first_page = (footer.binding.0 + footer.payload) as usize;
    bytes[first_page] ^= 128;
    let claim = claim(&bytes);
    let path = store.core().shared.directory.join(claim.file.name());
    std::fs::write(&path, &bytes).unwrap();
    let input = std::fs::File::open(&path).unwrap();
    let error = Directory::check(
        &input,
        claim.file,
        claim.footer_crc,
        crate::file::packed::tests::BINDING,
        crate::file::packed::tests::BUDGET,
        &store.core().shared.checked,
    )
    .unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Damaged);
    assert!(matches!(error, StoreError::MalformedFile { file } if file == claim.file), "{error:?}");
    let checked = store.core().shared.checked.lock();
    let facts = checked.rows().get(&claim.file.hash()).unwrap();
    assert!(facts.damaged());
    assert!(facts.directory().is_none());
}

#[test]
fn packed_binding_is_one_charged_span() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::open(directory.path(), &[spec::small_genesis()]);
    let binding = vec![37; 8193];
    let (bytes, footer) = wide_directory(&store, &binding);
    let (claim, identity) = kept(&store, &bytes, &binding);
    let reader = selected(&store, &identity, &claim, &crate::file::packed::tests::child(127))
        .unwrap()
        .unwrap();
    assert_eq!(reader.reads().span_requests, u64::from(footer.height));
    store.core().shared.checked.lock().remove(&claim.file.hash());
    let input = std::fs::File::open(store.core().shared.directory.join(claim.file.name())).unwrap();
    let error = Directory::declared(
        &input,
        &claim.file,
        claim.footer_crc,
        crate::file::packed::directory::PACKED_FOOTER + binding.len() - 1,
    )
    .err()
    .unwrap();
    assert!(matches!(error, StoreError::InsufficientMemory), "{error:?}");
}

#[test]
fn selected_regions_distinguish_the_same_entrys_source_starts() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::open(directory.path(), &[spec::small_genesis()]);
    let mut output = tempfile::tempfile().unwrap();
    let mut writer = Packed::try_new(
        directory.path(),
        crate::file::packed::tests::BINDING,
        Domain { first: 1, last: 7 },
        crate::file::packed::tests::BUDGET,
        &mut output,
    )
    .unwrap();
    for (from, last) in [(1, 3), (5, 7)] {
        let mut region = key(1);
        region.from = from;
        let rows = [raw::storage(
            b"k",
            from,
            Some(StorageBytes::inline(&[from as u8])),
            crate::file::packed::tests::BUDGET,
        )
        .unwrap()];
        writer = writer.push(region, Domain { first: from, last }, &rows).unwrap();
    }
    drop(writer.finish().unwrap());
    let bytes = crate::file::packed::tests::bytes_of(&mut output);
    let (claim, identity) = kept(&store, &bytes, crate::file::packed::tests::BINDING);
    for (from, last) in [(1, 3), (5, 7)] {
        let mut region = key(1);
        region.from = from;
        let mut reader = selected(&store, &identity, &claim, &region).unwrap().unwrap();
        assert_eq!(reader.domain(), Domain { first: from, last });
        assert_eq!(
            reader.point_at(b"k", last, |_| Ok(())).unwrap(),
            Some((
                from,
                raw::storage(
                    b"k",
                    from,
                    Some(StorageBytes::inline(&[from as u8])),
                    crate::file::packed::tests::BUDGET
                )
                .unwrap()
                .payload()
                .to_vec(),
            )),
        );
    }
    let mut absent = key(1);
    absent.from = 4;
    assert!(selected(&store, &identity, &claim, &absent).unwrap().is_none());
}

/// An empty snapshot closes to a kept file whose one region holds no rows.
#[test]
fn empty_snapshots_close_to_one_empty_region() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::open(directory.path(), &[spec::small_genesis()]);
    for entry in
        [Entry::Main(Entry::of(b"absent").into_owned()), Entry::Child(b"absent".as_slice().into())]
    {
        let kind = Kind::Storage(Storage::Snapshot(entry));
        let bytes = crate::close::tests::written(&store, &kind, 0..=0)
            .expect("an empty snapshot remains a kept file")
            .unwrap();
        let mut output = tempfile::tempfile().unwrap();
        output.write_all(&bytes).unwrap();
        output.rewind().unwrap();
        let identity = crate::File::import(&mut output).unwrap();
        let mut charge = crate::store::tests::budget().charge(0).unwrap();
        let (reader, _) = crate::file::testing::native(
            output,
            &identity,
            &store.chain().genesis_hash(),
            &mut charge,
            store.chain().blocks_per_file(),
        )
        .unwrap();
        assert_eq!(reader.descriptor().counts.rows, 0, "empty snapshot {kind:?}");
        let rows = KeyRows::new(reader, 0..=0, None);
        assert!(crate::tests::read_rows(rows).unwrap().is_empty(), "{kind:?}");
    }
}
