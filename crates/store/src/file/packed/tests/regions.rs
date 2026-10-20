//! Region reads of packed files a store keeps: through its checked directory facts, its byte
//! cache and its descriptors.

use crate::file::packed::directory::PACKED_FOOTER;
use crate::file::packed::tests::{BINDING, BUDGET, bytes_of, child, claim};
use crate::file::packed::{Directory, Footer, Location, Packed, RegionKey, RegionRole};
use crate::file::raw::paged::rows::{BlockRows, KeyRows};
use crate::file::raw::{Claim, Pages, Row, checksum, storage};
use crate::file::{Chain, Domain, Input, Kind, Storage};
use crate::generation::Direction;
use std::borrow::Cow;

use crate::pin::Identity;
use crate::tests::read_rows;
use crate::{Store, StoreError};
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_test_support::spec::small_genesis;
use shukuzo_test_utils::directory::scratch;
use std::io::{Seek as _, SeekFrom, Write as _};
use std::sync::Arc;

type Result<T> = core::result::Result<T, StoreError>;

/// The directory footer the store's checked facts keep for `claim`'s file.
fn checked_footer(store: &Store, claim: &Claim) -> Footer {
    store
        .core()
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
    binding: &[u8],
    key: &RegionKey,
) -> Result<Option<Pages<'a>>> {
    Pages::from_region_cached(
        Input::Identity(Cow::Borrowed(identity)),
        claim,
        Location {
            binding,
            footer: checked_footer(store, claim),
            domain: Domain { first: 1, last: 7 },
            key,
        },
        BUDGET,
        Arc::clone(&store.core().cache),
        Arc::clone(&store.core().checked),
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
                storage(
                    &key,
                    block,
                    if block != 4 {
                        Some(StorageBytes { hashed: entry == 2, bytes: value.as_slice() })
                    } else {
                        None
                    },
                    BUDGET,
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
    let mut output = tempfile::tempfile_in(&store.core().directory).unwrap();
    let mut writer = Packed::new(
        &mut output,
        &store.core().directory,
        BINDING,
        Domain { first: 1, last: 7 },
        BUDGET,
    )
    .unwrap();
    let sources = vec![source(1), source(2), Vec::new()];
    for (entry, rows) in (1_u8..).zip(&sources) {
        writer = writer.push(key(entry), Domain { first: 1, last: 7 }, rows).unwrap();
    }
    let (written, _, _) = writer.finish().unwrap();
    let _ = Directory::open(&output, written.file, written.footer_crc, BINDING, BUDGET).unwrap();
    let bytes = bytes_of(&mut output);
    assert_eq!(claim(&bytes).file, written.file);
    (bytes, sources)
}

/// Keeps `bytes` in the store's directory under their identity, with their directory checked.
fn kept(store: &Store, bytes: &[u8], binding: &[u8]) -> (Claim, Arc<Identity>) {
    let claim = claim(bytes);
    std::fs::write(store.core().directory.join(claim.file.name()), bytes).unwrap();
    let input = std::fs::File::open(store.core().directory.join(claim.file.name())).unwrap();
    store.core().checked.lock().insert(&claim.file.hash(), None);
    Directory::check(&input, claim.file, claim.footer_crc, binding, BUDGET, &store.core().checked)
        .unwrap();
    let _files = store.core().files.write();
    let identity =
        crate::pin::identity(store.core(), &(Kind::Chain(Chain::Block), 1), &claim.file).unwrap();
    (claim, identity)
}

fn read_paths(store: &Store, bytes: &[u8], binding: &[u8], sources: &[Vec<Row>]) {
    let (claim, identity) = kept(store, bytes, binding);
    let owners = Arc::strong_count(&identity);
    let footer = checked_footer(store, &claim);
    assert_eq!(footer.height, 1);
    for (entry, expected) in (1_u8..).zip(sources) {
        let open = || selected(store, &identity, &claim, binding, &key(entry)).unwrap().unwrap();
        let mut reader = open();
        // Opening reads the footer, binding and directory, then the region's PageIndex, any
        // ArrayIndex and the file's Keys dictionary the region binds.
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
            2 + u64::from(footer.height) + opened.clone().count() as u64
        );
        assert_eq!(
            reader.reads().requested_bytes,
            PACKED_FOOTER as u64 + binding.len() as u64 + footer.directory + opened.sum::<u64>()
        );
        assert_eq!(
            Arc::strong_count(&identity),
            owners,
            "region reads borrow the physical identity"
        );
        store.core().readers.remove(&claim.file.hash());
        assert_eq!(store.core().readers.used(), 0, "a reader between reads owns no descriptor");
        for key in [b"fragment".as_slice(), b"z", b"missing"] {
            for point in 0..=8 {
                let wanted = expected
                    .iter()
                    .rev()
                    .find(|row| row.key() == key && row.block <= point)
                    .map(|row| (row.block, row.payload().to_vec()));
                assert_eq!(reader.point_at(key, point, |_| Ok(())).unwrap(), wanted);
                store.core().readers.remove(&claim.file.hash());
                assert_eq!(store.core().readers.used(), 0);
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
                            && prefix.as_ref().is_none_or(|prefix| row.key().starts_with(prefix))
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                let keys = KeyRows::new(open(), blocks.clone(), prefix.clone());
                assert_eq!(read_rows(keys).unwrap(), wanted);
                wanted.sort_by(|left, right| {
                    left.block.cmp(&right.block).then_with(|| left.key().cmp(right.key()))
                });
                for direction in [Direction::Forward, Direction::Reverse] {
                    if direction == Direction::Reverse {
                        wanted.reverse();
                    }
                    let rows = BlockRows::new(open(), blocks.clone(), prefix.clone(), direction);
                    assert_eq!(read_rows(rows).unwrap(), wanted);
                }
            }
        }
        assert_eq!(Arc::strong_count(&identity), owners);
        store.core().readers.remove(&claim.file.hash());
        assert_eq!(store.core().readers.used(), 0);
    }
    assert!(selected(store, &identity, &claim, binding, &key(4)).unwrap().is_none());
}

/// A packed file over (1, 7) of 256 empty regions under `binding`, whose directory has more than
/// one level, and its footer.
fn wide_directory(store: &Store, binding: &[u8]) -> (Vec<u8>, Footer) {
    let mut output = tempfile::tempfile_in(&store.core().directory).unwrap();
    let mut writer = Packed::new(
        &mut output,
        &store.core().directory,
        binding,
        Domain { first: 1, last: 7 },
        BUDGET,
    )
    .unwrap();
    for ordinal in 0_u32..256 {
        writer = writer.push(child(ordinal), Domain { first: 1, last: 7 }, &[]).unwrap();
    }
    let (_, directory, _) = writer.finish().unwrap();
    assert!(directory.footer.height >= 2);
    (bytes_of(&mut output), directory.footer)
}

/// A packed file over (1, 7) whose two storage regions decode with the file's trained Keys
/// dictionary, and their rows.
fn trained(store: &Store) -> (Vec<u8>, Vec<Vec<Row>>) {
    let mut output = tempfile::tempfile_in(&store.core().directory).unwrap();
    let large = |entry: u8| -> Vec<Row> {
        (0_u32..1_200)
            .map(|key| {
                let value = (0..3_000_u32)
                    .map(|at| ((at.wrapping_mul(2_654_435_761) ^ key) >> 7) as u8 % 26 + entry)
                    .collect::<Vec<_>>();
                storage(&key.to_be_bytes(), 1, Some(StorageBytes::inline(&value)), BUDGET).unwrap()
            })
            .collect()
    };
    let sources = vec![large(b'a'), large(b'b')];
    let mut sample = |sink: &mut crate::file::raw::paged::Sink<'_>| {
        sources[0].iter().cloned().try_for_each(&mut *sink)
    };
    let mut writer = Packed::new(
        &mut output,
        &store.core().directory,
        BINDING,
        Domain { first: 1, last: 7 },
        BUDGET,
    )
    .unwrap()
    .train_keys(|sampling| {
        sampling.region(
            crate::file::raw::PayloadKind::Storage,
            Domain { first: 1, last: 7 },
            crate::file::raw::paged::Source::Rows(&mut sample),
        )
    })
    .unwrap();
    for (entry, rows) in (1_u8..).zip(&sources) {
        writer = writer.push(key(entry), Domain { first: 1, last: 7 }, rows).unwrap();
    }
    let _ = writer.finish().unwrap();
    (bytes_of(&mut output), sources)
}

/// A file's Keys dictionary is read, checked and prepared for decoding once while the store's
/// cache holds it: every later reader of any region binding it, here readers of one region held
/// together and a reader of another, decodes with the cached prepared dictionary and reads none
/// of its bytes. The cache's bytes bound what is kept: a cache too small for it keeps none, and
/// each reader prepares its own, which it holds no longer than itself.
#[test]
fn a_file_dictionary_is_prepared_once_per_process() {
    let directory = scratch();
    let store = crate::store::tests::open(directory.path(), &[small_genesis()]);
    let (bytes, sources) = trained(&store);
    let (claim, identity) = kept(&store, &bytes, BINDING);
    let read = |cache: &Arc<crate::cache::Cache>, entry: u8| {
        let mut reader = Pages::from_region_cached(
            Input::Identity(Cow::Borrowed(&identity)),
            &claim,
            Location {
                binding: BINDING,
                footer: checked_footer(&store, &claim),
                domain: Domain { first: 1, last: 7 },
                key: &key(entry),
            },
            BUDGET,
            Arc::clone(cache),
            Arc::clone(&store.core().checked),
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
    let prepared = || crate::file::raw::tests::reads::DICTIONARY_PREPARES.get();
    let before = prepared();
    let mut held = Vec::new();
    for (index, entry) in [1_u8, 1, 1, 2].into_iter().enumerate() {
        let (reader, opened, binding) = read(&store.core().cache, entry);
        if index > 0 {
            assert!(
                opened < binding,
                "a later reader reads none of the dictionary's {binding} bytes: {opened}"
            );
        }
        held.push(reader);
    }
    drop(held);
    drop(read(&store.core().cache, 2));
    assert_eq!(
        prepared() - before,
        1,
        "the dictionary is prepared once for three readers of one region and two of another"
    );
    let small = Arc::new(crate::cache::Cache::new(64 << 10));
    let before = prepared();
    for entry in [1_u8, 1, 2] {
        drop(read(&small, entry));
        assert!(small.allocated() <= 64 << 10);
    }
    assert_eq!(prepared() - before, 3, "a cache too small for the dictionary keeps none");
}

#[test]
fn packed_regions_preserve_every_read_path() {
    let directory = scratch();
    let store = crate::store::tests::open(directory.path(), &[small_genesis()]);
    let (bytes, sources) = write(&store);
    read_paths(&store, &bytes, BINDING, &sources);
}

#[test]
fn moved_packed_regions_preserve_encoded_content() {
    let directory = scratch();
    let store = crate::store::tests::open(directory.path(), &[small_genesis()]);
    let (bytes, sources) = write(&store);
    let mut file = tempfile::tempfile_in(directory.path()).unwrap();
    file.write_all(&bytes).unwrap();
    let original = claim(&bytes);
    let mut opened =
        Directory::open(&file, original.file, original.footer_crc, BINDING, BUDGET).unwrap();
    assert_eq!(opened.footer.height, 1);
    let binding = b"a different, longer outer binding moves every encoded region";
    let delta = (binding.len() - BINDING.len()) as u64;
    let mut leaf = vec![0_u8];
    leaf.extend((opened.len() as u32).to_le_bytes());
    opened
        .visit(&file, |mut region| {
            region.base += delta;
            let mut encoded = Vec::new();
            region.encode_to(&mut encoded);
            leaf.extend((encoded.len() as u32).to_le_bytes());
            leaf.extend(encoded);
            Ok(())
        })
        .unwrap();
    let payload_end = BINDING.len() + opened.footer.payload as usize;
    let mut moved = binding.to_vec();
    moved.extend_from_slice(&bytes[BINDING.len()..payload_end]);
    moved.extend_from_slice(&leaf);
    let mut footer = opened.footer;
    footer.binding = (binding.len() as u64, checksum(binding));
    footer.root.crc = checksum(&leaf);
    moved.extend(footer.encode().0);
    assert_ne!(original.file, claim(&moved).file);
    read_paths(&store, &moved, binding, &sources);
}

#[test]
fn packed_region_reads_keep_domain_resource_and_damage_errors_distinct() {
    let directory = scratch();
    let store = crate::store::tests::open(directory.path(), &[small_genesis()]);
    let (bytes, _) = write(&store);
    let (claim, identity) = kept(&store, &bytes, BINDING);
    for (binding, (first, last), crc, budget, kind) in [
        (BINDING, (2, 7), claim.footer_crc, BUDGET, crate::ErrorKind::Backend),
        (b"wrong binding".as_slice(), (1, 7), claim.footer_crc, BUDGET, crate::ErrorKind::Backend),
        (BINDING, (1, 7), claim.footer_crc ^ 1, BUDGET, crate::ErrorKind::Backend),
        (BINDING, (1, 7), claim.footer_crc, PACKED_FOOTER - 1, crate::ErrorKind::Exhausted),
    ] {
        store.core().checked.lock().remove(&claim.file.hash());
        let input = std::fs::File::open(store.core().directory.join(claim.file.name())).unwrap();
        Directory::check(
            &input,
            claim.file,
            claim.footer_crc,
            BINDING,
            BUDGET,
            &store.core().checked,
        )
        .unwrap();
        let footer = checked_footer(&store, &claim);
        let error = Pages::from_region_cached(
            Input::Identity(Cow::Borrowed(&identity)),
            &Claim { file: claim.file, footer_crc: crc },
            Location { binding, footer, domain: Domain { first, last }, key: &key(1) },
            budget,
            Arc::clone(&store.core().cache),
            Arc::clone(&store.core().checked),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), kind);
        assert_eq!(error.file(), (kind == crate::ErrorKind::Backend).then_some(claim.file));
        if kind == crate::ErrorKind::Backend {
            assert_eq!(
                store.core().checked.lock().rows().get(&claim.file.hash()).unwrap().damage(),
                Some(crate::pin::Damage::Contents)
            );
        } else {
            assert!(
                store
                    .core()
                    .checked
                    .lock()
                    .rows()
                    .get(&claim.file.hash())
                    .is_none_or(|file| file.damage().is_none())
            );
        }
        store.core().readers.remove(&claim.file.hash());
        assert_eq!(store.core().readers.used(), 0);
    }
    let mut reader = selected(&store, &identity, &claim, BINDING, &key(1)).unwrap().unwrap();
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(store.core().directory.join(claim.file.name()))
        .unwrap();
    let _ = file.seek(SeekFrom::Start(BINDING.len() as u64)).unwrap();
    file.write_all(&[bytes[BINDING.len()] ^ 128]).unwrap();
    let error = reader.point_at(b"", 1, |_| Ok(())).unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Backend);
    assert_eq!(error.file(), Some(claim.file));
    assert_eq!(
        store.core().checked.lock().rows().get(&claim.file.hash()).unwrap().damage(),
        Some(crate::pin::Damage::Contents)
    );
    store.core().readers.remove(&claim.file.hash());
    assert_eq!(store.core().readers.used(), 0);
}

#[test]
fn checked_packed_region_reads_only_its_directory_path() {
    let directory = scratch();
    let store = crate::store::tests::open(directory.path(), &[small_genesis()]);
    let (bytes, footer) = wide_directory(&store, BINDING);
    let (claim, identity) = kept(&store, &bytes, BINDING);
    for ordinal in [0_u32, 127, 255, 0] {
        let reader =
            selected(&store, &identity, &claim, BINDING, &child(ordinal)).unwrap().unwrap();
        assert!(
            reader.reads().span_requests <= 2 + u64::from(footer.height),
            "{} spans for a height-{} directory",
            reader.reads().span_requests,
            footer.height
        );
        assert!(
            reader.reads().requested_bytes
                < PACKED_FOOTER as u64 + BINDING.len() as u64 + footer.directory,
            "a selected read traversed the full directory"
        );
        store.core().readers.remove(&claim.file.hash());
        assert_eq!(store.core().readers.used(), 0);
    }
}

#[test]
fn checked_packed_directory_checks_only_selected_damage() {
    let directory = scratch();
    let store = crate::store::tests::open(directory.path(), &[small_genesis()]);
    let (bytes, footer) = wide_directory(&store, BINDING);
    let (claim, identity) = kept(&store, &bytes, BINDING);
    let path = store.core().directory.join(claim.file.name());
    let mut output = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    let first_page = footer.binding.0 + footer.payload;
    let _ = output.seek(SeekFrom::Start(first_page)).unwrap();
    output.write_all(&[bytes[first_page as usize] ^ 128]).unwrap();
    let input = std::fs::File::open(&path).unwrap();
    Directory::check(&input, claim.file, claim.footer_crc, BINDING, BUDGET, &store.core().checked)
        .unwrap();
    assert!(selected(&store, &identity, &claim, BINDING, &child(255)).unwrap().is_some());
    let error = selected(&store, &identity, &claim, BINDING, &child(0)).err().unwrap();
    assert!(matches!(error, StoreError::MalformedFile { file } if file == claim.file));
    assert!(
        store.core().checked.lock().rows().get(&claim.file.hash()).unwrap().directory().is_none()
    );

    std::fs::write(&path, &bytes).unwrap();
    store.core().checked.lock().insert(&claim.file.hash(), None);
    Directory::check(&input, claim.file, claim.footer_crc, BINDING, BUDGET, &store.core().checked)
        .unwrap();
    let _ = output.seek(SeekFrom::End(-1)).unwrap();
    output.write_all(&[bytes[bytes.len() - 1] ^ 128]).unwrap();
    let error = selected(&store, &identity, &claim, BINDING, &child(255)).err().unwrap();
    assert!(matches!(error, StoreError::MalformedFile { file } if file == claim.file));
}

#[test]
fn packed_directory_facts_require_full_validation() {
    let directory = scratch();
    let store = crate::store::tests::open(directory.path(), &[small_genesis()]);
    let (mut bytes, footer) = wide_directory(&store, BINDING);
    let first_page = (footer.binding.0 + footer.payload) as usize;
    bytes[first_page] ^= 128;
    let claim = claim(&bytes);
    let path = store.core().directory.join(claim.file.name());
    std::fs::write(&path, &bytes).unwrap();
    let input = std::fs::File::open(&path).unwrap();
    let error = Directory::check(
        &input,
        claim.file,
        claim.footer_crc,
        BINDING,
        BUDGET,
        &store.core().checked,
    )
    .unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Backend);
    assert_eq!(error.file(), Some(claim.file));
    let checked = store.core().checked.lock();
    let facts = checked.rows().get(&claim.file.hash()).unwrap();
    assert_eq!(facts.damage(), Some(crate::pin::Damage::Contents));
    assert!(facts.directory().is_none());
}

#[test]
fn packed_binding_is_one_charged_span() {
    let directory = scratch();
    let store = crate::store::tests::open(directory.path(), &[small_genesis()]);
    let binding = vec![37; 8193];
    let (bytes, footer) = wide_directory(&store, &binding);
    let (claim, identity) = kept(&store, &bytes, &binding);
    let reader = selected(&store, &identity, &claim, &binding, &child(127)).unwrap().unwrap();
    assert_eq!(reader.reads().span_requests, 2 + u64::from(footer.height));
    let error = Pages::from_region_cached(
        Input::Identity(Cow::Borrowed(&identity)),
        &claim,
        Location {
            binding: &binding,
            footer: checked_footer(&store, &claim),
            domain: Domain { first: 1, last: 7 },
            key: &child(127),
        },
        PACKED_FOOTER + binding.len() - 1,
        Arc::clone(&store.core().cache),
        Arc::clone(&store.core().checked),
    )
    .err()
    .unwrap();
    assert!(matches!(error, StoreError::InsufficientMemory), "{error:?}");
    assert!(store.core().checked.lock().rows().get(&claim.file.hash()).unwrap().damage().is_none());
}

#[test]
fn selected_regions_distinguish_the_same_entrys_source_starts() {
    let directory = scratch();
    let store = crate::store::tests::open(directory.path(), &[small_genesis()]);
    let mut output = tempfile::tempfile().unwrap();
    let mut writer =
        Packed::new(&mut output, directory.path(), BINDING, Domain { first: 1, last: 7 }, BUDGET)
            .unwrap();
    for (from, last) in [(1, 3), (5, 7)] {
        let mut region = key(1);
        region.from = from;
        let rows =
            [storage(b"k", from, Some(StorageBytes::inline(&[from as u8])), BUDGET).unwrap()];
        writer = writer.push(region, Domain { first: from, last }, &rows).unwrap();
    }
    drop(writer.finish().unwrap());
    let bytes = bytes_of(&mut output);
    let (claim, identity) = kept(&store, &bytes, BINDING);
    for (from, last) in [(1, 3), (5, 7)] {
        let mut region = key(1);
        region.from = from;
        let mut reader = selected(&store, &identity, &claim, BINDING, &region).unwrap().unwrap();
        assert_eq!(reader.domain(), Domain { first: from, last });
        assert_eq!(
            reader.point_at(b"k", last, |_| Ok(())).unwrap(),
            Some((
                from,
                storage(b"k", from, Some(StorageBytes::inline(&[from as u8])), BUDGET)
                    .unwrap()
                    .payload()
                    .to_vec(),
            )),
        );
    }
    let mut absent = key(1);
    absent.from = 4;
    assert!(selected(&store, &identity, &claim, BINDING, &absent).unwrap().is_none());
}

/// An empty snapshot closes to a kept file whose one region holds no rows.
#[test]
fn empty_snapshots_close_to_one_empty_region() {
    let directory = scratch();
    let store = crate::store::tests::open(directory.path(), &[small_genesis()]);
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
        assert_eq!(reader.descriptor().rows(), 0, "empty snapshot {kind:?}");
        let rows = KeyRows::new(reader, 0..=0, None);
        assert!(read_rows(rows).unwrap().is_empty(), "{kind:?}");
    }
}
