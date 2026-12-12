use core::mem::discriminant;
use core::ops::Bound;
use core::time::Duration;
use std::collections::BTreeMap;
use std::os::unix::fs::FileExt as _;
use std::sync::{Arc, mpsc};

use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_state_machine::Backend as _;
use zstd::zstd_safe::{CParameter, DCtx, DDict};

use crate::cache::{Cache, Role};
use crate::file::packed::{Format, Region, RegionKey};
use crate::file::raw::paged::rows::{BlockRows, KeyRows};
use crate::file::raw::paged::write::{Compression, Writing};
use crate::file::raw::paged::{
    ARRAY_INDEX, ARRAY_PAGE, ARRAY_ROW, ARRAYS, Array, ArrayIndex, At, Cached, Choice, Counts,
    DICTIONARY_FROM, Decoding, Descriptor, INDEX, Keys, Layout, Maxima, PAGE, PAGES, PageIndex,
    PageRow, Pages, Part, Place, ROW, SAMPLE, Sample, Source, Window, write,
};
use crate::file::raw::tests::{ENCODE_BYTES, reads};
use crate::file::raw::{DECODE_BYTES, Encoder, PayloadKind, Row, storage};
use crate::file::{Domain, Kind, Storage};
use crate::generation::Direction;
use crate::store::drain::tests::{History, drain_frozen};
use crate::{ErrorKind, StoreError};

impl ArrayIndex {
    /// The checked bytes and parsed offsets, without shared-allocation overhead.
    pub(crate) fn memory_usage(&self) -> usize {
        self.bytes.len() + size_of_val(&*self.offsets)
    }
}

mod cursor;
pub(crate) mod reader;

const BUDGET: usize = 1 << 30;

const WAIT: Duration = Duration::from_secs(5);

/// Each key's versions: block and value, `None` for a deletion.
type Model = BTreeMap<Vec<u8>, Vec<(u32, Option<StorageBytes<Vec<u8>>>)>>;

type Breaking = fn(&mut Descriptor);

type BreakingBytes<'b> = &'b dyn Fn(&mut [u8]);

type BreakingArrays<'b> = &'b dyn Fn(&mut Vec<u8>, &mut Descriptor);

type ArrayRow = ((u32, u16, u32), (u32, u32));

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }

    /// Compressible bytes: a few repeated words.
    fn bytes(&mut self, length: usize) -> Vec<u8> {
        (0..length).map(|_| b"abcdefgh"[self.below(8) as usize]).collect()
    }
}

fn rows_of(model: &Model) -> Vec<Row> {
    let mut rows = Vec::new();
    for (key, versions) in model {
        for (block, value) in versions {
            let value = value.as_ref().map(StorageBytes::as_slice);
            rows.push(storage(key, *block, value, BUDGET).unwrap());
        }
    }
    rows
}

/// A model of `keys` keys over `domain`, with values up to `largest` bytes, a hot key with a
/// version at every 3rd block and a long-valued key.
fn model(random: &mut Random, domain: Domain, keys: usize, largest: usize) -> Model {
    let mut model = Model::new();
    for index in 0..keys {
        let mut key = vec![0x26; 32];
        key.extend((index as u32 * 7).to_be_bytes());
        let extra = random.below(4) as usize;
        key.extend(random.bytes(extra));
        let mut versions = Vec::new();
        let mut block =
            domain.first + random.below(u64::from(domain.last - domain.first) + 1) as u32;
        loop {
            let value = match random.below(10) {
                0 => None,
                found => {
                    let length = random.below(largest as u64) as usize;
                    Some(StorageBytes { hashed: found == 1, bytes: random.bytes(length) })
                }
            };
            versions.push((block, value));
            let step = 1 + random.below(40) as u32;
            match block.checked_add(step) {
                Some(next) if next <= domain.last && random.below(3) != 0 => block = next,
                Some(_) | None => break,
            }
        }
        let _ = model.insert(key, versions);
    }
    let mut hot = vec![0x10; 40];
    hot.push(1);
    let _ = model.insert(
        hot,
        domain
            .blocks()
            .step_by(3.max((domain.last - domain.first) as usize / 1_000))
            .map(|block| (block, Some(StorageBytes::inline(random.bytes(200)))))
            .collect(),
    );
    let mut long = vec![(domain.first, Some(StorageBytes::inline(random.bytes(3 * PAGE + 17))))];
    if domain.last > domain.first + 1 {
        long.push((domain.first + 1, None));
    }
    if domain.last > domain.first {
        long.push((domain.last, Some(StorageBytes::hashed(random.bytes(PAGE)))));
    }
    let _ = model.insert(vec![0x40; 33], long);
    model
}

/// Writes `rows` as one region at offset 0 of a scratch file, with the Keys dictionary a sample
/// of it trains written after the region; returns the file, its descriptor and how many times
/// the writer ran the source.
pub(crate) fn written(rows: &[Row], domain: Domain) -> (std::fs::File, Descriptor, usize) {
    let mut passes = 0;
    let mut source = |sink: &mut super::Sink<'_>| {
        passes += 1;
        rows.iter().cloned().try_for_each(&mut *sink)
    };
    let mut sample = Sample::EMPTY;
    sample.region(PayloadKind::Storage, domain, Source::Rows(&mut source)).unwrap();
    let dictionary = sample.train().unwrap();
    let (file, descriptor) =
        region(&dictionary, PayloadKind::Storage, domain, false, Source::Rows(&mut source));
    (file, descriptor, passes)
}

/// Writes `rows` of a region in one segment as a segment region, which forms arrays.
pub(crate) fn segment(rows: &[Row], domain: Domain) -> (std::fs::File, Descriptor) {
    region(
        &[],
        PayloadKind::Storage,
        domain,
        true,
        Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink)),
    )
}

/// Writes one region at offset 0 and `dictionary` after it.
fn region(
    dictionary: &[u8],
    kind: PayloadKind,
    domain: Domain,
    arrays: bool,
    source: Source<'_, '_>,
) -> (std::fs::File, Descriptor) {
    let mut file = tempfile::tempfile().unwrap();
    let scratch = shukuzo_test_utils::directory::scratch();
    let mut compression = Compression::new(dictionary).unwrap();
    let (descriptor, _) = write(
        &mut file,
        scratch.path(),
        &mut compression,
        &Writing { kind, domain, arrays },
        source,
    )
    .unwrap();
    std::io::Write::write_all(&mut file, dictionary).unwrap();
    (file, descriptor)
}

/// Where the dictionary [`written`] wrote after the region starts, if the region binds one.
fn dictionary_at(descriptor: &Descriptor) -> Option<Keys> {
    if descriptor.dictionary.0 != 0 {
        Some(Keys::At(descriptor.sections.iter().map(|section| section.0).sum()))
    } else {
        None
    }
}

pub(crate) fn open(file: &std::fs::File, descriptor: &Descriptor) -> Pages<'static> {
    Pages::open(
        crate::file::Input::Shared(Arc::new(file.try_clone().unwrap())),
        0,
        descriptor.clone(),
        dictionary_at(descriptor),
        BUDGET,
        None,
    )
    .unwrap()
}

/// One version: its block and value, `None` for a deletion.
type Version = (u32, Option<StorageBytes<Vec<u8>>>);

fn latest_of(model: &Model, key: &[u8], block: u32) -> Option<Version> {
    model.get(key)?.iter().rev().find(|(found, _)| *found <= block).cloned()
}

fn check_model(file: &std::fs::File, descriptor: &Descriptor, model: &Model, random: &mut Random) {
    check_pages(|| open(file, descriptor), model, random);
}

fn check_pages(open: impl Fn() -> Pages<'static>, model: &Model, random: &mut Random) {
    let mut pages = open();
    let domain = pages.descriptor().domain;
    for (key, versions) in model {
        for (block, _) in versions.iter().take(8) {
            for probe in [block.saturating_sub(1), *block, block + 1] {
                let expected = latest_of(model, key, probe);
                let found = pages
                    .version(key, probe)
                    .unwrap()
                    .map(|(block, value)| (block, value.storage().map(StorageBytes::into_owned)));
                assert_eq!(found, expected, "key {key:?} at {probe}");
            }
        }
        let mut absent = key.clone();
        absent.push(0);
        if !model.contains_key(&absent) {
            assert!(pages.version(&absent, domain.last).unwrap().is_none());
        }
    }
    let mut walked = Vec::new();
    let mut runs = pages.runs(&Bound::Unbounded);
    while let Some(mut run) = runs.next().unwrap() {
        let mut versions = Vec::new();
        for version in 0..run.versions().unwrap() {
            let (block, deleted) = run.block(version);
            let stored = run.value(version).unwrap();
            let value = reader::Stored(stored).storage().map(StorageBytes::into_owned);
            assert_eq!(deleted, value.is_none());
            versions.push((block, value));
        }
        walked.push((run.key().to_vec(), versions));
    }
    assert_eq!(walked, model.clone().into_iter().collect::<Vec<_>>());
    let rows = rows_of(model);
    let keyed = read_all(KeyRows::new(open(), domain.blocks(), None));
    assert_eq!(keyed, rows);
    let mut chronological = rows.clone();
    chronological.sort_by_key(|row| row.block);
    let blocked = read_all(BlockRows::new(open(), domain.blocks(), None, Direction::Forward));
    assert_eq!(blocked, chronological);
    let reverse = BlockRows::new(open(), domain.blocks(), None, Direction::Reverse);
    chronological.reverse();
    assert_eq!(read_all(reverse), chronological);
    let window = {
        let from = domain.first + random.below(u64::from(domain.last - domain.first) + 1) as u32;
        from..=from + 5
    };
    let mut latest = KeyRows::new(open(), window.clone(), None);
    latest.latest();
    let expected = model
        .keys()
        .filter_map(|key| {
            let (block, value) = latest_of(model, key, *window.end())?;
            window.contains(&block).then(|| {
                let value = value.as_ref().map(StorageBytes::as_slice);
                storage(key, block, value, BUDGET).unwrap()
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(read_all(latest), expected);
}

fn read_all(mut rows: impl crate::tests::RowReader) -> Vec<Row> {
    let mut all = Vec::new();
    while let Some(page) = rows.next_page(BUDGET).unwrap() {
        all.extend(page);
    }
    all
}

#[test]
fn every_read_path_answers_random_regions() {
    let mut random = Random(0x9E37_79B9_7F4A_7C15);
    for (domain, keys, largest) in [
        (Domain { first: 7, last: 7 }, 50, 300),
        (Domain { first: 1_000, last: 1_255 }, 400, 3_000),
        (Domain { first: 40, last: 4_135 }, 600, 900),
        (Domain { first: 0, last: 70_000 }, 300, 200),
    ] {
        let model = model(&mut random, domain, keys, largest);
        let (file, descriptor, _) = written(&rows_of(&model), domain);
        check_model(&file, &descriptor, &model, &mut random);
    }
}

/// A region is read once to sample and once to write, whatever its size; a sample below
/// [`DICTIONARY_FROM`] trains no dictionary.
#[test]
fn small_regions_take_no_dictionary_large_ones_one() {
    let mut random = Random(7);
    let small = model(&mut random, Domain { first: 0, last: 4_095 }, 200, 400);
    let (_, descriptor, passes) = written(&rows_of(&small), Domain { first: 0, last: 4_095 });
    assert_eq!((passes, descriptor.dictionary.0), (2, 0));
    let mut medium = Model::new();
    for index in 0_u32..1_200 {
        let _ = medium.insert(
            index.to_be_bytes().to_vec(),
            vec![(1, Some(StorageBytes::inline(random.bytes(3_000))))],
        );
    }
    let (file, descriptor, passes) = written(&rows_of(&medium), Domain { first: 0, last: 4_095 });
    assert!(descriptor.dictionary.0 > 0);
    assert_eq!(passes, 2);
    check_model(&file, &descriptor, &medium, &mut random);
    let mut large = Model::new();
    for index in 0_u32..(2 * SAMPLE / 3_000) as u32 {
        let _ = large.insert(
            index.to_be_bytes().to_vec(),
            vec![(1, Some(StorageBytes::inline(random.bytes(3_000))))],
        );
    }
    let (file, descriptor, passes) = written(&rows_of(&large), Domain { first: 0, last: 4_095 });
    assert_eq!(passes, 2);
    assert!(descriptor.dictionary.0 > 0);
    let mut pages = open(&file, &descriptor);
    let key = 777_u32.to_be_bytes();
    let (_, value) = pages.version(&key, 9).unwrap().unwrap();
    assert_eq!(value.storage().unwrap().bytes, large[&key.to_vec()][0].1.as_ref().unwrap().bytes);
    let (again, _, _) = written(&rows_of(&large), Domain { first: 0, last: 4_095 });
    let bytes = |file: &std::fs::File| {
        let mut out = vec![0; file.metadata().unwrap().len() as usize];
        file.read_exact_at(&mut out, 0).unwrap();
        out
    };
    assert_eq!(bytes(&file), bytes(&again), "the writer is deterministic");
    const { assert!(DICTIONARY_FROM < 1_200 * 3_000) };
}

/// A cold read of a hot key in a long run decodes its header pages and the selected value's
/// pages only, each page with one request of its frame alone.
#[test]
fn long_run_reads_decode_only_header_and_value_pages() {
    let mut random = Random(11);
    let mut model = Model::new();
    let key = vec![5_u8; 36];
    let _ = model.insert(
        key.clone(),
        (0..4_000).map(|block| (block, Some(StorageBytes::inline(random.bytes(700))))).collect(),
    );
    let _ = model.insert(vec![6], vec![(3, Some(StorageBytes::inline(b"after".to_vec())))]);
    let (file, descriptor, _) = written(&rows_of(&model), Domain { first: 0, last: 4_095 });
    let mut pages = open(&file, &descriptor);
    let index = pages.index();
    let headers = (0..index.len())
        .filter(|&page| matches!(index.part(page), Part::Header | Part::More))
        .count();
    assert!(index.len() > 40 && headers >= 1);
    let before = pages.reads.clone();
    let (block, value) = pages.version(&key, 2_500).unwrap().unwrap();
    assert_eq!(block, 2_500);
    assert_eq!(value.storage().unwrap().bytes, model[&key][2_500].1.as_ref().unwrap().bytes);
    let decodes = pages.reads.unit_decodes - before.unit_decodes;
    let requests = pages.reads.span_requests - before.span_requests;
    assert!(decodes <= headers as u64 + 2, "decoded {decodes} pages");
    assert_eq!(requests, decodes, "one request per decoded page");
}

/// A long header is checked when its pages are decoded, whether it fits one page or spans
/// several. Every reader that shares its bytes takes its checked header, the cache is charged for
/// both, and eviction drops both.
#[test]
fn cached_long_header_pages_keep_their_checked_header() {
    const CACHE_BYTES: u64 = 64 * 1024 * 1024;
    let checks = reads::Sink::new(1);
    checks.count();
    for (versions, spans) in [(4_000_u32, false), (20_000, true)] {
        let key = vec![5_u8; 36];
        let mut model = Model::new();
        let _ = model.insert(
            key.clone(),
            (0..versions)
                .map(|block| (block, Some(StorageBytes::inline(block.to_le_bytes().repeat(8)))))
                .collect(),
        );
        let (file, descriptor, _) =
            written(&rows_of(&model), Domain { first: 0, last: versions - 1 });
        assert_eq!(usize::try_from(descriptor.maxima.header).unwrap() > PAGE, spans);
        let identity = crate::File::import(&mut b"long header ownership".as_slice()).unwrap();
        let cache = Arc::new(Cache::new(CACHE_BYTES));
        let read = |block: u32| {
            let before = checks.of(identity.hash()).long_header_checks;
            let mut pages = Pages::open(
                crate::file::Input::Shared(Arc::new(file.try_clone().unwrap())),
                0,
                descriptor.clone(),
                None,
                BUDGET,
                Some(Cached { file: identity, cache: Arc::clone(&cache), checked: None }),
            )
            .unwrap();
            let (at, value) = pages.version(&key, block).unwrap().unwrap();
            assert_eq!(at, block);
            assert_eq!(value.storage().unwrap().bytes, block.to_le_bytes().repeat(8));
            checks.of(identity.hash()).long_header_checks - before
        };
        assert_eq!(read(7), 1);
        assert_eq!(read(versions - 1), 0);
        assert_eq!(read(0), 0);
        assert!(cache.payload() >= descriptor.maxima.header, "the header's bytes are charged");
        assert!(cache.allocated() <= CACHE_BYTES);
        cache.clear();
        assert_eq!(read(7), 1, "an evicted page is checked again");
    }
}

/// A long header is bounded by the descriptor's `maxima.header`, which the open charges: pages
/// summing past it are malformed, and a maximum past the budget is refused before the open reads
/// the file.
#[test]
fn long_header_is_bounded_by_its_charged_maximum() {
    let key = vec![5_u8; 36];
    let versions = 20_000_u32;
    let model = Model::from([(
        key.clone(),
        (0..versions)
            .map(|block| (block, Some(StorageBytes::inline(block.to_le_bytes().repeat(8)))))
            .collect(),
    )]);
    let (file, descriptor, _) = written(&rows_of(&model), Domain { first: 0, last: versions - 1 });
    assert!(usize::try_from(descriptor.maxima.header).unwrap() > PAGE);
    let opened = |file: &std::fs::File, descriptor: Descriptor| {
        Pages::open(
            crate::file::Input::Shared(Arc::new(file.try_clone().unwrap())),
            0,
            descriptor,
            None,
            BUDGET,
            None,
        )
    };
    let mut short = descriptor.clone();
    short.maxima.header -= 1;
    let mut pages = opened(&file, short).unwrap();
    refuses(pages.version(&key, 7), StoreError::MalformedPage);

    let mut long = descriptor;
    long.maxima.header = u64::try_from(BUDGET).unwrap();
    file.set_len(0).unwrap();
    let error = opened(&file, long).err().expect("a long header past the budget");
    assert!(matches!(error, StoreError::InsufficientMemory), "{error:?}");
}

/// The run of a key written once is read with its stored value: on a Runs page, a long run's
/// value assembled from its value pages, a short run after a long run; an absent key reads none
/// and a run holding another version is refused.
#[test]
fn runs_written_once_read_their_one_value_and_refuse_another_version() {
    let mut random = Random(5);
    let mut model = Model::new();
    for (block, bytes) in [(3_u32, 20), (4, 40), (5, 3 * PAGE), (6, 30)] {
        let _ = model.insert(
            block.to_be_bytes().to_vec(),
            vec![(block, Some(StorageBytes { hashed: block == 4, bytes: random.bytes(bytes) }))],
        );
    }
    let _ = model.insert(
        9_u32.to_be_bytes().to_vec(),
        vec![(8, Some(StorageBytes::inline(vec![1]))), (9, Some(StorageBytes::hashed(vec![2])))],
    );
    let (file, descriptor, _) = written(&rows_of(&model), Domain { first: 0, last: 4_095 });
    let mut pages = open(&file, &descriptor);
    let mut decoding = Decoding::default();
    let index = pages.index();
    assert!((0..index.len()).any(|page| index.part(page) == Part::Header), "a long run");
    for block in [3_u32, 4, 5, 6] {
        let key = block.to_be_bytes();
        let read = pages.written(&mut decoding, &key, block, |stored| Ok(stored.to_vec())).unwrap();
        let expected = pages.version(&key, block).unwrap().unwrap().1.0;
        assert_eq!(read, Some(expected), "block {block}");
        let StorageBytes { hashed, bytes: value } = model[&key[..]][0].1.as_ref().unwrap();
        let mut stored = vec![if *hashed { 2 } else { 1 }];
        stored.extend_from_slice(value);
        assert_eq!(read.as_deref(), Some(stored.as_slice()), "block {block}");
        for wrong in [block - 1, block + 1] {
            assert!(
                refused(
                    pages.written(&mut decoding, &key, wrong, |_| Ok(())),
                    StoreError::MalformedPage
                ),
                "a singleton at {block} cannot answer at {wrong}"
            );
        }
    }
    assert!(pages.written(&mut decoding, &7_u32.to_be_bytes(), 7, |_| Ok(())).unwrap().is_none());
    assert!(refused(
        pages.written(&mut decoding, &9_u32.to_be_bytes(), 9, |_| Ok(())),
        StoreError::MalformedPage
    ));
}

/// A cold open and point read of an incompressible key well over a page fits the reader's
/// workspace: its PageIndex is read into the buffer it shares, and its long header is assembled
/// from one decoded page at a time.
#[test]
fn long_key_reads_fit_their_workspace() {
    let mut random = Random(23);
    let key = (0..1 << 20).map(|_| random.next() as u8).collect::<Vec<u8>>();
    let mut model = Model::new();
    let _ = model.insert(key.clone(), vec![(2, Some(StorageBytes::inline(b"large".to_vec())))]);
    let _ = model.insert(vec![0xFF], vec![(3, Some(StorageBytes::inline(b"after".to_vec())))]);
    let rows = rows_of(&model);
    let (file, descriptor) = region(
        &[],
        PayloadKind::Storage,
        Domain { first: 0, last: 9 },
        false,
        Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink)),
    );
    assert!(descriptor.maxima.header > 8 * PAGE as u64);
    let workspace = descriptor.workspace().unwrap() as usize;
    let input = file.try_clone().unwrap();
    let (selected, peak) = crate::tests::allocated(|| {
        let mut decoding = Decoding::default();
        let mut pages = Pages::open(
            crate::file::Input::Shared(Arc::new(input)),
            0,
            descriptor,
            None,
            BUDGET,
            None,
        )
        .unwrap();
        pages.select(&mut decoding, &key, 9).unwrap().map(|selected| selected.block)
    });
    assert_eq!(selected, Some(2));
    assert!(peak <= workspace, "{peak} > {workspace}");
}

fn damaged(file: &std::fs::File, at: u64) -> std::fs::File {
    let mut bytes = vec![0; file.metadata().unwrap().len() as usize];
    file.read_exact_at(&mut bytes, 0).unwrap();
    bytes[at as usize] ^= 0x40;
    let copy = tempfile::tempfile().unwrap();
    copy.write_all_at(&bytes, 0).unwrap();
    copy
}

/// Damage to the dictionary, any page or the PageIndex is refused as Source, and through a kept
/// file's cache as Backend with the file marked damaged.
#[test]
fn damage_to_every_section_is_refused() {
    let mut random = Random(5);
    let mut model = Model::new();
    for index in 0_u32..1_500 {
        let _ = model.insert(
            index.to_be_bytes().to_vec(),
            vec![(2, Some(StorageBytes::inline(random.bytes(2_000))))],
        );
    }
    let (file, descriptor, _) = written(&rows_of(&model), Domain { first: 0, last: 9 });
    assert!(descriptor.dictionary.0 > 0);
    // The dictionary follows the region in a written file.
    let starts = [
        0,
        descriptor.sections[PAGES].0,
        descriptor.sections[PAGES].0 + descriptor.sections[INDEX].0,
    ];
    let lengths =
        [descriptor.sections[PAGES].0, descriptor.sections[INDEX].0, descriptor.dictionary.0];
    for section in 0..3 {
        for at in [0, lengths[section] / 2, lengths[section] - 1] {
            let copy = damaged(&file, starts[section] + at);
            let refused = (|| {
                let mut pages = Pages::open(
                    crate::file::Input::Shared(Arc::new(copy)),
                    0,
                    descriptor.clone(),
                    dictionary_at(&descriptor),
                    BUDGET,
                    None,
                )?;
                let mut runs = pages.runs(&Bound::Unbounded);
                while let Some(mut run) = runs.next()? {
                    for version in 0..run.versions()? {
                        let _ = run.value(version)?;
                    }
                }
                Ok::<(), StoreError>(())
            })();
            let error = refused.expect_err("damage is refused");
            assert_eq!(error.kind(), ErrorKind::Source, "section {section} at {at}");
        }
    }
    let identity = crate::File::import(&mut b"paged damage".as_slice()).unwrap();
    let checked = Arc::new(parking_lot::Mutex::new(crate::pin::Checked::default()));
    checked.lock().insert(&identity.hash());
    let copy = damaged(&file, starts[PAGES] + descriptor.sections[PAGES].0 / 2);
    let mut pages = Pages::open(
        crate::file::Input::Shared(Arc::new(copy)),
        0,
        descriptor.clone(),
        dictionary_at(&descriptor),
        BUDGET,
        Some(Cached {
            file: identity,
            cache: Arc::new(Cache::new(64 << 20)),
            checked: Some(Arc::clone(&checked)),
        }),
    )
    .unwrap();
    let error = (|| {
        let mut runs = pages.runs(&Bound::Unbounded);
        while runs.next()?.is_some() {}
        Ok::<(), StoreError>(())
    })()
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Damaged);
    assert!(checked.lock().is_damaged(&identity.hash()));
}

/// A walk position naming a later header page, a value page, a page past the index or a run
/// past a page's table is the key index's fault: Backend, and the file is not marked damaged.
#[test]
fn wrong_places_refuse_without_marking_damage() {
    let mut random = Random(3);
    let model = model(&mut random, Domain { first: 0, last: 4_095 }, 300, 300);
    let (file, descriptor, _) = written(&rows_of(&model), Domain { first: 0, last: 4_095 });
    let identity = crate::File::import(&mut b"paged places".as_slice()).unwrap();
    let checked = Arc::new(parking_lot::Mutex::new(crate::pin::Checked::default()));
    checked.lock().insert(&identity.hash());
    let mut decoding = Decoding::default();
    let mut pages = Pages::open(
        crate::file::Input::Shared(Arc::new(file.try_clone().unwrap())),
        0,
        descriptor.clone(),
        dictionary_at(&descriptor),
        BUDGET,
        Some(Cached {
            file: identity,
            cache: Arc::new(Cache::new(64 << 20)),
            checked: Some(Arc::clone(&checked)),
        }),
    )
    .unwrap();
    let index = pages.index().clone();
    let mut wrong =
        vec![At { page: index.len() as u32, run: 0 }, At { page: 0, run: u32::from(u16::MAX) }];
    let mut tables = 0;
    for page in 0..index.len() {
        match index.part(page) {
            Part::Values | Part::More => wrong.push(At { page: page as u32, run: 0 }),
            Part::Header => wrong.push(At { page: page as u32, run: 1 }),
            Part::Runs => {
                tables += 1;
                wrong.push(At { page: page as u32, run: u32::from(u16::MAX) });
            }
        }
    }
    assert!(tables > 0 && wrong.len() > 3);
    for at in wrong {
        let error = pages.run_at(&mut decoding, at).err().expect("refused");
        assert_eq!(error.kind(), ErrorKind::Damaged, "{at:?}");
        assert!(!checked.lock().is_damaged(&identity.hash()));
    }
    assert!(
        pages.run_at(&mut decoding, At { page: 0, run: 0 }).is_ok()
            || index.part(0) == Part::Values
    );
}

/// A region's PageIndex is checked when its bytes are read from the file; every later open
/// takes it from the store's cache as checked, so an open costs the same whatever the region's
/// page count, and the reader answers as the first did.
#[test]
fn cached_page_indexes_are_checked_once() {
    let mut random = Random(5);
    let model = model(&mut random, Domain { first: 0, last: 4_095 }, 300, 300);
    let (file, descriptor, _) = written(&rows_of(&model), Domain { first: 0, last: 4_095 });
    assert!(descriptor.counts.pages > 3);
    let identity = crate::File::import(&mut b"paged checked index".as_slice()).unwrap();
    let cache = Arc::new(Cache::new(64 << 20));
    let open = || {
        Pages::open(
            crate::file::Input::Shared(Arc::new(file.try_clone().unwrap())),
            0,
            descriptor.clone(),
            dictionary_at(&descriptor),
            BUDGET,
            Some(Cached { file: identity, cache: Arc::clone(&cache), checked: None }),
        )
        .unwrap()
    };
    let before = crate::probe::tests::counted(crate::probe::Site::IndexChecked);
    let mut first = open();
    let mut second = open();
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::IndexChecked) - before, 1);
    assert_eq!(second.reads.requested_bytes, 0, "the second open reads nothing");
    assert_eq!(first.index().last(), second.index().last());
    for (key, versions) in &model {
        let block = versions[versions.len() / 2].0;
        let answer = |pages: &mut Pages<'_>| {
            pages
                .version(key, block)
                .unwrap()
                .map(|(at, value)| (at, value.storage().map(StorageBytes::into_owned)))
        };
        assert_eq!(answer(&mut second), answer(&mut first), "{key:?}");
        assert_eq!(answer(&mut second), latest_of(&model, key, block));
    }
}

#[test]
fn dictionary_published_after_a_miss_is_reused() {
    let mut random = Random(5);
    let model = model(&mut random, Domain { first: 0, last: 4_095 }, 300, 300);
    let rows = rows_of(&model);
    let dictionary = b"abcdefgh".repeat(128);
    let (file, descriptor) = region(
        &dictionary,
        PayloadKind::Storage,
        Domain { first: 0, last: 4_095 },
        false,
        Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink)),
    );
    assert!(descriptor.dictionary.0 > 0);
    let identity = crate::File::import(&mut b"shared dictionary".as_slice()).unwrap();
    let cache = Arc::new(Cache::new(64 << 20));
    let second = Arc::new(parking_lot::Mutex::new(None));
    crate::probe::tests::once(crate::probe::Site::DictionaryMissed, {
        let file = file.try_clone().unwrap();
        let descriptor = descriptor.clone();
        let cache = Arc::clone(&cache);
        let second = Arc::clone(&second);
        move || {
            let reader = Pages::open(
                crate::file::Input::Shared(Arc::new(file)),
                0,
                descriptor.clone(),
                dictionary_at(&descriptor),
                BUDGET,
                Some(Cached { file: identity, cache, checked: None }),
            )
            .unwrap();
            *second.lock() = reader.dictionary;
        }
    });
    let before = crate::probe::tests::counted(crate::probe::Site::DictionaryPrepared);
    let first = Pages::open(
        crate::file::Input::Shared(Arc::new(file)),
        0,
        descriptor.clone(),
        dictionary_at(&descriptor),
        BUDGET,
        Some(Cached { file: identity, cache, checked: None }),
    )
    .unwrap();
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::DictionaryPrepared) - before, 1);
    assert!(Arc::ptr_eq(first.dictionary.as_ref().unwrap(), second.lock().as_ref().unwrap()));
}

#[test]
fn concurrent_dictionary_misses_prepare_one_shared_value() {
    let rows = [storage(b"key", 1, Some(StorageBytes::inline(b"value")), BUDGET).unwrap()];
    let (file, descriptor) = region(
        &b"abcdefgh".repeat(128),
        PayloadKind::Storage,
        Domain { first: 1, last: 1 },
        false,
        Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink)),
    );
    assert!(descriptor.dictionary.0 > 0);
    let identity = crate::File::import(&mut b"overlapping dictionary misses".as_slice()).unwrap();
    let cache = Arc::new(Cache::new(64 << 20));
    let pool = rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap();
    let (missed, misses) = mpsc::sync_channel(2);
    let (entered, initializing) = mpsc::sync_channel(1);
    let (finish, finished) = mpsc::sync_channel(1);
    let (waiting, contended) = mpsc::sync_channel(1);
    let (done, results) = mpsc::sync_channel(2);
    let mut starts = Vec::new();
    let mut finished = Some(finished);
    pool.in_place_scope(|scope| {
        for reader in 0..2 {
            let file = file.try_clone().unwrap();
            let descriptor = descriptor.clone();
            let cache = Arc::clone(&cache);
            let missed = missed.clone();
            let waiting = waiting.clone();
            let done = done.clone();
            let (start, started) = mpsc::sync_channel(1);
            starts.push(start);
            let held = match reader {
                0 => Some((entered.clone(), finished.take().unwrap())),
                1 => None,
                _ => unreachable!(),
            };
            scope.spawn(move |_| {
                crate::probe::tests::once_at(
                    "CacheMissed",
                    |site| matches!(site, crate::probe::Site::CacheMissed(_)),
                    move |site| {
                        let crate::probe::Site::CacheMissed(crate::probe::Seen(preparing)) = site
                        else {
                            return;
                        };
                        missed.send(reader).unwrap();
                        started.recv_timeout(WAIT).unwrap();
                        if reader == 1 {
                            waiting.send(preparing.try_lock().is_none()).unwrap();
                        }
                    },
                );
                if let Some((entered, finished)) = held {
                    crate::probe::tests::once(crate::probe::Site::DictionaryPrepared, move || {
                        entered.send(()).unwrap();
                        finished.recv_timeout(WAIT).unwrap();
                    });
                }
                let before = crate::probe::tests::counted(crate::probe::Site::DictionaryPrepared);
                let pages = Pages::open(
                    crate::file::Input::Shared(Arc::new(file)),
                    0,
                    descriptor.clone(),
                    dictionary_at(&descriptor),
                    BUDGET,
                    Some(Cached { file: identity, cache, checked: None }),
                )
                .unwrap();
                done.send((
                    reader,
                    pages.dictionary.unwrap(),
                    crate::probe::tests::counted(crate::probe::Site::DictionaryPrepared) - before,
                ))
                .unwrap();
            });
        }
        let mut observed = [false; 2];
        for _ in 0..2 {
            observed[misses.recv_timeout(WAIT).unwrap()] = true;
        }
        assert_eq!(observed, [true; 2], "both readers missed the dictionary");
        starts[0].send(()).unwrap();
        initializing.recv_timeout(WAIT).unwrap();
        starts[1].send(()).unwrap();
        let blocked = contended.recv_timeout(WAIT).unwrap();
        finish.send(()).unwrap();
        let mut returned =
            [results.recv_timeout(WAIT).unwrap(), results.recv_timeout(WAIT).unwrap()];
        returned.sort_by_key(|(reader, _, _)| *reader);
        assert!(blocked, "the second miss waits while the first initializes");
        assert_eq!((returned[0].2, returned[1].2), (1, 0));
        assert!(Arc::ptr_eq(&returned[0].1, &returned[1].1));
    });
}

/// A page one reader decodes is shared with the store cache as the bytes it holds: a second
/// reader of the file takes those same bytes without reading or copying them.
#[test]
fn cached_pages_are_shared_without_copying() {
    let rows = [storage(b"key", 1, Some(StorageBytes::inline(b"value")), BUDGET).unwrap()];
    let (file, descriptor, _) = written(&rows, Domain { first: 1, last: 1 });
    let identity = crate::File::import(&mut b"paged shared page".as_slice()).unwrap();
    let cache = Arc::new(Cache::new(64 << 20));
    let open = || {
        Pages::open(
            crate::file::Input::Shared(Arc::new(file.try_clone().unwrap())),
            0,
            descriptor.clone(),
            dictionary_at(&descriptor),
            BUDGET,
            Some(Cached { file: identity, cache: Arc::clone(&cache), checked: None }),
        )
        .unwrap()
    };
    let mut first = open();
    let mut second = open();
    let mut decoding = Decoding::default();
    let decoded = first.page(&mut decoding, 0).unwrap();
    let before = second.reads.clone();
    let shared = second.page(&mut decoding, 0).unwrap();
    let (decoded_bytes, decoded_runs) = decoded.payload();
    let (shared_bytes, shared_runs) = shared.payload();
    assert!(Arc::ptr_eq(&decoded_bytes, &shared_bytes), "the cache holds a copy");
    let (Some(decoded), Some(shared)) = (&decoded_runs, &shared_runs) else {
        panic!("a Runs page's frame holds its runs' headers");
    };
    assert!(Arc::ptr_eq(decoded, shared), "a later reader parses the headers again");
    assert_eq!(second.reads.span_requests, before.span_requests);
    assert_eq!(second.reads.cache_hits, before.cache_hits + 1);
}

/// A reader keeps the array page it decoded last: reading each version of an array after its
/// first reads no further bytes.
#[test]
fn array_versions_read_their_page_once() {
    let domain = Domain { first: 64, last: 95 };
    let mut model = Model::new();
    let _ = model.insert(
        b"array".to_vec(),
        domain
            .blocks()
            .map(|block| {
                let mut value = vec![3; 40];
                value[10..14].copy_from_slice(&block.to_le_bytes());
                (block, Some(StorageBytes::inline(value)))
            })
            .collect(),
    );
    let (file, descriptor) = segment(&rows_of(&model), domain);
    assert_eq!(descriptor.counts.arrays, 1);
    let mut pages = open(&file, &descriptor);
    let read = |pages: &mut Pages<'_>, block| {
        let found = pages
            .version(b"array", block)
            .unwrap()
            .map(|(at, value)| (at, value.storage().map(StorageBytes::into_owned)));
        assert_eq!(found, latest_of(&model, b"array", block), "at {block}");
    };
    read(&mut pages, domain.first);
    let before = pages.reads.clone();
    for block in domain.blocks() {
        read(&mut pages, block);
    }
    assert_eq!(pages.reads.span_requests, before.span_requests);
    assert_eq!(pages.reads.requested_bytes, before.requested_bytes);
    let mut decoding = Decoding::default();
    let walk = pages.walk_from(&mut decoding, &Bound::Unbounded).unwrap().unwrap();
    let mut spare = Vec::new();
    for block in domain.blocks() {
        let position = pages.walk(&mut decoding, walk, block).unwrap();
        assert!(matches!(
            position.chosen,
            Some((super::Version::Array { array: _, index: _ }, _, _))
        ));
        let value = pages.walked_position(&mut decoding, &position, &mut spare).unwrap().unwrap();
        let (_, expected) = latest_of(&model, b"array", block).unwrap();
        assert_eq!(value.value(), expected.as_ref().unwrap().as_slice());
        spare = value.into_value().bytes;
    }
    assert_eq!(pages.reads.span_requests, before.span_requests);
    assert_eq!(
        pages.reads.logical_decodes,
        before.logical_decodes + u64::from(domain.last - domain.first + 1)
    );
}

/// A run's short form counts its version count's Compact at its encoded width: at 64 versions
/// the count takes two bytes, so a run filling a page exactly stays short and one a byte longer
/// moves to value pages.
#[test]
fn runs_of_64_versions_move_to_value_pages_one_byte_past_a_page() {
    // The key's Compact length and byte, the flags byte, the count's two-byte Compact, the end
    // width byte, 64 two-byte block offsets and four-byte ends, and 63 tagged 1,000-byte values;
    // a page adds its two-byte run count and the run's two-byte offset.
    let fixed = 1 + 1 + 1 + 2 + 1 + 64 * (2 + 4) + 63 * (1 + 1_000);
    let fits = PAGE - 4 - fixed - 1;
    for (last, long) in [(fits, false), (fits + 1, true)] {
        let mut model = Model::new();
        let _ = model.insert(
            b"k".to_vec(),
            (0..64_u32)
                .map(|block| {
                    let len = if block == 63 { last } else { 1_000 };
                    (block, Some(StorageBytes::inline(vec![block as u8; len])))
                })
                .collect(),
        );
        let (file, descriptor, _) = written(&rows_of(&model), Domain { first: 0, last: 1_023 });
        assert_eq!(descriptor.counts.pages > 1, long, "a last value of {last} bytes");
        check_model(&file, &descriptor, &model, &mut Random(29));
    }
}

/// Wide regions take four-byte block offsets; non-minimal end widths are refused.
#[test]
fn run_widths_are_canonical() {
    let mut random = Random(13);
    let mut model = Model::new();
    let _ =
        model.insert(b"wide".to_vec(), (0..70_000).step_by(7).map(|block| (block, None)).collect());
    let (file, descriptor, _) = written(&rows_of(&model), Domain { first: 0, last: 69_999 });
    check_model(&file, &descriptor, &model, &mut random);
    let mut header = Vec::new();
    crate::file::raw::compact(&mut header, 1);
    header.push(b'k');
    header.push(0);
    crate::file::raw::compact(&mut header, 1);
    header.push(8);
    header.extend(0_u16.to_le_bytes());
    header.extend(2_u64.to_le_bytes());
    let descriptor = Descriptor {
        kind: PayloadKind::Storage,
        maxima: Maxima { key: 1, value: 2, header: 0 },
        counts: Counts { rows: 1, runs: 1, pages: 1, arrays: 0, array_pages: 0 },
        domain: Domain { first: 0, last: 0 },
        dictionary: (0, 0),
        sections: [(0, 0); 4],
    };
    assert!(refused(super::Header::parse(&header, 0, &descriptor), StoreError::MalformedPage));
}

/// A Compact in an entry header is SCALE's shortest encoding of its value: a key length or a
/// version count of 1 in the two-byte mode is refused, so one entry has one encoding.
#[test]
fn noncanonical_compacts_are_refused() {
    let rows = [storage(b"a", 100, Some(StorageBytes::inline(b"one")), BUDGET).unwrap()];
    let (_, mut descriptor, _) = written(&rows, Domain { first: 100, last: 110 });
    descriptor.maxima.value = u32::MAX;
    let canonical = header_bytes(b"a", &[(0, 4)], 4);
    let _ = super::Header::parse(&canonical, 0, &descriptor).unwrap();
    for (field, at) in [("key length", 0), ("version count", 3)] {
        let mut longer = canonical.clone();
        assert_eq!(longer[at], 4, "{field} is the one-byte Compact(1)");
        let _ = longer.splice(at..=at, [5, 0]);
        assert!(super::Header::parse(&longer, 0, &descriptor).is_err(), "{field}");
    }
}

/// Page fences after the first page's, which is its whole first key, are the shortest prefixes
/// that separate pages, so 100 KB keys sharing a long prefix keep a PageIndex of a few bytes per
/// later page besides the region's first and last keys, and every key is still found and walked.
#[test]
fn fences_of_long_keys_are_short_separators() {
    let keys = (0_u8..32)
        .map(|suffix| {
            let mut key = vec![7; 100_000];
            key[32] = suffix;
            key
        })
        .collect::<Vec<_>>();
    let rows = keys
        .iter()
        .flat_map(|key| {
            (2..=5).map(move |block| {
                storage(key, block, Some(StorageBytes::inline(&[block as u8])), BUDGET).unwrap()
            })
        })
        .collect::<Vec<_>>();
    let (file, descriptor, _) = written(&rows, Domain { first: 2, last: 5 });
    let pages = descriptor.counts.pages;
    assert!(pages >= 32, "each 100 KB key's run spans its own pages");
    let index = descriptor.sections[INDEX].0;
    assert!(
        index <= pages * (ROW as u64 + 34) + 2 * keys[0].len() as u64,
        "later fences hold at most 34 bytes each: {index} bytes for {pages} pages"
    );
    let mut reader = open(&file, &descriptor);
    for (suffix, key) in keys.iter().enumerate() {
        let (block, value) = reader.version(key, 4).unwrap().unwrap();
        assert_eq!(block, 4);
        assert_eq!(value.storage(), Some(StorageBytes::inline([4_u8].as_slice())), "{suffix}");
        let mut absent = key.clone();
        absent.push(0);
        assert!(reader.version(&absent, 5).unwrap().is_none());
    }
    let mut walked = 0;
    let mut runs = reader.runs(&Bound::Included(keys[7].as_slice()));
    while let Some(run) = runs.next().unwrap() {
        assert_eq!(run.key(), keys[7 + walked]);
        walked += 1;
    }
    assert_eq!(walked, 25);
}

/// A reader's decompression context stays within `DECODE_BYTES` decoding with and without the
/// largest dictionary prepared, which stays within [`prepared_bytes`], and a writer's compression context, with the paged writer's fixed
/// window and tables and that dictionary loaded, within `ENCODE_BYTES` and
/// [`DICTIONARY_ENCODER`] at the writer's level, after compressing and decoding a full page.
/// zstd treats bytes without a dictionary header as raw content, whose tables are sized by the
/// dictionary's length and the parameters alone.
#[test]
fn paged_contexts_fit_their_charges() {
    let mut random = Random(7);
    let dictionary: Vec<u8> = (0..super::DICTIONARY).map(|_| random.below(16) as u8).collect();
    let page: Vec<u8> = (0..PAGE).map(|_| random.below(16) as u8).collect();
    let plain = DCtx::create();
    assert!(plain.sizeof() <= DECODE_BYTES);
    let mut encoder = Encoder::allocate().unwrap();
    for parameter in [
        CParameter::WindowLog(super::WINDOW_LOG as u32),
        CParameter::HashLog(super::TABLE_LOG as u32),
        CParameter::ChainLog(super::TABLE_LOG as u32),
    ] {
        let _ = encoder.context.set_parameter(parameter).unwrap();
    }
    let _ = encoder.context.load_dictionary(&dictionary).unwrap();
    let frame = encoder.compress(&page).unwrap().to_vec();
    assert!(
        encoder.context.sizeof() <= ENCODE_BYTES + DICTIONARY_ENCODER,
        "{}",
        encoder.context.sizeof()
    );
    let prepared = DDict::create(&dictionary);
    assert!(prepared.sizeof() as u64 <= super::prepared_bytes(super::DICTIONARY as u64));
    let mut decoder = DCtx::create();
    let mut decoded = vec![0; PAGE];
    assert_eq!(decoder.decompress_using_ddict(&mut decoded[..], &frame, &prepared).unwrap(), PAGE);
    assert_eq!(decoded, page);
    assert!(decoder.sizeof() <= DECODE_BYTES, "{}", decoder.sizeof());
}

/// Whether `result` refused with the variant of `expected`.
fn refused<T>(result: Result<T, StoreError>, expected: StoreError) -> bool {
    result.is_err_and(|error| discriminant(&error) == discriminant(&expected))
}

fn refuses<T>(result: Result<T, StoreError>, expected: StoreError) {
    let error = result.err().expect("inconsistent page facts must be refused");
    assert_eq!(error.kind(), ErrorKind::Source);
    assert_eq!(discriminant(&error), discriminant(&expected), "{error:?}");
}

/// A descriptor refuses each count or section bound alone, and accepts each bound's limit: an
/// index of exactly its rows (an empty key's fence is empty) and the largest dictionary.
#[test]
fn descriptor_refuses_each_broken_bound_alone() {
    let rows = [storage(b"", 3, Some(StorageBytes::inline(b"value")), BUDGET).unwrap()];
    let (_, descriptor, _) = written(&rows, Domain { first: 0, last: 9 });
    let length =
        |descriptor: &Descriptor| descriptor.sections.iter().map(|section| section.0).sum::<u64>();
    assert_eq!(
        descriptor.sections[INDEX].0,
        descriptor.counts.pages * ROW as u64,
        "the empty key's page has an empty fence"
    );
    descriptor.validate(length(&descriptor)).unwrap();
    let mut largest = descriptor.clone();
    largest.dictionary = (super::DICTIONARY as u64, 1);
    largest.validate(length(&largest)).unwrap();
    let broken: [(&str, Breaking); 8] = [
        ("no runs", |target| target.counts.runs = 0),
        ("no pages", |target| target.counts.pages = 0),
        ("more runs than rows", |target| target.counts.runs = target.counts.rows + 1),
        ("no pages section", |target| target.sections[PAGES].0 = 0),
        ("an index shorter than its rows", |target| target.sections[INDEX].0 -= 1),
        ("an index beyond u32", |target| target.sections[INDEX].0 = u64::from(u32::MAX) + 1),
        ("a dictionary beyond its bound", |target| {
            target.dictionary = (super::DICTIONARY as u64 + 1, 1)
        }),
        ("an empty dictionary with a CRC32C", |target| target.dictionary = (0, 1)),
    ];
    for (name, breaking) in broken {
        let mut broken = descriptor.clone();
        breaking(&mut broken);
        assert!(refused(broken.validate(length(&broken)), StoreError::MalformedPage), "{name}");
    }
}

/// A descriptor refuses each array count or section bound alone, so the array page count a
/// reader sizes its ArrayIndex by is exactly that section's rows, and accepts Array pages at
/// their bound.
#[test]
fn descriptor_refuses_each_broken_array_bound_alone() {
    let domain = Domain { first: 64, last: 95 };
    let (_, descriptor) = segment(&rows_of(&array_model(domain).0), domain);
    let length =
        |descriptor: &Descriptor| descriptor.sections.iter().map(|section| section.0).sum::<u64>();
    descriptor.validate(length(&descriptor)).unwrap();
    let mut largest = descriptor.clone();
    largest.sections[ARRAYS].0 =
        largest.counts.array_pages * super::bound(ARRAY_PAGE as u64).unwrap();
    largest.validate(length(&largest)).unwrap();
    let broken: [(&str, Breaking); 7] = [
        ("array pages without arrays", |target| target.counts.arrays = 0),
        ("arrays without an Array pages section", |target| target.sections[ARRAYS].0 = 0),
        ("more array pages than arrays", |target| {
            target.counts.arrays = target.counts.array_pages - 1
        }),
        ("more arrays than rows", |target| target.counts.arrays = target.counts.rows + 1),
        ("an ArrayIndex shorter than its rows", |target| target.sections[ARRAY_INDEX].0 -= 1),
        ("an ArrayIndex longer than its rows", |target| {
            target.sections[ARRAY_INDEX].0 += ARRAY_ROW as u64
        }),
        ("Array pages beyond their bound", |target| {
            target.sections[ARRAYS].0 =
                target.counts.array_pages * super::bound(ARRAY_PAGE as u64).unwrap() + 1
        }),
    ];
    for (name, breaking) in broken {
        let mut broken = descriptor.clone();
        breaking(&mut broken);
        assert!(refused(broken.validate(length(&broken)), StoreError::MalformedPage), "{name}");
    }
}

/// A PageIndex row refuses each broken field alone: its frame offset, an empty or oversized
/// decoded length, a compressed length beyond its bound, and a block span reversed or past the
/// region's domain, which starts after block 0.
#[test]
fn page_rows_refuse_each_broken_field_alone() {
    let rows = [
        storage(b"a", 100, Some(StorageBytes::inline(b"one")), BUDGET).unwrap(),
        storage(b"b", 104, Some(StorageBytes::inline(b"two")), BUDGET).unwrap(),
    ];
    let (file, descriptor, _) = written(&rows, Domain { first: 100, last: 110 });
    let mut bytes = vec![0; descriptor.sections[INDEX].0 as usize];
    file.read_exact_at(&mut bytes, descriptor.start(INDEX)).unwrap();
    let _ = PageIndex::check(Arc::from(bytes.as_slice()), &descriptor).unwrap();
    let set = |bytes: &mut [u8], at: usize, value: u32| {
        bytes[at..at + 4].copy_from_slice(&value.to_le_bytes())
    };
    let broken: [(&str, BreakingBytes<'_>); 6] = [
        ("a frame offset", &|buffer| buffer[0] = 1),
        ("an empty page", &|buffer| set(buffer, 12, 0)),
        ("a page beyond PAGE", &|buffer| set(buffer, 12, PAGE as u32 + 1)),
        ("a frame beyond its bound", &|buffer| set(buffer, 8, u32::MAX)),
        ("a reversed span", &|buffer| {
            set(buffer, 20, 4);
            set(buffer, 24, 0)
        }),
        ("a span past the domain", &|buffer| set(buffer, 24, 11)),
    ];
    for (name, breaking) in broken {
        let mut broken = bytes.clone();
        breaking(&mut broken);
        assert!(
            refused(
                PageIndex::check(Arc::from(broken.as_slice()), &descriptor),
                StoreError::MalformedPage
            ),
            "{name}"
        );
    }
}

/// An entry header without arrays as the writer lays it out: `Compact(key length), key, u8
/// flags, Compact(versions), u8 end width, versions x two-byte block offset, versions x value
/// end`.
fn header_bytes(key: &[u8], versions: &[(u16, u64)], end_width: u8) -> Vec<u8> {
    let mut out = Compact(key.len() as u64).encode();
    out.extend(key);
    out.push(0);
    out.extend(Compact(versions.len() as u64).encode());
    out.push(end_width);
    for (block, _) in versions {
        out.extend(block.to_le_bytes());
    }
    for (_, end) in versions {
        out.extend(&end.to_le_bytes()[..usize::from(end_width)]);
    }
    out
}

/// A run header parses at any offset to its key, blocks and ends, and accepts each bound's limit:
/// a key of the longest length, as many versions as rows, a last block at the domain's end, a
/// deletion's empty value, the longest value and eight-byte ends past u32. It refuses each
/// broken bound alone.
#[test]
fn run_headers_parse_their_limits_and_refuse_each_broken_bound_alone() {
    let rows = [storage(b"a", 100, Some(StorageBytes::inline(b"one")), BUDGET).unwrap()];
    let (_, mut descriptor, _) = written(&rows, Domain { first: 100, last: 110 });
    assert_eq!(descriptor.block_width(), 2);
    descriptor.maxima.key = 2;
    descriptor.maxima.value = u32::MAX;
    descriptor.counts.rows = 3;
    let parsed = |bytes: &[u8], descriptor: &Descriptor| {
        let mut shifted = vec![0xEE; 5];
        shifted.extend(bytes);
        super::Header::parse(&shifted, 5, descriptor).map(|header| {
            let blocks: Vec<_> = (0..header.count())
                .map(|version| (header.block(&shifted, version), header.end(&shifted, version)))
                .collect();
            (shifted[header.key()].to_vec(), blocks, header.after())
        })
    };
    let limits = [(0, 7), (4, 7), (10, u64::from(u32::MAX) + 7)];
    let bytes = header_bytes(b"ab", &limits, 8);
    assert_eq!(
        parsed(&bytes, &descriptor).unwrap(),
        (b"ab".to_vec(), vec![(0, 7), (4, 7), (10, u64::from(u32::MAX) + 7)], 5 + bytes.len())
    );
    let narrow = header_bytes(b"", &[(3, 0), (9, 1)], 4);
    assert_eq!(
        parsed(&narrow, &descriptor).unwrap(),
        (Vec::new(), vec![(3, 0), (9, 1)], 5 + narrow.len())
    );
    let broken: [(&str, Vec<u8>, StoreError); 10] = [
        ("a key past the longest", header_bytes(b"abc", &[(0, 1)], 4), StoreError::MalformedPage),
        ("no versions", header_bytes(b"a", &[], 4), StoreError::MalformedPage),
        (
            "more versions than rows",
            header_bytes(b"a", &[(0, 1), (1, 1), (2, 1), (3, 1)], 4),
            StoreError::MalformedPage,
        ),
        ("an unknown end width", header_bytes(b"a", &[(0, 1)], 5), StoreError::MalformedPage),
        ("a block past the domain", header_bytes(b"a", &[(11, 1)], 4), StoreError::MalformedPage),
        ("a repeated block", header_bytes(b"a", &[(2, 1), (2, 1)], 4), StoreError::MalformedPage),
        ("a falling end", header_bytes(b"a", &[(0, 2), (1, 1)], 4), StoreError::MalformedPage),
        (
            "a value past the longest",
            header_bytes(b"a", &[(0, u64::from(u32::MAX)), (1, u64::from(u32::MAX) * 2 + 1)], 8),
            StoreError::MalformedPage,
        ),
        ("wide ends within u32", header_bytes(b"a", &[(0, 1)], 8), StoreError::MalformedPage),
        (
            "wide ends ending at u32::MAX",
            header_bytes(b"a", &[(0, u64::from(u32::MAX))], 8),
            StoreError::MalformedPage,
        ),
    ];
    for (name, bytes, message) in broken {
        assert!(refused(parsed(&bytes, &descriptor), message), "{name}");
    }
    let mut truncated = header_bytes(b"a", &[(0, 1)], 4);
    let _ = truncated.pop();
    assert!(refused(parsed(&truncated, &descriptor), StoreError::UnexpectedEnd));
}

/// Rows that lay out every page part: an empty first key, runs filling pages, a long run whose
/// header continues on `More` pages, and a last run whose value spans `Values` pages.
fn every_part() -> Vec<Row> {
    let mut rows = vec![storage(b"", 0, Some(StorageBytes::inline(b"empty")), BUDGET).unwrap()];
    let mut random = Random(35);
    for key in 0..4_000_u32 {
        let key = format!("a{key:05}");
        rows.push(
            storage(key.as_bytes(), 1, Some(StorageBytes::inline(&random.bytes(40))), BUDGET)
                .unwrap(),
        );
    }
    for block in 0..20_000 {
        rows.push(storage(b"m00000", block, Some(StorageBytes::inline(b"v")), BUDGET).unwrap());
    }
    rows.push(
        storage(b"z00000", 5, Some(StorageBytes::inline(&random.bytes(2 * PAGE + 5))), BUDGET)
            .unwrap(),
    );
    rows
}

/// One PageIndex row field: its byte offset and width.
const AT: usize = 0;
const LEN: usize = 8;
const DECODED: usize = 12;
const CRC: usize = 16;
const PART: usize = 28;
const OWNER: usize = 29;
const FENCE_END: usize = 33;

/// A PageIndex accepts its writer's index and each limit, and refuses each broken structure
/// alone with its own reason: part order after a short value page, fences outside their bytes
/// or the longest key, fences that do not increase, value pages another header owns, a fence
/// end moved on an unfenced page, a page another page owns, and an extent that leaves fence
/// bytes, page bytes or a long run's values without their header.
#[test]
fn page_index_refuses_each_broken_structure_alone() {
    let (file, descriptor, _) = written(&every_part(), Domain { first: 0, last: 20_000 });
    let mut bytes = vec![0; descriptor.sections[INDEX].0 as usize];
    file.read_exact_at(&mut bytes, descriptor.start(INDEX)).unwrap();
    let index = open(&file, &descriptor).index().clone();
    let count = index.len();
    let parts: Vec<Part> = (0..count).map(|page| index.part(page)).collect();
    let field = |bytes: &[u8], page: usize, at: usize| {
        u32::from_le_bytes(bytes[page * ROW + at..page * ROW + at + 4].try_into().unwrap())
    };
    let set = |bytes: &mut Vec<u8>, page: usize, at: usize, value: u32| {
        bytes[page * ROW + at..page * ROW + at + 4].copy_from_slice(&value.to_le_bytes())
    };
    let find = |pattern: &[Part]| {
        (0..count)
            .find(|&page| parts[page..].starts_with(pattern))
            .expect("the rows lay out the pattern")
    };
    let fenced: Vec<usize> = (0..count).filter(|&page| parts[page].fenced()).collect();
    let fences = bytes.len() - count * ROW;
    let fence = |nth: usize| {
        let start = match nth.checked_sub(1) {
            Some(before) => field(&bytes, fenced[before], FENCE_END) as usize,
            None => 0,
        };
        start..field(&bytes, fenced[nth], FENCE_END) as usize
    };
    assert_eq!(fence(0), 0..0, "the empty key's fence is empty");
    assert_eq!(parts[count - 1], Part::Header);
    assert_eq!(parts[count - 2], Part::Values);
    let longest = (0..fenced.len()).map(|nth| fence(nth).len()).max().unwrap() as u32;

    let check =
        |bytes: &[u8], descriptor: &Descriptor| PageIndex::check(Arc::from(bytes), descriptor);
    // The longest key bounds every fence and the last key, which follows the fences.
    let last_key = (fences - field(&bytes, count - 1, FENCE_END) as usize) as u32;
    let mut limits = descriptor.clone();
    limits.maxima.key = longest.max(last_key);
    let _ = check(&bytes, &limits).unwrap();
    let mut bounded = bytes.clone();
    let last = count - 1;
    let frame = super::bound(u64::from(field(&bytes, last, DECODED))).unwrap() as u32;
    let mut grown = descriptor.clone();
    grown.sections[PAGES].0 += u64::from(frame - field(&bytes, last, LEN));
    set(&mut bounded, last, LEN, frame);
    let _ = check(&bounded, &grown).unwrap();

    let values = find(&[Part::Values, Part::Values]);
    let more = find(&[Part::Header, Part::More]) + 1;
    let runs = find(&[Part::Runs, Part::Runs]) + 1;
    let header = count - 1;
    let second = fenced[1];
    let previous_end = field(&bytes, fenced[0], FENCE_END);
    let fences_end = field(&bytes, header, FENCE_END) as usize;
    assert!(fences_end > previous_end as usize, "the last fence is not empty");
    let mut cases: Vec<(&str, Vec<u8>, Descriptor, StoreError)> = Vec::new();
    let mut broken = |name, message, breaking: &dyn Fn(&mut Vec<u8>, &mut Descriptor)| {
        let (mut bytes, mut descriptor) = (bytes.clone(), descriptor.clone());
        breaking(&mut bytes, &mut descriptor);
        cases.push((name, bytes, descriptor, message));
    };
    broken("values after a short value page", StoreError::InvalidOrder, &|buffer, _| {
        set(buffer, values, DECODED, PAGE as u32 - 1)
    });
    broken("a first More page", StoreError::InvalidOrder, &|buffer, _| {
        buffer[PART] = Part::More.tag()
    });
    broken("a fence ending before the last", StoreError::MalformedPage, &|buffer, _| {
        set(buffer, fenced[2], FENCE_END, field(buffer, second, FENCE_END) - 1)
    });
    broken("a fence past the fence bytes", StoreError::MalformedPage, &|buffer, target| {
        set(buffer, header, FENCE_END, fences as u32 + 1);
        target.maxima.key = u32::MAX;
    });
    broken("a fence past the longest key", StoreError::MalformedPage, &|_, target| {
        target.maxima.key = longest - 1
    });
    broken("an empty fence after the first", StoreError::InvalidOrder, &|buffer, _| {
        set(buffer, second, FENCE_END, previous_end)
    });
    broken("a repeated fence", StoreError::InvalidOrder, &|buffer, _| {
        let (first, next) = (fence(1), fence(2));
        assert_eq!(first.len(), next.len());
        let copied = buffer[count * ROW + first.start..count * ROW + first.end].to_vec();
        buffer[count * ROW + next.start..count * ROW + next.end].copy_from_slice(&copied);
    });
    broken("a value page another header owns", StoreError::MalformedPage, &|buffer, _| {
        set(buffer, header - 1, OWNER, header as u32 - 1)
    });
    broken("an unfenced page moving its fence", StoreError::MalformedPage, &|buffer, _| {
        set(buffer, more, FENCE_END, field(buffer, more, FENCE_END) + 1)
    });
    broken("a More page another header owns", StoreError::MalformedPage, &|buffer, _| {
        set(buffer, more, OWNER, more as u32)
    });
    broken("a run page another page owns", StoreError::MalformedPage, &|buffer, _| {
        set(buffer, runs, OWNER, runs as u32 - 1)
    });
    broken("a last key past the longest key", StoreError::InvalidExtent, &|buffer, target| {
        buffer.extend(vec![0; target.maxima.key as usize + 1])
    });
    broken("a last key before the last fence", StoreError::MalformedPage, &|buffer, _| {
        buffer.truncate(count * ROW + fences_end)
    });
    broken("page bytes past the last page", StoreError::InvalidExtent, &|_, target| {
        target.sections[PAGES].0 += 1
    });
    broken("values without their header", StoreError::InvalidExtent, &|buffer, target| {
        let kept = field(buffer, header, AT) as u64;
        let end = field(buffer, header - 1, FENCE_END) as usize;
        let mut truncated = buffer[..header * ROW].to_vec();
        truncated.extend(&buffer[count * ROW..count * ROW + end]);
        *buffer = truncated;
        target.counts.pages -= 1;
        target.sections[PAGES].0 = kept;
    });
    for (name, bytes, descriptor, message) in cases {
        assert!(refused(check(&bytes, &descriptor), message), "{name}");
    }
}

/// A segment region's keys: a full array whose later versions change a window, a partial array
/// of identical values (window 0) that starts after the segment's first block, arrays of
/// exactly [`super::ARRAY`] bytes kept and one byte more moved inline, and runs that stay inline:
/// a deletion, mixed lengths, mixed tags, too few versions and 1 MiB values.
fn array_model(domain: Domain) -> (Model, Vec<(&'static [u8], bool)>) {
    let mut random = Random(17);
    let blocks: Vec<u32> = domain.blocks().collect();
    let mut model = Model::new();
    let mut expected = Vec::new();
    let mut insert = |key: &'static [u8], versions: Vec<Version>, array| {
        let _ = model.insert(key.to_vec(), versions);
        expected.push((key, array));
    };
    let base = random.bytes(40);
    insert(
        b"full",
        blocks
            .iter()
            .map(|&block| {
                let mut value = base.clone();
                value[10..14].copy_from_slice(&block.to_le_bytes());
                (block, Some(StorageBytes::inline(value)))
            })
            .collect(),
        true,
    );
    insert(
        b"partial",
        blocks[5..]
            .iter()
            .step_by(1)
            .take(17)
            .map(|&block| (block, Some(StorageBytes::hashed(b"same".to_vec()))))
            .collect(),
        true,
    );
    // 16 identical versions: 1 + 4 + 2 + 1 + 1 bytes of header and the value.
    let kept = 4_092 - 9;
    insert(
        b"kept",
        blocks[..16]
            .iter()
            .map(|&block| (block, Some(StorageBytes::inline(vec![7; kept]))))
            .collect(),
        true,
    );
    insert(
        b"moved",
        blocks[..16]
            .iter()
            .map(|&block| (block, Some(StorageBytes::inline(vec![7; kept + 1]))))
            .collect(),
        false,
    );
    let mut deleted: Vec<_> = blocks[..20]
        .iter()
        .map(|&block| (block, Some(StorageBytes::inline(b"v".to_vec()))))
        .collect();
    deleted[7].1 = None;
    insert(b"deleted", deleted, false);
    insert(
        b"lengths",
        blocks[..20]
            .iter()
            .map(|&block| (block, Some(StorageBytes::inline(vec![1; 3 + (block % 2) as usize]))))
            .collect(),
        false,
    );
    insert(
        b"tags",
        blocks[..20]
            .iter()
            .map(|&block| {
                (block, Some(StorageBytes { hashed: block % 2 == 0, bytes: b"t".to_vec() }))
            })
            .collect(),
        false,
    );
    insert(
        b"few",
        blocks[..15]
            .iter()
            .map(|&block| (block, Some(StorageBytes::inline(b"f".to_vec()))))
            .collect(),
        false,
    );
    insert(
        b"wide",
        blocks[..16]
            .iter()
            .map(|&block| (block, Some(StorageBytes::inline(random.bytes(1 << 20)))))
            .collect(),
        false,
    );
    (model, expected)
}

/// Every version of a segment region reads the same through every read path whether it is in
/// an array or inline: point versions, a block before an array's first version, run walks, key
/// and block order both ways and latest rows. Eligible runs form arrays, the 4,092-byte array is
/// kept and the 4,093-byte one moves inline with the 1 MiB values.
#[test]
fn array_versions_round_trip() {
    let domain = Domain { first: 64, last: 95 };
    let (model, expected) = array_model(domain);
    let (file, descriptor) = segment(&rows_of(&model), domain);
    assert_eq!(descriptor.counts.arrays, 3);
    assert!(descriptor.counts.array_pages >= 2, "a 4,092-byte array is alone on its page");
    let mut pages = open(&file, &descriptor);
    let mut decoding = Decoding::default();
    for (key, array) in &expected {
        let loaded = pages.find(&mut decoding, key).unwrap().unwrap();
        assert_eq!(!loaded.arrays.is_empty(), *array, "{}", String::from_utf8_lossy(key));
    }
    assert!(pages.version(b"partial", 68).unwrap().is_none(), "before the first version");
    for block in domain.blocks() {
        for (key, _) in &expected {
            let found = pages
                .version(key, block)
                .unwrap()
                .map(|(at, value)| (at, value.storage().map(StorageBytes::into_owned)));
            assert_eq!(found, latest_of(&model, key, block), "{key:?} at {block}");
        }
    }
    let mut random = Random(19);
    check_model(&file, &descriptor, &model, &mut random);
    // A partial segment region counts offsets from its segment's first block.
    let domain = Domain { first: 70, last: 95 };
    let mut shifted = Model::new();
    for (key, versions) in &model {
        let versions: Vec<_> = versions.iter().filter(|(block, _)| *block >= 70).cloned().collect();
        if !versions.is_empty() {
            let _ = shifted.insert(key.clone(), versions);
        }
    }
    let (file, descriptor) = segment(&rows_of(&shifted), domain);
    assert_eq!(descriptor.counts.arrays, 2, "full and partial keep 16 versions or more");
    check_model(&file, &descriptor, &shifted, &mut random);
}

/// Random segment regions with many array-eligible keys read the same rows through every read
/// API as the rows written, and pages holding only array keys are stored raw.
#[test]
fn segment_regions_read_their_rows_through_every_path() {
    let mut random = Random(23);
    for domain in [
        Domain { first: 32, last: 63 },
        Domain { first: 100, last: 127 },
        Domain { first: 4_096, last: 4_127 },
    ] {
        let mut model = model(&mut random, domain, 300, 200);
        for index in 0_u32..2_000 {
            let mut key = b"array".to_vec();
            key.extend(index.to_be_bytes());
            // Dense keys stay above the array threshold, so whole Keys pages hold arrays alone.
            let first = domain.first + random.below(4) as u32;
            let base = random.bytes(12);
            let versions = (first..=domain.last)
                .filter(|_| random.below(10) != 0)
                .map(|block| {
                    let mut value = base.clone();
                    value[3] = block as u8;
                    (block, Some(StorageBytes::inline(value)))
                })
                .collect::<Vec<_>>();
            let _ = model.insert(key, versions);
        }
        let (file, descriptor) = segment(&rows_of(&model), domain);
        assert!(descriptor.counts.arrays > 1_000);
        let mut pages = open(&file, &descriptor);
        let index = pages.index();
        assert!((0..index.len()).any(|page| index.raw(page)), "a raw page");
        // A key walk reads each entry's first block from its places, without its arrays.
        let mut runs = pages.runs(&Bound::Unbounded);
        while let Some(run) = runs.next().unwrap() {
            let (arrays, inline) = run.places();
            let first =
                arrays.map(|(_, first, _)| first).chain(inline.map(|(first, _)| first)).min();
            assert_eq!(first, Some(model[run.key()][0].0));
        }
        check_model(&file, &descriptor, &model, &mut random);
    }
}

/// Selection in a closed range: arrays at offsets 0-31 and 48-63 of a 96-block region and an
/// inline version at 70, read at 40, give the first array's last version; at 48, the second
/// array's first; at 69, the second array's last; at 75, the inline version; before the first
/// array, nothing.
#[test]
fn selection_takes_the_previous_array_before_an_array_starting_after_the_block() {
    let place = |segment, first, last, full| Place { segment, slot: 0, first, last, full };
    let arrays = [Array::at(place(0, 0, 31, true)), Array::at(place(1, 16, 31, false))];
    let domain = Domain { first: 0, last: 95 };
    let choice = super::choose(&arrays, domain, None, 40);
    assert_eq!(choice, Some(Choice::Array { array: 0, offset: 31 }));
    let choice = super::choose(&arrays, domain, None, 48);
    assert_eq!(choice, Some(Choice::Array { array: 1, offset: 16 }));
    assert_eq!(super::choose(&arrays, domain, Some(70), 75), Some(Choice::Inline));
    let choice = super::choose(&arrays, domain, None, 69);
    assert_eq!(choice, Some(Choice::Array { array: 1, offset: 31 }));
    assert_eq!(super::choose(&arrays[1..], domain, None, 40), None);
    let full = Layout { tag: 1, bitmap: u32::MAX, len: 0, low: 0, width: 0, head: 0 };
    assert_eq!(full.latest(31), Some(31));
    let partial = Layout { bitmap: 0xFFFF_0000, ..full };
    assert_eq!((partial.latest(15), partial.latest(16)), (None, Some(0)));
    assert_eq!((partial.latest(31), partial.offset(15)), (Some(15), 31));
}

/// The bytes of a segment region's ArrayIndex and its first array page, decoded.
fn array_sections(file: &std::fs::File, descriptor: &Descriptor) -> (Vec<u8>, Vec<u8>) {
    let start = |section: usize| descriptor.start(section);
    let mut index = vec![0; descriptor.sections[ARRAY_INDEX].0 as usize];
    file.read_exact_at(&mut index, start(ARRAY_INDEX)).unwrap();
    let stored = u32::from_le_bytes(index[..4].try_into().unwrap()) as usize;
    let mut frame = vec![0; stored];
    file.read_exact_at(&mut frame, start(ARRAYS)).unwrap();
    (index, zstd::bulk::decompress(&frame, ARRAY_PAGE).unwrap())
}

/// An array's layout refuses each broken field alone: a tag that is neither plain nor hashed, a
/// full flag above 1 or unlike its place's, a bitmap that is empty or whose first or last block
/// is not its place's, a window past the value, and bytes that are not exactly its versions.
#[test]
fn array_layouts_refuse_each_broken_field_alone() {
    let array = |flags: u8, bitmap: Option<u32>, window: [u32; 3], versions: usize| {
        let mut bytes = vec![flags];
        if let Some(bitmap) = bitmap {
            bytes.extend_from_slice(&bitmap.to_le_bytes());
        }
        for word in window {
            Compact(word).encode_to(&mut bytes);
        }
        bytes.resize(bytes.len() + versions, 7);
        bytes
    };
    // Sixteen 4-byte versions at offsets 3 to 18, each later one replacing the whole value.
    let partial = Place { segment: 0, slot: 0, first: 3, last: 18, full: false };
    let full = Place { first: 0, last: 31, full: true, ..partial };
    let (bitmap, window) = (0x0007_FFF8, [4, 0, 4]);
    let valid = array(1, Some(bitmap), window, 16 * 4);
    let layout = Layout::parse(&valid, partial).unwrap();
    assert_eq!(
        (layout.tag, layout.versions(), layout.offset(0), layout.offset(15)),
        (1, 16, 3, 18)
    );
    let whole = array(0x12, None, window, 32 * 4);
    let layout = Layout::parse(&whole, full).unwrap();
    assert_eq!((layout.tag, layout.versions()), (2, 32));
    let broken = [
        ("tag 0", array(0, Some(bitmap), window, 16 * 4), partial, StoreError::InvalidTag),
        ("tag 3", array(3, Some(bitmap), window, 16 * 4), partial, StoreError::InvalidTag),
        (
            "a full flag of 2",
            array(0x21, Some(bitmap), window, 16 * 4),
            partial,
            StoreError::InvalidTag,
        ),
        (
            "a partial array at a full place",
            valid.clone(),
            Place { full: true, ..partial },
            StoreError::InvalidTag,
        ),
        (
            "a full array at a partial place",
            whole.clone(),
            Place { full: false, ..full },
            StoreError::InvalidTag,
        ),
        ("an empty bitmap", array(1, Some(0), window, 4), partial, StoreError::MalformedPage),
        (
            "a first block before the bitmap's",
            valid.clone(),
            Place { first: 2, ..partial },
            StoreError::MalformedPage,
        ),
        (
            "a last block after the bitmap's",
            valid.clone(),
            Place { last: 19, ..partial },
            StoreError::MalformedPage,
        ),
        (
            "a window past the value",
            array(1, Some(bitmap), [4, 1, 4], 16 * 4),
            partial,
            StoreError::InvalidExtent,
        ),
        (
            "a trailing byte",
            array(1, Some(bitmap), window, 16 * 4 + 1),
            partial,
            StoreError::InvalidExtent,
        ),
        (
            "a missing byte",
            array(1, Some(bitmap), window, 16 * 4 - 1),
            partial,
            StoreError::InvalidExtent,
        ),
    ];
    for (name, bytes, place, message) in broken {
        assert!(refused(Layout::parse(&bytes, place), message), "{name}");
    }
}

/// A decoded array page's table refuses each broken extent alone: an empty or cut table, a slot
/// past it, a first array that does not start at the table's end, a later array starting inside
/// the table, an empty array, and an array starting or ending past the page.
#[test]
fn array_page_tables_refuse_each_broken_extent_alone() {
    let page = |offsets: [u16; 2]| {
        let mut bytes = 2_u16.to_le_bytes().to_vec();
        for offset in offsets {
            bytes.extend(offset.to_le_bytes());
        }
        bytes.resize(14, 7);
        bytes
    };
    let valid = page([6, 10]);
    assert_eq!(super::array_range(&valid, 0).unwrap(), (6, 10));
    assert_eq!(super::array_range(&valid, 1).unwrap(), (10, 14));
    assert!(refused(super::array_range(&valid, 2), StoreError::InvalidExtent));
    for (name, table) in [("an empty table", &[0, 0][..]), ("a cut table", &valid[..5])] {
        assert!(refused(super::array_range(table, 0), StoreError::MalformedPage), "{name}");
    }
    let broken = [
        ("a first array after the table's end", [7, 10], 0),
        ("a later array inside the table", [6, 5], 1),
        ("an empty array", [6, 6], 0),
        ("an array ending past the page", [6, 15], 0),
        ("an array starting past the page", [6, 20], 1),
    ];
    for (name, offsets, slot) in broken {
        assert!(
            refused(super::array_range(&page(offsets), slot), StoreError::MalformedPage),
            "{name}"
        );
    }
}

/// An ArrayIndex accepts rows at each bound and refuses each broken field alone: a decoded
/// length of 0 or above `ARRAY_PAGE`, a stored length of 0 or above zstd's bound of the decoded
/// one, a segment past the region's, a segment's first page not starting at slot 0, first slots
/// that do not increase in a segment, and segments that decrease. A place's page is the last of
/// its segment starting at or before its slot, and a place in a segment without pages has none.
#[test]
fn array_index_rows_refuse_each_broken_field_alone() {
    let (_, descriptor) = segment(
        &rows_of(&array_model(Domain { first: 64, last: 95 }).0),
        Domain { first: 64, last: 95 },
    );
    let parse = |rows: &[ArrayRow]| {
        let mut descriptor = descriptor.clone();
        // Three segments.
        descriptor.domain = Domain { first: 0, last: 95 };
        descriptor.counts.array_pages = rows.len() as u64;
        descriptor.sections[ARRAYS].0 = rows.iter().map(|row| u64::from(row.0.0)).sum();
        let mut bytes = Vec::new();
        for &((len, decoded, crc), (segment, first)) in rows {
            ArrayIndex::encode_row(
                &mut bytes,
                &super::ArrayPageRow { len, decoded, crc, segment, first },
            );
        }
        ArrayIndex::parse(Arc::from(bytes), &descriptor)
    };
    let page = (10, 100, 0);
    let valid: [ArrayRow; 5] =
        [(page, (0, 0)), (page, (0, 5)), (page, (0, 9)), (page, (2, 0)), (page, (2, 3))];
    let index = parse(&valid).unwrap();
    let bound = zstd::zstd_safe::compress_bound(100) as u32;
    let mut limits = valid;
    limits[1].0 = (bound, 100, 0);
    limits[2].0 = (1, ARRAY_PAGE as u16, 0);
    let _ = parse(&limits).unwrap();

    let broken: [(&str, usize, ArrayRow); 9] = [
        ("a decoded length of 0", 1, ((10, 0, 0), (0, 5))),
        ("a decoded length above ARRAY_PAGE", 1, ((10, ARRAY_PAGE as u16 + 1, 0), (0, 5))),
        ("a stored length of 0", 1, ((0, 100, 0), (0, 5))),
        ("a stored length above the decoded one's bound", 1, ((bound + 1, 100, 0), (0, 5))),
        ("a segment past the region's", 4, (page, (3, 0))),
        ("a first page after slot 0", 0, (page, (0, 1))),
        ("a later segment's first page after slot 0", 3, (page, (2, 1))),
        ("a repeated first slot", 2, (page, (0, 5))),
        ("a segment before the previous page's", 4, (page, (1, 0))),
    ];
    for (name, at, row) in broken {
        let mut rows = valid;
        rows[at] = row;
        assert!(refused(parse(&rows), StoreError::MalformedPage), "{name}");
    }

    let place = |segment, slot| Place { segment, slot, first: 0, last: 31, full: true };
    for ((segment, slot), page) in [
        ((0, 0), 0),
        ((0, 4), 0),
        ((0, 5), 1),
        ((0, 8), 1),
        ((0, 9), 2),
        ((0, u32::MAX), 2),
        ((2, 0), 3),
        ((2, 2), 3),
        ((2, 3), 4),
        ((2, u32::MAX), 4),
    ] {
        assert_eq!(index.page(place(segment, slot)).unwrap(), page, "{segment} {slot}");
    }
    assert!(refused(index.page(place(1, 0)), StoreError::InvalidExtent));
    let later = parse(&valid[3..]).unwrap();
    assert!(refused(later.page(place(0, 0)), StoreError::InvalidExtent));
}

/// The ArrayIndex, array pages, array references in Keys entries and the file dictionary refuse
/// each broken bound alone: rows that do not tile Array pages, a page above `ARRAY_PAGE`, a
/// segment past the region's, slots that do not increase, a slot past its page, a segment past
/// an entry's bitmap, a wrong array page CRC32C, and an empty or oversized dictionary region.
#[test]
fn array_boundaries_refuse_each_broken_bound_alone() {
    let domain = Domain { first: 64, last: 95 };
    let (model, _) = array_model(domain);
    let (file, descriptor) = segment(&rows_of(&model), domain);
    let (index, _) = array_sections(&file, &descriptor);
    let check =
        |bytes: &[u8], descriptor: &Descriptor| ArrayIndex::parse(Arc::from(bytes), descriptor);
    let _ = check(&index, &descriptor).unwrap();
    let set = |bytes: &mut Vec<u8>, page: usize, at: usize, value: &[u8]| {
        let at = page * ARRAY_ROW + at;
        bytes[at..at + value.len()].copy_from_slice(value);
    };
    let broken: [(&str, BreakingArrays<'_>, StoreError); 6] = [
        (
            "rows that do not tile Array pages",
            &|_, target| target.sections[ARRAYS].0 += 1,
            StoreError::InvalidExtent,
        ),
        (
            "a page above ARRAY_PAGE",
            &|buffer, _| set(buffer, 0, 4, &(ARRAY_PAGE as u16 + 1).to_le_bytes()),
            StoreError::MalformedPage,
        ),
        (
            "an empty page",
            &|buffer, _| set(buffer, 0, 4, &0_u16.to_le_bytes()),
            StoreError::MalformedPage,
        ),
        (
            "a segment past the region's",
            &|buffer, _| set(buffer, 0, 10, &1_u32.to_le_bytes()),
            StoreError::MalformedPage,
        ),
        (
            "a first slot after 0",
            &|buffer, _| set(buffer, 0, 14, &1_u32.to_le_bytes()),
            StoreError::MalformedPage,
        ),
        (
            "a repeated first slot",
            &|buffer, _| {
                let first = buffer[14..18].to_vec();
                set(buffer, 1, 14, &first)
            },
            StoreError::MalformedPage,
        ),
    ];
    for (name, breaking, message) in broken {
        let (mut bytes, mut descriptor) = (index.clone(), descriptor.clone());
        breaking(&mut bytes, &mut descriptor);
        assert!(refused(check(&bytes, &descriptor), message), "{name}");
    }

    // An entry naming a slot past its page, or a segment past its bitmap, and a page whose
    // decoded bytes miss their CRC32C are refused as the region's damage. A region of array keys
    // alone stores its first Keys page raw.
    let arrays: Model = model
        .iter()
        .filter(|(key, _)| [&b"full"[..], b"kept", b"partial"].contains(&key.as_slice()))
        .map(|(key, versions)| (key.clone(), versions.clone()))
        .collect();
    let (file, descriptor) = segment(&rows_of(&arrays), domain);
    let keys = open(&file, &descriptor).index().clone();
    assert!(keys.raw(0), "the first page holds array keys only");
    let mut page = vec![0; keys.decoded(0) as usize];
    file.read_exact_at(&mut page, 0).unwrap();
    let entry = page.windows(5).position(|window| window == b"\x10full").unwrap() + 5;
    // `full`'s flags, bitmap and slot word (slot 0, full) follow its key.
    assert_eq!(&page[entry..entry + 3], &[1, 1, 0]);
    let read = |file: std::fs::File, descriptor: Descriptor| {
        let mut pages = Pages::open(
            crate::file::Input::Shared(Arc::new(file)),
            0,
            descriptor,
            None,
            BUDGET,
            None,
        )?;
        pages.version(b"full", 95).map(|row| {
            row.map(|(block, value)| (block, value.storage().map(StorageBytes::into_owned)))
        })
    };
    let expected = arrays.get(b"full".as_slice()).unwrap().last().cloned();
    assert_eq!(read(file.try_clone().unwrap(), descriptor.clone()).unwrap(), expected);
    let rewritten = |at: usize, value: u8| {
        let mut copy = page.clone();
        copy[at] = value;
        let mut index = vec![0; descriptor.sections[INDEX].0 as usize];
        file.read_exact_at(&mut index, descriptor.start(INDEX)).unwrap();
        index[16..20].copy_from_slice(&crate::file::raw::checksum(&copy).to_le_bytes());
        let mut descriptor = descriptor.clone();
        descriptor.sections[INDEX].1 = crate::file::raw::checksum(&index);
        let damaged = damaged(&file, 0);
        damaged.write_all_at(&copy, 0).unwrap();
        damaged.write_all_at(&index, descriptor.start(INDEX)).unwrap();
        read(damaged, descriptor)
    };
    assert!(refused(rewritten(entry + 1, 0b11), StoreError::InvalidExtent));
    // The one-byte compact 0xf8 is 62: slot 31, full.
    assert!(refused(rewritten(entry + 2, 0xF8), StoreError::InvalidExtent));
    let (mut index, _) = array_sections(&file, &descriptor);
    index[6] ^= 1;
    let mut wrong = descriptor.clone();
    wrong.sections[ARRAY_INDEX].1 = crate::file::raw::checksum(&index);
    let mut bytes = vec![0; file.metadata().unwrap().len() as usize];
    file.read_exact_at(&mut bytes, 0).unwrap();
    let damaged = tempfile::tempfile().unwrap();
    damaged.write_all_at(&bytes, 0).unwrap();
    damaged.write_all_at(&index, descriptor.start(ARRAY_INDEX)).unwrap();
    assert!(refused(read(damaged.try_clone().unwrap(), wrong), StoreError::ChecksumMismatch));
    index[6] ^= 1;
    damaged.write_all_at(&index, descriptor.start(ARRAY_INDEX)).unwrap();
    assert_eq!(read(damaged, descriptor.clone()).unwrap(), expected);

    // A dictionary region is refused empty or beyond its bound, and a reader refuses a region
    // bound to a dictionary it is not given.
    for length in [0, super::DICTIONARY as u64 + 1] {
        let region = Region::decoded_test(
            RegionKey::dictionary(Domain { first: 0, last: 95 }),
            length,
            Format::Dictionary { domain: Domain { first: 0, last: 95 }, sections: [(length, 0)] },
        );
        assert!(refused(region, StoreError::InvalidExtent), "{length}");
    }
    let (file, descriptor, _) = written(&rows_of(&model), domain);
    assert!(descriptor.dictionary.0 > 0);
    let error =
        Pages::open(crate::file::Input::Shared(Arc::new(file)), 0, descriptor, None, BUDGET, None);
    assert!(refused(error, StoreError::MalformedPage));
}

/// Heap used by the pinned zstd trainer beyond the full sample and the dictionary.
pub(crate) const TRAIN_BYTES: usize = 16 << 20;
/// Extra heap in a paged encoder when loading and preparing its dictionary.
const DICTIONARY_ENCODER: usize = super::DICTIONARY + 4 * (4 << super::TABLE_LOG) + (1 << 20);

/// Dictionary training reads a full sample in place with bounded working memory.
#[test]
fn dictionary_training_keeps_a_bounded_heap() {
    let mut random = Random(29);
    let mut sample = Sample::EMPTY;
    let rows = (0_u32..)
        .map(|index| {
            storage(
                &index.to_be_bytes(),
                1,
                Some(StorageBytes::inline(&random.bytes(3_000))),
                BUDGET,
            )
            .unwrap()
        })
        .take(2 * SAMPLE / 3_000)
        .collect::<Vec<_>>();
    sample
        .region(
            PayloadKind::Storage,
            Domain { first: 0, last: 9 },
            Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink)),
        )
        .unwrap();
    drop(rows);
    let sampled = write::tests::sample_bytes(&sample);
    assert!(sampled >= DICTIONARY_FROM);
    let (dictionary, peak) = crate::tests::allocated(|| sample.train().unwrap());
    assert!(dictionary.len() <= super::DICTIONARY);
    assert_ne!(dictionary, Vec::<u8>::new());
    assert!(peak <= TRAIN_BYTES + super::DICTIONARY, "training heap peak {peak}");
}

/// A key longer than a page whose versions form an array alone moves to a long header, as a
/// key with inline versions does: a 100 KiB key with sixteen equal-length versions reads back
/// from its segment region, and from the range region that names its array and copies its
/// array page.
#[test]
fn long_keys_with_arrays_alone_take_long_headers() {
    let domain = Domain { first: 64, last: 95 };
    let prefix = [0x4C; 32];
    let long = [prefix.as_slice(), &vec![0x4C; 100 << 10]].concat();
    let mut model = Model::new();
    let _ = model.insert(
        long.clone(),
        (64..80)
            .map(|block| (block, Some(StorageBytes::inline((block as u8).to_le_bytes().repeat(4)))))
            .collect(),
    );
    let _ = model.insert(
        [prefix.as_slice(), b"A"].concat(),
        vec![(70, Some(StorageBytes::inline(b"before".to_vec())))],
    );
    let _ = model.insert(
        [prefix.as_slice(), b"Z"].concat(),
        vec![(71, Some(StorageBytes::hashed(b"after".repeat(9))))],
    );
    let (file, descriptor) = segment(&rows_of(&model), domain);
    assert_eq!(descriptor.counts.arrays, 1);
    assert!(descriptor.maxima.header > PAGE as u64, "a long header");
    let mut random = Random(37);
    check_model(&file, &descriptor, &model, &mut random);

    let mut rows = Vec::new();
    for (key, versions) in &model {
        for (block, value) in versions {
            rows.push((
                (b"".as_slice(), key.as_slice(), *block),
                value.as_ref().map(StorageBytes::as_slice),
            ));
        }
    }
    let (_directory, store) = crate::close::tests::files::store_with_blocks_per_file(&rows, 64);
    let kind = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&prefix).into_owned())));
    let bytes = crate::close::tests::written(&store, &kind, 64..=127).unwrap().unwrap();
    let open = || crate::close::tests::selected_pages(&bytes, Some((&kind, 64))).0;
    let pages = open();
    assert_eq!(pages.descriptor().counts.arrays, 1);
    assert!(pages.descriptor().maxima.header > PAGE as u64, "a long header");
    drop(pages);
    check_pages(open, &model, &mut random);
}

/// `file`'s region with Keys page `page` replaced by `edit` of its decoded bytes, compressed
/// again without a dictionary, its PageIndex row, the later rows' offsets and the sections'
/// lengths and CRC32Cs following it.
fn rewritten(
    file: &std::fs::File,
    descriptor: &Descriptor,
    page: usize,
    edit: impl FnOnce(&mut Vec<u8>),
) -> (std::fs::File, Descriptor) {
    let mut bytes = vec![0; file.metadata().unwrap().len() as usize];
    file.read_exact_at(&mut bytes, 0).unwrap();
    let pages = descriptor.sections[PAGES].0 as usize;
    let mut index = bytes[pages..pages + descriptor.sections[INDEX].0 as usize].to_vec();
    let word = |index: &[u8], at: usize| {
        u32::from_le_bytes(index[page * ROW + at..page * ROW + at + 4].try_into().unwrap())
    };
    let at = u64::from_le_bytes(index[page * ROW..page * ROW + 8].try_into().unwrap()) as usize;
    let stored = word(&index, LEN) as usize;
    let mut decoded =
        zstd::bulk::decompress(&bytes[at..at + stored], word(&index, DECODED) as usize).unwrap();
    edit(&mut decoded);
    let frame = zstd::bulk::compress(&decoded, 3).unwrap();
    let grown = frame.len() as i64 - stored as i64;
    let set = |index: &mut Vec<u8>, page: usize, at: usize, value: &[u8]| {
        index[page * ROW + at..page * ROW + at + value.len()].copy_from_slice(value)
    };
    set(&mut index, page, LEN, &(frame.len() as u32).to_le_bytes());
    set(&mut index, page, DECODED, &(decoded.len() as u32).to_le_bytes());
    set(&mut index, page, CRC, &crate::file::raw::checksum(&decoded).to_le_bytes());
    for later in page + 1..descriptor.counts.pages as usize {
        let moved = u64::from_le_bytes(index[later * ROW..later * ROW + 8].try_into().unwrap());
        set(&mut index, later, AT, &((moved as i64 + grown) as u64).to_le_bytes());
    }
    let mut region = bytes[..at].to_vec();
    region.extend(&frame);
    region.extend(&bytes[at + stored..pages]);
    let pages_section = region.len();
    region.extend(&index);
    region.extend(&bytes[pages + index.len()..]);
    let mut descriptor = descriptor.clone();
    descriptor.sections[PAGES] =
        (pages_section as u64, crate::file::raw::checksum(&region[..pages_section]));
    descriptor.sections[INDEX].1 = crate::file::raw::checksum(&index);
    let copy = tempfile::tempfile().unwrap();
    copy.write_all_at(&region, 0).unwrap();
    (copy, descriptor)
}

/// A checksum-valid Runs page whose first entry's extent ends past the page, with a value end
/// that makes its header and values fill that extent, is refused at its run table when the
/// entry is loaded.
#[test]
fn run_extents_past_their_page_are_refused() {
    let domain = Domain { first: 64, last: 95 };
    let mut model = Model::new();
    let _ = model.insert(b"a".to_vec(), vec![(64, Some(StorageBytes::inline(vec![1; 10])))]);
    let _ = model.insert(b"b".to_vec(), vec![(65, Some(StorageBytes::inline(vec![2; 10])))]);
    let _ = model.insert(b"big".to_vec(), vec![(66, Some(StorageBytes::inline(vec![3; 100_000])))]);
    let (file, descriptor) = segment(&rows_of(&model), domain);
    assert_eq!(open(&file, &descriptor).index().part(0), Part::Runs);
    // A page past the first entry's end: its header (offset 6, key length, key, flags, count,
    // end width, a 2-byte block) ends at 17, so its one value ends 983 bytes later.
    let past = 1_000_u16;
    let (broken, descriptor) = rewritten(&file, &descriptor, 0, |page| {
        // Two runs, the first at 6: key length 1, `a`, no arrays, one version, 4-byte ends.
        assert_eq!(page[..4], [2, 0, 6, 0]);
        assert_eq!(page[6..11], [4, b'a', 0, 4, 4]);
        assert_eq!(page[13..17], 11_u32.to_le_bytes());
        assert!(page.len() < usize::from(past));
        page[4..6].copy_from_slice(&past.to_le_bytes());
        page[13..17].copy_from_slice(&(u32::from(past) - 17).to_le_bytes());
    });
    let mut pages = open(&broken, &descriptor);
    let first = pages.runs(&Bound::Unbounded).next().map(|run| run.map(|run| run.key().to_vec()));
    assert!(refused(first, StoreError::MalformedPage));
}

/// A long header whose Header and More pages decode to more than the region's longest header
/// is refused from its PageIndex rows, before any of its pages is decoded.
#[test]
fn long_headers_past_their_maximum_are_refused_before_decoding() {
    let (file, descriptor, _) = written(&every_part(), Domain { first: 0, last: 20_000 });
    let mut pages = open(&file, &descriptor);
    let index = pages.index();
    assert!((0..index.len()).any(|page| index.part(page) == Part::More));
    assert!(pages.version(b"m00000", 7).unwrap().is_some());
    let mut lowered = descriptor.clone();
    lowered.maxima.header -= 1;
    let mut pages = open(&file, &lowered);
    let before = pages.reads.clone();
    assert!(refused(pages.version(b"m00000", 7), StoreError::MalformedPage));
    assert_eq!(pages.reads.unit_decodes - before.unit_decodes, 0, "no header page is decoded");
}

/// One region of every payload kind's rows: a Block file's headers with and without tagged
/// justifications and one header over a page; a body file's bodies under either state version,
/// empty ones among them and one over a page; Merkle and Index rows with deletions.
fn kind_rows(kind: PayloadKind, domain: Domain) -> Vec<Row> {
    let mut random = Random(u64::from(domain.first) + 3);
    let mut rows = Vec::new();
    match kind {
        PayloadKind::Block => {
            for number in domain.blocks() {
                let header =
                    random.bytes(if number == domain.first + 1 { 2 * PAGE + 9 } else { 90 });
                let proofs = if number % 3 == 0 {
                    Some(vec![(u64::from(number), (*b"FRNK", random.bytes(40)))].encode())
                } else {
                    None
                };
                rows.push(
                    crate::file::raw::block(number, &header, proofs.as_deref(), BUDGET).unwrap(),
                );
            }
        }
        PayloadKind::Extrinsic => {
            for number in domain.blocks() {
                let body: Vec<_> = (0..number % 4)
                    .map(|index| {
                        let length =
                            if number == domain.first + 1 && index == 0 { PAGE + 5 } else { 30 };
                        random.bytes(length).encode()
                    })
                    .collect();
                let version = match number % 2 {
                    0 => sp_storage::StateVersion::V0,
                    _ => sp_storage::StateVersion::V1,
                };
                let encoded = crate::block::tests::encode(body.iter()).unwrap();
                rows.push(crate::file::raw::body(number, version, &[&encoded], BUDGET).unwrap());
            }
        }
        PayloadKind::Merkle | PayloadKind::Index | PayloadKind::Storage => {
            for index in 0_u8..40 {
                let key = match kind {
                    PayloadKind::Merkle => [index; 32].to_vec(),
                    PayloadKind::Index | PayloadKind::Storage => (vec![index], b"term").encode(),
                    PayloadKind::Block | PayloadKind::Extrinsic => unreachable!(),
                };
                for block in domain.blocks().step_by(1 + usize::from(index % 5)) {
                    let value = match (kind, block % 7) {
                        (_, 0) => None,
                        (PayloadKind::Index, _) => Some(StorageBytes::inline(Vec::new())),
                        _ => Some(StorageBytes { hashed: block % 2 == 0, bytes: random.bytes(32) }),
                    };
                    let value = value.as_ref().map(StorageBytes::as_slice);
                    rows.push(storage(&key, block, value, BUDGET).unwrap());
                }
            }
        }
    }
    rows.sort_by(|left, right| left.key().cmp(right.key()).then(left.block.cmp(&right.block)));
    rows
}

/// Every payload kind's rows return unchanged from a paged region through key order, block
/// order in both directions, a prefix and point selection.
#[test]
fn every_payload_kind_round_trips_through_pages() {
    let domain = Domain { first: 4_096, last: 4_096 + 63 };
    for kind in
        [PayloadKind::Block, PayloadKind::Extrinsic, PayloadKind::Merkle, PayloadKind::Index]
    {
        let rows = kind_rows(kind, domain);
        let (file, descriptor) = region(
            &[],
            kind,
            domain,
            false,
            Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink)),
        );
        let keyed = read_all(KeyRows::new(open(&file, &descriptor), domain.blocks(), None));
        assert_eq!(keyed, rows, "{kind:?} in key order");
        let mut chronological = rows.clone();
        chronological.sort_by_key(|row| row.block);
        let blocked = read_all(BlockRows::new(
            open(&file, &descriptor),
            domain.blocks(),
            None,
            Direction::Forward,
        ));
        assert_eq!(blocked, chronological, "{kind:?} in block order");
        let reverse =
            BlockRows::new(open(&file, &descriptor), domain.blocks(), None, Direction::Reverse);
        chronological.reverse();
        assert_eq!(read_all(reverse), chronological, "{kind:?} in reverse");
        let mut pages = open(&file, &descriptor);
        let mut decoding = Decoding::default();
        for row in &rows {
            let selected = pages.select(&mut decoding, row.key(), row.block).unwrap().unwrap();
            let found: Row = pages.row(&mut decoding, row.key(), &selected, BUDGET).unwrap();
            assert_eq!(&found, row, "{kind:?} selected");
        }
        if kind == PayloadKind::Extrinsic {
            let number = domain.first + 2;
            let prefixed = read_all(KeyRows::new(
                open(&file, &descriptor),
                domain.blocks(),
                Some(number.to_be_bytes().to_vec()),
            ));
            let wanted = rows
                .iter()
                .filter(|row| row.key().starts_with(&number.to_be_bytes()))
                .cloned()
                .collect::<Vec<_>>();
            assert_ne!(wanted, []);
            assert_eq!(prefixed, wanted, "one block's body by prefix");
        }
    }
}

/// A Merkle region refuses a row whose key is not a canonical main-trie entry, the one check of
/// the keys a range merge's Merkle rows carry.
#[test]
fn merkle_writer_refuses_a_noncanonical_key() {
    let domain = Domain { first: 4_096, last: 4_096 + 63 };
    let written = |key: &[u8]| {
        let row = storage(key, domain.first, Some(StorageBytes::inline(&[1_u8][..])), BUDGET)?;
        let scratch = shukuzo_test_utils::directory::scratch();
        write(
            &mut tempfile::tempfile().unwrap(),
            scratch.path(),
            &mut Compression::new(&[]).unwrap(),
            &Writing { kind: PayloadKind::Merkle, domain, arrays: false },
            Source::Rows(&mut |sink| sink(row.clone())),
        )
    };
    let canonical = written(&[7; 32]);
    assert!(canonical.is_ok(), "{:?}", canonical.err());
    refuses(written(&[7; 33]), StoreError::MalformedPage);
}

/// Opening a region charges its PageIndex before reading it: a budget one byte below the
/// index's share is refused as Exhausted without allocating its payload or reaching an EOF.
#[test]
fn opening_charges_the_page_index_before_reading_it() {
    let mut random = Random(19);
    let model = model(&mut random, Domain { first: 0, last: 4_095 }, 400, 400);
    let (file, descriptor, _) = written(&rows_of(&model), Domain { first: 0, last: 4_095 });
    let share = crate::file::raw::shared_bytes(descriptor.sections[INDEX].0).unwrap();
    let error = Pages::open(
        crate::file::Input::Shared(Arc::new(file)),
        0,
        descriptor.clone(),
        dictionary_at(&descriptor),
        usize::try_from(share).unwrap() - 1,
        None,
    )
    .err()
    .expect("a budget below the PageIndex");
    assert_eq!(error.kind(), ErrorKind::Exhausted);

    let key = vec![0x42; 8 << 10];
    let model = Model::from([(key.clone(), vec![(0, Some(StorageBytes::inline(vec![7])))])]);
    let (file, descriptor) = segment(&rows_of(&model), Domain { first: 0, last: 31 });
    assert_eq!(open(&file, &descriptor).index().last(), key);
    assert_eq!(descriptor.counts.array_pages, 0);
    let index_bytes = usize::try_from(descriptor.sections[INDEX].0).unwrap();
    assert!(index_bytes >= key.len());
    let share = crate::file::raw::shared_bytes(descriptor.sections[INDEX].0).unwrap();
    let file = Arc::new(file);
    for truncated in [false, true] {
        if truncated {
            file.set_len(0).unwrap();
        }
        let input = crate::file::Input::Shared(Arc::clone(&file));
        let descriptor = descriptor.clone();
        let (result, allocated) = crate::tests::allocated_bytes(|| {
            Pages::open(input, 0, descriptor, None, usize::try_from(share).unwrap() - 1, None)
        });
        let error = result.err().expect("a budget below the PageIndex");
        assert_eq!(error.kind(), ErrorKind::Exhausted, "truncated: {truncated}");
        assert!(
            allocated < index_bytes,
            "a refused index of {index_bytes} bytes allocated {allocated} bytes"
        );
    }
}

#[test]
fn array_indexes_drop_with_readers_after_cache_eviction() {
    let blocks = 4 * crate::store::SEGMENT_BLOCKS;
    let key = [[0x3A_u8; 32].as_slice(), b"hot"].concat();
    let mut history = History::new(blocks, Vec::new());
    for number in blocks..2 * blocks {
        let _ =
            history.commit(vec![(key.clone(), Some(number.to_le_bytes().repeat(4)))], Vec::new());
        drain_frozen(&history.store);
    }
    let store = &history.store;
    store.close_all().unwrap();
    let kind = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned())));
    let published = store.core().published.load_full();
    let (_, kept) = published
        .published
        .catalogue
        .iter()
        .find(|((held, from), _)| *held == kind && *from == blocks)
        .unwrap();
    let pin = kept.held(&store.chain().genesis_hash(), &kind);
    let mut reader = pin.sized().unwrap();
    let expected = history.states[1].1.storage(&key).unwrap().unwrap();
    let (block, value) = reader.version(&key, blocks).unwrap().unwrap();
    assert_eq!(block, blocks);
    assert_eq!(value.storage(), Some(StorageBytes::inline(expected.as_slice())));
    let arrays = reader.arrays.as_ref().unwrap();
    assert!(!arrays.bytes.is_empty());
    assert!(!arrays.offsets.is_empty());
    let bytes = Arc::downgrade(&arrays.bytes);
    let offsets = Arc::downgrade(&arrays.offsets);
    drop(reader);
    store.core().cache.clear();
    assert_eq!(
        (
            bytes.upgrade().map(|bytes| bytes.len()),
            offsets.upgrade().map(|offsets| size_of_val(&*offsets)),
        ),
        (None, None),
        "eviction leaves no ArrayIndex bytes beyond the reader's lifetime"
    );
}

#[test]
fn array_index_cache_charges_both_allocations_and_leaves_evicted_readers_usable() {
    let domain = Domain { first: 64, last: 95 };
    let (model, _) = array_model(domain);
    let (file, descriptor) = segment(&rows_of(&model), domain);
    assert!(descriptor.counts.array_pages > 0);
    let identity = crate::File::import(&mut b"array cache ownership".as_slice()).unwrap();
    for budget in [0, 1, 64 << 10, 64 << 20] {
        let cache = Arc::new(Cache::new(budget));
        let mut reader = Pages::open(
            crate::file::Input::Shared(Arc::new(file.try_clone().unwrap())),
            0,
            descriptor.clone(),
            None,
            BUDGET,
            Some(Cached { file: identity, cache: Arc::clone(&cache), checked: None }),
        )
        .unwrap();
        let arrays = reader.arrays.as_ref().unwrap();
        let (bytes, offsets) = (Arc::downgrade(&arrays.bytes), Arc::downgrade(&arrays.offsets));
        let (length, crc) = descriptor.sections[ARRAY_INDEX];
        if let Some(crate::cache::Frame::ArrayIndex(held)) = cache.get(
            &identity,
            Role::ArrayIndex,
            descriptor.start(ARRAY_INDEX),
            length as u32,
            crc,
        ) {
            assert!(Arc::ptr_eq(&held.bytes, &arrays.bytes));
            assert!(Arc::ptr_eq(&held.offsets, &arrays.offsets));
            assert!(cache.payload() >= arrays.allocated() as u64);
        } else {
            assert_ne!(budget, 64 << 20, "the large cache admits the ArrayIndex");
        }
        assert!(cache.allocated() <= budget);
        cache.clear();
        let before = crate::probe::tests::counted(crate::probe::Site::ArrayIndexParsed);
        let found = reader
            .version(b"full", domain.last)
            .unwrap()
            .map(|(at, value)| (at, value.storage().map(StorageBytes::into_owned)));
        assert_eq!(found, latest_of(&model, b"full", domain.last));
        assert_eq!(crate::probe::tests::counted(crate::probe::Site::ArrayIndexParsed), before);
        assert!(cache.allocated() <= budget);
        drop(reader);
        cache.clear();
        assert!(bytes.upgrade().is_none());
        assert!(offsets.upgrade().is_none());
    }
}

#[test]
fn a_walk_checks_its_bound_once_per_runs_page() {
    let value = [7; 64];
    let rows: Vec<_> = (0..2_000_u32)
        .map(|key| {
            storage(&key.to_be_bytes(), 100, Some(StorageBytes::inline(&value)), BUDGET).unwrap()
        })
        .collect();
    let (file, descriptor, _) = written(&rows, Domain { first: 100, last: 100 });
    let mut reader = open(&file, &descriptor);
    let mut decoding = Decoding::default();
    let pages =
        (0..reader.index.len()).filter(|&page| reader.index.part(page) == Part::Runs).count();
    assert!(pages > 1);
    let calls = core::cell::Cell::new(0);
    let stop = |_: &[u8]| {
        calls.set(calls.get() + 1);
        false
    };
    let mut next = reader.walk_from(&mut decoding, &Bound::Unbounded).unwrap();
    let mut bounds = None;
    let mut actual = Vec::new();
    while let Some(at) = next {
        let walked = reader
            .pass(&mut decoding, at, Window { lower: 100, block: 100 }, stop, &mut bounds, None)
            .unwrap()
            .unwrap();
        assert!(walked.chosen().is_some());
        actual.push(walked.key().to_vec());
        next = walked.next;
    }
    assert_eq!(actual, rows.iter().map(|row| row.key().to_vec()).collect::<Vec<_>>());
    assert_eq!(calls.get(), pages, "one bound check per Runs page");
}

#[test]
fn a_pass_skips_an_irrelevant_final_runs_page_without_decoding() {
    let rows = [storage(b"key", 100, Some(StorageBytes::inline(b"value")), BUDGET).unwrap()];
    let (file, descriptor, _) = written(&rows, Domain { first: 100, last: 105 });
    let mut reader = open(&file, &descriptor);
    let mut decoding = Decoding::default();
    assert_eq!(reader.index.len(), 1);
    assert_eq!(reader.index.part(0), Part::Runs);
    let decodes = reader.reads.unit_decodes;
    assert!(
        reader
            .pass(
                &mut decoding,
                At { page: 0, run: 0 },
                Window { lower: 105, block: 105 },
                |_| false,
                &mut None,
                None
            )
            .unwrap()
            .is_none()
    );
    assert_eq!(reader.reads.unit_decodes, decodes, "the index excludes the page");
    let mut bounded = open(&file, &descriptor);
    let walked = bounded
        .pass(
            &mut decoding,
            At { page: 0, run: 0 },
            Window { lower: 105, block: 105 },
            |key| key >= b"key".as_slice(),
            &mut None,
            None,
        )
        .unwrap()
        .unwrap();
    assert_eq!(walked.key(), b"key", "a bound still stops the pass");
}

/// A key-order walk that passes the runs holding no version in a block window reaches exactly
/// the runs a walk loading every run keeps, and loads only those: the runs it passes inside a
/// held page cost no entry load and no page decode.
#[test]
fn passed_runs_load_no_entry() {
    let mut random = Random(11);
    let model = model(&mut random, Domain { first: 0, last: 4_095 }, 2_000, 60);
    let (file, descriptor, _) = written(&rows_of(&model), Domain { first: 0, last: 4_095 });
    assert!(descriptor.counts.pages > 3);
    let mut decoding = Decoding::default();
    for (lower, block) in [(0, 4_095), (1_000, 1_200), (3_000, 4_095), (4_095, 4_095), (0, 0)] {
        let window = Window { lower, block };
        let mut all = open(&file, &descriptor);
        let mut kept = Vec::new();
        let mut next = all.walk_from(&mut decoding, &Bound::Unbounded).unwrap();
        while let Some(at) = next {
            let walked = all.walk(&mut decoding, at, window.block).unwrap();
            if walked.chosen().is_some_and(|(block, _)| block >= window.lower) {
                kept.push(all.walked_row::<Row>(&mut decoding, &walked, BUDGET).unwrap());
            }
            next = walked.next;
        }
        let mut passing = open(&file, &descriptor);
        let (mut reached, mut stops) = (Vec::new(), 0);
        let before = (
            crate::probe::tests::counted(crate::probe::Site::RunLoaded),
            passing.reads.unit_decodes,
        );
        let mut next = passing.walk_from(&mut decoding, &Bound::Unbounded).unwrap();
        let mut bounds = None;
        while let Some(at) = next {
            let Some(walked) =
                passing.pass(&mut decoding, at, window, |_| false, &mut bounds, None).unwrap()
            else {
                break;
            };
            stops += 1;
            if walked.chosen().is_some_and(|(block, _)| block >= window.lower) {
                reached.push(passing.walked_row::<Row>(&mut decoding, &walked, BUDGET).unwrap());
            }
            next = walked.next;
        }
        assert_eq!(reached, kept, "{window:?}");
        let expected: Vec<_> = model
            .keys()
            .filter_map(|key| {
                let (block, value) = latest_of(&model, key, window.block)?;
                if block < window.lower {
                    return None;
                }
                Some(
                    storage(key, block, value.as_ref().map(StorageBytes::as_slice), BUDGET)
                        .unwrap(),
                )
            })
            .collect();
        assert_eq!(reached, expected, "{window:?}: sorted source rows");
        assert_eq!(
            crate::probe::tests::counted(crate::probe::Site::RunLoaded) - before.0,
            stops,
            "{window:?}"
        );
        // A window no run serves passes every run up to the first key `stop` accepts, across
        // pages, and never past it.
        let keys: Vec<&Vec<u8>> = model.keys().collect();
        let bound = keys[keys.len() / 2].clone();
        let mut bounded = open(&file, &descriptor);
        let mut next = bounded.walk_from(&mut decoding, &Bound::Unbounded).unwrap();
        let mut bounds = None;
        while let Some(at) = next {
            let Some(walked) = bounded
                .pass(
                    &mut decoding,
                    at,
                    Window { lower: 1, block: 0 },
                    |key| key >= bound.as_slice(),
                    &mut bounds,
                    None,
                )
                .unwrap()
            else {
                panic!("the bound's run stops the pass");
            };
            assert!(walked.key() <= bound.as_slice());
            if walked.key() == bound.as_slice() {
                break;
            }
            next = walked.next;
        }
        if (window.lower, window.block) == (1_000, 1_200) {
            assert!(
                stops * 4 < descriptor.counts.runs as usize,
                "a narrow window loads few runs: {stops} of {}",
                descriptor.counts.runs
            );
        }
        assert!(
            passing.reads.unit_decodes - before.1 <= all.reads.unit_decodes,
            "{window:?}: passing decodes no page twice"
        );
    }
    // A window after every version passes every page through the page index unread.
    let mut unread = open(&file, &descriptor);
    let mut next = unread.walk_from(&mut decoding, &Bound::Unbounded).unwrap();
    let mut bounds = None;
    while let Some(at) = next {
        let decodes = unread.reads.unit_decodes;
        let passed = unread
            .pass(
                &mut decoding,
                at,
                Window { lower: 4_096, block: 4_096 },
                |_| false,
                &mut bounds,
                None,
            )
            .unwrap();
        assert_eq!(unread.reads.unit_decodes, decodes);
        let Some(walked) = passed else {
            break;
        };
        next = walked.next;
    }
}

#[test]
fn paged_writer_refuses_invalid_rows_and_layouts() {
    let scratch = shukuzo_test_utils::directory::scratch();
    let attempt = |dictionary: &[u8], layout: &Writing, rows: &[Row]| {
        let mut output = Vec::new();
        let mut compression = Compression::new(dictionary).unwrap();
        let result = write(
            &mut output,
            scratch.path(),
            &mut compression,
            layout,
            Source::Rows(&mut |sink| rows.iter().cloned().try_for_each(&mut *sink)),
        );
        (result, output)
    };
    let row = |key: &[u8], block| {
        storage(key, block, Some(StorageBytes::inline(b"value")), BUDGET).unwrap()
    };
    let body = crate::file::raw::body(7, sp_storage::StateVersion::V1, &[&[0]], BUDGET).unwrap();
    let header = shukuzo_test_support::history::header(7, Default::default(), Default::default());
    let block = crate::file::raw::block(7, &header.encode(), None, BUDGET).unwrap();
    for (kind, (first, last), rows, reason) in [
        (PayloadKind::Storage, (7, 9), vec![row(b"a", 7), row(b"a", 7)], StoreError::InvalidOrder),
        (PayloadKind::Storage, (7, 9), vec![row(b"a", 9), row(b"a", 7)], StoreError::InvalidOrder),
        (PayloadKind::Storage, (7, 9), vec![row(b"b", 7), row(b"a", 9)], StoreError::InvalidOrder),
        (PayloadKind::Storage, (7, 9), vec![row(b"a", 6)], StoreError::InvalidExtent),
        (PayloadKind::Storage, (7, 9), vec![row(b"a", 10)], StoreError::InvalidExtent),
        (PayloadKind::Storage, (9, 7), Vec::new(), StoreError::InvalidOrder),
        (
            PayloadKind::Index,
            (7, 9),
            vec![storage(b"a", 7, Some(StorageBytes::hashed(&[])), BUDGET).unwrap()],
            StoreError::InvalidTag,
        ),
        (
            PayloadKind::Index,
            (7, 9),
            vec![storage(b"a", 7, Some(StorageBytes::inline(&[1])), BUDGET).unwrap()],
            StoreError::InvalidTag,
        ),
        (PayloadKind::Merkle, (7, 9), vec![row(&[7; 33], 7)], StoreError::MalformedPage),
        (
            PayloadKind::Extrinsic,
            (7, 9),
            vec![Row::from_payload(b"bad", 7, body.payload().to_vec(), BUDGET).unwrap()],
            StoreError::MalformedPage,
        ),
        (
            PayloadKind::Block,
            (7, 9),
            vec![Row::from_payload(b"bad", 7, block.payload().to_vec(), BUDGET).unwrap()],
            StoreError::MalformedPage,
        ),
    ] {
        let domain = Domain { first, last };
        let (result, output) = attempt(&[], &Writing { kind, domain, arrays: false }, &rows);
        let error = result.expect_err("invalid rows must refuse writing");
        assert_eq!(error.kind(), ErrorKind::Source);
        assert_eq!(discriminant(&error), discriminant(&reason));
        assert_eq!(output, Vec::<u8>::new());
    }
    let oversized = vec![0; super::DICTIONARY + 1];
    let oversized_error =
        Compression::new(&oversized).err().expect("an oversized dictionary must refuse");
    assert_eq!(oversized_error.kind(), ErrorKind::Source);
    assert_eq!(discriminant(&oversized_error), discriminant(&StoreError::InvalidExtent));
    for ((first, last), arrays, dictionary, reason) in [
        ((super::SEGMENT - 1, super::SEGMENT), true, &[][..], StoreError::MalformedPage),
        ((7, 9), true, &[0][..], StoreError::MalformedPage),
    ] {
        let domain = Domain { first, last };
        let (result, output) =
            attempt(dictionary, &Writing { kind: PayloadKind::Storage, domain, arrays }, &[]);
        let error = result.expect_err("an invalid layout must refuse writing");
        assert_eq!(error.kind(), ErrorKind::Source);
        assert_eq!(discriminant(&error), discriminant(&reason));
        assert_eq!(output, Vec::<u8>::new());
    }
    for (kind, rows) in [
        (PayloadKind::Storage, vec![row(b"a", 7), row(b"a", 9)]),
        (PayloadKind::Merkle, vec![row(b"a", 7)]),
        (
            PayloadKind::Index,
            vec![
                storage(b"a", 7, Some(StorageBytes::inline(&[])), BUDGET).unwrap(),
                storage(b"a", 9, None, BUDGET).unwrap(),
            ],
        ),
        (PayloadKind::Extrinsic, vec![body]),
        (PayloadKind::Block, vec![block]),
    ] {
        let (result, output) = attempt(
            &[],
            &Writing { kind, domain: Domain { first: 7, last: 9 }, arrays: false },
            &rows,
        );
        assert_eq!(result.unwrap().0.counts.rows, rows.len() as u64);
        assert_ne!(output, Vec::<u8>::new());
    }
}

#[test]
fn page_ordinals_and_first_key_fences_must_agree() {
    let synthetic = |rows: &[(Part, u32, u32, u32)]| {
        let mut bytes = Vec::new();
        for (page, &(part, owner, fence_end, ordinal)) in rows.iter().enumerate() {
            PageIndex::encode_row(
                &mut bytes,
                &PageRow {
                    part,
                    raw: false,
                    at: page as u64,
                    len: 1,
                    decoded: 1,
                    crc: 0,
                    first: 0,
                    last: 0,
                    owner,
                    fence_end,
                    ordinal,
                },
            );
        }
        bytes.extend_from_slice(b"azz");
        let descriptor = Descriptor {
            kind: PayloadKind::Storage,
            domain: Domain { first: 0, last: 0 },
            counts: Counts {
                rows: 2,
                runs: 2,
                pages: rows.len() as u64,
                arrays: 0,
                array_pages: 0,
            },
            maxima: Maxima { key: 1, value: 1, header: 1 },
            dictionary: (0, 0),
            sections: [
                (rows.len() as u64, 0),
                (bytes.len() as u64, crate::file::raw::checksum(&bytes)),
                (0, 0),
                (0, 0),
            ],
        };
        (bytes, descriptor)
    };
    let (bytes, descriptor) = synthetic(&[(Part::Runs, 0, 1, 0), (Part::Runs, 1, 2, 1)]);
    let index = PageIndex::check(Arc::from(bytes.as_slice()), &descriptor).unwrap();
    assert_eq!((index.ordinal(0), index.ordinal(1)), (0, 1));
    for (page, ordinal) in [(0, 1_u32), (1, 0), (1, 2)] {
        let mut broken = bytes.clone();
        broken[page * ROW + 37..page * ROW + 41].copy_from_slice(&ordinal.to_le_bytes());
        refuses(PageIndex::check(Arc::from(broken), &descriptor), StoreError::MalformedPage);
    }
    let (bytes, descriptor) = synthetic(&[
        (Part::Values, 1, 0, 0),
        (Part::Header, 1, 1, 0),
        (Part::More, 1, 1, 0),
        (Part::Runs, 3, 2, 1),
    ]);
    let _ = PageIndex::check(Arc::from(bytes.as_slice()), &descriptor).unwrap();
    for page in [0, 2] {
        let mut broken = bytes.clone();
        broken[page * ROW + 37..page * ROW + 41].copy_from_slice(&1_u32.to_le_bytes());
        refuses(PageIndex::check(Arc::from(broken), &descriptor), StoreError::MalformedPage);
    }

    let rows = [
        storage(b"a", 0, Some(StorageBytes::inline(b"one")), BUDGET).unwrap(),
        storage(b"a", 1, Some(StorageBytes::inline(b"two")), BUDGET).unwrap(),
        storage(b"z", 0, Some(StorageBytes::inline(b"three")), BUDGET).unwrap(),
        storage(b"z", 1, Some(StorageBytes::inline(b"four")), BUDGET).unwrap(),
    ];
    let (file, descriptor, _) = written(&rows, Domain { first: 0, last: 1 });
    assert_eq!(descriptor.counts.pages, 1);
    let mut pages = open(&file, &descriptor);
    let mut decoding = Decoding::default();
    let decoded = pages.page(&mut decoding, 0).unwrap().payload().0;
    assert_eq!(pages.check_runs(0, &decoded).unwrap().len(), 2);
    pages.descriptor.counts.runs = 3;
    pages.index = PageIndex::check(Arc::clone(&pages.index.bytes), &pages.descriptor).unwrap();
    refuses(pages.check_runs(0, &decoded), StoreError::MalformedPage);
    pages.descriptor.counts.runs = 2;
    let mut bytes = pages.index.bytes.to_vec();
    assert_eq!(bytes[ROW], b'a');
    bytes[ROW] = b'b';
    pages.index = PageIndex::check(Arc::from(bytes), &pages.descriptor).unwrap();
    refuses(pages.check_runs(0, &decoded), StoreError::MalformedPage);
}

#[test]
fn array_headers_refuse_offsets_and_inline_overlap() {
    let encoded = |bitmap: u8, word: u64, offsets: Option<(u8, u8)>, inline: Option<u16>| {
        let mut bytes = vec![4, b'a', 1, bitmap];
        if bitmap != 0 {
            bytes.extend(Compact(word).encode());
            if let Some((first, last)) = offsets {
                bytes.extend([first, last]);
            }
        }
        if let Some(block) = inline {
            bytes.extend([4, 4]);
            bytes.extend(block.to_le_bytes());
            bytes.extend(0_u32.to_le_bytes());
        } else {
            bytes.push(0);
        }
        bytes
    };
    let descriptor = |domain| Descriptor {
        kind: PayloadKind::Storage,
        domain,
        counts: Counts { rows: 64, runs: 1, pages: 1, arrays: 1, array_pages: 1 },
        maxima: Maxima { key: 1, value: 1, header: 32 },
        dictionary: (0, 0),
        sections: [(0, 0); 4],
    };
    let place = |segment, slot, first, last, full| Place { segment, slot, first, last, full };
    let largest = (u64::from(u32::MAX) << 1) | 1;
    for ((first, last), bytes, expected, inline) in [
        ((64, 127), encoded(1, 0, None, None), place(0, 0, 0, 31, true), None),
        ((64, 127), encoded(1, 1, Some((0, 0)), None), place(0, 0, 0, 0, false), None),
        ((64, 127), encoded(1, 1, Some((31, 31)), None), place(0, 0, 31, 31, false), None),
        (
            (64, 127),
            encoded(1, largest, Some((5, 10)), None),
            place(0, u32::MAX, 5, 10, false),
            None,
        ),
        ((65, 94), encoded(1, 1, Some((1, 30)), None), place(0, 0, 1, 30, false), None),
        ((64, 127), encoded(1, 1, Some((5, 10)), Some(32)), place(0, 0, 5, 10, false), Some(32)),
        ((64, 127), encoded(2, 0, None, Some(31)), place(1, 0, 0, 31, true), Some(31)),
    ] {
        let domain = Domain { first, last };
        let header = super::Header::parse(&bytes, 0, &descriptor(domain)).unwrap();
        assert_eq!(&bytes[header.key()], b"a");
        let arrays = header.arrays(&bytes, domain);
        assert_eq!(arrays.iter().map(|array| array.place).collect::<Vec<_>>(), [expected]);
        assert_eq!(header.count(), usize::from(inline.is_some()));
        if let Some(block) = inline {
            assert_eq!(header.block(&bytes, 0), block);
        }
    }
    let beyond = ((u64::from(u32::MAX) + 1) << 1) | 1;
    for (domain, bytes, reason) in [
        ((64, 127), encoded(1, 1, Some((10, 5)), None), StoreError::MalformedPage),
        ((64, 127), encoded(1, 1, Some((0, 32)), None), StoreError::MalformedPage),
        ((64, 127), encoded(1, beyond, Some((0, 0)), None), StoreError::MalformedPage),
        ((65, 95), encoded(1, 0, None, None), StoreError::MalformedPage),
        ((64, 94), encoded(1, 0, None, None), StoreError::MalformedPage),
        ((65, 94), encoded(1, 1, Some((0, 30)), None), StoreError::MalformedPage),
        ((65, 94), encoded(1, 1, Some((1, 31)), None), StoreError::MalformedPage),
        ((64, 127), encoded(0, 0, None, None), StoreError::InvalidTag),
        ((64, 127), encoded(4, 0, None, None), StoreError::InvalidExtent),
        ((64, 127), encoded(1, 1, Some((5, 10)), Some(5)), StoreError::MalformedPage),
        ((64, 127), encoded(1, 1, Some((5, 10)), Some(2)), StoreError::MalformedPage),
    ] {
        let error = super::Header::parse(
            &bytes,
            0,
            &descriptor(Domain { first: domain.0, last: domain.1 }),
        )
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source);
        assert_eq!(discriminant(&error), discriminant(&reason));
    }
}

/// A selected inline value lends the original page until the position is dropped.
#[test]
fn positioned_inline_value_shares_the_walked_page() {
    let source = [
        storage(b"a", 1, Some(StorageBytes::hashed(b"first")), BUDGET).unwrap(),
        storage(b"b", 1, Some(StorageBytes::inline(b"")), BUDGET).unwrap(),
        storage(b"c", 1, None, BUDGET).unwrap(),
    ];
    let (file, descriptor, _) = written(&source, Domain { first: 1, last: 1 });
    let mut pages = open(&file, &descriptor);
    let mut decoding = Decoding::default();
    let at = pages.walk_from(&mut decoding, &Bound::Unbounded).unwrap().unwrap();
    let walked = pages.walk(&mut decoding, at, 1).unwrap();
    let super::Held::Page { page, range: _ } = &walked.loaded.held else {
        panic!("the first run is on a Runs page");
    };
    let weak = Arc::downgrade(page);
    let before = pages.reads.clone();
    let mut spare = Vec::new();
    let (position, bytes) = crate::tests::allocated_bytes(|| {
        pages.walked_position(&mut decoding, &walked, &mut spare).unwrap().unwrap()
    });
    assert_eq!(bytes, 0);
    let super::Held::Page { page: positioned, range: _ } = &position.bytes else {
        panic!("the value is shared");
    };
    assert!(Arc::ptr_eq(page, positioned));
    assert_eq!(pages.reads.unit_decodes, before.unit_decodes);
    assert_eq!(pages.reads.logical_decodes, before.logical_decodes + 1);
    let next = walked.next().unwrap();
    let key = walked.into_key();

    let empty = pages.walk(&mut decoding, next, 1).unwrap();
    let empty_value = pages.walked_position(&mut decoding, &empty, &mut spare).unwrap().unwrap();
    assert_eq!(empty_value.value(), StorageBytes::inline(b"".as_slice()));
    let deleted = pages.walk(&mut decoding, empty.next().unwrap(), 1).unwrap();
    assert!(pages.walked_position(&mut decoding, &deleted, &mut spare).unwrap().is_none());
    drop((empty, empty_value, deleted, pages));

    assert!(weak.strong_count() > 0);
    let ((first, again), bytes) = crate::tests::allocated_bytes(|| {
        assert_eq!(key.key(), b"a");
        let first = position.value();
        assert_eq!(first, StorageBytes::hashed(b"first".as_slice()));
        (first.bytes.as_ptr(), position.value().bytes.as_ptr())
    });
    assert_eq!(first, again);
    assert_eq!(bytes, 0);
    drop((key, position));
    assert_eq!(weak.strong_count(), 0);
}

/// The positioned fallback preserves append semantics, accounting and the owned long value.
#[test]
fn positioned_multi_page_value_matches_the_appending_read() {
    let data = Random(19).bytes(3 * PAGE + 17);
    let row = storage(b"a", 1, Some(StorageBytes::hashed(&data)), BUDGET).unwrap();
    let (file, descriptor, _) = written(&[row], Domain { first: 1, last: 1 });
    let select = |pages: &mut Pages<'_>| {
        let mut decoding = Decoding::default();
        let at = pages.walk_from(&mut decoding, &Bound::Unbounded).unwrap().unwrap();
        pages.walk(&mut decoding, at, 1).unwrap()
    };
    let mut decoding = Decoding::default();
    let mut positioned = open(&file, &descriptor);
    let mut appending = open(&file, &descriptor);
    let left = select(&mut positioned);
    let right = select(&mut appending);
    let mut spare = Vec::with_capacity(data.len());
    let spare_ptr = spare.as_ptr();
    let value = positioned.walked_position(&mut decoding, &left, &mut spare).unwrap().unwrap();
    assert_eq!(value.value(), StorageBytes::hashed(data.as_slice()));
    assert_eq!(value.value().bytes.as_ptr(), spare_ptr);
    let mut appended = Vec::from(b"before");
    assert_eq!(appending.walked_value(&mut decoding, &right, &mut appended).unwrap(), Some(true));
    assert_eq!(&appended[..6], b"before");
    assert_eq!(&appended[6..], value.value().bytes);
    let counts = |pages: &Pages<'_>| {
        let read = &pages.reads;
        (read.span_requests, read.requested_bytes, read.unit_decodes, read.logical_decodes)
    };
    assert_eq!(counts(&positioned), counts(&appending));
    let owned = value.into_value();
    assert_eq!(owned.bytes.as_ptr(), spare_ptr);
    assert_eq!(owned, StorageBytes::hashed(data));
}

/// A broken tag in the first page of a long value refuses before reading a later value page.
#[test]
fn positioned_multi_page_value_preserves_tag_failure_order() {
    let domain = Domain { first: 1, last: 1 };
    let data = Random(31).bytes(3 * PAGE + 17);
    let row = storage(b"a", 1, Some(StorageBytes::inline(&data)), BUDGET).unwrap();
    let (file, descriptor) = segment(&[row], domain);
    let pages = open(&file, &descriptor);
    let first_value =
        (0..pages.index().len()).find(|&page| pages.index().part(page) == Part::Values).unwrap();
    let (damaged, descriptor) = rewritten(&file, &descriptor, first_value, |page| page[0] = 3);
    let mut pages = open(&damaged, &descriptor);
    let mut decoding = Decoding::default();
    let at = pages.walk_from(&mut decoding, &Bound::Unbounded).unwrap().unwrap();
    let walked = pages.walk(&mut decoding, at, 1).unwrap();
    let before = pages.reads.clone();
    assert!(refused(
        pages.walked_position(&mut decoding, &walked, &mut Vec::new()),
        StoreError::InvalidTag
    ));
    assert_eq!(pages.reads.unit_decodes, before.unit_decodes + 1);
    assert_eq!(pages.reads.logical_decodes, before.logical_decodes);
}
