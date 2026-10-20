//! A kept segment's node file: the net journal of its generation's blocks. Each SDK prefixed key
//! the generation's trie updates changed has one record with its summed SDK count and branch-role
//! delta and, where the generation inserted the node, its bytes, in key order. Beneath the held
//! journals, the files of the ranges after the applied one answer node reads through an index in
//! memory; the close applies their branch deltas to `branches/1` once per range, and the files
//! leave with the range.

use core::cmp::Ordering;
use core::mem;
use core::num::NonZeroI64;
use std::collections::{BTreeSet, BinaryHeap};
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Seek, Write};
use std::os::unix::fs::{FileExt as _, MetadataExt as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use parity_scale_codec::{Compact, Decode as _, Encode as _};
use rpds::{RedBlackTreeMapSync, VectorSync};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use crate::StoreError;
use crate::file::{Descriptors, Opened};
use crate::nodes::branches;

/// The store's subdirectory holding the node files, each named by its generation's first block.
pub(crate) const DIRECTORY: &str = "nodes";

// The trailer holds the record count, CRC32C of the count followed by the body, and format
// identity. A record holds three SCALE Compact<u32> lengths (shared prefix, key suffix and
// node), two SCALE i32 deltas (SDK reference count and branch role), then the suffix and
// optional node bytes. The key includes the SDK hash, so indexing need not hash node bytes.
// The first four magic bytes exceed the maximum possible record count of an unversioned
// file, whose last eight bytes were the count and CRC32C.
const FORMAT: [u8; 8] = *b"SZNODE02";

/// The version [`FORMAT`] names.
const FORMAT_VERSION: u32 = 2;

/// The part of a node file's trailer marker every version shares, before its two version digits.
const MAGIC: &[u8] = b"SZNODE";
const TRAILER: usize = 16;
const TRAILER_OFFSET: u32 = 16;
const BUFFER: usize = 1 << 16;
const LENGTH_FIELDS: usize = 3;
/// Three compact u32 lengths of up to five bytes each, then two i32 counts.
const HEADER: usize = 23;

/// One generation's immutable node file. Publications pin its name, and each read
/// borrows a descriptor from the store's cache.
pub(crate) struct File {
    path: PathBuf,
    identity: H256,
    length: u64,
    readers: Arc<Descriptors>,
    /// The generation's first block, which names the file.
    first: u32,
}

impl File {
    fn new(path: PathBuf, first: u32, metadata: &fs::Metadata, readers: &Arc<Descriptors>) -> Self {
        // A failed, unpublished drain may retry the same generation with a different inode.
        let inode = (metadata.dev(), metadata.ino());
        let identity = BlakeTwo256::hash_of(&(b"node journal", first, inode));
        Self { path, identity, length: metadata.len(), readers: Arc::clone(readers), first }
    }

    /// `read` performs only I/O on this inode, keeping one slot until it returns.
    fn with<T>(
        &self,
        read: impl FnOnce(&fs::File) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let _permit_guard = self.readers.permit();
        let opened = self.readers.open(&self.identity, || self.path.clone(), self.length)?;
        match opened {
            Opened::Descriptor(input) => read(input.input()),
            Opened::Missing => Err(StoreError::Open(io::Error::from(io::ErrorKind::NotFound))),
            Opened::Length => Err(StoreError::MalformedRecord),
        }
    }
}

/// A file's records read in order, each key rebuilt from the key before it; the length and CRC32C
/// are checked after the last record.
#[clippy::has_significant_drop]
struct Records<R> {
    input: R,
    /// The body bytes read so far, and their CRC32C after the record count's bytes.
    at: u32,
    crc: u32,
    /// The body's length, the records left and the trailer's expected CRC32C.
    end: u32,
    left: u32,
    expected: u32,
    /// The current record's SDK prefixed key.
    key: Vec<u8>,
    /// The capacity of the input's buffer, or zero when it is not tracked.
    buffer: usize,
}

impl<R> Drop for Records<R> {
    fn drop(&mut self) {
        reader_released(self.buffer);
    }
}

/// Registers the reader buffer of `bytes` with the test accounting.
fn reader_registered(bytes: usize) {
    cfg_select! {
        test => tests::register_reader(bytes),
        _ => {
            let _ = bytes;
        }
    }
}

/// Releases the reader buffer of `bytes` from the test accounting.
fn reader_released(bytes: usize) {
    cfg_select! {
        test => tests::release_reader(bytes),
        _ => {
            let _ = bytes;
        }
    }
}

/// Registers the writer buffer of `bytes` with the test accounting.
fn writer_registered(bytes: usize) {
    cfg_select! {
        test => tests::register_writer(bytes),
        _ => {
            let _ = bytes;
        }
    }
}

/// Releases the writer buffer of `bytes` from the test accounting.
fn writer_released(bytes: usize) {
    cfg_select! {
        test => tests::release_writer(bytes),
        _ => {
            let _ = bytes;
        }
    }
}

/// Reports the size of an encoded file to the test accounting.
fn encoded(bytes: usize) {
    cfg_select! {
        test => crate::tests::journals::encoded(bytes),
        _ => {
            let _ = bytes;
        }
    }
}

/// Counts the payload bytes a read materializes.
fn payload_read(bytes: usize) {
    cfg_select! {
        test => tests::PAYLOAD_BYTES.with(|count| count.set(count.get() + bytes)),
        _ => {
            let _ = bytes;
        }
    }
}

/// Lets a test observe the buffer size before it is allocated.
fn before_allocation(bytes: u64) {
    cfg_select! {
        test => {
            if let Some(observe) = tests::BEFORE_ALLOCATION.take() {
                observe(bytes);
            }
        }
        _ => {
            let _ = bytes;
        }
    }
}

/// One key's net record in one generation: where its node bytes start in the file, if it has
/// any, its SDK count and its branch-role delta.
struct NodeRecord {
    node: Option<u32>,
    count: i32,
    branch: i32,
}

struct Input<'file> {
    file: &'file File,
    at: u64,
}

impl Read for Input<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read =
            self.file.with(|file| Ok(file.read_at(buf, self.at))).map_err(io::Error::other)??;
        self.at += u64::try_from(read).expect("a read count fits a u64");
        Ok(read)
    }
}

pub(crate) fn admit(directory: &Path, first: u32) -> Result<(), StoreError> {
    let path = path(directory, first);
    let opened = match crate::store::regular(&path, rustix::fs::OFlags::RDONLY) {
        Ok(opened) => opened,
        // reason: an entry that does not open as a file, a socket for one, is one of another type.
        Err(_) if fs::symlink_metadata(&path).is_ok_and(|metadata| !metadata.is_file()) => None,
        Err(error) => return Err(error),
    };
    let Some((file, _)) = opened else {
        return Err(StoreError::MistypedEntry { name: crate::store::named(&path) });
    };
    let _ = trailer(&file)?;
    Ok(())
}

fn trailer(file: &fs::File) -> Result<(u32, [u8; TRAILER]), StoreError> {
    let Ok(length) = u32::try_from(file.metadata().map_err(StoreError::Inspect)?.len()) else {
        return Err(StoreError::MalformedRecord);
    };
    let Some(body) = length.checked_sub(TRAILER_OFFSET) else { return Err(unsupported(None)) };
    let mut trailer = [0; TRAILER];
    file.read_exact_at(&mut trailer, u64::from(body)).map_err(StoreError::Read)?;
    if trailer.last_chunk() != Some(&FORMAT) {
        return Err(unsupported(trailer.last_chunk().copied().and_then(version)));
    }
    Ok((body, trailer))
}

/// The refusal of a node file whose trailer records `found`, or no version.
fn unsupported(found: Option<u32>) -> StoreError {
    StoreError::UnsupportedArtifactVersion {
        artifact: crate::error::VersionedArtifact::NodeFile,
        found,
        expected: FORMAT_VERSION,
    }
}

/// The version a node file's trailer `marker` records: its two digits after [`MAGIC`].
fn version(marker: [u8; FORMAT.len()]) -> Option<u32> {
    let digits = marker.as_slice().strip_prefix(MAGIC)?;
    if !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    core::str::from_utf8(digits).ok()?.parse().ok()
}

fn records(file: &File) -> Result<Records<BufReader<Input<'_>>>, StoreError> {
    let (body, trailer) = file.with(trailer)?;
    before_allocation(u64::try_from(BUFFER).expect("the buffer size fits a u64"));
    let input = BufReader::with_capacity(BUFFER, Input { file, at: 0 });
    let mut records = Records::new(input, u64::from(body), trailer)?;
    records.buffer = records.input.capacity();
    reader_registered(records.buffer);
    Ok(records)
}

impl<R: Read> Records<R> {
    /// The records of a body of `length` bytes read from `input`, followed by `trailer`.
    fn new(input: R, length: u64, trailer: [u8; TRAILER]) -> Result<Self, StoreError> {
        let [count0, count1, count2, count3, expected0, expected1, expected2, expected3, ..] =
            trailer;
        let count = [count0, count1, count2, count3];
        let Ok(end) = u32::try_from(length) else { return Err(StoreError::MalformedRecord) };
        Ok(Self {
            input,
            at: 0,
            crc: crc32c::crc32c(&count),
            end,
            left: u32::from_le_bytes(count),
            expected: u32::from_le_bytes([expected0, expected1, expected2, expected3]),
            key: Vec::new(),
            buffer: 0,
        })
    }

    /// Fills `bytes` from the body, refused past its end.
    fn take(&mut self, bytes: &mut [u8]) -> Result<(), StoreError> {
        let Ok(length) = u32::try_from(bytes.len()) else {
            return Err(StoreError::MalformedRecord);
        };
        let Some(at) = self.at.checked_add(length).filter(|at| *at <= self.end) else {
            return Err(StoreError::MalformedRecord);
        };
        self.at = at;
        self.input.read_exact(bytes).map_err(StoreError::Read)?;
        self.crc = crc32c::crc32c_append(self.crc, bytes);
        Ok(())
    }

    /// The next record's header and key, leaving its payload at the input's current position.
    fn record(&mut self) -> Result<Option<(NodeRecord, u32)>, StoreError> {
        if self.left == 0 {
            if self.at != self.end || self.crc != self.expected {
                return Err(StoreError::MalformedRecord);
            }
            return Ok(None);
        }
        self.left -= 1;
        let mut input = HeaderInput { records: self, error: None };
        let Ok(([Compact(shared), Compact(stored), Compact(length)], [count, branch])) =
            <([Compact<u32>; LENGTH_FIELDS], [i32; 2])>::decode(&mut input)
        else {
            return Err(input.error.unwrap_or(StoreError::MalformedRecord));
        };
        // reason: lengths beyond the body's rest are refused before any buffer grows to them.
        let rest = self.end - self.at;
        if stored > rest || length > rest - stored {
            return Err(StoreError::MalformedRecord);
        }
        let (Ok(shared), Ok(stored)) = (usize::try_from(shared), usize::try_from(stored)) else {
            return Err(StoreError::MalformedRecord);
        };
        if shared > self.key.len() {
            return Err(StoreError::MalformedRecord);
        }
        let mut key = mem::take(&mut self.key);
        key.truncate(shared);
        key.resize(shared + stored, 0);
        let tail = key.get_mut(shared..).expect("the key was resized past its shared prefix");
        let taken = self.take(tail);
        self.key = key;
        taken?;
        let at = self.at;
        Ok(Some((
            NodeRecord { node: if length > 0 { Some(at) } else { None }, count, branch },
            length,
        )))
    }

    /// The next record, its node bytes in `node` and its key in `self.key`; none after the last,
    /// once the body's length and CRC32C check.
    fn next(&mut self, node: &mut Vec<u8>) -> Result<Option<NodeRecord>, StoreError> {
        let Some((record, length)) = self.record()? else { return Ok(None) };
        let Ok(length) = usize::try_from(length) else { return Err(StoreError::MalformedRecord) };
        payload_read(length);
        node.resize(length, 0);
        self.take(node)?;
        Ok(Some(record))
    }
}

impl<R: BufRead> Records<R> {
    /// Reads an index record and consumes its payload through the input buffer, checking the
    /// same length and CRC32C without materializing node bytes.
    fn next_indexed(&mut self) -> Result<Option<(NodeRecord, u32)>, StoreError> {
        let Some((record, length)) = self.record()? else { return Ok(None) };
        let Ok(mut left) = usize::try_from(length) else { return Err(StoreError::MalformedRecord) };
        while left > 0 {
            let bytes = self.input.fill_buf().map_err(StoreError::Read)?;
            if bytes.is_empty() {
                return Err(StoreError::MalformedRecord);
            }
            let taken = left.min(bytes.len());
            let Some(chunk) = bytes.get(..taken) else { return Err(StoreError::MalformedRecord) };
            let Ok(advance) = u32::try_from(taken) else { return Err(StoreError::MalformedRecord) };
            self.crc = crc32c::crc32c_append(self.crc, chunk);
            self.input.consume(taken);
            self.at += advance;
            left -= taken;
        }
        Ok(Some((record, length)))
    }
}

/// Lets SCALE decode the header without bypassing the file bounds or erasing I/O failures.
struct HeaderInput<'records, R> {
    records: &'records mut Records<R>,
    error: Option<StoreError>,
}

impl<R: Read> parity_scale_codec::Input for HeaderInput<'_, R> {
    fn remaining_len(&mut self) -> Result<Option<usize>, parity_scale_codec::Error> {
        Ok(usize::try_from(self.records.end - self.records.at).ok())
    }

    fn read(&mut self, into: &mut [u8]) -> Result<(), parity_scale_codec::Error> {
        match self.records.take(into) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.error = Some(error);
                Err(parity_scale_codec::Error::from("node file header read failed"))
            }
        }
    }
}

/// A length as a `u32` file offset.
fn width(length: usize) -> Result<u32, StoreError> {
    let Ok(offset) = u32::try_from(length) else { return Err(StoreError::FileTooLarge) };
    Ok(offset)
}

/// Where a key's node lies, in which of its range's files and at what bytes, and its net SDK
/// count over the range's generations so far.
#[derive(Clone, Copy)]
struct NodeLocation {
    file: usize,
    at: u32,
    length: u32,
    count: i64,
}

impl NodeLocation {
    /// Where a record in the range's `file`, with its `node` bytes' start and length if it has
    /// any and its SDK `count`, leaves its key held at `held`: nowhere once the key's net count
    /// falls to zero. A positive count needs a node.
    fn after(
        held: Option<&Self>,
        file: usize,
        node: Option<(u32, u32)>,
        count: i32,
    ) -> Result<Option<Self>, StoreError> {
        let count = i64::from(count)
            + match held {
                Some(place) => place.count,
                None => 0,
            };
        if count <= 0 {
            return Ok(None);
        }
        match (node, held) {
            (Some((at, length)), _) => Ok(Some(Self { file, at, length, count })),
            (None, Some(held)) => {
                Ok(Some(Self { file: held.file, at: held.at, length: held.length, count }))
            }
            (None, None) => Err(StoreError::MalformedRecord),
        }
    }
}

/// Each key with a positive net count since the applied range, with where its node lies: those
/// the range's first read indexed from its files at once, in key order, and the changes of the
/// generations drained after that read, a key that left the index as `None`.
#[derive(Clone)]
struct RangeIndex {
    indexed: Arc<Indexed>,
    drained: RedBlackTreeMapSync<Box<[u8]>, Option<NodeLocation>>,
}

/// The keys a range's first read indexed, in key order: each one's bytes in one buffer, named by
/// their start and end in it, and its place.
struct Indexed {
    bytes: Vec<u8>,
    keys: Vec<(usize, usize, NodeLocation)>,
}

/// One key's net record in one generation: the key's span in the buffer, the generation's
/// ordinal, where its node lies and its SDK count.
struct IndexEntry {
    /// Where the key starts in the buffer.
    start: usize,
    /// Where the key ends in the buffer.
    end: usize,
    ordinal: usize,
    node: Option<(u32, u32)>,
    count: i32,
}

impl IndexEntry {
    /// The entry's key in `keys`, the buffer it spans.
    fn key<'keys>(&self, keys: &'keys [u8]) -> &'keys [u8] {
        span(keys, self.start, self.end)
    }
}

/// The bytes of `buffer` from `start` to `end`.
fn span(buffer: &[u8], start: usize, end: usize) -> &[u8] {
    buffer.get(start..end).expect("a key's bytes lie within the buffer")
}

impl RangeIndex {
    fn get(&self, key: &[u8]) -> Option<&NodeLocation> {
        match self.drained.get(key) {
            Some(place) => place.as_ref(),
            None => self.indexed(key),
        }
    }

    /// Where the sorted keys place `key`'s node, if they hold it.
    fn indexed(&self, key: &[u8]) -> Option<&NodeLocation> {
        let indexed = &*self.indexed;
        let at = indexed
            .keys
            .binary_search_by(|(start, end, _)| span(&indexed.bytes, *start, *end).cmp(key))
            .ok()?;
        let (_, _, place) = indexed.keys.get(at).expect("a found position is within the keys");
        Some(place)
    }

    /// Forgets `key`: a key the sorted keys hold is marked as left, any other leaves the
    /// drained changes.
    fn remove(&mut self, key: &[u8]) {
        if self.indexed(key).is_some() {
            self.drained.insert_mut(Box::from(key), None);
        } else {
            let _ = self.drained.remove_mut(key);
        }
    }

    /// The keys of `files`, oldest first: every record of every file in one sorted pass, each
    /// key's records then summed in file order as [`index`] sums them one generation at a time.
    fn index(files: &VectorSync<Arc<File>>) -> Result<Self, StoreError> {
        let mut keys = Vec::new();
        let mut records = Vec::new();
        for (ordinal, file) in files.iter().enumerate() {
            let mut parsed = self::records(file)?;
            while let Some((record, length)) = parsed.next_indexed()? {
                let start = keys.len();
                keys.extend_from_slice(&parsed.key);
                records.push(IndexEntry {
                    start,
                    end: keys.len(),
                    ordinal,
                    node: record.node.map(|at| (at, length)),
                    count: record.count,
                });
            }
        }
        // reason: a file holds one record per key, so the file's ordinal breaks every tie and
        // each key's records stay in the order of their files.
        records.sort_unstable_by(|left, right| {
            left.key(&keys).cmp(right.key(&keys)).then(left.ordinal.cmp(&right.ordinal))
        });
        let mut indexed = Vec::new();
        let mut kept = Vec::new();
        for group in records.chunk_by(|left, right| left.key(&keys) == right.key(&keys)) {
            let mut held = None;
            for entry in group {
                held = NodeLocation::after(held.as_ref(), entry.ordinal, entry.node, entry.count)?;
            }
            if let Some(place) = held {
                let start = kept.len();
                let first = group.first().expect("a chunk holds a record");
                kept.extend_from_slice(first.key(&keys));
                indexed.push((start, kept.len(), place));
            }
        }
        Ok(Self {
            indexed: Arc::new(Indexed { bytes: kept, keys: indexed }),
            drained: RedBlackTreeMapSync::new_sync(),
        })
    }
}

/// The node index of one unapplied file range: the generation files holding its nodes, oldest
/// first, and their keys, indexed at the range's first node read that succeeds. Every copy of
/// the range shares the index, which follows the same files.
#[derive(Clone, Default)]
#[expect(
    clippy::disallowed_types,
    reason = "the index is built at the range's first read and shared by every copy of the range"
)]
pub(crate) struct NodeRange {
    keys: Arc<OnceLock<RangeIndex>>,
    files: VectorSync<Arc<File>>,
}

impl NodeRange {
    /// The range's keys, indexed from its files at the first read. A refusal is not kept: the
    /// next read indexes the files again, where a refused file refuses it again.
    fn keys(&self) -> Result<&RangeIndex, StoreError> {
        if let Some(keys) = self.keys.get() {
            return Ok(keys);
        }
        let keys = RangeIndex::index(&self.files)?;
        Ok(self.keys.get_or_init(|| keys))
    }
}

/// The node indexes of the unapplied file ranges, by first block.
pub(crate) type NodeRanges = RedBlackTreeMapSync<u32, NodeRange>;

/// The path of the node file whose generation starts at `first`.
pub(crate) fn path(directory: &Path, first: u32) -> PathBuf {
    directory.join(DIRECTORY).join(format!("{first:0NAME_DIGITS$}"))
}

/// The digits of a node file's name, its generation's first block padded with zeros.
const NAME_DIGITS: usize = 10;

/// The prefix of the temporary name a node file is written under before it is named.
pub(crate) const TEMPORARY: &str = ".tmp";

/// The random characters that follow [`TEMPORARY`] in a writer's temporary name.
const TEMPORARY_RANDOM: usize = 6;

/// Whether `name` is a node writer's temporary name: [`TEMPORARY`] and its random characters.
pub(crate) fn temporary(name: &std::ffi::OsStr) -> bool {
    name.to_str().and_then(|name| name.strip_prefix(TEMPORARY)).is_some_and(|random| {
        random.len() == TEMPORARY_RANDOM && random.bytes().all(|byte| byte.is_ascii_alphanumeric())
    })
}

/// The first block of the generation that `name` names, where it is a node file's exact name.
pub(crate) fn generation(name: &str) -> Option<u32> {
    if name.len() == NAME_DIGITS && name.bytes().all(|byte| byte.is_ascii_digit()) {
        name.parse().ok()
    } else {
        None
    }
}

struct JournalMergeEntry<R> {
    cursor: crate::changes::journal::JournalCursor<R>,
    ordinal: usize,
}

impl<R: Read + Seek> JournalMergeEntry<R> {
    fn key(&self) -> &[u8] {
        self.cursor.current().expect("a queued journal has a current record").key()
    }
}

impl<R: Read + Seek> PartialEq for JournalMergeEntry<R> {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key() && self.ordinal == other.ordinal
    }
}
impl<R: Read + Seek> Eq for JournalMergeEntry<R> {}
impl<R: Read + Seek> PartialOrd for JournalMergeEntry<R> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl<R: Read + Seek> Ord for JournalMergeEntry<R> {
    fn cmp(&self, other: &Self) -> Ordering {
        other.key().cmp(self.key()).then_with(|| other.ordinal.cmp(&self.ordinal))
    }
}

fn merged<R: Read + Seek>(
    journals: impl IntoIterator<Item = Result<crate::changes::journal::JournalCursor<R>, StoreError>>,
    mut emit: impl FnMut(&[u8], i32, i32, Option<&[u8]>) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let mut heap = BinaryHeap::new();
    for (ordinal, cursor) in journals.into_iter().enumerate() {
        let cursor = cursor?;
        if cursor.current().is_some() {
            heap.push(JournalMergeEntry { cursor, ordinal });
        }
    }
    let mut key = Vec::new();
    let mut node = Vec::new();
    let mut has_node = false;
    let (mut count, mut branch) = (0_i64, 0_i64);
    let mut present = false;
    while let Some(mut run) = heap.pop() {
        let row = run.cursor.current().expect("a queued journal has a current record");
        if present && key.as_slice() != row.key() {
            finish(
                &mut emit,
                &key,
                count,
                branch,
                if has_node { Some(node.as_slice()) } else { None },
            )?;
            present = false;
        }
        if !present {
            key.clear();
            key.extend_from_slice(row.key());
            node.clear();
            has_node = false;
            count = 0;
            branch = 0;
            present = true;
        }
        count += i64::from(row.count());
        branch += i64::from(row.branch());
        if !has_node && let Some(bytes) = row.node() {
            node.extend_from_slice(bytes);
            has_node = true;
        }
        run.cursor.advance()?;
        if run.cursor.current().is_some() {
            heap.push(run);
        }
    }
    if present {
        finish(
            &mut emit,
            &key,
            count,
            branch,
            if has_node { Some(node.as_slice()) } else { None },
        )?;
    }
    Ok(())
}

/// Hands one merged key to `emit` with its counts narrowed, unless both are zero.
fn finish(
    emit: &mut impl FnMut(&[u8], i32, i32, Option<&[u8]>) -> Result<(), StoreError>,
    key: &[u8],
    count: i64,
    branch: i64,
    node: Option<&[u8]>,
) -> Result<(), StoreError> {
    let (count, branch) = (narrow(count)?, narrow(branch)?);
    if count != 0_i32 || branch != 0_i32 {
        emit(key, count, branch, node.filter(|_| count > 0_i32 || branch > 0_i32))?;
    }
    Ok(())
}

fn narrow(sum: i64) -> Result<i32, StoreError> {
    let Ok(narrow) = i32::try_from(sum) else { return Err(StoreError::CountOverflow) };
    Ok(narrow)
}

struct NodeWriter<W> {
    output: W,
    at: u32,
    crc: u32,
    records: u32,
    previous: Vec<u8>,
}

impl<W: Write> NodeWriter<W> {
    fn bytes(&mut self, bytes: &[u8]) -> Result<(), StoreError> {
        let length = width(bytes.len())?;
        let Some(end) = self.at.checked_add(length).filter(|end| *end <= u32::MAX - TRAILER_OFFSET)
        else {
            return Err(StoreError::FileTooLarge);
        };
        self.output.write_all(bytes).map_err(StoreError::Write)?;
        self.crc = crc32c::crc32c_append(self.crc, bytes);
        self.at = end;
        Ok(())
    }

    fn record(
        &mut self,
        key: &[u8],
        count: i32,
        branch: i32,
        node: Option<&[u8]>,
    ) -> Result<(), StoreError> {
        // reason: the shorter of the two keys bounds the shared prefix.
        let shared =
            self.previous.iter().zip(key).take_while(|(before, byte)| before == byte).count();
        let length = match node {
            Some(node) => width(node.len())?,
            None => 0,
        };
        let lengths =
            [Compact(width(shared)?), Compact(width(key.len() - shared)?), Compact(length)];
        let mut header = io::Cursor::new([0; HEADER]);
        (lengths, [count, branch]).encode_to(&mut header);
        let used = usize::try_from(header.position()).expect("the header is stack-sized");
        self.bytes(header.get_ref().get(..used).expect("the used bytes lie within the header"))?;
        self.bytes(key.get(shared..).expect("the shared prefix lies within the key"))?;
        if let Some(node) = node {
            self.bytes(node)?;
        }
        self.previous.clear();
        self.previous.extend_from_slice(key);
        self.records += 1;
        Ok(())
    }

    fn finish(mut self) -> Result<(W, u32), StoreError> {
        let count = self.records.to_le_bytes();
        let at = usize::try_from(self.at).expect("a u32 offset fits a usize");
        let crc = crc32c::crc32c_combine(crc32c::crc32c(&count), self.crc, at);
        self.output.write_all(&count).map_err(StoreError::Write)?;
        self.output.write_all(&crc.to_le_bytes()).map_err(StoreError::Write)?;
        self.output.write_all(&FORMAT).map_err(StoreError::Write)?;
        let length = self.at + TRAILER_OFFSET;
        encoded(at + TRAILER);
        Ok((self.output, length))
    }
}

/// Streams the net journal and its trailer to `output`, retaining one preceding key.
fn encode<R: Read + Seek, W: Write>(
    journals: impl IntoIterator<Item = Result<crate::changes::journal::JournalCursor<R>, StoreError>>,
    output: W,
) -> Result<(W, u32), StoreError> {
    let mut writer = NodeWriter { output, at: 0, crc: 0, records: 0, previous: Vec::new() };
    merged(journals, |key, count, branch, node| writer.record(key, count, branch, node))?;
    writer.finish()
}

/// Writes the generation's ordered journal records through one fixed buffer under a temporary
/// name, synchronizes the file and names it. The caller synchronizes the node directory before
/// recording it. A temporary name a crash keeps is deleted by the next open.
pub(crate) fn write<R: Read + Seek>(
    directory: &Path,
    readers: &Arc<Descriptors>,
    writes: &crate::metrics::Writes,
    first: u32,
    journals: impl IntoIterator<Item = Result<crate::changes::journal::JournalCursor<R>, StoreError>>,
) -> Result<Arc<File>, StoreError> {
    let (output, temporary) = tempfile::Builder::new()
        .prefix(TEMPORARY)
        .rand_bytes(TEMPORARY_RANDOM)
        .tempfile_in(directory.join(DIRECTORY))
        .map_err(StoreError::Create)?
        .into_parts();
    let output = io::BufWriter::with_capacity(BUFFER, output);
    let capacity = output.capacity();
    writer_registered(capacity);
    let written = encode(journals, output);
    writer_released(capacity);
    let (buffered, length) = written?;
    let file = buffered.into_inner().map_err(|error| StoreError::Write(error.into_error()))?;
    let metadata = file.metadata().map_err(StoreError::Inspect)?;
    crate::sync::file(writes.sync, &file, &temporary);
    writes.node_bytes.inc_by(u64::from(length));
    writes.node_syncs.inc();
    let named = path(directory, first);
    temporary.persist(&named).map_err(|error| StoreError::Rename(error.error))?;
    Ok(Arc::new(File::new(named, first, &metadata, readers)))
}

/// Synchronizes the node directory's names, counted as a directory synchronization.
pub(crate) fn synced(directory: &Path, writes: &crate::metrics::Writes) {
    crate::close::synced(&directory.join(DIRECTORY), writes);
}

/// Adds the generation `file` to its range in `nodes`: to the
/// range's index where it is built, else to the files its first read indexes.
#[expect(
    clippy::disallowed_types,
    reason = "the range's index cell is rebuilt here with the new file's keys"
)]
pub(crate) fn extend(
    nodes: &mut NodeRanges,
    file: Arc<File>,
    blocks_per_file: u32,
) -> Result<(), StoreError> {
    let first = file.first / blocks_per_file * blocks_per_file;
    let range = match nodes.get(&first) {
        Some(range) => range.clone(),
        None => NodeRange::default(),
    };
    let keys = match range.keys.get() {
        Some(keys) => {
            let mut keys = keys.clone();
            let records = records(&file)?;
            index(&mut keys, range.files.len(), records)?;
            OnceLock::from(keys)
        }
        None => OnceLock::new(),
    };
    let mut files = range.files;
    files.push_back_mut(file);
    nodes.insert_mut(first, NodeRange { keys: Arc::new(keys), files });
    Ok(())
}

/// Indexes the generation `file` through its records. A key's count is
/// its net SDK count since the applied range, clamped at zero, where it leaves the index: a
/// removal of a key the index does not hold is a node the applied state holds. The clamp only
/// ever keeps a key whose true count is lower, and a node read checks the node's hash, so the
/// index holds every node the generations inserted that is still live.
fn index<R: BufRead>(
    keys: &mut RangeIndex,
    file: usize,
    mut records: Records<R>,
) -> Result<(), StoreError> {
    while let Some((record, length)) = records.next_indexed()? {
        let key = records.key.as_slice();
        let held = keys.get(key);
        let present = held.is_some();
        match NodeLocation::after(held, file, record.node.map(|at| (at, length)), record.count)? {
            Some(place) => keys.drained.insert_mut(Box::from(key), Some(place)),
            None if present => keys.remove(key),
            None => {}
        }
    }
    Ok(())
}

/// Opens the node files of `generations`, the recorded generations drained after the applied
/// range, which admission found and checked. The ranges index them at their first node read. It
/// deletes every other name in the node directory, each of which admission found disposable:
/// those of applied ranges, those of drains that never recorded and writers' temporaries. A
/// drain names its node file before it records, so every drained generation has one. A name a
/// crash keeps is deleted again by the next open.
pub(crate) fn load(
    directory: &Path,
    readers: &Arc<Descriptors>,
    generations: &BTreeSet<u32>,
    blocks_per_file: u32,
) -> Result<NodeRanges, StoreError> {
    let held = directory.join(DIRECTORY);
    let entries = fs::read_dir(&held).map_err(StoreError::Inspect)?;
    for entry in entries {
        let entry = entry.map_err(StoreError::Inspect)?;
        let generation = entry.file_name().to_str().and_then(generation);
        if !generation.is_some_and(|first| generations.contains(&first)) {
            fs::remove_file(entry.path()).map_err(StoreError::Remove)?;
        }
    }
    let mut nodes = NodeRanges::new_sync();
    for &first in generations {
        let named = path(directory, first);
        let metadata = fs::metadata(&named).map_err(StoreError::Open)?;
        let file = File::new(named, first, &metadata, readers);
        let _ = file.with(trailer)?;
        let start = first / blocks_per_file * blocks_per_file;
        let mut range = match nodes.get(&start) {
            Some(range) => range.clone(),
            None => NodeRange::default(),
        };
        range.files.push_back_mut(Arc::new(file));
        nodes.insert_mut(start, range);
    }
    Ok(nodes)
}

/// The node at SDK prefixed `key` that a generation after the applied range inserted, newest
/// range first, checked against the hash the key ends with.
pub(crate) fn node(nodes: &NodeRanges, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
    for (_, range) in nodes.iter().rev() {
        let Some(place) = range.keys()?.get(key) else { continue };
        let Ok(length) = usize::try_from(place.length) else {
            return Err(StoreError::MalformedRecord);
        };
        let mut node = vec![0; length];
        let file = range.files.get(place.file).expect("a place names one of its range's files");
        file.with(|input| {
            input.read_exact_at(&mut node, u64::from(place.at)).map_err(StoreError::Read)
        })?;
        let hashed = key.len().checked_sub(H256::len_bytes()).and_then(|start| key.get(start..));
        if hashed != Some(BlakeTwo256::hash(&node).as_bytes()) {
            return Err(StoreError::MalformedRecord);
        }
        return Ok(Some(node));
    }
    Ok(None)
}

/// One file's records read in order through a buffer, its CRC32C checked when it ends.
struct NodeCursor<'file> {
    records: Records<BufReader<Input<'file>>>,
    node: Vec<u8>,
    branch: i32,
    ordinal: usize,
}

impl NodeCursor<'_> {
    fn advance(mut self) -> Result<Option<Self>, StoreError> {
        let Some(record) = self.records.next(&mut self.node)? else { return Ok(None) };
        self.branch = record.branch;
        Ok(Some(self))
    }
}

impl PartialEq for NodeCursor<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for NodeCursor<'_> {}
impl PartialOrd for NodeCursor<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for NodeCursor<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        other.records.key.cmp(&self.records.key).then_with(|| other.ordinal.cmp(&self.ordinal))
    }
}

/// Applies the branch-role deltas of `range`'s node files to `table` in key order: each key's net
/// delta over the range once, with node bytes a file holds for it, as `changes::drain` applies a
/// generation's. Each file is read once, in order, and checked against its trailer.
pub(crate) fn apply(
    range: &NodeRange,
    table: &mut redb::Table<'_, &'static [u8], (i32, &'static [u8])>,
) -> Result<(), StoreError> {
    let mut heap = BinaryHeap::new();
    for (ordinal, file) in range.files.iter().enumerate() {
        let mut records = records(file)?;
        let mut node = Vec::new();
        if let Some(record) = records.next(&mut node)? {
            heap.push(NodeCursor { records, node, branch: record.branch, ordinal });
        }
    }
    let mut key = Vec::new();
    let mut node = Vec::new();
    while let Some(first) = heap.pop() {
        key.clear();
        key.extend_from_slice(&first.records.key);
        node.clear();
        let mut delta = 0_i64;
        let mut next = Some(first);
        while let Some(mut run) = next {
            delta += i64::from(run.branch);
            if node.is_empty() && !run.node.is_empty() {
                mem::swap(&mut node, &mut run.node);
            }
            let step = run.advance()?;
            if let Some(advanced) = step {
                heap.push(advanced);
            }
            next = match heap.peek() {
                Some(top) if top.records.key == key => heap.pop(),
                _ => None,
            };
        }
        let Some(delta) = NonZeroI64::new(delta) else { continue };
        if node.is_empty() {
            branches::apply(
                table,
                &key,
                &branches::Delta::Negative { count: delta.unsigned_abs(), node: None },
            )?;
        } else {
            branches::apply(table, &key, &branches::Delta::node(delta, &node))?;
        }
    }
    Ok(())
}

/// A journal of a recorded range and the pins that can still read it.
struct RetiredFile {
    identity: H256,
    first: u32,
    #[expect(
        clippy::disallowed_types,
        reason = "the retirement queue observes the last publication pin without extending its life"
    )]
    pin: std::sync::Weak<File>,
}

impl RetiredFile {
    fn from_pin(file: &Arc<File>) -> Self {
        Self { identity: file.identity, first: file.first, pin: Arc::downgrade(file) }
    }

    fn unlink(&self, directory: &Path, readers: &Descriptors) -> Result<(), StoreError> {
        if let Err(error) = fs::remove_file(path(directory, self.first))
            && error.kind() != io::ErrorKind::NotFound
        {
            return Err(StoreError::Remove(error));
        }
        readers.remove(&self.identity);
        Ok(())
    }
}

/// Journal names to unlink after their last publication pins leave.
#[derive(Default)]
pub(crate) struct Retired(Vec<RetiredFile>);

impl Retired {
    /// Queues the journals of a range after its close records and installs the applied range.
    pub(crate) fn queue(&mut self, range: &NodeRange) {
        self.0.extend(range.files.iter().map(RetiredFile::from_pin));
    }
}

/// Unlinks retired journals whose last publication pin has left, keeping the rest for the
/// next pass. Recovery independently removes lingering names of applied ranges.
pub(crate) fn reap(
    directory: &Path,
    readers: &Descriptors,
    queue: &parking_lot::Mutex<Retired>,
) -> Result<(), StoreError> {
    let mut retired = mem::take(&mut queue.lock().0).into_iter();
    let mut pinned = Vec::new();
    for file in &mut retired {
        // Once the pin is gone, no publication can clone it and this queue never upgrades it.
        if file.pin.strong_count() != 0 {
            pinned.push(file);
            continue;
        }
        if let Err(error) = file.unlink(directory, readers) {
            pinned.push(file);
            pinned.extend(retired);
            queue.lock().0.extend(pinned);
            return Err(error);
        }
    }
    if !pinned.is_empty() {
        queue.lock().0.extend(pinned);
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
