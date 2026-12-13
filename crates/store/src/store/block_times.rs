//! The forward chain's slots. Only successors of the imported state have records.
//! The transaction recording the head also records the checksum through that head.

use core::ops::RangeInclusive;
use std::fs::File;
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use redb::{ReadTransaction, ReadableTable, WriteTransaction};
use rustix::fs::OFlags;
use shukuzo_core::block::Header;
use sp_consensus_aura::sr25519::AuthoritySignature;
use sp_consensus_babe::digests::CompatibleDigestItem as _;
use sp_runtime::DigestItem;

use crate::code::declared::{self, Duration, Held};
use crate::finality::{Finalized, HeaderWalk};
use crate::store::{self, Db, ReadView};
use crate::{Store, StoreError};

pub(crate) const FILE: &str = "block-times";
pub(crate) const CRC: u8 = 16;
const BYTES: usize = size_of::<u64>();
const WIDTH: u64 = 8;
const BATCH: usize = 1024;
const PAGE: usize = 65536;

fn slot(header: &Header) -> Result<u64, StoreError> {
    let found = header
        .digest
        .logs()
        .iter()
        .filter_map(|item| match item {
            DigestItem::PreRuntime(sp_consensus_aura::AURA_ENGINE_ID, _) => {
                <DigestItem as sp_consensus_aura::digests::CompatibleDigestItem<
                    AuthoritySignature,
                >>::as_aura_pre_digest(item)
            }
            DigestItem::PreRuntime(sp_consensus_babe::BABE_ENGINE_ID, _) => {
                item.as_babe_pre_digest().map(|digest| digest.slot())
            }
            DigestItem::PreRuntime(_, _)
            | DigestItem::Consensus(_, _)
            | DigestItem::Seal(_, _)
            | DigestItem::Other(_)
            | DigestItem::RuntimeEnvironmentUpdated => None,
        })
        .next();
    found.map(u64::from).ok_or(StoreError::MissingSlot { block: header.number })
}

fn first<R: ReadableTable<u8, u32>>(rows: &R) -> Result<u32, StoreError> {
    store::metadata(rows, store::HISTORY_HEAD)?.checked_add(1).ok_or(StoreError::InvalidRange)
}

pub(crate) struct Slots {
    file: Arc<File>,
    path: PathBuf,
}

/// Creates the empty column before the chain database gets its published name.
pub(crate) fn create(directory: &Path) -> Result<(), StoreError> {
    let path = directory.join(FILE);
    if store::regular(&path, OFlags::WRONLY | OFlags::CREATE)?.is_none() {
        return Err(StoreError::MistypedEntry { name: store::named(&path) });
    }
    Ok(())
}

impl Slots {
    pub(crate) fn open(
        directory: &Path,
        db: &Db,
        read: &ReadTransaction,
        writes: &crate::metrics::Writes,
    ) -> Result<Self, StoreError> {
        let path = directory.join(FILE);
        let rows = read.open_table(store::METADATA)?;
        let upgrading = store::metadata(&rows, 0)? < crate::format::STORE;
        let head = store::resume(read)?.committed;
        let writer = matches!(db, Db::Writer(_));
        let access = match (writer, upgrading) {
            (true, true) => OFlags::RDWR | OFlags::CREATE,
            (true, false) => OFlags::RDWR,
            (false, _) => OFlags::RDONLY,
        };
        let Some((file, state)) = store::regular(&path, access)? else {
            return Err(StoreError::MistypedEntry { name: store::named(&path) });
        };
        if writer && upgrading {
            crate::close::synced(directory, writes);
        }
        let slots = Self { file: Arc::new(file), path };
        let (bytes, crc) = match head {
            Some(head) if !upgrading => {
                let count = (u64::from(head.number()) + 1)
                    .checked_sub(u64::from(first(&rows)?))
                    .ok_or(StoreError::RecordMismatch)?;
                (count * WIDTH, store::metadata(&rows, CRC)?)
            }
            Some(_) | None => (0, 0),
        };
        slots.verify(bytes, crc)?;
        if writer && state.len() > bytes {
            slots.file.set_len(bytes).map_err(StoreError::Write)?;
        }
        Ok(slots)
    }

    pub(crate) fn append(
        &self,
        write: &WriteTransaction,
        blocks: &[&Finalized],
        writes: &crate::metrics::Writes,
    ) -> Result<(), StoreError> {
        let mut rows = write.open_table(store::METADATA)?;
        let from = first(&rows)?;
        let mut crc = store::metadata(&rows, CRC)?;
        for block in blocks {
            let header = block.header();
            let bytes = slot(header)?.to_le_bytes();
            let offset = u64::from(header.number - from) * WIDTH;
            self.file.write_all_at(&bytes, offset).map_err(StoreError::Write)?;
            writes.slot_bytes.inc_by(WIDTH);
            crc = crc32c::crc32c_append(crc, &bytes);
        }
        let _ = rows.insert(CRC, crc)?;
        Ok(())
    }

    pub(crate) fn sync(&self, writes: &crate::metrics::Writes) {
        crate::sync::data(writes.effects, &self.file, &self.path);
        writes.slot_syncs.inc();
    }

    fn verify(&self, bytes: u64, expected: u32) -> Result<(), StoreError> {
        let mut buffer = vec![0; PAGE];
        let mut crc = 0;
        let mut at = 0;
        // Bound: each page advances to the committed byte count.
        while at < bytes {
            let left =
                usize::try_from((bytes - at).min(u64::try_from(PAGE).expect("a page fits u64")))
                    .expect("one page fits usize");
            buffer.truncate(left);
            self.file.read_exact_at(&mut buffer, at).map_err(StoreError::Read)?;
            crc = crc32c::crc32c_append(crc, &buffer);
            at += u64::try_from(buffer.len()).expect("a page fits u64");
        }
        if crc != expected {
            return Err(StoreError::RecordMismatch);
        }
        Ok(())
    }
}

pub(crate) fn upgrade(store: &Store, write: &WriteTransaction) -> Result<(), StoreError> {
    let mut rows = write.open_table(store::METADATA)?;
    let _ = rows.remove(17)?;
    let current = store.core.published.load();
    let Some(head) = current.published.committed else {
        let _ = rows.remove(CRC)?;
        return Ok(());
    };
    let from = first(&rows)?;
    let mut headers = HeaderWalk::new(
        &store.chain().genesis_hash(),
        &current.published.catalogue,
        current.blocks()?,
        Some(head.number()),
        None,
        None,
    );
    let slots = &store.core.slots;
    let mut page = Vec::with_capacity(PAGE);
    let mut crc = 0;
    let mut at = 0;
    for block in from..=head.number() {
        let row = headers
            .row(block, &mut shukuzo_core::memory::Charge::default(), None)?
            .ok_or(StoreError::MissingHeader { block })?;
        page.extend_from_slice(&slot(&row.header)?.to_le_bytes());
        if page.len() == PAGE || block == head.number() {
            slots.file.write_all_at(&page, at).map_err(StoreError::Write)?;
            crc = crc32c::crc32c_append(crc, &page);
            let bytes = u64::try_from(page.len()).expect("a page fits u64");
            store.core.writes.slot_bytes.inc_by(bytes);
            at += bytes;
            page.clear();
        }
    }
    slots.sync(&store.core.writes);
    let _ = rows.insert(CRC, crc)?;
    Ok(())
}

/// The slot file and the executing code runs through a single publication's finalized head.
#[derive(Debug)]
pub struct Clock {
    file: Arc<File>,
    from: u32,
    head: u32,
    runs: Vec<Run>,
}

#[derive(Debug)]
struct Run {
    blocks: RangeInclusive<u32>,
    code: Option<(sp_core::H256, Duration)>,
}

const _: () = assert!(size_of::<Run>() == 72, "a clock run occupies 72 bytes");

impl Run {
    fn duration(&self, block: u32) -> Result<u64, StoreError> {
        let Some((hash, duration)) = self.code else {
            return Err(StoreError::MissingCode { block });
        };
        let conflict = match duration {
            Duration::Declared(value) => return Ok(value),
            Duration::None => None,
            Duration::Differ { aura, babe } => Some(Box::new((aura, babe))),
        };
        Err(StoreError::MissingDuration { block, hash, conflict })
    }
}

impl Clock {
    pub(crate) fn capture(view: &ReadView) -> Result<Self, StoreError> {
        let current = view.committed();
        let store = view.store();
        let from = first(current.metadata()?)?;
        let (head, _) = view.head().ok_or(StoreError::MissingHead)?;
        let mut runs = Vec::new();
        if from <= head {
            let selected = current.read.open_table(declared::DECLARATIONS)?;
            let table = current.read.open_table(crate::runtime::DURATIONS)?;
            let mut low = from;
            let mut code = None;
            for selection in declared::selections(&selected)? {
                let (state, held) = selection?;
                if state >= head {
                    break;
                }
                if low <= state {
                    runs.push(Run { blocks: low..=state, code });
                }
                low = from.max(state + 1);
                let hash = match held {
                    Held::Typed { declared, retained: _ } => {
                        Some(declared.ok_or(StoreError::MissingRecord)?.1)
                    }
                    Held::Untyped(hash) => hash,
                };
                code = if let Some(hash) = hash {
                    let row = table
                        .get(hash)?
                        .ok_or(StoreError::UnknownCode { hash: sp_core::H256(hash) })?;
                    let duration = shukuzo_core::scale::decode_all(row.value())?;
                    Some((sp_core::H256(hash), duration))
                } else {
                    None
                };
            }
            runs.push(Run { blocks: low..=head, code });
        }
        Ok(Self { file: Arc::clone(&store.core.slots.file), from, head, runs })
    }

    /// The blocks with a slot in this publication.
    pub fn blocks(&self) -> RangeInclusive<u32> {
        self.from..=self.head
    }

    /// Refuses the first block whose executing code gives no unique duration.
    pub fn require(&self, blocks: &RangeInclusive<u32>) -> Result<(), StoreError> {
        let mut start = (*blocks.start()).max(1);
        if start > *blocks.end() {
            return Ok(());
        }
        if start < self.from {
            return Err(StoreError::MissingCode { block: start });
        }
        let at = self.runs.partition_point(|run| *run.blocks.end() < start);
        for run in self.runs.iter().skip(at) {
            if run.code.is_none() {
                return Err(StoreError::MissingTimeCode {
                    first: start,
                    last: (*run.blocks.end()).min(*blocks.end()),
                });
            }
            let _ = run.duration(start)?;
            if *run.blocks.end() >= *blocks.end() {
                return Ok(());
            }
            start = *run.blocks.end() + 1;
        }
        Err(StoreError::MissingCode { block: start })
    }

    /// The slot start in milliseconds of a non-genesis block.
    pub fn at(&self, block: u32) -> Result<i64, StoreError> {
        let mut bytes = [0; BYTES];
        self.read(block, &mut bytes)?;
        let at = self.runs.partition_point(|item| *item.blocks.end() < block);
        let run = self.runs.get(at).ok_or(StoreError::MissingCode { block })?;
        start(bytes, run.duration(block)?)
    }

    /// The first block in `blocks` satisfying a monotone test of its slot start, or the
    /// successor of the last block if none satisfies it.
    pub fn first<F: Fn(i64) -> bool>(
        &self,
        blocks: RangeInclusive<u32>,
        test: F,
    ) -> Result<u32, StoreError> {
        // Slots increase within a run. Only a shorter duration can invert their products.
        let at = self.runs.partition_point(|run| *run.blocks.end() < *blocks.start());
        let mut previous = None;
        for run in self.runs.iter().skip(at) {
            let first = *run.blocks.start();
            if first > *blocks.end() {
                break;
            }
            let duration = run.duration(first.max(*blocks.start()))?;
            if previous.is_some_and(|before| duration < before)
                && self.at(first - 1)? > self.at(first)?
            {
                return Err(StoreError::TimeInversion { block: first });
            }
            previous = Some(duration);
        }
        let mut lower = *blocks.start();
        let mut upper = blocks.end().checked_add(1).ok_or(StoreError::InvalidRange)?;
        // Bound: each probe halves the remaining block range.
        while lower < upper {
            let middle = lower.midpoint(upper);
            if test(self.at(middle)?) {
                upper = middle;
            } else {
                lower = middle + 1;
            }
        }
        Ok(lower)
    }

    /// Appends the time of each block in input order, sharing a read across adjacent rows.
    /// Genesis is the only block without a time.
    pub fn gather<F: FnMut(Option<i64>)>(
        &self,
        mut blocks: &[u32],
        mut append: F,
    ) -> Result<(), StoreError> {
        let mut page = [0; BATCH * BYTES];
        let capacity = u32::try_from(BATCH).expect("1024 slots fit u32");
        // Bound: each batch consumes at least one input block.
        while let Some((&first, tail)) = blocks.split_first() {
            if first == 0 {
                append(None);
                blocks = tail;
                continue;
            }
            let mut low = first;
            let mut high = first;
            let mut count = 1;
            for &block in tail {
                let adjacent = (low.saturating_sub(1)..=high.saturating_add(1)).contains(&block);
                if !self.blocks().contains(&block)
                    || !adjacent
                    || high.max(block) - low.min(block) >= capacity
                {
                    break;
                }
                low = low.min(block);
                high = high.max(block);
                count += 1;
            }
            let length = usize::try_from(high - low + 1).expect("at most 1024 slots") * BYTES;
            let bytes = page.get_mut(..length).expect("the batch fits one page");
            self.read(low, bytes)?;
            let (slots, _) = bytes.as_chunks::<BYTES>();
            let (batch, rest) =
                blocks.split_at_checked(count).expect("the gathered prefix came from these blocks");
            let mut at = self.runs.partition_point(|run| *run.blocks.end() < low);
            let mut run = self.runs.get(at).ok_or(StoreError::MissingCode { block: low })?;
            let mut duration = run.duration(low)?;
            for &block in batch {
                if !run.blocks.contains(&block) {
                    at = self.runs.partition_point(|item| *item.blocks.end() < block);
                    run = self.runs.get(at).ok_or(StoreError::MissingCode { block })?;
                    duration = run.duration(block)?;
                }
                let index = usize::try_from(block - low).expect("at most 1024 slots");
                append(Some(start(
                    *slots.get(index).expect("the selected page covers the batch"),
                    duration,
                )?));
            }
            blocks = rest;
        }
        Ok(())
    }

    fn read(&self, block: u32, bytes: &mut [u8]) -> Result<(), StoreError> {
        if !self.blocks().contains(&block) {
            return Err(StoreError::MissingCode { block });
        }
        self.file
            .read_exact_at(bytes, u64::from(block - self.from) * WIDTH)
            .map_err(StoreError::Read)
    }
}

fn start(bytes: [u8; BYTES], duration: u64) -> Result<i64, StoreError> {
    u64::from_le_bytes(bytes)
        .checked_mul(duration)
        .and_then(|millis| i64::try_from(millis).ok())
        .ok_or(StoreError::TimeOverflow)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_products_fit_exactly_in_signed_milliseconds() {
        let max = u64::try_from(i64::MAX).unwrap();
        assert_eq!(start(0_u64.to_le_bytes(), u64::MAX).unwrap(), 0);
        assert_eq!(start(max.to_le_bytes(), 1).unwrap(), i64::MAX);
        for (slot, duration) in [(max + 1, 1), (max + 1, 2)] {
            assert!(matches!(start(slot.to_le_bytes(), duration), Err(StoreError::TimeOverflow)));
        }
    }
}
