//! The forward chain's slots. Only successors of the imported state have records; the imported
//! block's own slot is read from its header.
//! The transaction recording the head also records the checksum through that head.

use core::ops::RangeInclusive;
use std::fs::File;
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use redb::{ReadTransaction, ReadableTable, WriteTransaction};
use rustix::fs::OFlags;
use shukuzo_core::block::Header;
use shukuzo_core::memory::Charge;
use sp_consensus_aura::sr25519::AuthoritySignature;
use sp_consensus_babe::digests::CompatibleDigestItem as _;
use sp_runtime::DigestItem;

use crate::StoreError;
use crate::code::declared::{self, Duration};
use crate::finality::Finalized;
use crate::store::{self, Db, ReadView, blockchain};

pub(crate) const FILE: &str = "block-times-1";
pub(crate) const CRC: u8 = 16;
const BYTES: usize = size_of::<u64>();
const WIDTH: u64 = 8;
const BATCH: usize = 2048;
const PAGE: usize = 65536;

fn slot(header: &Header) -> Option<[u8; BYTES]> {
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
    found.map(|slot| u64::from(slot).to_le_bytes())
}

fn first<R: ReadableTable<u8, u32>>(rows: &R) -> Result<u32, StoreError> {
    store::metadata(rows, store::HISTORY_HEAD)?.checked_add(1).ok_or(StoreError::InvalidRange)
}

/// The slot of the imported block `number`, unless no held state has the code that executed it:
/// a block that changes the runtime was executed by its parent's.
fn imported(view: &ReadView, number: u32) -> Result<Option<[u8; BYTES]>, StoreError> {
    if number == 0 {
        return Ok(None);
    }
    let header = blockchain::Read::owned(view.store())
        .header_at(view.committed(), number)?
        .ok_or(StoreError::MissingHeader { block: number })?;
    if header.digest.logs().contains(&DigestItem::RuntimeEnvironmentUpdated) {
        return Ok(None);
    }
    Ok(slot(&header))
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
    ) -> Result<Self, StoreError> {
        let path = directory.join(FILE);
        let rows = read.open_table(store::METADATA)?;
        let head = store::resume(read)?.committed;
        let writer = matches!(db, Db::Writer(_));
        let access = if writer { OFlags::RDWR } else { OFlags::RDONLY };
        let Some((file, state)) = store::regular(&path, access)? else {
            return Err(StoreError::MistypedEntry { name: store::named(&path) });
        };
        let slots = Self { file: Arc::new(file), path };
        let (bytes, crc) = match head {
            Some(head) => {
                let count = (u64::from(head.number()) + 1)
                    .checked_sub(u64::from(first(&rows)?))
                    .ok_or(StoreError::RecordMismatch)?;
                (count * WIDTH, store::metadata(&rows, CRC)?)
            }
            None => (0, 0),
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
            let bytes = slot(header).ok_or(StoreError::MissingSlot { block: header.number })?;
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

/// The slot file and the executing code runs through a single publication's finalized head.
#[derive(Debug)]
pub struct Clock {
    file: Arc<File>,
    imported: Option<[u8; BYTES]>,
    from: u32,
    head: u32,
    runs: Arc<[Run]>,
    charge: Charge,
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
            return Err(StoreError::MissingTimeCode { first: block, last: block });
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
        let imported = imported(view, from - 1)?;
        let first = from - u32::from(imported.is_some());
        let (head, _) = view.head().ok_or(StoreError::MissingHead)?;
        let mut runs = Vec::new();
        if first <= head {
            let selected = current.read.open_table(declared::DECLARATIONS)?;
            let table = current.read.open_table(crate::runtime::DURATIONS)?;
            let mut low = first;
            let mut code = None;
            let last = crate::code::state(head).max(from - 1);
            let selections = declared::selections(&selected, 0..=last)?;
            for selection in selections {
                let (state, held) = selection?;
                if let Some(code) = code
                    && from <= state
                {
                    runs.push(Run { blocks: low..=state, code });
                }
                low = if from <= state { state + 1 } else { first };
                code = Some(match held.code() {
                    Some(hash) => {
                        let row = table
                            .get(hash)?
                            .ok_or(StoreError::UnknownCode { hash: sp_core::H256(hash) })?;
                        let duration = shukuzo_core::scale::decode_all(row.value())?;
                        Some((sp_core::H256(hash), duration))
                    }
                    None => None,
                });
            }
            if let Some(code) = code {
                runs.push(Run { blocks: low..=head, code });
            }
        }
        Ok(Self {
            file: Arc::clone(&store.core.slots.file),
            imported,
            from,
            head,
            runs: Arc::from(runs),
            charge: Charge::default(),
        })
    }

    /// The blocks with a slot in this publication.
    pub fn blocks(&self) -> RangeInclusive<u32> {
        self.runs.first().map(|run| *run.blocks.start()).unwrap_or(self.from)..=self.head
    }

    /// A reader holds its own reservation and checks its lifetime between probes.
    pub fn reader(&self, charge: Charge) -> Self {
        Self {
            file: Arc::clone(&self.file),
            imported: self.imported,
            from: self.from,
            head: self.head,
            runs: Arc::clone(&self.runs),
            charge,
        }
    }

    /// Refuses the first block whose executing code gives no unique duration.
    pub fn require(&self, blocks: &RangeInclusive<u32>) -> Result<(), StoreError> {
        let mut start = (*blocks.start()).max(1);
        if start > *blocks.end() {
            return Ok(());
        }
        let at = self.runs.partition_point(|run| *run.blocks.end() < start);
        for (position, run) in self.runs.iter().skip(at).enumerate() {
            crate::import::check_batch(&self.charge, position)?;
            if start < *run.blocks.start() {
                return Err(self.missing(start));
            }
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
        Err(self.missing(start))
    }

    /// The slot start in milliseconds of a non-genesis block.
    pub fn at(&self, block: u32) -> Result<i64, StoreError> {
        let mut bytes = [0; BYTES];
        self.read(block, &mut bytes)?;
        let run = self.run(block)?;
        start(bytes, run.duration(block)?)
    }

    /// Visits each boundary inside `blocks` where the slot duration decreases.
    pub fn shorter_durations<F: FnMut(u32) -> Result<(), StoreError>>(
        &self,
        blocks: &RangeInclusive<u32>,
        mut visit: F,
    ) -> Result<(), StoreError> {
        // Slots increase within a run. Only a shorter duration can invert their products.
        let at = self.runs.partition_point(|run| *run.blocks.end() < *blocks.start());
        let mut previous = None;
        for (position, run) in self.runs.iter().skip(at).enumerate() {
            crate::import::check_batch(&self.charge, position)?;
            let first = *run.blocks.start();
            if first > *blocks.end() {
                break;
            }
            let duration = run.duration(first.max(*blocks.start()))?;
            if previous.is_some_and(|before| duration < before) {
                visit(first)?;
            }
            previous = Some(duration);
        }
        Ok(())
    }

    /// The first block in `blocks` satisfying a monotone test of its slot start, or the
    /// successor of the last block if none satisfies it.
    pub fn first<F: Fn(i64) -> bool>(
        &self,
        blocks: RangeInclusive<u32>,
        test: F,
    ) -> Result<u32, StoreError> {
        self.shorter_durations(&blocks, |block| {
            if self.at(block - 1)? > self.at(block)? {
                return Err(StoreError::TimeInversion { block });
            }
            Ok(())
        })?;
        let mut lower = *blocks.start();
        let mut upper = blocks.end().checked_add(1).ok_or(StoreError::InvalidRange)?;
        // Bound: each probe halves the remaining block range.
        while lower < upper {
            crate::import::check(&self.charge)?;
            let middle = lower.midpoint(upper);
            if test(self.at(middle)?) {
                upper = middle;
            } else {
                lower = middle + 1;
            }
        }
        Ok(lower)
    }

    /// Appends the time of each block of `runs`, which ascend and share no block. Genesis has no
    /// time. Runs of one page share its read.
    pub fn gather<F: FnMut(i64)>(
        &self,
        runs: &[(u32, u32)],
        mut append: F,
    ) -> Result<(), StoreError> {
        let mut after = 0;
        for (position, &(first, last)) in runs.iter().enumerate() {
            crate::import::check_batch(&self.charge, position)?;
            if first <= after || last < first {
                return Err(StoreError::InvalidRange);
            }
            self.require(&(first..=last))?;
            after = last;
        }
        let width = u32::try_from(BATCH).expect("2048 slots fit u32");
        let mut slots = [[0; BYTES]; BATCH];
        let mut held = RangeInclusive::new(1, 0);
        for (at, &(first, last)) in runs.iter().enumerate() {
            let mut next = first;
            // Bound: each turn ends the run or one of its pages.
            while next <= last {
                let page = next / width * width + (width - 1);
                let end = last.min(page);
                if !held.contains(&next) || !held.contains(&end) {
                    let until = runs
                        .iter()
                        .skip(at + 1)
                        .take_while(|(from, _)| (next..=page).contains(from))
                        .fold(end, |until, &(_, to)| until.max(to.min(page)));
                    held = next..=until;
                    self.read_page(&held, &mut slots)?;
                }
                self.append_page(next..=end, *held.start(), &slots, &mut append)?;
                next = end + 1;
            }
        }
        Ok(())
    }

    fn read_page(
        &self,
        blocks: &RangeInclusive<u32>,
        slots: &mut [[u8; BYTES]; BATCH],
    ) -> Result<(), StoreError> {
        crate::import::check(&self.charge)?;
        let count = usize::try_from(blocks.end() - blocks.start()).expect("at most 2048 slots") + 1;
        let slots = slots.get_mut(..count).expect("the blocks fit one page");
        self.read(*blocks.start(), slots.as_flattened_mut())
    }

    /// Appends the times of `blocks`, where `slots` begin with the one of `low`.
    fn append_page<F: FnMut(i64)>(
        &self,
        blocks: RangeInclusive<u32>,
        low: u32,
        slots: &[[u8; BYTES]; BATCH],
        append: &mut F,
    ) -> Result<(), StoreError> {
        let mut run = self.run(*blocks.start())?;
        for block in blocks {
            if !run.blocks.contains(&block) {
                run = self.run(block)?;
            }
            let index = usize::try_from(block - low).expect("at most 2048 slots");
            let slot = *slots.get(index).expect("the page covers its blocks");
            append(start(slot, run.duration(block)?)?);
        }
        Ok(())
    }

    fn read(&self, block: u32, bytes: &mut [u8]) -> Result<(), StoreError> {
        if !self.blocks().contains(&block) {
            return Err(self.missing(block));
        }
        let bytes = match self.imported {
            Some(slot) if block < self.from => {
                let Some((first, rest)) = bytes.split_first_chunk_mut() else { return Ok(()) };
                *first = slot;
                rest
            }
            _ => bytes,
        };
        self.file
            .read_exact_at(bytes, u64::from(block.saturating_sub(self.from)) * WIDTH)
            .map_err(StoreError::Read)
    }

    fn missing(&self, block: u32) -> StoreError {
        let first = self.runs.first().map(|run| *run.blocks.start() - 1).unwrap_or(self.head);
        if block != 0 && block == first && block >= self.from - 1 {
            StoreError::MissingTimeCode { first: block, last: block }
        } else {
            StoreError::MissingHistory { block }
        }
    }

    fn run(&self, block: u32) -> Result<&Run, StoreError> {
        if block > self.head {
            return Err(StoreError::MissingHistory { block });
        }
        let at = self.runs.partition_point(|run| *run.blocks.end() < block);
        match self.runs.get(at) {
            Some(run) if run.blocks.contains(&block) => Ok(run),
            Some(_) => Err(self.missing(block)),
            None if self.runs.is_empty() => Err(self.missing(block)),
            None => Err(StoreError::RecordMismatch),
        }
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

    /// Block `n` of `head` has slot `n`.
    fn clock(head: u32) -> Clock {
        let file = tempfile::tempfile().unwrap();
        let bytes: Vec<u8> = (1..=u64::from(head)).flat_map(u64::to_le_bytes).collect();
        file.write_all_at(&bytes, 0).unwrap();
        Clock {
            file: Arc::new(file),
            imported: None,
            from: 1,
            head,
            runs: Arc::from([Run {
                blocks: 1..=head,
                code: Some((sp_core::H256::zero(), Duration::Declared(6_000))),
            }]),
            charge: Charge::default(),
        }
    }

    #[test]
    fn gather_refuses_a_block_past_the_head() {
        assert!(matches!(
            clock(10).gather(&[(1, 2), (10, 11)], |time| panic!("gathered {time}")),
            Err(StoreError::MissingHistory { block: 11 })
        ));
    }

    #[test]
    fn gather_refuses_runs_that_do_not_ascend() {
        for runs in [vec![(0, 1)], vec![(3, 2)], vec![(1, 2), (2, 3)], vec![(4, 5), (1, 1)]] {
            assert!(matches!(
                clock(10).gather(&runs, |time| panic!("gathered {time}")),
                Err(StoreError::InvalidRange)
            ));
        }
    }

    #[test]
    fn gather_reads_runs_across_pages() {
        let page = u32::try_from(BATCH).unwrap();
        let head = 3 * page + 7;
        let clock = clock(head);
        for runs in [
            vec![(1, head)],
            vec![(1, 1), (3, 5), (9, page - 1), (page, page), (page + 2, head - 1), (head, head)],
            vec![(5, 5), (page + 5, page + 5), (2 * page - 1, 2 * page), (2 * page + 1, head)],
        ] {
            let expected: Vec<_> = runs
                .iter()
                .flat_map(|&(first, last)| first..=last)
                .map(|block| i64::from(block) * 6_000)
                .collect();
            let mut times = Vec::new();
            clock.gather(&runs, |time| times.push(time)).unwrap();
            assert_eq!(times, expected, "{runs:?}");
        }
    }
}
