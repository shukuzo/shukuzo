//! Replaying received history: a closed Changes file a peer sent, read back one block at a time
//! for [`crate::Materialized::received`].

use core::ops::RangeInclusive;
use std::fs;
use std::os::unix::fs::FileExt as _;
use std::sync::Arc;

use shukuzo_core::merkle::Entry;
use sp_core::H256;
use sp_state_machine::{ChildStorageCollection, StorageCollection};

use crate::chain::Chain;
use crate::file::packed::{self, Directory, RegionRole};
use crate::file::raw::paged::Keys;
use crate::file::raw::paged::rows::{self, BlockRows};
use crate::file::raw::{self, Pages, Workspace};
use crate::file::{Input, Range};
use crate::{StoreError, cast};

#[cfg(test)]
mod tests;

/// The reader budget of one received file: what its Changes regions' readers and passes hold
/// together.
///
/// Over thirteen of Finney's files it keeps a replay within 1.15 times the instructions of one
/// pass a region, where 768 MiB takes 1.26 times.
pub const REPLAY_BYTES: usize = 1 << 30;
/// The bound on the rows one received block changes, as the collections that hold them: about
/// twice Finney's largest, 129 MB at block 8,396,891.
pub const BLOCK_BYTES: usize = 256 << 20;
/// What a collection holds of a row beside its key and value bytes.
const ROW_BYTES: usize = size_of::<(Vec<u8>, Option<Vec<u8>>)>();
/// What the collections hold of a child trie beside its key bytes and rows.
const CHILD_BYTES: usize = size_of::<(Vec<u8>, StorageCollection)>();

/// The bytes of the footer that ends a file.
pub const FOOTER_BYTES: u32 = 128;
const _: () =
    assert!(cast::widen_u32_to_usize(FOOTER_BYTES) == packed::directory::PACKED_FOOTER, "one size");
/// The bytes of the footer checksum that ends a file.
const CRC_BYTES: u64 = 4;

/// The offset at which the directory of the received file `file` starts, by its footer, which
/// alone is read.
pub fn directory_start(file: &fs::File) -> Result<u64, StoreError> {
    let bytes = file.metadata().map_err(StoreError::Read)?.len();
    let (footer, _) = packed::Footer::of(file, bytes)?;
    Ok(footer.binding.0 + footer.payload)
}

/// The directory of the packed file `file` of `bytes` bytes, read within `budget`, and its
/// binding, which names `chain` at `blocks_per_file` and covers the directory's domain; with the
/// footer's CRC32C.
pub(crate) fn declared(
    file: &fs::File,
    bytes: u64,
    chain: &H256,
    blocks_per_file: u32,
    budget: usize,
) -> Result<(Directory, packed::Binding, u32), StoreError> {
    let at = bytes.checked_sub(CRC_BYTES).ok_or(StoreError::InvalidExtent)?;
    let mut crc = [0; size_of::<u32>()];
    file.read_exact_at(&mut crc, at).map_err(StoreError::Read)?;
    let crc = u32::from_le_bytes(crc);
    let (directory, binding) = Directory::read_declaration(file, bytes, crc, budget)?;
    let binding = packed::Binding::read(&binding, chain, blocks_per_file)?;
    if directory.footer.domain != binding.domain() {
        return Err(StoreError::BindingMismatch);
    }
    Ok((directory, binding, crc))
}

/// A received file's directory, checked, and what its Changes regions take of the reader budget.
struct Checked {
    directory: Directory,
    /// The Changes regions.
    count: usize,
    /// What passes of all their rows hold.
    want: u128,
    /// What the budget leaves beside the least their readers hold.
    spare: usize,
}

/// Checks that `file` is `chain`'s Changes file over `range` by its binding and directory, and
/// that its regions are changes that fit the reader budget, reading nothing else of it.
pub fn check(
    file: &fs::File,
    range: &RangeInclusive<u32>,
    chain: &Chain,
) -> Result<(), StoreError> {
    checked(file, range, chain).map(|_| ())
}

/// What [`check`] checks, for the open.
fn checked(
    file: &fs::File,
    range: &RangeInclusive<u32>,
    chain: &Chain,
) -> Result<Checked, StoreError> {
    let (mut directory, binding, _) = declared(
        file,
        file.metadata().map_err(StoreError::Read)?.len(),
        &chain.genesis_hash(),
        chain.blocks_per_file(),
        REPLAY_BYTES,
    )?;
    if binding.kind != packed::Kind::Changes || binding.range != Range::Changes(range.clone()) {
        return Err(StoreError::BindingMismatch);
    }
    let mut count = 0;
    let mut want: u128 = 0;
    let (mut held, mut shared): (usize, usize) = (0, 0);
    let mut spare = REPLAY_BYTES;
    directory.visit(file, |region| {
        match region.key().role {
            RegionRole::Dictionary => return Ok(()),
            RegionRole::Changes => {}
            RegionRole::Snapshot
            | RegionRole::Merkle
            | RegionRole::Bodies
            | RegionRole::Block
            | RegionRole::IndexChanges
            | RegionRole::IndexSnapshot => return Err(StoreError::MalformedPage),
        }
        let descriptor = region.descriptor()?;
        let (least, wanted) = rows::budget_need(descriptor)?;
        let dictionary = raw::host_len(descriptor.dictionary_bytes()?)?;
        let kept = size_of::<Region>() + child(region).map(<[_]>::len).unwrap_or(0);
        count += 1;
        want += cast::widen_usize_to_u128(wanted);
        held = held.saturating_add(least - dictionary).saturating_add(kept);
        shared = shared.max(dictionary);
        let Some(left) = REPLAY_BYTES.checked_sub(held.saturating_add(shared)) else {
            return Err(StoreError::InsufficientMemory);
        };
        spare = left;
        Ok(())
    })?;
    Ok(Checked { directory, count, want, spare })
}

/// A received closed Changes file, read in block order.
#[derive(Debug)]
pub struct Received {
    regions: Vec<Region>,
    /// The blocks not yet read.
    blocks: RangeInclusive<u32>,
}

/// One Changes region's reader: of main storage, or of the child trie under `child`.
#[derive(Debug)]
struct Region {
    child: Option<Vec<u8>>,
    rows: BlockRows<'static>,
}

const _: () = assert!(size_of::<Region>() == 720, "a region holds its block reader inline");

impl Received {
    /// Opens `file` as `chain`'s Changes file over `range`, to read its blocks from `first` on.
    /// Its regions together hold at most [`REPLAY_BYTES`], the file's Keys dictionary counted
    /// once: each region's reader takes what it holds at least and a share of the rest in
    /// proportion to what a pass of all its rows holds. The descriptors count against the bound
    /// as the directory is read, before any of them is kept or a page is read. A region whose rows
    /// fit its share is read once.
    pub fn open(
        file: fs::File,
        range: RangeInclusive<u32>,
        first: u32,
        chain: &Chain,
    ) -> Result<Self, StoreError> {
        let Checked { mut directory, count, want, spare } = checked(&file, &range, chain)?;
        let blocks = first..=*range.end();
        let file = Arc::new(file);
        let mut keys = None;
        let mut regions = Vec::with_capacity(count);
        // Regions are visited in key order, the file's dictionary before any entry's region.
        directory.visit(&file, |region| {
            if let Some(dictionary) = region.dictionary() {
                keys = Some(Keys::At(dictionary));
            }
            if region.key().role == RegionRole::Changes {
                let descriptor = region.descriptor()?;
                let (least, wanted) = rows::budget_need(descriptor)?;
                let share = least + portion(spare, wanted, want);
                let input = Input::Shared(Arc::clone(&file));
                let dictionary = if descriptor.dictionary.0 == 0 { None } else { keys.take() };
                let pages =
                    Pages::open(input, region.base(), descriptor.clone(), dictionary, share, None)?;
                // The file's regions share the dictionary the first of them read and prepared.
                if let Some(prepared) = pages.keys() {
                    keys = Some(prepared);
                }
                let rows = BlockRows::budgeted(pages, blocks.clone());
                regions.push(Region { child: child(region).map(Vec::from), rows });
            }
            Ok(())
        })?;
        Ok(Self { regions, blocks })
    }

    /// The readers' workspace, counting their shared dictionary once.
    #[cfg(any(test, feature = "testing"))]
    pub fn workspace(&self) -> usize {
        let mut held: usize = 0;
        let mut largest = 0;
        for region in &self.regions {
            let bytes =
                region.rows.block_scan_bytes().expect("the pass fits its region's admitted share");
            let dictionary = region.rows.dictionary_bytes();
            largest = largest.max(dictionary);
            held = held.saturating_add(bytes - dictionary);
        }
        held.saturating_add(largest)
    }

    /// The rows block `number` changes, main and child, held within [`BLOCK_BYTES`]; a block
    /// past it is refused. Blocks are read one after another from the first it was opened at; any
    /// other number is refused.
    pub fn rows(
        &mut self,
        number: u32,
    ) -> Result<(StorageCollection, ChildStorageCollection), StoreError> {
        if self.blocks.next() != Some(number) {
            return Err(StoreError::InvalidRange);
        }
        let mut held = Workspace::bounded(BLOCK_BYTES);
        let mut main = Vec::new();
        let mut children = Vec::new();
        for Region { child, rows } in &mut self.regions {
            let mut block = match child {
                None => core::mem::take(&mut main),
                Some(_) => Vec::new(),
            };
            rows.visit_block(number, &mut |key, payload| {
                let value = crate::file::storage(payload)?.map(|stored| stored.bytes);
                let bytes = key.len() + value.map(<[_]>::len).unwrap_or(0) + ROW_BYTES;
                hold(&mut held, bytes, number)?;
                block.push((Vec::from(key), value.map(Vec::from)));
                Ok(())
            })?;
            match child {
                None => main = block,
                Some(child) if !block.is_empty() => {
                    hold(&mut held, child.len() + CHILD_BYTES, number)?;
                    children.push((child.clone(), block));
                }
                Some(_) => {}
            }
        }
        Ok((main, children))
    }
}

/// Holds `bytes` more of the changes of `block`, whose collections hold at most [`BLOCK_BYTES`].
fn hold(held: &mut Workspace, bytes: usize, block: u32) -> Result<(), StoreError> {
    held.hold(bytes).map_err(|_error| StoreError::BlockTooLarge { block, bound: BLOCK_BYTES })
}

/// The key of the child trie whose changes `region` holds; `None` for main storage.
fn child(region: &packed::Region) -> Option<&[u8]> {
    match &region.key().entry {
        Some(Entry::Child(child)) => Some(child),
        Some(Entry::Main(_) | Entry::Extrinsics | Entry::Index(_)) | None => None,
    }
}

/// `part`'s portion of `spare`, in proportion to `whole`, of which `part` is a part.
fn portion(spare: usize, part: usize, whole: u128) -> usize {
    let portion = cast::widen_usize_to_u128(spare) * cast::widen_usize_to_u128(part) / whole.max(1);
    usize::try_from(portion).expect("a portion of spare fits as spare does")
}
