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
use crate::file::raw::Pages;
use crate::file::raw::paged::Keys;
use crate::file::raw::paged::rows::BlockRows;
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

/// The bytes of the footer checksum that ends a file.
const CRC_BYTES: u64 = 4;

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

const _: () = assert!(size_of::<Region>() == 712, "a region holds its block reader inline");

impl Received {
    /// Opens `file` as `chain`'s Changes file over `range`, to read its blocks from `first` on.
    /// Its regions' readers together hold at most [`REPLAY_BYTES`], the file's Keys dictionary
    /// counted once: each region's reader takes what it holds at least and a share of the rest in
    /// proportion to what a pass of all its rows holds, all bound by the descriptors before any
    /// page is read. A region whose rows fit its share is read once.
    pub fn open(
        file: fs::File,
        range: RangeInclusive<u32>,
        first: u32,
        chain: &Chain,
    ) -> Result<Self, StoreError> {
        let (mut directory, binding, _) = declared(
            &file,
            file.metadata().map_err(StoreError::Read)?.len(),
            &chain.genesis_hash(),
            chain.blocks_per_file(),
            REPLAY_BYTES,
        )?;
        if binding.kind != packed::Kind::Changes || binding.range != Range::Changes(range.clone()) {
            return Err(StoreError::BindingMismatch);
        }
        let blocks = first..=*range.end();
        let file = Arc::new(file);
        let mut keys = None;
        let mut changes = Vec::new();
        let mut least: usize = 0;
        let mut want: usize = 0;
        let mut dictionaries: usize = 0;
        let mut largest = 0;
        // Regions are visited in key order, the file's dictionary before any entry's region.
        directory.visit(&file, |region| {
            if region.key().role == RegionRole::Dictionary {
                keys = Some(Keys::At(region.base()));
            }
            if region.key().role == RegionRole::Changes {
                let descriptor = region.descriptor()?;
                let (minimum, wanted) = crate::file::raw::paged::rows::budget_need(descriptor)?;
                let dictionary = crate::file::raw::host_len(descriptor.dictionary_bytes()?)?;
                least = least.saturating_add(minimum);
                want = want.saturating_add(wanted);
                dictionaries = dictionaries.saturating_add(dictionary);
                largest = largest.max(dictionary);
                let child = match &region.key().entry {
                    Some(Entry::Child(child)) => Some(Vec::from(&**child)),
                    Some(Entry::Main(_) | Entry::Extrinsics | Entry::Index(_)) | None => None,
                };
                changes.push(((child, region.base(), descriptor.clone()), (minimum, wanted)));
            }
            Ok(())
        })?;
        // Every region's least charges the dictionary they share; all but one come back.
        let shared = dictionaries - largest;
        let Some(spare) = REPLAY_BYTES.saturating_add(shared).checked_sub(least) else {
            return Err(StoreError::InsufficientMemory);
        };
        let mut regions = Vec::new();
        for ((child, base, descriptor), (at_least, wanted)) in changes {
            let share = at_least + portion(spare, wanted, want);
            let input = Input::Shared(Arc::clone(&file));
            let dictionary = if descriptor.dictionary.0 == 0 { None } else { keys.take() };
            let pages = Pages::open(input, base, descriptor, dictionary, share, None)?;
            // The file's regions share the dictionary the first of them read and prepared.
            if let Some(prepared) = pages.keys() {
                keys = Some(prepared);
            }
            let rows = BlockRows::budgeted(pages, blocks.clone());
            regions.push(Region { child, rows });
        }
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
        let mut held: usize = 0;
        let mut main = Vec::new();
        let mut children = Vec::new();
        for Region { child, rows } in &mut self.regions {
            let mut block = match child {
                None => core::mem::take(&mut main),
                Some(_) => Vec::new(),
            };
            rows.visit_block(number, &mut |key, payload| {
                let value = crate::file::storage(payload)?.map(|stored| Vec::from(stored.bytes));
                held = held
                    .checked_add(key.len() + value.as_deref().unwrap_or(&[]).len() + ROW_BYTES)
                    .filter(|held| *held <= BLOCK_BYTES)
                    .ok_or(StoreError::BlockTooLarge { block: number, bound: BLOCK_BYTES })?;
                block.push((Vec::from(key), value));
                Ok(())
            })?;
            match child {
                None => main = block,
                Some(child) if !block.is_empty() => children.push((child.clone(), block)),
                Some(_) => {}
            }
        }
        Ok((main, children))
    }
}

/// `part`'s portion of `spare`, in proportion to `whole`, of which `part` is a part.
fn portion(spare: usize, part: usize, whole: usize) -> usize {
    let portion = cast::widen_usize_to_u128(spare) * cast::widen_usize_to_u128(part)
        / cast::widen_usize_to_u128(whole).max(1);
    usize::try_from(portion).expect("a portion of spare fits as spare does")
}
