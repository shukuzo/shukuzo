use core::ops::RangeInclusive;
use core::sync::atomic::{AtomicBool, Ordering};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::{fs, io};

use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sp_core::H256;
use substrate_prometheus_endpoint::{Gauge, U64};

use crate::file::raw::local_error;
use crate::file::{File, Kind};
use crate::store::{Core, Lock, Pins, named, regular};
use crate::{Store, StoreError};
use shukuzo_core::memory::Budget;

#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing;

pub(crate) struct CheckedFile {
    /// Whether this process found the file's bytes or checksums damaged.
    damaged: bool,
    directory: Option<(crate::file::packed::Footer, Arc<[u8]>)>,
    /// The regions this process found in the file's directory, by region key.
    regions: BTreeMap<crate::file::packed::RegionKey, Arc<CheckedRegion>>,
}

impl CheckedFile {
    /// Drops what was found in the file before its damage changed.
    fn forget(&mut self) {
        self.directory = None;
        dropped(core::mem::take(&mut self.regions).into_values());
    }

    /// Whether this process found the file damaged, for the tests that check a fault was recorded.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) const fn damaged(&self) -> bool {
        self.damaged
    }
}

/// A region's checked descriptor and, once a reader has read it, its checked `PageIndex`, kept
/// with the file's identity: the fences answer a key no page holds with no read and no reader.
pub(crate) struct CheckedRegion {
    region: crate::file::packed::Region,
    #[expect(
        clippy::disallowed_types,
        reason = "the first reader to need the index builds it; concurrent readers share that one"
    )]
    index: std::sync::OnceLock<crate::file::raw::paged::PageIndex>,
    /// The reader workspace of this region, computed by its first open.
    #[expect(
        clippy::disallowed_types,
        reason = "the first open computes the workspace; concurrent opens share that one"
    )]
    workspace: std::sync::OnceLock<usize>,
    /// Where the Keys dictionary this region binds starts, `None` when it binds none: found
    /// and checked by its first open.
    #[expect(
        clippy::disallowed_types,
        reason = "the first open finds the dictionary; concurrent opens share that one"
    )]
    dictionary: std::sync::OnceLock<Option<u64>>,
    /// Whether `Checked` keeps this region for its file: set when it is kept, cleared when a read
    /// marks the file damaged or the file leaves, so a range file's slot answers only while it is.
    #[expect(
        clippy::disallowed_types,
        reason = "readers check the flag while the checked rows change it"
    )]
    kept: AtomicBool,
}

impl CheckedRegion {
    #[expect(
        clippy::disallowed_types,
        reason = "the cells and the flag are the ones the fields declare"
    )]
    pub(crate) fn new(region: crate::file::packed::Region) -> Self {
        Self {
            region,
            index: std::sync::OnceLock::new(),
            workspace: std::sync::OnceLock::new(),
            dictionary: std::sync::OnceLock::new(),
            kept: AtomicBool::new(false),
        }
    }

    pub(crate) const fn region(&self) -> &crate::file::packed::Region {
        &self.region
    }

    #[expect(clippy::disallowed_types, reason = "the cell that the `index` field declares")]
    pub(crate) const fn index(&self) -> &std::sync::OnceLock<crate::file::raw::paged::PageIndex> {
        &self.index
    }

    fn kept(&self) -> bool {
        // reason: the load pairs with the Release stores of the flag: a reader that sees it kept
        // sees the region the row recorded.
        self.kept.load(Ordering::Acquire)
    }

    /// Whether the kept fences place `key` on no page of this region; false until a reader has
    /// read its `PageIndex`.
    pub(crate) fn excludes(&self, key: &[u8]) -> bool {
        self.index.get().is_some_and(|index| index.excludes(key))
    }
}

/// The content identities whose bytes or checksums this process checked, one per kept file.
#[derive(Default)]
pub(crate) struct Checked {
    rows: BTreeMap<H256, CheckedFile>,
}

impl Checked {
    pub(crate) fn insert(&mut self, hash: &H256) {
        let row = self.row(hash);
        if row.damaged {
            row.forget();
            row.damaged = false;
        }
    }

    pub(crate) fn damaged(&mut self, hash: &H256) {
        let row = self.row(hash);
        if !row.damaged {
            row.forget();
            row.damaged = true;
        }
    }

    fn row(&mut self, hash: &H256) -> &mut CheckedFile {
        self.rows.entry(*hash).or_insert(CheckedFile {
            damaged: false,
            directory: None,
            regions: BTreeMap::new(),
        })
    }

    pub(crate) fn record_directory(
        &mut self,
        hash: &H256,
        footer: crate::file::packed::Footer,
        binding: Arc<[u8]>,
    ) {
        let row = self.rows.entry(*hash).or_insert(CheckedFile {
            damaged: false,
            directory: None,
            regions: BTreeMap::new(),
        });
        if !row.damaged && row.directory.is_none() {
            row.directory = Some((footer, binding));
        }
    }

    /// Keeps `region`, found in the checked directory of the file `hash` names, so later opens
    /// of its region read no directory, and returns the region kept at its key: one an open
    /// found first stays, so every holder shares it. A damaged file keeps none, and `region`
    /// returns unkept.
    pub(crate) fn record_region(
        &mut self,
        hash: &H256,
        region: Arc<CheckedRegion>,
    ) -> Arc<CheckedRegion> {
        let Some(row) = self.rows.get_mut(hash).filter(|row| !row.damaged) else {
            return region;
        };
        let kept = row.regions.entry(region.region.key().clone()).or_insert(region);
        // reason: publishes the region recorded in the row to a reader that loads the flag.
        kept.kept.store(true, Ordering::Release);
        Arc::clone(kept)
    }

    /// The kept descriptor of `key`'s region in the file `hash` names; a damaged file keeps none.
    fn region(
        &self,
        hash: &H256,
        key: &crate::file::packed::RegionKey,
    ) -> Option<Arc<CheckedRegion>> {
        self.rows.get(hash)?.regions.get(key).cloned()
    }

    pub(crate) fn remove(&mut self, hash: &H256) {
        if let Some(row) = self.rows.remove(hash) {
            dropped(row.regions.into_values());
        }
    }

    /// The checked files, by identity hash.
    pub(crate) fn rows(&self) -> &BTreeMap<H256, CheckedFile> {
        &self.rows
    }
}

/// Marks `regions`, which their file's row no longer keeps, as not kept.
fn dropped(regions: impl IntoIterator<Item = Arc<CheckedRegion>>) {
    for region in regions {
        // reason: publishes the removal of the row to a reader that loads the flag.
        region.kept.store(false, Ordering::Release);
    }
}

#[expect(clippy::disallowed_types, reason = "the descriptor cell the identity declares")]
pub(crate) fn spilled(
    core: &Arc<Core>,
    spill: &Arc<crate::execution::Spill>,
    chain: &H256,
    kind: &Kind,
    record: &crate::file::Record,
) -> Pin<'static> {
    Pin {
        identity: Cow::Owned(Arc::new(Identity {
            file: record.file,
            blocks_per_file: core.chain.blocks_per_file(),
            cache: Arc::clone(&core.cache),
            checked: Arc::clone(&core.checked),
            input: std::sync::OnceLock::new(),
            open_files: core.open_files.clone(),
            clones: core.identity_clones.clone(),
            location: Location::Spilled(Arc::clone(spill)),
        })),
        binding: Cow::Owned(Binding {
            kind: kind.clone(),
            range: record.range.clone(),
            footer_crc: record.crc,
            chain: *chain,
        }),
    }
}

/// A retired file's identity hash and the files-table key that owned it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RetiredRow {
    /// The retired file's identity hash.
    pub hash: H256,
    /// The files-table key, kind and first block, that held the file.
    pub owner: (Kind, u32),
}

const _: () = assert!(
    size_of::<RetiredRow>() == size_of::<H256>() + size_of::<(Kind, u32)>(),
    "a retired row is its hash and its owner, with no padding between them",
);

/// Identities whose files the current catalogue no longer references, awaiting removal.
#[derive(Default)]
pub(crate) struct Retired(Vec<RetiredRow>);

impl Retired {
    /// Takes every queued row, leaving the queue empty.
    pub(crate) fn take(&mut self) -> Vec<RetiredRow> {
        core::mem::take(&mut self.0)
    }

    /// Queues `rows` again.
    pub(crate) fn extend(&mut self, rows: impl IntoIterator<Item = RetiredRow>) {
        self.0.extend(rows);
    }
}

/// One physical file identity shared by every logical reference and active cursor, and the one
/// descriptor all of them read through: opened by the first read, closed with the identity.
#[clippy::has_significant_drop]
pub struct Identity {
    file: File,
    blocks_per_file: u32,
    cache: Arc<crate::cache::Cache>,
    checked: Arc<Mutex<Checked>>,
    #[expect(
        clippy::disallowed_types,
        reason = "the first read opens the descriptor; concurrent reads share that one"
    )]
    input: std::sync::OnceLock<fs::File>,
    /// The store's count of open history files, which this identity's descriptor is one of.
    open_files: Gauge<U64>,
    /// The store's count of identity clones, which the tests read; none outside them.
    #[expect(
        clippy::disallowed_types,
        reason = "holders on any thread add to the count that the test reads"
    )]
    clones: [Arc<core::sync::atomic::AtomicUsize>; crate::store::test_counters()],
    location: Location,
}

impl core::fmt::Debug for Identity {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Identity").field("file", &self.file).finish_non_exhaustive()
    }
}

enum Location {
    Kept {
        directory: PathBuf,
        owner: Box<Option<(Kind, u32)>>,
        _lock: Arc<Lock>,
        pins: Arc<Mutex<Pins>>,
        retired: Arc<Mutex<Retired>>,
        #[expect(
            clippy::disallowed_types,
            reason = "the retiring thread sets the flag that the drop of the last owner reads"
        )]
        retiring: AtomicBool,
    },
    Spilled(Arc<crate::execution::Spill>),
}

impl Identity {
    /// Called after the current catalogue no longer references this identity.
    pub(crate) fn retire(&self) {
        if let Location::Kept { directory: _, owner: _, _lock: _, pins: _, retired: _, retiring } =
            &self.location
        {
            // reason: publishes the catalogue's release of the identity to the drop that loads it.
            retiring.store(true, Ordering::Release);
        }
    }

    /// This identity's descriptor. The first read opens the file and checks its length once; an
    /// open that fails keeps nothing, so the next read opens again.
    pub(crate) fn input(&self) -> Result<&fs::File, StoreError> {
        if let Some(input) = self.input.get() {
            return Ok(input);
        }
        let directory = match &self.location {
            Location::Kept { directory, owner: _, _lock: _, pins: _, retired: _, retiring: _ } => {
                directory.as_path()
            }
            Location::Spilled(spill) => spill.path(),
        };
        let path = directory.join(self.file.name());
        let (input, metadata) = match regular(&path, rustix::fs::OFlags::RDONLY) {
            Ok(Some(opened)) => opened,
            Ok(None) => return Err(StoreError::MistypedEntry { name: named(&path) }),
            Err(StoreError::Open(error)) if error.kind() == io::ErrorKind::NotFound => {
                return Err(StoreError::MissingFile { file: self.file });
            }
            Err(error) => return Err(error),
        };
        length_checked();
        if metadata.len() != self.file.bytes() {
            self.checked.lock().damaged(&self.file.hash());
            return Err(StoreError::FileLengthMismatch { file: self.file });
        }
        // A concurrent first read that opened too closes its own descriptor once it lost.
        Ok(self.input.get_or_init(|| {
            self.open_files.inc();
            input
        }))
    }

    /// Another owner of this identity, for a holder that outlives the publication owning it;
    /// reads borrow instead.
    fn share(self: &Arc<Self>) -> Arc<Self> {
        for clones in &self.clones {
            // reason: the count is a statistic; no other memory is published through it.
            let _ = clones.fetch_add(1, Ordering::Relaxed);
        }
        Arc::clone(self)
    }
}

impl Drop for Identity {
    /// Leaves the registry, unless a newer identity of the same file has replaced this one's
    /// entry, then queues its retirement once the catalogue released it.
    fn drop(&mut self) {
        if self.input.get().is_some() {
            self.open_files.dec();
        }
        let identity = core::ptr::from_ref::<Self>(self);
        let Location::Kept { owner, pins, retired, retiring, directory: _, _lock: _ } =
            &mut self.location
        else {
            return;
        };
        {
            let mut pins = pins.lock();
            if pins
                .get(&self.file.hash())
                .is_some_and(|entry| core::ptr::eq(entry.as_ptr(), identity))
            {
                let _ = pins.remove(&self.file.hash());
            }
        }
        // reason: pairs with the Release store of the flag: the owner taken here was set before it.
        if retiring.load(Ordering::Acquire) {
            // reason: kept identity construction supplies exactly one owner for its retirement.
            let owner = owner.take().expect("a kept identity has an owner");
            retired.lock().extend([RetiredRow { hash: self.file.hash(), owner }]);
        }
    }
}

/// Captured file identity and binding, with no database or descriptor lifetime.
pub struct Pin<'publication> {
    identity: Cow<'publication, Arc<Identity>>,
    binding: Cow<'publication, Binding>,
}

/// The catalogue declaration that the file's footer and region must match.
#[derive(Clone)]
struct Binding {
    kind: Kind,
    range: crate::file::Range,
    footer_crc: u32,
    chain: H256,
}

impl core::fmt::Debug for Pin<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Pin").field("file", &self.identity.as_ref().file).finish_non_exhaustive()
    }
}

impl<'publication> Pin<'publication> {
    /// The file this pin captured.
    pub fn file(&self) -> File {
        self.identity.as_ref().file
    }
    pub(crate) fn kind(&self) -> &Kind {
        &self.binding.kind
    }
    pub(crate) fn range(&self) -> RangeInclusive<u32> {
        self.binding.range.blocks()
    }
    pub(crate) fn declared_range(&self) -> &crate::file::Range {
        &self.binding.range
    }

    /// Keeps the file beyond the publication this pin may borrow.
    pub(crate) fn owned(self) -> Pin<'static> {
        let identity = match self.identity {
            Cow::Borrowed(identity) => identity.share(),
            Cow::Owned(identity) => identity,
        };
        Pin { identity: Cow::Owned(identity), binding: Cow::Owned(self.binding.into_owned()) }
    }

    /// Borrows both the file hold and the declaration for a reader within this pin's lifetime.
    fn borrowed(&self) -> Pin<'_> {
        Pin {
            identity: Cow::Borrowed(self.identity.as_ref()),
            binding: Cow::Borrowed(self.binding.as_ref()),
        }
    }

    /// Verifies the file exists at capture time for callers that return without reading it.
    pub(crate) fn validate_file(&self) -> Result<(), StoreError> {
        self.identity.input().map(|_| ())
    }

    /// A key cursor within this pin's borrow.
    pub(crate) fn scan_keys(
        &self,
        budget: usize,
        blocks: RangeInclusive<u32>,
        prefix: Option<Vec<u8>>,
    ) -> Result<crate::file::raw::paged::rows::KeyRows<'_>, StoreError> {
        Ok(crate::file::raw::paged::rows::KeyRows::new(self.raw(budget)?, blocks, prefix))
    }

    /// A key cursor taking this pin's hold, for a cursor outliving the pin.
    pub(crate) fn into_scan_keys(
        self,
        budget: usize,
        blocks: RangeInclusive<u32>,
        prefix: Option<Vec<u8>>,
    ) -> Result<crate::file::raw::paged::rows::KeyRows<'publication>, StoreError> {
        Ok(crate::file::raw::paged::rows::KeyRows::new(self.into_raw(budget)?, blocks, prefix))
    }

    pub(crate) fn scan_blocks(
        &self,
        budget: usize,
        blocks: RangeInclusive<u32>,
        prefix: Option<Vec<u8>>,
        direction: crate::generation::Direction,
    ) -> Result<crate::file::raw::paged::rows::BlockRows<'_>, StoreError> {
        Ok(crate::file::raw::paged::rows::BlockRows::new(
            self.raw(budget)?,
            blocks,
            prefix,
            direction,
        ))
    }

    pub(crate) fn row_bounds(
        &self,
        budget: Option<&Arc<Budget>>,
    ) -> Result<(crate::file::raw::RowBounds, usize), StoreError> {
        let (region, opening) = self.region()?;
        let bytes = self.region_bytes(&region)?;
        let _working_guard = crate::import::charge(budget, bytes)?;
        Ok((self.opened(&region, opening, bytes)?.row_bounds()?, bytes))
    }

    /// What a block-order scan of this pin's rows may hold: its reader, its widest page, and its
    /// widest row with the chronological index the scan keeps.
    pub(crate) fn block_allowance(&self) -> Result<usize, StoreError> {
        let (bounds, bytes) = self.row_bounds(None)?;
        let Ok(chronological) = usize::try_from(bounds.chronological) else {
            return Err(StoreError::SizeOverflow);
        };
        let Some(row) = chronological
            .checked_add(bounds.maximum)
            .and_then(|width| width.checked_add(size_of::<crate::file::Row>()))
        else {
            return Err(StoreError::SizeOverflow);
        };
        Ok(bytes.max(row).max(bounds.page))
    }

    /// The reader workspace of this pin's region, found through its file's checked directory.
    pub(crate) fn read_bytes(&self) -> Result<usize, StoreError> {
        let (region, _) = self.region()?;
        workspace_bytes(self.kind(), &self.binding.range, &region)
    }

    /// The reader workspace of `region`, this pin's region its hold found.
    pub(crate) fn region_bytes(&self, region: &CheckedRegion) -> Result<usize, StoreError> {
        workspace_bytes(self.kind(), &self.binding.range, region)
    }

    /// This pin's region, found through its file's checked directory, and the reads finding it
    /// took: none once the identity keeps it.
    pub(crate) fn region(
        &self,
    ) -> Result<(Arc<CheckedRegion>, crate::file::raw::Reads), StoreError> {
        checked_region(self.identity.as_ref(), &self.binding)
    }

    /// A native reader of `region`, this pin's region its [`Pin::region`] found with the reads
    /// `opening` finding it took, within this pin's borrow; the region is not looked up again.
    pub(crate) fn opened(
        &self,
        region: &CheckedRegion,
        opening: crate::file::raw::Reads,
        budget: usize,
    ) -> Result<crate::file::raw::Pages<'_>, StoreError> {
        self.borrowed().into_region(region, opening, budget)
    }

    /// A native reader within this pin's borrow and its region's own workspace, the region found
    /// once.
    pub(crate) fn sized(&self) -> Result<crate::file::raw::Pages<'_>, StoreError> {
        self.borrowed().into_sized()
    }

    /// A native reader taking this pin's hold, within its region's own workspace, the region
    /// found once.
    pub(crate) fn into_sized(self) -> Result<crate::file::raw::Pages<'publication>, StoreError> {
        let (region, opening) = self.region()?;
        let bytes = self.region_bytes(&region)?;
        self.into_region(&region, opening, bytes)
    }

    /// A native reader within this pin's borrow; a borrowed or shared identity alike is borrowed.
    pub(crate) fn raw(&self, budget: usize) -> Result<crate::file::raw::Pages<'_>, StoreError> {
        self.borrowed().into_raw(budget)
    }

    /// A native reader taking this pin's hold, for a reader outliving the pin; nothing is cloned.
    pub(crate) fn into_raw(
        self,
        budget: usize,
    ) -> Result<crate::file::raw::Pages<'publication>, StoreError> {
        let (region, opening) = self.region()?;
        self.into_region(&region, opening, budget)
    }

    /// A native reader of `region`, this pin's region its hold found with the reads `opening`
    /// finding it took, taking this pin's hold; the region is not looked up again.
    pub(crate) fn into_region(
        self,
        region: &CheckedRegion,
        mut opening: crate::file::raw::Reads,
        budget: usize,
    ) -> Result<crate::file::raw::Pages<'publication>, StoreError> {
        let Self { identity, binding } = self;
        let (dictionary, found) = dictionary(identity.as_ref(), &binding, region)?;
        opening.span_requests += found.span_requests;
        opening.requested_bytes += found.requested_bytes;
        if workspace_bytes(&binding.kind, &binding.range, region)? > budget {
            return Err(StoreError::InsufficientMemory);
        }
        let (file, cache, checked) = (
            identity.as_ref().file,
            Arc::clone(&identity.as_ref().cache),
            Arc::clone(&identity.as_ref().checked),
        );
        let mut reader = crate::file::raw::Pages::from_region(
            crate::file::Input::Identity(identity),
            &file,
            region,
            dictionary,
            budget,
            cache,
            checked,
        )?;
        reader.add_reads(&opening);
        Ok(reader)
    }
}

/// The binding ownership a native reader of `kind` over `range` holds besides its region's
/// workspace.
fn binding_bytes(kind: &Kind, range: &crate::file::Range) -> Result<usize, StoreError> {
    let owned = kind
        .encoded_size()
        .checked_add(1)
        .and_then(|bytes| bytes.checked_mul(size_of::<String>() + 2))
        .and_then(|bytes| bytes.checked_add(range.encoded_size()));
    let Some(bytes) = owned.and_then(|bytes| bytes.checked_add(32)) else {
        return Err(StoreError::SizeOverflow);
    };
    Ok(bytes)
}

/// The reader workspace of `region`, a region of a native file of `kind` over `range`, kept
/// with the region once computed.
fn workspace_bytes(
    kind: &Kind,
    range: &crate::file::Range,
    region: &CheckedRegion,
) -> Result<usize, StoreError> {
    if let Some(bytes) = region.workspace.get() {
        return Ok(*bytes);
    }
    let workspace = region.region.read_bytes()?;
    let Some(bytes) = binding_bytes(kind, range)?
        .checked_add(workspace)
        .map(|bytes| bytes.max(crate::file::READ_BYTES))
    else {
        return Err(StoreError::SizeOverflow);
    };
    Ok(*region.workspace.get_or_init(|| bytes))
}

/// The workspace finding a region of a native file of `kind` over `range` holds.
pub(crate) fn finding_bytes(kind: &Kind, range: &crate::file::Range) -> Result<usize, StoreError> {
    let Some(bytes) = binding_bytes(kind, range)?
        .checked_add(crate::file::packed::FIND_BYTES)
        .map(|bytes| bytes.max(crate::file::READ_BYTES))
    else {
        return Err(StoreError::SizeOverflow);
    };
    Ok(bytes)
}

/// The region of `identity`'s file bound to `kind` over `range`, from the checked directory
/// facts or the file's directory, and the reads finding it took.
fn checked_region(
    identity: &Arc<Identity>,
    binding: &Binding,
) -> Result<(Arc<CheckedRegion>, crate::file::raw::Reads), StoreError> {
    let Binding { kind, range, footer_crc: _, chain: _ } = binding;
    let budget = finding_bytes(kind, range)?;
    let key = crate::file::packed::RegionKey::of(kind, range);
    let (region, opening) = keyed(identity, binding, budget, &key)?;
    if region.region.domain() != crate::file::domain(kind, range) {
        return Err(local_error(
            &identity.file,
            Some(&identity.checked),
            StoreError::BindingMismatch,
        ));
    }
    Ok((region, opening))
}

/// Where the Keys dictionary `region` binds starts in `identity`'s file of `kind` over `range`,
/// found as the file's dictionary region and checked against the binding, and the reads finding
/// it took; `None` when the region binds none. The region keeps it once found.
fn dictionary(
    identity: &Arc<Identity>,
    binding: &Binding,
    checked: &CheckedRegion,
) -> Result<(Option<u64>, crate::file::raw::Reads), StoreError> {
    use crate::file::packed::Format;
    let Binding { kind, range, footer_crc: _, chain } = binding;
    if let Some(start) = checked.dictionary.get() {
        return Ok((*start, crate::file::raw::Reads::default()));
    }
    let region = &checked.region;
    let dictionary = match region.descriptor()?.dictionary {
        (0, _) => return Ok((None, crate::file::raw::Reads::default())),
        declared => declared,
    };
    let budget = finding_bytes(kind, range)?;
    let domain = crate::file::packed::Binding {
        chain: *chain,
        kind: crate::file::packed::Kind::of(kind),
        range: range.clone(),
    }
    .domain();
    let key = crate::file::packed::RegionKey::dictionary(domain);
    let (found, reads) = keyed(identity, binding, budget, &key)?;
    match found.region.format() {
        Format::Dictionary { domain: _, sections: [declared] } if *declared == dictionary => {
            Ok((*checked.dictionary.get_or_init(|| Some(found.region.base())), reads))
        }
        Format::Dictionary { domain: _, sections: _ } | Format::Paged { descriptor: _ } => {
            Err(local_error(&identity.file, Some(&identity.checked), StoreError::BindingMismatch))
        }
    }
}

/// The region `key` of `identity`'s file of `kind`, from the checked directory facts or the
/// file's directory read within `budget`, and the reads finding it took.
fn keyed(
    identity: &Arc<Identity>,
    binding: &Binding,
    budget: usize,
    key: &crate::file::packed::RegionKey,
) -> Result<(Arc<CheckedRegion>, crate::file::raw::Reads), StoreError> {
    let Binding { kind, range: _, footer_crc, chain } = binding;
    let (file, checked, blocks_per_file) =
        (identity.file, Arc::clone(&identity.checked), identity.blocks_per_file);
    let cached = checked.lock().region(&file.hash(), key);
    if let Some(region) = cached {
        return Ok((region, crate::file::raw::Reads::default()));
    }
    let input = crate::file::Input::Identity(Cow::Borrowed(identity));
    // A damaged file's directory facts are not kept, so each open validates its directory again.
    let directory = checked
        .lock()
        .rows()
        .get(&file.hash())
        .filter(|row| !row.damaged)
        .and_then(|row| row.directory.clone());
    let mut opening = crate::file::raw::Reads::default();
    let (footer, declaration) = match directory {
        Some(directory) => directory,
        None => {
            let (read_directory, bytes) = input
                .file()
                .and_then(|input| {
                    crate::file::packed::Directory::declared(input, &file, *footer_crc, budget)
                })
                .map_err(|error| local_error(&file, Some(&checked), error))?;
            opening = read_directory.reads;
            let declaration: Arc<[u8]> = Arc::from(bytes);
            checked.lock().record_directory(
                &file.hash(),
                read_directory.footer.clone(),
                Arc::clone(&declaration),
            );
            (read_directory.footer, declaration)
        }
    };
    let declared = crate::file::packed::Binding::read(&declaration, chain, blocks_per_file)
        .map_err(|error| local_error(&file, Some(&checked), error))?;
    if declared.kind != crate::file::packed::Kind::of(kind) {
        return Err(local_error(&file, Some(&checked), StoreError::BindingMismatch));
    }
    let (region, reads) = crate::file::packed::find_region(
        &input,
        &file,
        crate::file::packed::Location { footer, domain: declared.domain(), key },
        budget,
        &checked,
    )?;
    let Some(region) = region else {
        return Err(local_error(&file, Some(&checked), StoreError::MissingRegion));
    };
    opening.span_requests += reads.span_requests;
    opening.requested_bytes += reads.requested_bytes;
    Ok((region, opening))
}

/// A catalogue record and the identity of its file, which every publication holding the record
/// owns: minted once under the files lock, then borrowed by reads.
pub(crate) struct Kept {
    record: Arc<crate::file::Record>,
    identity: Arc<Identity>,
}

impl Clone for Kept {
    fn clone(&self) -> Self {
        Self { record: Arc::clone(&self.record), identity: self.identity.share() }
    }
}

impl Kept {
    /// Mints, or shares across row aliases, the identity of `record` at `key`; the caller holds
    /// the files lock.
    pub(crate) fn new<R>(core: &Arc<Core>, key: &(Kind, u32), record: R) -> Result<Self, StoreError>
    where
        Arc<crate::file::Record>: From<R>,
    {
        let record = Arc::from(record);
        let identity = identity(core, key, &record.file)?;
        Ok(Self { record, identity })
    }

    /// This record's file bound to `kind`, borrowing the publication's identity.
    pub(crate) fn held(&self, chain: &H256, kind: &Kind) -> Pin<'_> {
        Pin {
            identity: Cow::Borrowed(&self.identity),
            binding: Cow::Owned(Binding {
                kind: kind.clone(),
                range: self.record.range.clone(),
                footer_crc: self.record.crc,
                chain: *chain,
            }),
        }
    }

    pub(crate) fn record(&self) -> &crate::file::Record {
        &self.record
    }

    pub(crate) fn blocks_per_file(&self) -> u32 {
        self.identity.blocks_per_file
    }
}

/// A changes file of one entry in one file range: the catalogue row the publication's range
/// record names, with the region a read found for it while its file's checked row keeps it.
pub(crate) struct RangeFile {
    row: (Kind, u32),
    kept: Kept,
    #[expect(
        clippy::disallowed_types,
        reason = "the first read that finds the region keeps it; concurrent reads share that one"
    )]
    region: std::sync::OnceLock<Arc<CheckedRegion>>,
}

impl RangeFile {
    #[expect(clippy::disallowed_types, reason = "the cell that the `region` field declares")]
    pub(crate) fn new(row: (Kind, u32), kept: Kept) -> Self {
        Self { row, kept, region: std::sync::OnceLock::new() }
    }

    /// The catalogue row: its key and its held file.
    pub(crate) fn row(&self) -> (&(Kind, u32), &Kept) {
        (&self.row, &self.kept)
    }

    /// The region this file's row selects while its checked row keeps it; otherwise `None`, and
    /// [`Self::find`] finds it.
    pub(crate) fn region(&self) -> Option<&Arc<CheckedRegion>> {
        self.region.get().filter(|region| region.kept())
    }

    /// The region this file's row selects, found through its file's checked directory with the
    /// reads finding it took, and kept here once its file's checked row keeps it.
    pub(crate) fn find(
        &self,
        chain: &H256,
    ) -> Result<(Arc<CheckedRegion>, crate::file::raw::Reads), StoreError> {
        let found = self.kept.held(chain, &self.row.0).region()?;
        if found.0.kept() {
            let _ = self.region.get_or_init(|| Arc::clone(&found.0));
        }
        Ok(found)
    }
}

impl PartialEq for Kept {
    /// A record names its file by content identity, so equal records share one identity.
    fn eq(&self, other: &Self) -> bool {
        self.record == other.record
    }
}

impl Eq for Kept {}

impl core::fmt::Debug for Kept {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        self.record.fmt(f)
    }
}

/// The catalogue row of `kind` at `from` in the current publication, sharing its identity.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn open(store: &Store, kind: &Kind, from: u32) -> Result<Pin<'static>, StoreError> {
    open_with(store, kind, from, crate::store::FileAccess::Physical)
}

/// Opens the exact file identity in the requested view of one publication.
pub(crate) fn open_with(
    store: &Store,
    kind: &Kind,
    from: u32,
    access: crate::store::FileAccess,
) -> Result<Pin<'static>, StoreError> {
    let published = store.core().published.load_full();
    let catalogue = published.file_catalogue(access);
    let row = catalogue.row(&(kind.clone(), from))?;
    Ok(row.held(&store.chain().genesis().hash(), kind).owned())
}

/// Shares a file identity under the files lock.
#[expect(
    clippy::disallowed_types,
    reason = "the registry holds weak references so an identity leaves when its last owner drops; \
              the retiring flag and the descriptor cell are the ones the identity declares"
)]
pub(crate) fn identity(
    core: &Arc<Core>,
    owner: &(Kind, u32),
    file: &File,
) -> Result<Arc<Identity>, StoreError> {
    let mut pins = core.pins.lock();
    if let Some(identity) = pins.get(&file.hash()).and_then(std::sync::Weak::upgrade) {
        if identity.file != *file {
            // reason: the identity may be the last owner, whose Drop takes this guard.
            drop(pins);
            return Err(StoreError::FileLengthMismatch { file: *file });
        }
        return Ok(identity);
    }
    let identity = Arc::new(Identity {
        file: *file,
        blocks_per_file: core.chain.blocks_per_file(),
        cache: Arc::clone(&core.cache),
        checked: Arc::clone(&core.checked),
        input: std::sync::OnceLock::new(),
        open_files: core.open_files.clone(),
        clones: core.identity_clones.clone(),
        location: Location::Kept {
            directory: core.directory.clone(),
            owner: Box::new(Some(owner.clone())),
            _lock: Arc::clone(&core.lock_guard),
            pins: Arc::clone(&core.pins),
            retired: Arc::clone(&core.retired),
            retiring: AtomicBool::new(false),
        },
    });
    let _ = pins.insert(file.hash(), Arc::downgrade(&identity));
    Ok(identity)
}

/// A writer's capture of a FILES row; the caller holds the files lock, and the physical identity
/// is shared across row aliases and with the publications holding the row.
pub(crate) fn open_row(
    core: &Arc<Core>,
    chain: &H256,
    kind: &Kind,
    from: u32,
    record: &crate::file::Record,
) -> Result<Pin<'static>, StoreError> {
    let identity = identity(core, &(kind.clone(), from), &record.file)?;
    Ok(Pin {
        identity: Cow::Owned(identity),
        binding: Cow::Owned(Binding {
            kind: kind.clone(),
            range: record.range.clone(),
            footer_crc: record.crc,
            chain: *chain,
        }),
    })
}

pub(crate) fn remove(store: &Store, hash: &H256) -> Result<(), StoreError> {
    if let Err(error) = fs::remove_file(store.core().directory.join(format!("{hash:x}")))
        && error.kind() != io::ErrorKind::NotFound
    {
        return Err(StoreError::Remove(error));
    }
    Ok(())
}

/// Counts one length check of an open, for the tests that prove how many an open makes.
fn length_checked() {
    cfg_select! {
        test => crate::file::tests::LENGTH_CHECKS.set(crate::file::tests::LENGTH_CHECKS.get() + 1),
        _ => {}
    }
}

#[cfg(test)]
pub(crate) mod tests {
    impl Retired {
        /// The queued rows, oldest first.
        pub(crate) fn as_slice(&self) -> &[RetiredRow] {
            &self.0
        }
    }

    use std::io::{Read as _, Seek as _, SeekFrom};

    use shukuzo_core::merkle::{Entry, StorageBytes};

    use super::*;
    use crate::{Pools, store::tests::open};

    impl CheckedFile {
        pub(crate) const fn directory(&self) -> Option<&(crate::file::packed::Footer, Arc<[u8]>)> {
            self.directory.as_ref()
        }
    }

    impl Checked {
        pub(crate) fn clear(&mut self) {
            self.rows.clear();
        }

        pub(crate) fn is_damaged(&self, hash: &H256) -> bool {
            self.rows.get(hash).is_some_and(|row| row.damaged)
        }
    }

    impl Kept {
        /// The physical identity this row shares with every row naming its file.
        pub(crate) fn identity(&self) -> &Arc<Identity> {
            &self.identity
        }
    }

    fn record(store: &Store, bytes: &[u8]) -> File {
        let file = File::import(&mut &*bytes).unwrap();
        fs::write(store.core().directory.join(file.name()), bytes).unwrap();
        let write = store.core().db.begin_write().unwrap();
        let mut publication = store.core().facts();
        {
            let key = (Kind::Chain(crate::file::Chain::Block), 1);
            let record = crate::file::Record {
                file,
                range: crate::file::Range::Changes(1..=1),
                crc: 0,
                writes: crate::file::LogicalWrites::default(),
            };
            publication.insert(store.core(), &key, &record).unwrap();
            let _ = crate::store::tests::advance(&write, crate::store::FILES)
                .unwrap()
                .insert(key, record)
                .unwrap();
        }
        store.commit_flushed(write, publication).unwrap();
        file
    }

    /// Frame reads through one identity check the file's length once, when its descriptor is
    /// opened, not on each read of the identity's descriptor.
    #[test]
    fn repeated_frame_reads_check_the_length_once() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let _ = record(&store, b"repeatedly read file");
        let checks = || crate::file::tests::LENGTH_CHECKS.get();
        let before = checks();
        let pin = store.pin(&Kind::Chain(crate::file::Chain::Block), 1).unwrap();
        let input = crate::file::Input::Identity(Cow::Borrowed(pin.identity()));
        for _ in 0..4 {
            let _ = input.file().unwrap();
        }
        assert_eq!(checks() - before, 1);
    }

    /// A kept file whose length differs from its catalogue identity's is marked damaged, and
    /// its identity keeps no descriptor for later reads to reuse.
    #[test]
    fn length_mismatch_marks_damage_and_publishes_no_descriptor() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let file = record(&store, b"catalogued length");
        let pin = super::open(&store, &Kind::Chain(crate::file::Chain::Block), 1).unwrap();
        fs::write(store.core().directory.join(file.name()), b"other length").unwrap();
        for _ in 0..2 {
            let error = pin.reader().err().unwrap();
            assert_eq!(error.kind(), crate::ErrorKind::Backend);
            assert!(
                matches!(error, StoreError::FileLengthMismatch { file: found } if found == file),
                "{error:?}"
            );
            assert!(pin.identity().input.get().is_none());
        }
        assert!(store.core().checked.lock().rows().get(&file.hash()).unwrap().damaged);
    }

    /// An identity keeps reading the file it opened after the file is unlinked, while an identity
    /// minted after the removal finds no file rather than the unlinked inode.
    #[test]
    fn removal_leaves_later_identities_no_descriptor_of_the_unlinked_inode() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let bytes = b"removed file";
        let file = record(&store, bytes);
        let owner = (Kind::Chain(crate::file::Chain::Block), 1);
        let previous = identity(store.core(), &owner, &file).unwrap();
        let _ = previous.input().unwrap();
        remove(&store, &file.hash()).unwrap();
        assert!(!store.core().directory.join(file.name()).exists());
        store.core().pins.lock().clear();
        let later = identity(store.core(), &owner, &file).unwrap();
        assert!(!Arc::ptr_eq(&previous, &later));
        assert!(matches!(
            later.input(),
            Err(StoreError::MissingFile { file: missing }) if missing == file
        ));
        let mut read = vec![0; bytes.len()];
        std::os::unix::fs::FileExt::read_exact_at(previous.input().unwrap(), &mut read, 0).unwrap();
        assert_eq!(read, bytes);
    }

    #[test]
    fn packed_catalogue_aliases_require_exact_regions_and_context() {
        for case in 0..6 {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
            let source = Kind::Storage(crate::file::Storage::Changes(Entry::Main(
                Entry::of(b"a").into_owned(),
            )));
            let range = crate::file::Range::Changes(1..=2);
            let chain = if case == 1 { H256::repeat_byte(7) } else { store.chain().genesis_hash() };
            let first_block = if case == 2 {
                2 * store.chain().blocks_per_file()
            } else {
                store.chain().blocks_per_file()
            };
            let rows =
                [crate::file::raw::storage(b"a", 2, Some(StorageBytes::inline(b"value")), 1 << 20)
                    .unwrap()];
            let mut output = tempfile::NamedTempFile::new_in(directory.path()).unwrap();
            let claim = crate::file::testing::write_test_claim(
                output.as_file_mut(),
                directory.path(),
                &crate::file::testing::Declared {
                    chain,
                    kind: &source,
                    range: &range,
                    blocks_per_file: first_block,
                },
                &rows,
                32 << 20,
            )
            .unwrap();
            let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
            let selected = match case {
                3 => Kind::Chain(crate::file::Chain::Block),
                4 => Kind::Storage(crate::file::Storage::Changes(Entry::Main(
                    Entry::of(b"b").into_owned(),
                ))),
                _ => source,
            };
            let selected_range = if case == 5 { crate::file::Range::Changes(1..=3) } else { range };
            let record = crate::file::Record {
                file: claim.file,
                range: selected_range,
                crc: claim.footer_crc,
                writes: crate::file::LogicalWrites::default(),
            };
            let held = open_row(store.core(), &store.chain().genesis_hash(), &selected, 1, &record)
                .unwrap();
            let result = held.into_raw(32 << 20);
            if case == 0 {
                let mut reader = result.unwrap();
                assert_eq!(
                    reader.point_at(b"a", 2, |_| Ok(())).unwrap().unwrap().1.as_slice(),
                    rows[0].payload()
                );
            } else {
                let error = result.err().unwrap();
                assert_eq!(error.kind(), crate::ErrorKind::Backend, "case {case}");
                assert!(
                    store.core().checked.lock().rows().get(&claim.file.hash()).unwrap().damaged
                );
            }
        }
    }

    /// A region opened once keeps its checked descriptor, which an open that found it before
    /// receives: a later open reads no footer, binding or directory byte, so damage confined to
    /// those bytes is not read; a read that marks the file damaged drops the descriptor, and a
    /// range file's region with it, and the next open checks the directory again.
    #[test]
    fn kept_region_descriptor_skips_the_directory_until_damage() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let source =
            Kind::Storage(crate::file::Storage::Changes(Entry::Main(Entry::of(b"a").into_owned())));
        let range = crate::file::Range::Changes(1..=2);
        let rows =
            [crate::file::raw::storage(b"a", 2, Some(StorageBytes::inline(b"value")), 1 << 20)
                .unwrap()];
        let mut output = tempfile::NamedTempFile::new_in(directory.path()).unwrap();
        let claim = crate::file::testing::write_test_claim(
            output.as_file_mut(),
            directory.path(),
            &crate::file::testing::Declared {
                chain: store.chain().genesis_hash(),
                kind: &source,
                range: &range,
                blocks_per_file: store.chain().blocks_per_file(),
            },
            &rows,
            32 << 20,
        )
        .unwrap();
        let path = store.core().directory.join(claim.file.name());
        let _ = output.persist(&path).unwrap();
        let record = crate::file::Record {
            file: claim.file,
            range,
            crc: claim.footer_crc,
            writes: crate::file::LogicalWrites::default(),
        };
        let reader = || {
            open_row(store.core(), &store.chain().genesis_hash(), &source, 1, &record)
                .unwrap()
                .into_raw(32 << 20)
        };
        let point = |mut reader: crate::file::raw::Pages<'_>| {
            let value = reader.point_at(b"a", 2, |_| Ok(())).unwrap().unwrap().1;
            assert_eq!(value.as_slice(), rows[0].payload());
            reader.reads().requested_bytes
        };
        assert!(point(reader().unwrap()) > 0);
        let hash = claim.file.hash();
        assert_eq!(store.core().checked.lock().rows().get(&hash).unwrap().regions.len(), 1);
        // An open that found the region before the first was kept receives the kept one.
        let kept = Arc::clone(
            store.core().checked.lock().rows().get(&hash).unwrap().regions.values().next().unwrap(),
        );
        let second = Arc::new(CheckedRegion::new(kept.region.clone()));
        let shared = store.core().checked.lock().record_region(&hash, Arc::clone(&second));
        assert!(Arc::ptr_eq(&shared, &kept));
        assert!(kept.kept() && !second.kept());
        // A range file of the same row takes the kept region with no lookup until damage.
        let file = RangeFile::new(
            (source.clone(), 1),
            Kept::new(store.core(), &(source.clone(), 1), record.clone()).unwrap(),
        );
        assert!(file.region().is_none());
        let (_, reads) = file.find(&store.chain().genesis_hash()).unwrap();
        assert_eq!(reads.requested_bytes, 0);
        assert!(file.region().is_some());
        let mut bytes = fs::read(&path).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert_eq!(point(reader().unwrap()), 0);
        store.core().checked.lock().damaged(&hash);
        assert!(file.region().is_none(), "damage drops the range file's region");
        assert!(store.core().checked.lock().rows().get(&hash).unwrap().regions.is_empty());
        let error = reader().err().unwrap();
        assert_eq!(error.kind(), crate::ErrorKind::Backend);
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert!(point(reader().unwrap()) > 0);
        assert!(store.core().checked.lock().rows().get(&hash).unwrap().regions.is_empty());
    }

    #[test]
    fn shared_identity_outlives_store_without_retaining_database() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let expected = b"physical identity lifetime";
        let file = record(&store, expected);
        let first = store.pin(&Kind::Chain(crate::file::Chain::Block), 1).unwrap();
        let second = store.pin(&Kind::Chain(crate::file::Chain::Block), 1).unwrap();
        assert!(Arc::ptr_eq(first.identity(), second.identity()));
        let owner = Arc::downgrade(&store);
        let database = Arc::downgrade(store.core());
        let retired = Arc::clone(&store.core().retired);
        first.identity.as_ref().retire();
        drop(store);
        assert!(owner.upgrade().is_none());
        assert!(database.upgrade().is_none());
        let mut reader = first.reader().unwrap();
        let mut actual = Vec::new();
        let _ = reader.read_to_end(&mut actual).unwrap();
        assert_eq!(actual, expected);
        drop(first);
        assert_eq!(retired.lock().as_slice(), []);
        drop(second);
        assert_eq!(
            retired.lock().as_slice(),
            [],
            "an active public Reader retains the physical identity"
        );
        drop(reader);
        assert_eq!(
            retired.lock().as_slice().iter().map(|row| row.hash).collect::<Vec<_>>(),
            [file.hash()]
        );
    }

    #[test]
    fn retired_identity_is_shared_until_its_last_cursor_drops() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let file = record(&store, b"retired identity");
        let kind = Kind::Chain(crate::file::Chain::Block);
        let first = store.pin(&kind, 1).unwrap();
        let record = store.core().published.load_full().published.catalogue[&(kind.clone(), 1)]
            .record()
            .clone();
        let _files = store.core().files.write();
        let write = store.core().db.begin_write().unwrap();
        let mut publication = store.core().facts();
        {
            let key = (kind.clone(), 1);
            publication.remove(&key);
            let _ = crate::store::tests::advance(&write, crate::store::FILES)
                .unwrap()
                .remove(key)
                .unwrap();
        }
        store.commit_flushed(write, publication).unwrap();
        first.identity.as_ref().retire();
        let second =
            open_row(store.core(), &store.chain().genesis_hash(), &kind, 1, &record).unwrap();
        assert!(Arc::ptr_eq(first.identity(), second.identity()));
        drop(first);
        crate::prune::retired(&store, &_files).unwrap();
        assert!(directory.path().join(file.name()).exists());
        drop(second);
        crate::prune::retired(&store, &_files).unwrap();
        assert!(!directory.path().join(file.name()).exists());
        remove(&store, &file.hash()).unwrap();
        fs::write(directory.path().join(file.name()), b"retired identity").unwrap();
        drop(_files);
        drop(store);
        let _store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        assert!(!directory.path().join(file.name()).exists());
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded test channels order the reader and retirement worker"
    )]
    fn last_identity_drop_under_file_reader_preserves_a_new_live_owner() {
        use core::time::Duration;

        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let file = record(&store, b"reader-held identity");
        let key = (Kind::Chain(crate::file::Chain::Block), 1);
        let pin = store.pin(&key.0, key.1).unwrap();
        {
            let _files = store.core().files.write();
            let write = store.core().db.begin_write().unwrap();
            let mut next = store.core().facts();
            next.remove(&key);
            let _ = crate::store::tests::advance(&write, crate::store::FILES)
                .unwrap()
                .remove(key.clone())
                .unwrap();
            store.commit_flushed(write, next).unwrap();
        }
        let path = directory.path().join(file.name());
        let (starting, started) = std::sync::mpsc::sync_channel(1);
        let (finished, finish) = std::sync::mpsc::sync_channel(1);
        std::thread::scope(|scope| {
            let files = store.core().files.read();
            let retiring = Arc::clone(&store);
            let worker = scope.spawn(move || {
                starting.send(()).unwrap();
                let files = retiring.core().files.write();
                crate::prune::retired(&retiring, &files).unwrap();
                finished.send(()).unwrap();
            });
            started.recv_timeout(Duration::from_secs(10)).unwrap();
            pin.identity.as_ref().retire();
            drop(pin);
            assert_eq!(store.core().retired.lock().as_slice().len(), 1);
            assert!(path.exists());
            let live = identity(store.core(), &key, &file).unwrap();
            let Location::Kept { retiring, .. } = &live.location else { panic!("kept pin") };
            assert!(!retiring.load(Ordering::Acquire));
            drop(files);
            finish.recv_timeout(Duration::from_secs(10)).unwrap();
            worker.join().unwrap();
            assert!(path.exists());
            assert_eq!(store.core().retired.lock().as_slice(), []);
            assert!(retiring.load(Ordering::Acquire));
            let files = store.core().files.read();
            drop(live);
            assert_eq!(store.core().retired.lock().as_slice().len(), 1);
            drop(files);
        });
        crate::prune::retired(&store, &store.core().files.write()).unwrap();
        assert!(!path.exists());
        assert_eq!(store.core().retired.lock().as_slice(), []);
    }

    #[test]
    fn retirement_owner_survives_weak_registry_cleanup_and_unlink_failure() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let file = record(&store, b"queued owner");
        let key = (Kind::Chain(crate::file::Chain::Block), 1);
        let pin = store.pin(&key.0, key.1).unwrap();
        let files = store.core().files.write();
        let write = store.core().db.begin_write().unwrap();
        let mut next = store.core().facts();
        next.remove(&key);
        let _ = crate::store::tests::advance(&write, crate::store::FILES)
            .unwrap()
            .remove(key.clone())
            .unwrap();
        store.commit_flushed(write, next).unwrap();
        pin.identity.as_ref().retire();
        // reason: the last cursor can drop under the file writer; Drop must only enqueue.
        drop(pin);
        store.core().pins.lock().clear();
        assert_eq!(store.core().retired.lock().as_slice()[0].owner, key);
        let path = directory.path().join(file.name());
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(crate::prune::retired(&store, &files).is_err());
        assert_eq!(store.core().retired.lock().as_slice().len(), 1);
        fs::remove_dir(&path).unwrap();
        fs::write(&path, b"queued owner").unwrap();
        crate::prune::retired(&store, &files).unwrap();
        assert!(!path.exists());
        assert_eq!(store.core().retired.lock().as_slice(), []);
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the retiring thread and pauses it at its unlink fault site"
    )]
    fn retirement_excludes_publication_between_owner_lookup_and_unlink() {
        #[derive(Debug, PartialEq)]
        enum Step {
            Unlinking,
            Retired,
        }
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let bytes = b"republished after retirement";
        let file = record(&store, bytes);
        let key = (Kind::Chain(crate::file::Chain::Block), 1);
        let row = store
            .core()
            .published
            .load_full()
            .published
            .catalogue
            .get(&key)
            .unwrap()
            .record()
            .clone();
        let pin = store.pin(&key.0, key.1).unwrap();
        let path = directory.path().join(file.name());
        let (step, steps) = std::sync::mpsc::sync_channel(2);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        std::thread::scope(|scope| {
            let retiring = Arc::clone(&store);
            let retired = key.clone();
            let unlinking = step.clone();
            let worker = scope.spawn(move || {
                let files = retiring.core().files.write();
                let write = retiring.core().db.begin_write().unwrap();
                let mut next = retiring.core().facts();
                next.remove(&retired);
                let _ = crate::store::tests::advance(&write, crate::store::FILES)
                    .unwrap()
                    .remove(retired)
                    .unwrap();
                retiring.commit_flushed(write, next).unwrap();
                pin.identity.as_ref().retire();
                drop(pin);
                assert_eq!(retiring.core().retired.lock().as_slice().len(), 1);
                retiring.inject(crate::store::Site::Unlink, move || {
                    unlinking.send(Step::Unlinking).unwrap();
                    released.recv().unwrap();
                });
                crate::prune::retired(&retiring, &files).unwrap();
                step.send(Step::Retired).unwrap();
            });
            assert_eq!(steps.recv().unwrap(), Step::Unlinking);
            let excluded = store.core().files.try_write().is_none();
            let existed = path.exists();
            release.send(()).unwrap();
            assert!(excluded);
            assert!(existed);
            let _files = store.core().files.write();
            assert!(!path.exists());
            fs::write(&path, bytes).unwrap();
            let write = store.core().db.begin_write().unwrap();
            let mut next = store.core().facts();
            next.insert(store.core(), &key, &row).unwrap();
            let _ = crate::store::tests::advance(&write, crate::store::FILES)
                .unwrap()
                .insert(key.clone(), row)
                .unwrap();
            store.commit_flushed(write, next).unwrap();
            worker.join().unwrap();
            assert_eq!(steps.recv().unwrap(), Step::Retired);
        });
        assert!(path.exists());
        assert_eq!(
            store.core().published.load_full().published.catalogue.get(&key).unwrap().record().file,
            file
        );
        assert_eq!(store.core().retired.lock().as_slice(), []);
    }

    #[test]
    fn queued_retirement_preserves_a_republished_identity() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let file = record(&store, b"republished owner");
        let key = (Kind::Chain(crate::file::Chain::Block), 1);
        let pin = store.pin(&key.0, key.1).unwrap();
        let files = store.core().files.write();
        let row = store
            .core()
            .published
            .load_full()
            .published
            .catalogue
            .get(&key)
            .unwrap()
            .record()
            .clone();
        let write = store.core().db.begin_write().unwrap();
        let mut next = store.core().facts();
        next.remove(&key);
        let _ = crate::store::tests::advance(&write, crate::store::FILES)
            .unwrap()
            .remove(key.clone())
            .unwrap();
        store.commit_flushed(write, next).unwrap();
        pin.identity.as_ref().retire();
        drop(pin);
        assert_eq!(store.core().retired.lock().as_slice().len(), 1);
        store.core().pins.lock().clear();
        let write = store.core().db.begin_write().unwrap();
        let mut next = store.core().facts();
        next.insert(store.core(), &key, &row).unwrap();
        let _ = crate::store::tests::advance(&write, crate::store::FILES)
            .unwrap()
            .insert(key.clone(), row)
            .unwrap();
        store.commit_flushed(write, next).unwrap();
        crate::prune::retired(&store, &files).unwrap();
        assert!(directory.path().join(file.name()).exists());
        assert_eq!(store.core().retired.lock().as_slice(), []);
        assert_eq!(
            store.core().published.load_full().published.catalogue.get(&key).unwrap().record().file,
            file
        );
    }

    #[test]
    fn physical_lock_survives_last_store_owner() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let kind = Kind::Chain(crate::file::Chain::Block);
        let genesis = store.chain().genesis();
        let header = shukuzo_test_support::history::child(genesis, genesis.state_root);
        let number = header.number;
        crate::close::tests::snapshot(
            &store,
            kind.clone(),
            crate::file::Range::Changes(number..=number),
            vec![
                crate::file::raw::block(
                    number,
                    &parity_scale_codec::Encode::encode(&header),
                    None,
                    crate::file::READ_BYTES,
                )
                .unwrap(),
            ],
        );
        let pin = store.pin(&kind, number).unwrap();
        drop(store);
        let reopen = || {
            Store::open_existing(
                directory.path(),
                crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]),
                Vec::new(),
                crate::Resources {
                    pools: Pools {
                        state: Arc::new(
                            rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                        ),
                        closing: Arc::new(
                            rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                        ),
                        sync: crate::sync::testing::observed,
                    },
                    budgets: crate::Budgets { cache_bytes: 64 << 20 },
                    hasher: crate::SeedableRandomState::fixed(),
                },
            )
        };
        assert_eq!(reopen().err().unwrap().kind(), crate::ErrorKind::Request);
        drop(pin);
        let _ = reopen().unwrap();
    }

    #[test]
    fn failed_identity_check_leaves_no_live_pin() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let file = record(&store, b"expected bytes");
        fs::write(directory.path().join(file.name()), b"different bytes").unwrap();
        assert_eq!(
            store.pin(&Kind::Chain(crate::file::Chain::Block), 1).err().unwrap().kind(),
            crate::ErrorKind::Backend
        );
        assert!(crate::store::tests::only_published(&store));
        fs::remove_file(directory.path().join(file.name())).unwrap();
        assert_eq!(
            store.pin(&Kind::Chain(crate::file::Chain::Block), 1).err().unwrap().kind(),
            crate::ErrorKind::Backend
        );
        assert!(crate::store::tests::only_published(&store));
    }

    #[test]
    fn native_read_reports_a_missing_file_after_capture() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let file = record(&store, b"expected bytes");
        let kind = Kind::Chain(crate::file::Chain::Block);
        let pin = {
            let _files = store.core().files.read();
            super::open(&store, &kind, 1).unwrap()
        };
        fs::remove_file(directory.path().join(file.name())).unwrap();
        assert!(matches!(
            pin.read_bytes(),
            Err(StoreError::MissingFile { file: missing }) if missing == file
        ));
    }

    /// An identity's registry entry leaves with its last owner, and an older identity of the
    /// same file whose entry a newer one replaced leaves the newer entry in place.
    #[test]
    fn identity_entry_leaves_the_registry_on_drop() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let bytes = b"registered identity";
        let file = File::import(&mut &bytes[..]).unwrap();
        let owner = (Kind::Chain(crate::file::Chain::Block), 1);
        let older = identity(store.core(), &owner, &file).unwrap();
        let shared = identity(store.core(), &owner, &file).unwrap();
        assert!(Arc::ptr_eq(&older, &shared));
        drop(shared);
        assert!(core::ptr::eq(
            store.core().pins.lock()[&file.hash()].as_ptr(),
            Arc::as_ptr(&older)
        ));
        store.core().pins.lock().clear();
        let newer = identity(store.core(), &owner, &file).unwrap();
        assert!(!Arc::ptr_eq(&older, &newer));
        drop(older);
        assert!(core::ptr::eq(
            store.core().pins.lock()[&file.hash()].as_ptr(),
            Arc::as_ptr(&newer)
        ));
        drop(newer);
        assert!(!store.core().pins.lock().contains_key(&file.hash()));
    }

    /// More readers of one file than the open-file limit allows descriptors share its identity's
    /// one descriptor.
    #[test]
    fn repeated_readers_reuse_one_descriptor_under_native_limit() {
        const CHILD: &str = "SHUKUZO_TEST_KEPT_DESCRIPTOR_CHILD";
        const TEST: &str = "pin::tests::repeated_readers_reuse_one_descriptor_under_native_limit";
        #[expect(
            clippy::disallowed_methods,
            reason = "the test re-runs itself under a lower descriptor limit and the variable tells the child"
        )]
        let parent = std::env::var_os(CHILD).is_none();
        if parent {
            let limit = crate::store::DESCRIPTORS_BESIDE_FILES + 128;
            let output = std::process::Command::new("/bin/sh")
                .args(["-c", &format!("ulimit -n {limit}; exec \"$0\" \"$@\"")])
                .arg(std::env::current_exe().unwrap())
                .args(["--exact", TEST, "--nocapture"])
                .env(CHILD, "bounded")
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            return;
        }
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let expected = b"independent kept positions";
        let _ = record(&store, expected);
        let pin = store.pin(&Kind::Chain(crate::file::Chain::Block), 1).unwrap();
        let count = crate::store::DESCRIPTORS_BESIDE_FILES + 256;
        let mut readers: Vec<_> = (0..count).map(|_| pin.reader().unwrap()).collect();
        for reader in &mut readers {
            let mut bytes = Vec::new();
            let _ = reader.read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes, expected);
        }
    }

    /// A failed open keeps no descriptor, and every reader of a file shares the one its identity
    /// holds until it drops, which the open-files gauge counts beside the process's limit.
    #[test]
    fn open_files_count_one_descriptor_per_identity() {
        let directory = shukuzo_test_utils::directory::scratch();
        let registry = substrate_prometheus_endpoint::Registry::new();
        let store = Store::open(
            directory.path(),
            crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]),
            Vec::new(),
            Some(crate::pruning::Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            Some(&registry),
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let measured = || {
            let families = registry.gather();
            let value = |name| {
                families.iter().find(|family| family.get_name() == name).unwrap().get_metric()[0]
                    .get_gauge()
                    .get_value()
            };
            (value("shukuzo_open_files"), value("shukuzo_open_files_limit"))
        };
        let limit = rustix::process::getrlimit(rustix::process::Resource::Nofile).current.unwrap();
        assert_eq!(measured(), (0.0, limit as f64));
        let expected = b"retry descriptor opening";
        let file = record(&store, expected);
        assert_eq!(measured().0, 0.0, "recording opens no kept descriptor");
        let key = (Kind::Chain(crate::file::Chain::Block), 1);
        let path = directory.path().join(file.name());
        fs::remove_file(&path).unwrap();
        assert_eq!(store.pin(&key.0, key.1).err().unwrap().kind(), crate::ErrorKind::Backend);
        assert_eq!(measured().0, 0.0, "a failed open keeps no descriptor");
        fs::write(&path, expected).unwrap();
        let pin = store.pin(&key.0, key.1).unwrap();
        assert_eq!(measured().0, 1.0);
        let mut first = pin.reader().unwrap();
        let mut second = pin.reader().unwrap();
        let _ = first.seek(SeekFrom::Start(6)).unwrap();
        let mut bytes = Vec::new();
        let _ = second.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, expected);
        bytes.clear();
        let _ = first.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, expected[6..]);
        assert_eq!(measured().0, 1.0, "cursor count is not descriptor count");
        drop((first, second));
        let files = store.core().files.write();
        let write = store.core().db.begin_write().unwrap();
        let mut next = store.core().facts();
        next.remove(&key);
        let _ = crate::store::tests::advance(&write, crate::store::FILES)
            .unwrap()
            .remove(key.clone())
            .unwrap();
        store.commit_flushed(write, next).unwrap();
        drop(files);
        assert_eq!(measured().0, 1.0, "a reader's identity keeps its descriptor");
        drop(pin);
        assert_eq!(measured().0, 0.0, "the descriptor closes with its identity");
    }

    /// A store whose kept files the hard open-file limit cannot hold beside the node's other
    /// descriptors refuses to open, naming the figures; a lower soft limit, which the node raises
    /// to the hard one at start, refuses nothing.
    #[test]
    fn open_refuses_more_kept_files_than_the_hard_descriptor_limit_holds() {
        const CHILD: &str = "SHUKUZO_TEST_HARD_DESCRIPTOR_CHILD";
        const TEST: &str =
            "pin::tests::open_refuses_more_kept_files_than_the_hard_descriptor_limit_holds";
        const FILES: u64 = 128;
        let hard = crate::store::DESCRIPTORS_BESIDE_FILES + FILES;
        #[expect(
            clippy::disallowed_methods,
            reason = "the test re-runs itself under lower descriptor limits and the variable tells the child"
        )]
        let parent = std::env::var_os(CHILD).is_none();
        if parent {
            let output = std::process::Command::new("/bin/sh")
                .args(["-c", &format!("ulimit -Sn 1024; ulimit -Hn {hard}; exec \"$0\" \"$@\"")])
                .arg(std::env::current_exe().unwrap())
                .args(["--exact", TEST, "--nocapture"])
                .env(CHILD, "bounded")
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            return;
        }
        let limits = rustix::process::getrlimit(rustix::process::Resource::Nofile);
        assert_eq!((limits.current, limits.maximum), (Some(1024), Some(hard)));
        crate::store::descriptor_limit(usize::try_from(FILES).unwrap()).unwrap();
        let error =
            crate::store::descriptor_limit(usize::try_from(FILES + 1).unwrap()).unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Exhausted);
        assert!(
            matches!(
                error,
                StoreError::DescriptorLimit { files, limit } if files == FILES + 1 && limit == hard
            ),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "the store's {} history files and {} other descriptors need {} open files, above \
                 the hard open-file limit of {hard}; the hard limit must be raised to at least {}",
                FILES + 1,
                crate::store::DESCRIPTORS_BESIDE_FILES,
                hard + 1,
                hard + 1
            )
        );
    }

    /// Spill identities share checked bytes without taking any kept-file retirement slot.
    #[test]
    fn spill_pin_drop_leaves_retirement_untouched() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        crate::close::tests::segment_rows(
            &store,
            vec![
                crate::close::tests::change(
                    crate::generation::KeyRef::Storage { child: None, key: b"key" },
                    1,
                    Some(StorageBytes::inline(b"value")),
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let key = (Kind::Chain(crate::file::Chain::Merkle), 1);
        let row =
            store.core().published.load().published.catalogue.get(&key).unwrap().record().clone();
        let kept = store.pin(&key.0, key.1).unwrap();
        let spill =
            crate::execution::Spill::new(&store.core().directory.join("executions"), 0).unwrap();
        let path = spill.path().to_path_buf();
        let _ = fs::copy(store.core().directory.join(row.file.name()), path.join(row.file.name()))
            .unwrap();
        for _ in 0..2 {
            let first = spilled(store.core(), &spill, &store.chain().genesis_hash(), &key.0, &row);
            let second = spilled(store.core(), &spill, &store.chain().genesis_hash(), &key.0, &row);
            let _ = first.raw(crate::file::READ_BYTES).unwrap();
            let _ = second.raw(crate::file::READ_BYTES).unwrap();
            first.identity().retire();
            drop((first, second));
            assert_eq!(store.core().retired.lock().as_slice(), []);
            assert!(path.join(row.file.name()).exists());
        }
        let failed: Result<(), StoreError> = (|| {
            let pin = spilled(store.core(), &spill, &store.chain().genesis_hash(), &key.0, &row);
            let _ = pin.raw(crate::file::READ_BYTES)?;
            Err(StoreError::MalformedPage)
        })();
        assert!(failed.is_err());
        assert_eq!(store.core().retired.lock().as_slice(), []);
        let pin = spilled(store.core(), &spill, &store.chain().genesis_hash(), &key.0, &row);
        drop(spill);
        assert!(path.exists());
        drop(pin);
        assert!(!path.exists());
        let files = store.core().files.write();
        let write = store.core().db.begin_write().unwrap();
        let mut next = store.core().facts();
        next.remove(&key);
        let _ =
            crate::store::tests::advance(&write, crate::store::FILES).unwrap().remove(key).unwrap();
        store.commit_flushed(write, next).unwrap();
        kept.identity().retire();
        drop(kept);
        assert_eq!(store.core().retired.lock().as_slice().len(), 1);
        crate::prune::retired(&store, &files).unwrap();
        assert!(!store.core().directory.join(row.file.name()).exists());
        assert_eq!(store.core().retired.lock().as_slice(), []);
    }

    /// Readers of one closed range share the parsed ArrayIndex while the byte cache keeps it,
    /// and answer as the first reader did.
    #[test]
    fn readers_through_one_identity_parse_its_array_index_once() {
        use crate::file::raw::paged::tests::reader::ARRAY_INDEX_PARSES;
        use crate::store::drain::tests::{History, drain_frozen};
        let first_block = 4 * crate::store::SEGMENT_BLOCKS;
        let hot = [[0x3A_u8; 32].as_slice(), b"hot"].concat();
        let mut history = History::new(first_block, Vec::new());
        for number in first_block..2 * first_block {
            let _ = history
                .commit(vec![(hot.clone(), Some(number.to_le_bytes().repeat(4)))], Vec::new());
            drain_frozen(&history.store);
        }
        let store = &history.store;
        store.close_all().unwrap();
        let kind =
            Kind::Storage(crate::file::Storage::Changes(Entry::Main(Entry::of(&hot).into_owned())));
        let published = store.core().published.load_full();
        let [(_, kept)] = <[_; 1]>::try_from(
            published
                .published
                .catalogue
                .range((kind.clone(), first_block)..=(kind.clone(), 2 * first_block - 1))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        assert_eq!(
            kept.record().range,
            crate::file::Range::Changes(first_block..=2 * first_block - 1)
        );
        let pin = kept.held(&store.chain().genesis_hash(), &kind);
        let read = |block: u32| {
            let mut reader = pin.sized().unwrap();
            assert!(reader.descriptor().counts.array_pages > 0);
            let (_, value) = reader.version(&hot, block).unwrap().unwrap();
            assert_eq!(
                value.storage(),
                Some(StorageBytes::inline(block.to_le_bytes().repeat(4).as_slice())),
                "{block}"
            );
        };
        let before = ARRAY_INDEX_PARSES.get();
        read(first_block);
        let first = ARRAY_INDEX_PARSES.get();
        assert!(first - before <= 1, "the first reader parses it at most once");
        for block in first_block + 1..2 * first_block {
            read(block);
        }
        assert_eq!(ARRAY_INDEX_PARSES.get(), first, "later readers parse none");
    }
}
