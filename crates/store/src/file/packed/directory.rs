//! The packed container of SHUKUZO 3.11: a file's binding, its regions, their directory and
//! the footer that declares them.

use crate::StoreError;
use crate::file::raw::paged::Descriptor;
use crate::file::raw::{
    Claim, PayloadKind, Reads, Workspace, add, checksum, field, local_error, mul, read, size,
    u32le, u64le,
};
use crate::file::{Chain, Domain, Kind, Range, Storage};
use parity_scale_codec::{
    Decode, DecodeWithMemLimit as _, DecodeWithMemTracking, Encode, EncodeLike, Input, Output,
};
use shukuzo_core::merkle::Entry;
use std::fs::File;
use std::io::{Read as _, Write as _};
use std::sync::Arc;

#[cfg(test)]
mod tests;

pub(crate) const PACKED_FOOTER: usize = 128;
const DIRECTORY_HEIGHT: usize = 64;

/// Remaining levels of a walk down a directory, from its root page to its leaves.
#[derive(Debug, Clone, Copy)]
struct Depth {
    /// Levels that may still be entered.
    remaining: usize,
}

impl Depth {
    /// The budget of a walk at the root page of the highest directory a footer declares.
    const ROOT: Self = Self { remaining: DIRECTORY_HEIGHT };

    /// Spends one level, or returns `None` when the budget is used up.
    const fn descend(self) -> Option<Self> {
        match self.remaining.checked_sub(1) {
            Some(remaining) => Some(Self { remaining }),
            None => None,
        }
    }

    /// The height of the page the walk is at, a leaf's being one, in a directory whose root page
    /// is `top` levels high: what remains, less the levels a lower directory never has.
    fn height(self, top: u8) -> usize {
        self.remaining - (DIRECTORY_HEIGHT - usize::from(top))
    }
}

/// The bytes a directory page fills before the writer starts the next one.
pub(crate) const DIRECTORY_PAGE: usize = 4 << 10;
pub(crate) const DIRECTORY_PAGE_HEADER: usize = size_of::<u8>() + size_of::<u32>();
const DIRECTORY_LEAF_HEADER: usize = DIRECTORY_PAGE_HEADER + size_of::<u32>();
pub(crate) const DIRECTORY_CHILD_BYTES: usize = size_of::<u64>() + 2 * size_of::<u32>();
/// The workspace finding one region holds beyond its file's binding: the footer, one directory
/// page and the descriptor decoded from it.
pub(crate) const FIND_BYTES: usize =
    PACKED_FOOTER + DIRECTORY_PAGE + DIRECTORY_PAGE * (size_of::<String>() + 1);
/// A region descriptor's bytes after its key: its base and length, and a paged descriptor's
/// domain, counts, maxima, dictionary and four sections, the largest a role's descriptor holds.
pub(crate) const REGION_DESCRIPTOR_BYTES: usize = 2 * size_of::<u64>()
    + 2 * size_of::<u32>()
    + 5 * size_of::<u64>()
    + 2 * size_of::<u32>()
    + size_of::<u64>()
    + 5 * (size_of::<u64>() + size_of::<u32>());

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Decode, Encode)]
pub(crate) struct DirectoryRoot {
    pub at: u64,
    pub len: u32,
    pub crc: u32,
}

impl DirectoryRoot {
    pub(crate) fn write(self, file: &mut File, fence: &[u8]) -> Result<(), StoreError> {
        file.write_all(&self.encode()).map_err(StoreError::Write)?;
        file.write_all(&crate::file::raw::length(fence.len())?.to_le_bytes())
            .map_err(StoreError::Write)?;
        file.write_all(fence).map_err(StoreError::Write)?;
        Ok(())
    }

    pub(crate) fn read(
        file: &mut File,
        fence: &mut Vec<u8>,
        limit: usize,
    ) -> Result<Self, StoreError> {
        let mut bytes = [0; DIRECTORY_CHILD_BYTES];
        file.read_exact(&mut bytes).map_err(StoreError::Read)?;
        let root = Self::decode(&mut bytes.as_slice())?;
        let mut length = [0; size_of::<u32>()];
        file.read_exact(&mut length).map_err(StoreError::Read)?;
        let length = size(u64::from(u32::from_le_bytes(length)))?;
        if length > limit {
            return Err(StoreError::InvalidExtent);
        }
        crate::file::raw::reserve(fence, length)?;
        fence.resize(length, 0);
        file.read_exact(fence).map_err(StoreError::Read)?;
        Ok(root)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Footer {
    pub domain: Domain,
    pub binding: (u64, u32),
    pub payload: u64,
    pub directory: u64,
    pub count: u64,
    pub largest: u32,
    pub root: DirectoryRoot,
    pub height: u8,
}

impl Footer {
    pub(crate) fn encode(&self) -> (Vec<u8>, u32) {
        let mut bytes = Vec::with_capacity(PACKED_FOOTER);
        crate::format::FILE.encode_to(&mut bytes);
        self.domain.encode_to(&mut bytes);
        self.binding.encode_to(&mut bytes);
        self.payload.encode_to(&mut bytes);
        self.directory.encode_to(&mut bytes);
        self.count.encode_to(&mut bytes);
        self.largest.encode_to(&mut bytes);
        self.root.encode_to(&mut bytes);
        self.height.encode_to(&mut bytes);
        bytes.resize(PACKED_FOOTER - 4, 0);
        let crc = checksum(&bytes);
        crc.encode_to(&mut bytes);
        (bytes, crc)
    }

    // claim(recursion-budget): `checksum` in the body is the free function of that name, not this method
    fn checksum(bytes: &[u8]) -> Result<(&[u8], u32), StoreError> {
        let Some((body, tail)) = bytes.split_last_chunk::<4>() else {
            return Err(StoreError::InvalidExtent);
        };
        if bytes.len() != PACKED_FOOTER {
            return Err(StoreError::InvalidExtent);
        }
        let crc = u32::from_le_bytes(*tail);
        if checksum(body) != crc {
            return Err(StoreError::ChecksumMismatch);
        }
        Ok((body, crc))
    }

    fn decode(bytes: &[u8], data: u64) -> Result<(Self, u32), StoreError> {
        let (mut input, crc) = Self::checksum(bytes)?;
        if field(&mut input, 8)? != crate::format::FILE {
            return Err(StoreError::MalformedPage);
        }
        let footer = Self {
            domain: Domain::decode(&mut input)?,
            binding: <(u64, u32)>::decode(&mut input)?,
            payload: u64le(&mut input)?,
            directory: u64le(&mut input)?,
            count: u64le(&mut input)?,
            largest: u32le(&mut input)?,
            root: DirectoryRoot::decode(&mut input)?,
            height: u8::decode(&mut input)?,
        };
        if input.iter().any(|byte| *byte != 0) {
            return Err(StoreError::MalformedPage);
        }
        if footer.domain.first > footer.domain.last
            || add(add(footer.binding.0, footer.payload)?, footer.directory)? != data
        {
            return Err(StoreError::InvalidExtent);
        }
        if footer.count == 0 {
            let bare = footer.payload == 0 && footer.directory == 0 && footer.largest == 0;
            let rootless = footer.root == DirectoryRoot::default() && footer.height == 0;
            if !(bare && rootless) {
                return Err(StoreError::MalformedPage);
            }
        } else {
            let shaped = footer.largest != 0
                && footer.height != 0
                && usize::from(footer.height) <= DIRECTORY_HEIGHT;
            if !shaped
                || footer.root.len == 0
                || add(footer.root.at, u64::from(footer.root.len))? != footer.directory
            {
                return Err(StoreError::MalformedPage);
            }
        }
        Ok((footer, crc))
    }
}

/// The role of one entry region. Index roles keep changes distinct from snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, DecodeWithMemTracking)]
pub(crate) enum RegionRole {
    /// One storage entry's changes per block.
    Changes,
    /// One storage entry's full rows at the range's first block.
    Snapshot,
    /// The merkle values at the range's first block, then their changes.
    Merkle,
    /// Block bodies' extrinsics.
    Bodies,
    /// Headers and their justifications.
    Block,
    /// One key index entry's changes per block.
    IndexChanges,
    /// One key index entry's full rows at the range's first block.
    IndexSnapshot,
    /// The file's Keys dictionary, which its paged regions bind by CRC32C.
    Dictionary,
}

impl Encode for RegionRole {
    fn encode_to<T: Output + ?Sized>(&self, dest: &mut T) {
        dest.push_byte(match self {
            Self::Changes => 0,
            Self::Snapshot => 1,
            Self::Merkle => 2,
            Self::Bodies => 3,
            Self::Block => 4,
            Self::IndexChanges => 5,
            Self::IndexSnapshot => 6,
            Self::Dictionary => 7,
        });
    }
}

impl EncodeLike for RegionRole {}

impl Decode for RegionRole {
    fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        match input.read_byte()? {
            0 => Ok(Self::Changes),
            1 => Ok(Self::Snapshot),
            2 => Ok(Self::Merkle),
            3 => Ok(Self::Bodies),
            4 => Ok(Self::Block),
            5 => Ok(Self::IndexChanges),
            6 => Ok(Self::IndexSnapshot),
            7 => Ok(Self::Dictionary),
            _ => Err(parity_scale_codec::Error::from("unknown region role")),
        }
    }
}

impl RegionRole {
    /// The role of the region holding a file of `kind`: the one map from catalogue kinds to
    /// region roles, physical kinds and payload kinds.
    pub(crate) fn of(kind: &Kind) -> Self {
        match kind {
            Kind::Storage(
                Storage::Changes(Entry::Extrinsics) | Storage::Snapshot(Entry::Extrinsics),
            ) => Self::Bodies,
            Kind::Storage(Storage::Changes(Entry::Index(_))) => Self::IndexChanges,
            Kind::Storage(Storage::Snapshot(Entry::Index(_))) => Self::IndexSnapshot,
            Kind::Storage(Storage::Changes(_)) => Self::Changes,
            Kind::Storage(Storage::Snapshot(_)) => Self::Snapshot,
            Kind::Chain(Chain::Merkle) => Self::Merkle,
            Kind::Chain(Chain::Block) => Self::Block,
        }
    }

    pub(crate) fn payload(self) -> PayloadKind {
        match self {
            Self::Changes | Self::Snapshot => PayloadKind::Storage,
            Self::Merkle => PayloadKind::Merkle,
            Self::Bodies => PayloadKind::Extrinsic,
            Self::Block => PayloadKind::Block,
            Self::IndexChanges | Self::IndexSnapshot => PayloadKind::Index,
            // reason: payload kinds name row regions, and a dictionary region holds no rows.
            Self::Dictionary => unreachable!("a dictionary region holds no rows"),
        }
    }

    /// The physical file kind a region of this role belongs to; the dictionary belongs to the
    /// file of any role.
    pub(crate) fn physical(self) -> Option<super::Kind> {
        match self {
            Self::Changes => Some(super::Kind::Changes),
            Self::Snapshot => Some(super::Kind::Snapshot),
            Self::Merkle => Some(super::Kind::Merkle),
            Self::Bodies => Some(super::Kind::Bodies),
            Self::Block => Some(super::Kind::Block),
            Self::IndexChanges | Self::IndexSnapshot => Some(super::Kind::Index),
            Self::Dictionary => None,
        }
    }

    /// Whether a region of this role may follow one of `previous` in a file: regions of one
    /// physical kind, after the file's dictionary, which comes first.
    pub(crate) fn follows(self, previous: Self) -> bool {
        self != Self::Dictionary
            && (previous == Self::Dictionary || previous.physical() == self.physical())
    }
}

/// A directory position: entry order, role, then source start or snapshot point. Chain-wide regions
/// have no entry; storage and Index regions name their complete entry.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Decode, DecodeWithMemTracking, Encode)]
pub(crate) struct RegionKey {
    pub entry: Option<Entry>,
    pub role: RegionRole,
    pub from: u32,
}

impl RegionKey {
    pub(crate) fn of(kind: &Kind, range: &Range) -> Self {
        let entry = match kind {
            Kind::Storage(
                Storage::Changes(Entry::Extrinsics) | Storage::Snapshot(Entry::Extrinsics),
            )
            | Kind::Chain(Chain::Merkle | Chain::Block) => None,
            Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry)) => {
                Some(entry.clone())
            }
        };
        Self { entry, role: RegionRole::of(kind), from: *range.blocks().start() }
    }

    /// The key of the dictionary region of a file over `domain`.
    pub(crate) fn dictionary(domain: Domain) -> Self {
        Self { entry: None, role: RegionRole::Dictionary, from: domain.first }
    }

    pub(crate) fn validate(&self, domain: Domain) -> Result<(), StoreError> {
        let starts = match self.role {
            RegionRole::Snapshot | RegionRole::IndexSnapshot => {
                domain.first <= self.from && self.from <= domain.last
            }
            RegionRole::Merkle => {
                self.from == domain.first || self.from.checked_sub(1) == Some(domain.first)
            }
            RegionRole::Changes
            | RegionRole::IndexChanges
            | RegionRole::Bodies
            | RegionRole::Block
            | RegionRole::Dictionary => self.from == domain.first,
        };
        if !starts {
            return Err(StoreError::MalformedPage);
        }
        let entry = match self.role {
            RegionRole::Changes | RegionRole::Snapshot => {
                matches!(self.entry, Some(Entry::Main(_) | Entry::Child(_)))
            }
            RegionRole::IndexChanges | RegionRole::IndexSnapshot => {
                matches!(self.entry, Some(Entry::Index(_)))
            }
            RegionRole::Merkle
            | RegionRole::Bodies
            | RegionRole::Block
            | RegionRole::Dictionary => self.entry.is_none(),
        };
        if !entry {
            return Err(StoreError::MalformedPage);
        }
        Ok(())
    }
}

/// A checked region descriptor. Navigation offsets inside it are relative to its base.
#[derive(Debug, Clone)]
pub(crate) struct Region {
    pub key: RegionKey,
    pub base: u64,
    pub length: u64,
    pub format: Format,
}

/// A region's encoding, which its role decides: a row role's pages, or the file's dictionary.
#[derive(Debug, Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "a region is decoded without allocating beyond its key's owners, which a boxed descriptor breaks"
)]
pub(crate) enum Format {
    Paged {
        descriptor: Descriptor,
    },
    /// The file's Keys dictionary over the file's domain: its one section's (length, CRC32C).
    Dictionary {
        domain: Domain,
        sections: [(u64, u32); 1],
    },
}

impl Region {
    pub(crate) fn encode_to(&self, bytes: &mut Vec<u8>) {
        self.key.encode_to(bytes);
        match &self.format {
            Format::Paged { descriptor } => {
                self.base.encode_to(bytes);
                self.length.encode_to(bytes);
                descriptor.encode_to(bytes);
            }
            Format::Dictionary { domain, sections: [(_, crc)] } => {
                self.base.encode_to(bytes);
                self.length.encode_to(bytes);
                domain.encode_to(bytes);
                crc.encode_to(bytes);
            }
        }
    }

    pub(crate) fn key(&self) -> &RegionKey {
        &self.key
    }
    pub(crate) fn base(&self) -> u64 {
        self.base
    }
    pub(crate) fn format(&self) -> &Format {
        &self.format
    }
    pub(crate) fn domain(&self) -> Domain {
        match &self.format {
            Format::Paged { descriptor } => descriptor.domain(),
            Format::Dictionary { domain, sections: _ } => *domain,
        }
    }

    /// The pages descriptor of a row region; the file's dictionary region has no reader.
    pub(crate) fn descriptor(&self) -> Result<&Descriptor, StoreError> {
        match &self.format {
            Format::Paged { descriptor } => Ok(descriptor),
            Format::Dictionary { domain: _, sections: _ } => Err(StoreError::MalformedPage),
        }
    }

    /// The workspace one reader of this region holds.
    pub(crate) fn read_bytes(&self) -> Result<usize, StoreError> {
        size(self.descriptor()?.workspace()?)
    }

    fn decode(mut input: &[u8], domain: Domain) -> Result<Self, StoreError> {
        let region = Self::read(&mut input)?;
        if !input.is_empty() {
            return Err(StoreError::UnexpectedBytes);
        }
        let own = region.domain();
        region.key.validate(own)?;
        if own.first < domain.first || own.last > domain.last {
            return Err(StoreError::MalformedPage);
        }
        let _ = add(region.base, region.length)?;
        match &region.format {
            Format::Paged { descriptor } => descriptor.validate(region.length)?,
            Format::Dictionary { domain: _, sections: [(length, _)] } => {
                if *length != region.length
                    || region.length == 0
                    || region.length > wide(crate::file::raw::paged::DICTIONARY)
                {
                    return Err(StoreError::InvalidExtent);
                }
            }
        }
        Ok(region)
    }

    pub(crate) fn read(input: &mut &[u8]) -> Result<Self, StoreError> {
        // reason: the descriptor allocation bound is checked before SCALE can allocate an entry.
        let limit = descriptor_memory(input.len())?;
        let key = RegionKey::decode_with_mem_limit(input, limit)?;
        if key.role == RegionRole::Dictionary {
            let base = u64le(input)?;
            let length = u64le(input)?;
            let domain = Domain::decode(input)?;
            let crc = u32::decode(input)?;
            return Ok(Self {
                key,
                base,
                length,
                format: Format::Dictionary { domain, sections: [(length, crc)] },
            });
        }
        let base = u64le(input)?;
        let length = u64le(input)?;
        let descriptor = Descriptor::read(input, key.role.payload())?;
        Ok(Self { key, base, length, format: Format::Paged { descriptor } })
    }
}

/// The memory decoding a descriptor of `encoded` bytes may hold, [`FIND_BYTES`]'s bound per byte.
pub(crate) fn descriptor_memory(encoded: usize) -> Result<usize, StoreError> {
    // reason: an Index path may have one String owner per encoded segment byte.
    size(mul(wide(encoded), wide(size_of::<String>() + 1))?)
}

/// A length or index as 64 bits.
fn wide(value: usize) -> u64 {
    u64::try_from(value).expect("a usize fits in u64 on every target")
}

/// A stored length as an index.
fn widen(value: u32) -> usize {
    usize::try_from(value).expect("a u32 fits in usize on every target")
}

/// The region of `key` among the `count` records of a leaf page, if the page holds it.
fn leaf_region(
    input: &mut &[u8],
    count: u32,
    key: &RegionKey,
    charge: &mut Workspace,
) -> Result<Option<Region>, StoreError> {
    for _ in 0..count {
        let len = widen(u32le(input)?);
        let mut encoded = field(input, len)?;
        let memory = descriptor_memory(len)?;
        charge.hold(memory)?;
        let region = Region::read(&mut encoded)?;
        match region.key.cmp(key) {
            core::cmp::Ordering::Equal => return Ok(Some(region)),
            core::cmp::Ordering::Greater => return Ok(None),
            core::cmp::Ordering::Less => charge.release(memory),
        }
    }
    Ok(None)
}

/// The last child among the `count` records of a branch page whose fence is at or before `key`.
fn branch_child(
    input: &mut &[u8],
    count: u32,
    key: &RegionKey,
    charge: &mut Workspace,
) -> Result<Option<DirectoryRoot>, StoreError> {
    let mut chosen = None;
    for _ in 0..count {
        let child = DirectoryRoot::decode(input)?;
        let len = widen(u32le(input)?);
        let mut encoded = field(input, len)?;
        let memory = descriptor_memory(len)?;
        charge.hold(memory)?;
        let fence = RegionKey::decode_with_mem_limit(&mut encoded, memory)?;
        let before = fence <= *key;
        drop(fence);
        charge.release(memory);
        if !before {
            break;
        }
        chosen = Some(child);
    }
    Ok(chosen)
}

/// Opens a packed physical file without holding its directory in memory. The caller supplies
/// the catalogue-bound identity, footer CRC and binding; semantic authentication remains separate.
pub(crate) struct Directory {
    pub footer: Footer,
    pub budget: usize,
    pub reads: Reads,
}

impl Directory {
    pub(crate) fn declared(
        file: &File,
        identity: &crate::File,
        footer_crc: u32,
        budget: usize,
    ) -> Result<(Self, Vec<u8>), StoreError> {
        let (mut directory, binding) = Self::read_declaration(file, identity, footer_crc, budget)?;
        directory.validate(file)?;
        Ok((directory, binding))
    }

    pub(crate) fn admit(
        file: &File,
        identity: &crate::File,
        footer_crc: u32,
        chain: &sp_core::H256,
        blocks_per_file: u32,
        index: Option<&(u8, RegionKey, Domain)>,
    ) -> Result<super::Binding, StoreError> {
        let (mut directory, bytes) =
            Self::read_declaration(file, identity, footer_crc, crate::file::READ_BYTES)?;
        let Some((revision, key, domain)) = index else {
            return super::Binding::read(&bytes, chain, blocks_per_file);
        };
        let binding = super::Binding::read_revision(&bytes, chain, blocks_per_file, *revision)?;
        if directory.footer.domain != binding.domain()
            || directory.get(file, key)?.is_none_or(|region| region.domain() != *domain)
        {
            return Err(StoreError::BindingMismatch);
        }
        Ok(binding)
    }

    fn read_declaration(
        file: &File,
        identity: &crate::File,
        footer_crc: u32,
        budget: usize,
    ) -> Result<(Self, Vec<u8>), StoreError> {
        let bytes = identity.bytes();
        if bytes < wide(PACKED_FOOTER)
            || file.metadata().map_err(StoreError::Inspect)?.len() != bytes
        {
            return Err(StoreError::InvalidExtent);
        }
        Workspace::bounded(budget).hold(PACKED_FOOTER)?;
        let at = bytes - wide(PACKED_FOOTER);
        let (footer, crc) = Footer::decode(&read(file, at, PACKED_FOOTER)?, at)?;
        if crc != footer_crc {
            return Err(StoreError::MalformedPage);
        }
        let mut directory = Self {
            footer,
            budget,
            reads: Reads {
                span_requests: 1,
                requested_bytes: wide(PACKED_FOOTER),
                ..Reads::default()
            },
        };
        Workspace::bounded(budget)
            .hold(size(add(wide(PACKED_FOOTER), directory.footer.binding.0)?)?)?;
        let binding = read(file, 0, size(directory.footer.binding.0)?)?;
        directory.reads.span_requests += 1;
        directory.reads.requested_bytes += directory.footer.binding.0;
        if checksum(&binding) != directory.footer.binding.1 {
            return Err(StoreError::MalformedPage);
        }
        Ok((directory, binding))
    }

    // claim(recursion-budget): `read` in the body is the free function of that name, not this method
    fn read(
        file: &File,
        identity: &crate::File,
        footer_crc: u32,
        binding: &[u8],
        budget: usize,
        footer: Footer,
    ) -> Result<Self, StoreError> {
        Workspace::bounded(budget).hold(PACKED_FOOTER)?;
        let Some(at) = identity.bytes().checked_sub(wide(PACKED_FOOTER)) else {
            return Err(StoreError::InvalidExtent);
        };
        if Footer::checksum(&read(file, at, PACKED_FOOTER)?)?.1 != footer_crc {
            return Err(StoreError::MalformedPage);
        }
        let mut directory = Self {
            footer,
            budget,
            reads: Reads {
                span_requests: 1,
                requested_bytes: wide(PACKED_FOOTER),
                ..Reads::default()
            },
        };
        directory.binding(file, binding)?;
        Ok(directory)
    }

    fn binding(&mut self, file: &File, binding: &[u8]) -> Result<(), StoreError> {
        if self.footer.binding != (wide(binding.len()), checksum(binding)) {
            return Err(StoreError::MalformedPage);
        }
        Workspace::bounded(self.budget)
            .hold(size(add(wide(PACKED_FOOTER), wide(binding.len()))?)?)?;
        let stored = read(file, 0, binding.len())?;
        self.reads.span_requests += 1;
        self.reads.requested_bytes += wide(binding.len());
        if stored != binding {
            return Err(StoreError::MalformedPage);
        }
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.footer.count == 0
    }

    /// Finds the descriptor for one complete directory key, reading one page per level.
    pub(crate) fn get(
        &mut self,
        file: &File,
        key: &RegionKey,
    ) -> Result<Option<Region>, StoreError> {
        if self.is_empty() {
            return Ok(None);
        }
        let mut charge = Workspace::bounded(self.budget);
        charge.hold(PACKED_FOOTER)?;
        let mut root = self.footer.root;
        for height in (1..=self.footer.height).rev() {
            let page = self.page(file, root, &mut charge)?;
            let mut input = page.as_slice();
            let _ = field(&mut input, 1)?;
            let count = u32le(&mut input)?;
            if height == 1 {
                return leaf_region(&mut input, count, key, &mut charge);
            }
            let Some(child) = branch_child(&mut input, count, key, &mut charge)? else {
                return Ok(None);
            };
            root = child;
            charge.release(page.len());
        }
        Ok(None)
    }

    fn page(
        &mut self,
        file: &File,
        root: DirectoryRoot,
        charge: &mut Workspace,
    ) -> Result<Vec<u8>, StoreError> {
        charge.hold(widen(root.len))?;
        self.reads.span_requests += 1;
        self.reads.requested_bytes += u64::from(root.len);
        let page = read(
            file,
            add(add(self.footer.binding.0, self.footer.payload)?, root.at)?,
            widen(root.len),
        )?;
        if checksum(&page) != root.crc {
            return Err(StoreError::ChecksumMismatch);
        }
        Ok(page)
    }

    /// Visits descriptors from the opened directory, checking page CRCs on read.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn visit(
        &mut self,
        file: &File,
        mut visit: impl FnMut(Region) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        if self.is_empty() {
            return Ok(());
        }
        let mut charge = Workspace::bounded(self.budget);
        charge.hold(PACKED_FOOTER)?;
        self.visit_page(file, self.footer.root, Depth::ROOT, &mut charge, &mut visit)
    }

    #[cfg(any(test, feature = "testing"))]
    fn visit_page(
        &mut self,
        file: &File,
        root: DirectoryRoot,
        depth: Depth,
        charge: &mut Workspace,
        visit: &mut impl FnMut(Region) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let below = depth.descend().ok_or(StoreError::MalformedPage)?;
        let height = depth.height(self.footer.height);
        let page = self.page(file, root, charge)?;
        let mut input = page.as_slice();
        let _ = field(&mut input, 1)?;
        let count = u32le(&mut input)?;
        for _ in 0..count {
            if height == 1 {
                let len = widen(u32le(&mut input)?);
                let mut encoded = field(&mut input, len)?;
                let memory = descriptor_memory(len)?;
                charge.hold(memory)?;
                let region = Region::read(&mut encoded)?;
                visit(region)?;
                charge.release(memory);
            } else {
                let child = DirectoryRoot::decode(&mut input)?;
                let len = widen(u32le(&mut input)?);
                let _ = field(&mut input, len)?;
                self.visit_page(file, child, below, charge, visit)?;
            }
        }
        charge.release(page.len());
        Ok(())
    }

    fn validate(&mut self, file: &File) -> Result<(), StoreError> {
        let mut charge = Workspace::bounded(self.budget);
        charge.hold(PACKED_FOOTER)?;
        let mut region_end = self.footer.binding.0;
        let mut count = 0_u64;
        let mut bytes = 0_u64;
        let mut largest = 0_u32;
        let mut levels = [None; DIRECTORY_HEIGHT];
        let mut previous: Option<RegionKey> = None;
        let mut key_bytes = 0_usize;
        if self.footer.count != 0 {
            let domain = self.footer.domain;
            let payload_end = add(self.footer.binding.0, self.footer.payload)?;
            self.validate_pages(
                file,
                self.footer.root,
                Depth::ROOT,
                None,
                &mut charge,
                &mut bytes,
                &mut levels,
                &mut |encoded, expected: Option<&[u8]>, page_charge| {
                    let decoded = descriptor_memory(encoded.len())?;
                    page_charge.hold(decoded)?;
                    let region = Region::decode(encoded, domain)?;
                    let first = field(&mut &*encoded, region.key.encoded_size())?;
                    if expected.is_some_and(|fence| fence != first) {
                        return Err(StoreError::MalformedPage);
                    }
                    if let Some(key) = &previous
                        && (key >= &region.key || !region.key.role.follows(key.role))
                    {
                        return Err(StoreError::InvalidOrder);
                    }
                    if region.base != region_end {
                        return Err(StoreError::InvalidExtent);
                    }
                    region_end = add(region_end, region.length)?;
                    if region_end > payload_end {
                        return Err(StoreError::InvalidExtent);
                    }
                    page_charge.release(key_bytes);
                    key_bytes = decoded;
                    previous = Some(region.key);
                    largest = largest.max(crate::file::raw::length(encoded.len())?);
                    count = add(count, 1)?;
                    Ok(())
                },
            )?;
        }
        let mut page_end = 0;
        for level in levels.iter().take(usize::from(self.footer.height)) {
            let Some((start, level_end)) = level else { return Err(StoreError::MalformedPage) };
            if *start != page_end {
                return Err(StoreError::InvalidExtent);
            }
            page_end = *level_end;
        }
        let tiled = page_end == self.footer.directory && bytes == self.footer.directory;
        let counted = count == self.footer.count && largest == self.footer.largest;
        if !tiled || !counted || region_end != add(self.footer.binding.0, self.footer.payload)? {
            return Err(StoreError::MalformedPage);
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "bounded directory traversal shares its resource and byte totals"
    )]
    fn validate_pages(
        &mut self,
        file: &File,
        root: DirectoryRoot,
        depth: Depth,
        expected: Option<&[u8]>,
        charge: &mut Workspace,
        bytes: &mut u64,
        levels: &mut [Option<(u64, u64)>; DIRECTORY_HEIGHT],
        visit: &mut impl FnMut(&[u8], Option<&[u8]>, &mut Workspace) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let below = depth.descend().ok_or(StoreError::MalformedPage)?;
        let height = depth.height(self.footer.height);
        if u64::from(root.len) > self.page_limit(height)?
            || widen(root.len) < DIRECTORY_PAGE_HEADER
            || add(root.at, u64::from(root.len))? > self.footer.directory
        {
            return Err(StoreError::InvalidExtent);
        }
        let end = add(root.at, u64::from(root.len))?;
        let Some(level) = levels.get_mut(height - 1) else {
            return Err(StoreError::MalformedPage);
        };
        if let Some((_, previous)) = level.as_mut() {
            if root.at != *previous {
                return Err(StoreError::InvalidExtent);
            }
            *previous = end;
        } else {
            *level = Some((root.at, end));
        }
        let page = self.page(file, root, charge)?;
        *bytes = add(*bytes, u64::from(root.len))?;
        let mut input = page.as_slice();
        if usize::from(u8::decode(&mut input)?) != height - 1 {
            return Err(StoreError::MalformedPage);
        }
        let count = u32le(&mut input)?;
        if count == 0 || (height > 1 && count < 2) {
            return Err(StoreError::MalformedPage);
        }
        for ordinal in 0..count {
            if height == 1 {
                let len = u32le(&mut input)?;
                if len == 0 || len > self.footer.largest {
                    return Err(StoreError::InvalidExtent);
                }
                visit(
                    field(&mut input, widen(len))?,
                    if ordinal == 0 { expected } else { None },
                    charge,
                )?;
            } else {
                let child = DirectoryRoot::decode(&mut input)?;
                let len = u32le(&mut input)?;
                if len == 0 || len > self.footer.largest {
                    return Err(StoreError::InvalidExtent);
                }
                let fence = field(&mut input, widen(len))?;
                if ordinal == 0 && expected.is_some_and(|expected| expected != fence) {
                    return Err(StoreError::MalformedPage);
                }
                if add(child.at, u64::from(child.len))? > root.at {
                    return Err(StoreError::InvalidExtent);
                }
                self.validate_pages(file, child, below, Some(fence), charge, bytes, levels, visit)?;
            }
        }
        if !input.is_empty() {
            return Err(StoreError::UnexpectedBytes);
        }
        charge.release(page.len());
        Ok(())
    }

    /// The most bytes a directory page of `height` may hold, given the footer's largest record.
    fn page_limit(&self, height: usize) -> Result<u64, StoreError> {
        let child_bound =
            add(u64::from(self.footer.largest), wide(DIRECTORY_CHILD_BYTES + size_of::<u32>()))?;
        Ok(if height == 1 {
            wide(DIRECTORY_PAGE)
                .max(add(u64::from(self.footer.largest), wide(DIRECTORY_LEAF_HEADER))?)
        } else {
            add(wide(DIRECTORY_PAGE), child_bound)?
                .max(add(mul(child_bound, 3)?, wide(DIRECTORY_PAGE_HEADER))?)
        })
    }
}

/// Where one region of a kept file is found: the file's checked binding and footer, its domain
/// and the region's key.
pub(crate) struct Location<'location> {
    /// The file's binding bytes.
    pub binding: &'location [u8],
    /// The file's checked footer.
    pub footer: Footer,
    /// The domain the file's binding declares.
    pub domain: Domain,
    /// The key of the region sought.
    pub key: &'location RegionKey,
}

/// Finds the region `location` names in the directory of the kept file `claim` names, and
/// records a found region in `checked`.
pub(crate) fn find_region(
    file: &mut crate::file::Input<'_>,
    claim: &Claim,
    location: Location<'_>,
    budget: usize,
    checked: &parking_lot::Mutex<crate::pin::Checked>,
) -> Result<(Option<Arc<crate::pin::CheckedRegion>>, Reads), StoreError> {
    let Location { binding, footer, domain, key } = location;
    let (region, reads) = file
        .with(|input| {
            let mut directory =
                Directory::read(input, &claim.file, claim.footer_crc, binding, budget, footer)?;
            if directory.footer.domain != domain {
                return Err(StoreError::MalformedPage);
            }
            let region = directory.get(input, key)?;
            Ok((region, directory.reads))
        })
        .map_err(|error| local_error(&claim.file, Some(checked), error))?;
    let region = region.map(|region| {
        checked
            .lock()
            .record_region(&claim.file.hash(), Arc::new(crate::pin::CheckedRegion::new(region)))
    });
    Ok((region, reads))
}
