//! The packed container of SHUKUZO 3.11: a file's binding, its regions, their directory and
//! the footer that declares them.

use core::ops::Bound;
use std::fs::File;
use std::io::{Read as _, Write as _};
use std::sync::Arc;

use parity_scale_codec::{
    Decode, DecodeWithMemLimit as _, DecodeWithMemTracking, Encode, EncodeLike, Input, Output,
};
use shukuzo_core::merkle::Entry;
use shukuzo_kernel::limits::Depth;

use crate::StoreError;
use crate::file::raw::paged::Descriptor;
use crate::file::raw::{PayloadKind, Reads, Workspace, checksum, read};
use crate::file::{Chain, Domain, Kind, Range, Storage};

#[cfg(test)]
mod tests;

pub(crate) const PACKED_FOOTER: usize = 128;
const DIRECTORY_HEIGHT: usize = 64;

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
        let length = crate::file::raw::host_len(u64::from(u32::from_le_bytes(length)))?;
        if length > limit {
            return Err(StoreError::InvalidExtent);
        }
        crate::file::raw::reserve(fence, length)?;
        fence.resize(length, 0);
        file.read_exact(fence).map_err(StoreError::Read)?;
        Ok(root)
    }

    pub(crate) fn write(self, file: &mut File, fence: &[u8]) -> Result<(), StoreError> {
        file.write_all(&self.encode()).map_err(StoreError::Write)?;
        file.write_all(&crate::file::raw::length(fence.len())?.to_le_bytes())
            .map_err(StoreError::Write)?;
        file.write_all(fence).map_err(StoreError::Write)?;
        Ok(())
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

    // plainstyle-allow(recursion-limit): `checksum` in the body is the free function of that name, not this method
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
        if crate::file::raw::field(&mut input, 8)? != crate::format::FILE {
            return Err(StoreError::MalformedPage);
        }
        let footer = Self {
            domain: Domain::decode(&mut input)?,
            binding: <(u64, u32)>::decode(&mut input)?,
            payload: crate::file::raw::u64le(&mut input)?,
            directory: crate::file::raw::u64le(&mut input)?,
            count: crate::file::raw::u64le(&mut input)?,
            largest: crate::file::raw::u32le(&mut input)?,
            root: DirectoryRoot::decode(&mut input)?,
            height: u8::decode(&mut input)?,
        };
        if input.iter().any(|byte| *byte != 0) {
            return Err(StoreError::MalformedPage);
        }
        if footer.domain.first > footer.domain.last
            || crate::file::raw::add(
                crate::file::raw::add(footer.binding.0, footer.payload)?,
                footer.directory,
            )? != data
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
                || crate::file::raw::add(footer.root.at, u64::from(footer.root.len))?
                    != footer.directory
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
    pub(crate) fn physical(self) -> Option<crate::file::packed::Kind> {
        match self {
            Self::Changes => Some(crate::file::packed::Kind::Changes),
            Self::Snapshot => Some(crate::file::packed::Kind::Snapshot),
            Self::Merkle => Some(crate::file::packed::Kind::Merkle),
            Self::Bodies => Some(crate::file::packed::Kind::Bodies),
            Self::Block => Some(crate::file::packed::Kind::Block),
            Self::IndexChanges | Self::IndexSnapshot => Some(crate::file::packed::Kind::Index),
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

    pub(crate) fn is_index(&self) -> bool {
        self.role.physical() == Some(crate::file::packed::Kind::Index)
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

    /// The part of an Index fence after the region key, borrowed from the directory page.
    fn first<'page>(
        &self,
        input: &mut &'page [u8],
        tail: usize,
    ) -> Result<&'page [u8], StoreError> {
        if !self.is_index() {
            return Ok(&[]);
        }
        let length = input.len().checked_sub(tail).ok_or(StoreError::MalformedPage)?;
        crate::file::raw::field(input, length)
    }
}

/// A checked region descriptor. Navigation offsets inside it are relative to its base.
#[derive(Debug, Clone)]
pub(crate) struct Region {
    pub key: RegionKey,
    /// The first row key after an Index cut, empty for a region's first or only part.
    pub first: Vec<u8>,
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
    /// A framed member is prefix-free, so appending its big-endian version orders the pair.
    pub(crate) fn position(member: &[u8], version: u32) -> Result<Vec<u8>, StoreError> {
        let mut first = Vec::new();
        crate::file::raw::reserve(&mut first, member.len() + size_of::<u32>())?;
        first.extend_from_slice(member);
        first.extend(version.to_be_bytes());
        Ok(first)
    }

    pub(crate) fn read(input: &mut &[u8]) -> Result<Self, StoreError> {
        // reason: the descriptor allocation bound is checked before SCALE can allocate an entry.
        let limit = descriptor_memory(input.len())?;
        let key = RegionKey::decode_with_mem_limit(input, limit)?;
        let first = Vec::from(key.first(input, REGION_DESCRIPTOR_BYTES)?);
        if key.role == RegionRole::Dictionary {
            let base = crate::file::raw::u64le(input)?;
            let length = crate::file::raw::u64le(input)?;
            let domain = Domain::decode(input)?;
            let crc = u32::decode(input)?;
            return Ok(Self {
                key,
                first,
                base,
                length,
                format: Format::Dictionary { domain, sections: [(length, crc)] },
            });
        }
        let base = crate::file::raw::u64le(input)?;
        let length = crate::file::raw::u64le(input)?;
        let descriptor = Descriptor::read(input, key.role.payload())?;
        Ok(Self { key, first, base, length, format: Format::Paged { descriptor } })
    }

    pub(crate) fn fence_len(&self) -> usize {
        self.key.encoded_size() + if self.key.is_index() { self.first.len() } else { 0 }
    }

    pub(crate) fn encode_to(&self, bytes: &mut Vec<u8>) {
        self.key.encode_to(bytes);
        if self.key.is_index() {
            bytes.extend_from_slice(&self.first);
        }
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
        crate::file::raw::host_len(self.descriptor()?.workspace()?)
    }

    /// What one reader of this region holds between reads, without the decoding lent to it.
    pub(crate) fn held_bytes(&self) -> Result<usize, StoreError> {
        crate::file::raw::host_len(self.descriptor()?.held_workspace()?)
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
        let _ = crate::file::raw::add(region.base, region.length)?;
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
}

/// The memory decoding a descriptor of `encoded` bytes may hold, [`FIND_BYTES`]'s bound per byte.
pub(crate) fn descriptor_memory(encoded: usize) -> Result<usize, StoreError> {
    // reason: an Index path may have one String owner per encoded segment byte.
    crate::file::raw::host_len(crate::file::raw::mul(wide(encoded), wide(size_of::<String>() + 1))?)
}

/// A length or index as 64 bits.
fn wide(value: usize) -> u64 {
    u64::try_from(value).expect("a usize fits in u64 on every target")
}

/// A stored length as an index.
fn widen(value: u32) -> usize {
    usize::try_from(value).expect("a u32 fits in usize on every target")
}

/// Whether a part starts after the sought key or at an excluded upper bound.
pub(crate) fn beyond(first: &[u8], bound: &Bound<&[u8]>) -> bool {
    match *bound {
        Bound::Included(key) => first > key,
        Bound::Excluded(key) => first >= key,
        Bound::Unbounded => false,
    }
}

/// The child or record at the greatest fence within the bound.
enum Target<'page> {
    Child(DirectoryRoot),
    Record(&'page [u8]),
}

struct Search<'key> {
    key: &'key RegionKey,
    bound: &'key Bound<&'key [u8]>,
    /// A nearer right neighbour on the path supersedes the one from an ancestor.
    next: Option<Vec<u8>>,
}

impl Search<'_> {
    fn select<'page>(
        &mut self,
        page: &'page [u8],
        height: u8,
        charge: &mut Workspace,
    ) -> Result<Option<Target<'page>>, StoreError> {
        let mut input = page;
        let _ = crate::file::raw::field(&mut input, 1)?;
        let count = crate::file::raw::u32le(&mut input)?;
        let mut chosen = None;
        for _ in 0..count {
            let child = if height == 1 { None } else { Some(DirectoryRoot::decode(&mut input)?) };
            let len = widen(crate::file::raw::u32le(&mut input)?);
            let encoded = crate::file::raw::field(&mut input, len)?;
            let memory = descriptor_memory(len)?;
            charge.hold(memory)?;
            let mut bytes = encoded;
            let fence = RegionKey::decode_with_mem_limit(&mut bytes, memory)?;
            let order = fence.cmp(self.key);
            let tail = if height == 1 { REGION_DESCRIPTOR_BYTES } else { 0 };
            let first = fence.first(&mut bytes, tail)?;
            drop(fence);
            charge.release(memory);
            if order.is_gt() {
                break;
            }
            if order.is_eq() && beyond(first, self.bound) {
                if let Some(previous) = self.next.take() {
                    charge.release(previous.len());
                }
                charge.hold(first.len())?;
                self.next = Some(Vec::from(first));
                break;
            }
            if let Some(root) = child {
                chosen = Some(Target::Child(root));
            } else if order.is_eq() {
                chosen = Some(Target::Record(encoded));
                if !self.key.is_index() {
                    break;
                }
            }
        }
        Ok(chosen)
    }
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
    ) -> Result<crate::file::packed::Binding, StoreError> {
        let (_, bytes) =
            Self::read_declaration(file, identity, footer_crc, crate::file::READ_BYTES)?;
        crate::file::packed::Binding::read(&bytes, chain, blocks_per_file)
    }

    pub(crate) fn read_declaration(
        file: &File,
        identity: &crate::File,
        footer_crc: u32,
        budget: usize,
    ) -> Result<(Self, Vec<u8>), StoreError> {
        let bytes = identity.bytes();
        if bytes < wide(PACKED_FOOTER)
            || file
                .metadata()
                .map_err(|source| StoreError::AccessPath {
                    path: std::path::PathBuf::from(identity.name()),
                    source,
                })?
                .len()
                != bytes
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
        Workspace::bounded(budget).hold(crate::file::raw::host_len(crate::file::raw::add(
            wide(PACKED_FOOTER),
            directory.footer.binding.0,
        )?)?)?;
        let binding = read(file, 0, crate::file::raw::host_len(directory.footer.binding.0)?)?;
        directory.reads.span_requests += 1;
        directory.reads.requested_bytes += directory.footer.binding.0;
        if checksum(&binding) != directory.footer.binding.1 {
            return Err(StoreError::MalformedPage);
        }
        Ok((directory, binding))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.footer.count == 0
    }

    /// Finds a part and its upper fence by reading one page per level.
    pub(crate) fn get(
        &mut self,
        file: &File,
        key: &RegionKey,
        bound: &Bound<&[u8]>,
    ) -> Result<Option<crate::pin::CheckedRegion>, StoreError> {
        if self.is_empty() {
            return Ok(None);
        }
        let mut charge = Workspace::bounded(self.budget);
        charge.hold(PACKED_FOOTER)?;
        let mut root = self.footer.root;
        let mut search = Search { key, bound, next: None };
        for height in (1..=self.footer.height).rev() {
            let page = self.page(file, root, &mut charge)?;
            match search.select(&page, height, &mut charge)? {
                Some(Target::Child(child)) => root = child,
                Some(Target::Record(encoded)) => {
                    charge.hold(descriptor_memory(encoded.len())?)?;
                    let region = Region::decode(encoded, self.footer.domain)?;
                    return Ok(Some(crate::pin::CheckedRegion::new(region, search.next)));
                }
                None => return Ok(None),
            }
            charge.release(page.len());
        }
        Ok(None)
    }

    /// Visits descriptors from the opened directory, checking page CRCs on read.
    pub(crate) fn visit<F: FnMut(Region) -> Result<(), StoreError>>(
        &mut self,
        file: &File,
        mut visit: F,
    ) -> Result<(), StoreError> {
        if self.is_empty() {
            return Ok(());
        }
        let mut charge = Workspace::bounded(self.budget);
        charge.hold(PACKED_FOOTER)?;
        self.visit_page(
            file,
            self.footer.root,
            Depth(u16::from(self.footer.height)),
            &mut charge,
            &mut visit,
        )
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
            crate::file::raw::add(
                crate::file::raw::add(self.footer.binding.0, self.footer.payload)?,
                root.at,
            )?,
            widen(root.len),
        )?;
        if checksum(&page) != root.crc {
            return Err(StoreError::ChecksumMismatch);
        }
        Ok(page)
    }

    fn visit_page<F: FnMut(Region) -> Result<(), StoreError>>(
        &mut self,
        file: &File,
        root: DirectoryRoot,
        depth: Depth,
        charge: &mut Workspace,
        visit: &mut F,
    ) -> Result<(), StoreError> {
        let below = depth.descend().ok_or(StoreError::MalformedPage)?;
        let height = usize::from(depth.0);
        let page = self.page(file, root, charge)?;
        let mut input = page.as_slice();
        let _ = crate::file::raw::field(&mut input, 1)?;
        let count = crate::file::raw::u32le(&mut input)?;
        for _ in 0..count {
            if height == 1 {
                let len = widen(crate::file::raw::u32le(&mut input)?);
                let mut encoded = crate::file::raw::field(&mut input, len)?;
                let memory = descriptor_memory(len)?;
                charge.hold(memory)?;
                let region = Region::read(&mut encoded)?;
                visit(region)?;
                charge.release(memory);
            } else {
                let child = DirectoryRoot::decode(&mut input)?;
                let len = widen(crate::file::raw::u32le(&mut input)?);
                let _ = crate::file::raw::field(&mut input, len)?;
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
        let mut count: u64 = 0;
        let mut bytes: u64 = 0;
        let mut largest: u32 = 0;
        let mut levels = [None; DIRECTORY_HEIGHT];
        let mut previous: Option<(RegionKey, Vec<u8>)> = None;
        let mut key_bytes: usize = 0;
        if self.footer.count != 0 {
            let domain = self.footer.domain;
            let payload_end = crate::file::raw::add(self.footer.binding.0, self.footer.payload)?;
            self.validate_pages(
                file,
                self.footer.root,
                Depth(u16::from(self.footer.height)),
                None,
                &mut charge,
                &mut bytes,
                &mut levels,
                &mut |encoded, expected: Option<&[u8]>, page_charge| {
                    let decoded = descriptor_memory(encoded.len())?;
                    page_charge.hold(decoded)?;
                    let region = Region::decode(encoded, domain)?;
                    let first = crate::file::raw::field(&mut &*encoded, region.fence_len())?;
                    if expected.is_some_and(|fence| fence != first) {
                        return Err(StoreError::MalformedPage);
                    }
                    if let Some((key, prior)) = &previous
                        && ((key, prior) >= (&region.key, &region.first)
                            || !region.key.role.follows(key.role))
                    {
                        return Err(StoreError::InvalidOrder);
                    }
                    if region.base != region_end {
                        return Err(StoreError::InvalidExtent);
                    }
                    region_end = crate::file::raw::add(region_end, region.length)?;
                    if region_end > payload_end {
                        return Err(StoreError::InvalidExtent);
                    }
                    page_charge.release(key_bytes);
                    key_bytes = decoded;
                    previous = Some((region.key, region.first));
                    largest = largest.max(crate::file::raw::length(encoded.len())?);
                    count = crate::file::raw::add(count, 1)?;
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
        if !tiled
            || !counted
            || region_end != crate::file::raw::add(self.footer.binding.0, self.footer.payload)?
        {
            return Err(StoreError::MalformedPage);
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "bounded directory traversal shares its resource and byte totals"
    )]
    fn validate_pages<F: FnMut(&[u8], Option<&[u8]>, &mut Workspace) -> Result<(), StoreError>>(
        &mut self,
        file: &File,
        root: DirectoryRoot,
        depth: Depth,
        expected: Option<&[u8]>,
        charge: &mut Workspace,
        bytes: &mut u64,
        levels: &mut [Option<(u64, u64)>; DIRECTORY_HEIGHT],
        visit: &mut F,
    ) -> Result<(), StoreError> {
        let below = depth.descend().ok_or(StoreError::MalformedPage)?;
        let height = usize::from(depth.0);
        if u64::from(root.len) > self.page_limit(height)?
            || widen(root.len) < DIRECTORY_PAGE_HEADER
            || crate::file::raw::add(root.at, u64::from(root.len))? > self.footer.directory
        {
            return Err(StoreError::InvalidExtent);
        }
        let end = crate::file::raw::add(root.at, u64::from(root.len))?;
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
        *bytes = crate::file::raw::add(*bytes, u64::from(root.len))?;
        let mut input = page.as_slice();
        if usize::from(u8::decode(&mut input)?) != height - 1 {
            return Err(StoreError::MalformedPage);
        }
        let count = crate::file::raw::u32le(&mut input)?;
        if count == 0 || (height > 1 && count < 2) {
            return Err(StoreError::MalformedPage);
        }
        for ordinal in 0..count {
            if height == 1 {
                let len = crate::file::raw::u32le(&mut input)?;
                if len == 0 || len > self.footer.largest {
                    return Err(StoreError::InvalidExtent);
                }
                visit(
                    crate::file::raw::field(&mut input, widen(len))?,
                    if ordinal == 0 { expected } else { None },
                    charge,
                )?;
            } else {
                let child = DirectoryRoot::decode(&mut input)?;
                let len = crate::file::raw::u32le(&mut input)?;
                if len == 0 || len > self.footer.largest {
                    return Err(StoreError::InvalidExtent);
                }
                let fence = crate::file::raw::field(&mut input, widen(len))?;
                if ordinal == 0 && expected.is_some_and(|expected| expected != fence) {
                    return Err(StoreError::MalformedPage);
                }
                if crate::file::raw::add(child.at, u64::from(child.len))? > root.at {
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
        let child_bound = crate::file::raw::add(
            u64::from(self.footer.largest),
            wide(DIRECTORY_CHILD_BYTES + size_of::<u32>()),
        )?;
        Ok(if height == 1 {
            wide(DIRECTORY_PAGE).max(crate::file::raw::add(
                u64::from(self.footer.largest),
                wide(DIRECTORY_LEAF_HEADER),
            )?)
        } else {
            crate::file::raw::add(wide(DIRECTORY_PAGE), child_bound)?.max(crate::file::raw::add(
                crate::file::raw::mul(child_bound, 3)?,
                wide(DIRECTORY_PAGE_HEADER),
            )?)
        })
    }
}

/// Where one region of a kept file is found: the file's checked footer, its domain and the
/// region's key.
pub(crate) struct Location<'location> {
    /// The file's checked footer.
    pub footer: Footer,
    /// The domain the file's binding declares.
    pub domain: Domain,
    /// The key of the region sought.
    pub key: &'location RegionKey,
    pub bound: Bound<&'location [u8]>,
}

/// Finds the region `location` names in the directory of the kept file `identity`, reading only
/// directory pages, and records a found region in `checked`.
pub(crate) fn find_region(
    file: &crate::file::Input<'_>,
    identity: &crate::File,
    location: Location<'_>,
    budget: usize,
    checked: &parking_lot::Mutex<crate::pin::Checked>,
) -> Result<(Option<Arc<crate::pin::CheckedRegion>>, Reads), StoreError> {
    let (region, reads) = directory_region(file, location, budget)
        .map_err(|error| crate::file::raw::local_error(identity, Some(checked), error))?;
    let region =
        region.map(|region| checked.lock().record_region(&identity.hash(), Arc::new(region)));
    Ok((region, reads))
}

/// The region `location` names, read from the directory pages of `file`, and the reads it took.
fn directory_region(
    file: &crate::file::Input<'_>,
    location: Location<'_>,
    budget: usize,
) -> Result<(Option<crate::pin::CheckedRegion>, Reads), StoreError> {
    let input = file.file()?;
    let Location { footer, domain, key, bound } = location;
    if footer.domain != domain {
        return Err(StoreError::MalformedPage);
    }
    let mut directory = Directory { footer, budget, reads: Reads::default() };
    let region = directory.get(input, key, &bound)?;
    Ok((region, directory.reads))
}
