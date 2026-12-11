//! The packed writer: regions streamed into one file, then their directory and footer.

use crate::StoreError;
use crate::file::Domain;
use crate::file::packed::directory::{
    DIRECTORY_CHILD_BYTES, DIRECTORY_PAGE, DIRECTORY_PAGE_HEADER, Directory, DirectoryRoot, Footer,
    Format, REGION_DESCRIPTOR_BYTES, Region, RegionKey, RegionRole,
};
use crate::file::raw::paged::Pages;
use crate::file::raw::{Claim, PayloadKind, Reads, add, checksum, length, reserve, size, u32le};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read as _, Seek as _, Write};
use std::path::Path;

/// The writer's output buffer, and the chunk a region copy streams through.
pub(crate) const OUTPUT: usize = 64 << 10;

/// Whether a segment region's versions of a key form arrays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Arrays {
    Formed,
    Absent,
}

/// What the writer knows of the file it wrote, so its owner reads none of it back.
pub(crate) struct Facts {
    /// Logical writes per block: every row but an Extrinsics file's empty-body markers, as
    /// `Pages::logical_counts` counts a kept file.
    pub blocks: std::collections::BTreeMap<u32, u32>,
    pub reader: Pages<'static>,
}

/// The directory a writer streams region descriptors into: leaf pages spilled under its
/// pending directory, then each internal level, written after the regions. A directory of one
/// leaf stays in memory and creates no spill files.
struct DirectoryWriter<'pending> {
    pending: &'pending Path,
    spill: Option<(File, File)>,
    /// The first leaf flushed, its root and its first key, until a second leaf is flushed.
    held: Option<(Vec<u8>, DirectoryRoot, Vec<u8>)>,
    page: Vec<u8>,
    first: Vec<u8>,
    records: u32,
    nodes: u64,
    bytes: u64,
}

impl<'pending> DirectoryWriter<'pending> {
    fn new(pending: &'pending Path) -> Self {
        Self {
            pending,
            spill: None,
            held: None,
            page: Vec::new(),
            first: Vec::new(),
            records: 0,
            nodes: 0,
            bytes: 0,
        }
    }

    fn push(&mut self, key: &RegionKey, record: &[u8]) -> Result<(), StoreError> {
        let Some(added) = record.len().checked_add(4) else {
            return Err(StoreError::InvalidExtent);
        };
        if self.records != 0 {
            let Some(next) = self.page.len().checked_add(added) else {
                return Err(StoreError::InvalidExtent);
            };
            if next > DIRECTORY_PAGE {
                self.flush()?;
            }
        }
        let Some(required) = self.page.len().checked_add(added + DIRECTORY_PAGE_HEADER) else {
            return Err(StoreError::InvalidExtent);
        };
        reserve(&mut self.page, required)?;
        if self.records == 0 {
            reserve(&mut self.first, key.encoded_size())?;
            self.first.clear();
            key.encode_to(&mut self.first);
            self.page.extend([0; DIRECTORY_PAGE_HEADER]);
        }
        self.page.extend(length(record.len())?.to_le_bytes());
        self.page.extend_from_slice(record);
        self.records += 1;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), StoreError> {
        if self.records == 0 {
            return Ok(());
        }
        let Some(header) = self.page.first_chunk_mut::<DIRECTORY_PAGE_HEADER>() else {
            return Err(StoreError::MalformedPage);
        };
        let [_, count @ ..] = header;
        *count = self.records.to_le_bytes();
        let root = DirectoryRoot {
            at: self.bytes,
            len: length(self.page.len())?,
            crc: checksum(&self.page),
        };
        let bytes = add(self.bytes, u64::from(length(self.page.len())?))?;
        if self.nodes == 0 {
            let page = core::mem::take(&mut self.page);
            self.held = Some((page, root, core::mem::take(&mut self.first)));
        } else {
            if self.spill.is_none() {
                self.spill = Some((
                    tempfile::tempfile_in(self.pending)
                        .map_err(crate::error::access(self.pending))?,
                    tempfile::tempfile_in(self.pending)
                        .map_err(crate::error::access(self.pending))?,
                ));
            }
            // reason: the second leaf creates the spill files above.
            let (leaves, children) =
                self.spill.as_mut().expect("the second leaf created the spill files");
            if let Some((page, first_root, first)) = self.held.take() {
                leaves.write_all(&page).map_err(StoreError::Write)?;
                first_root.write(children, &first)?;
            }
            leaves.write_all(&self.page).map_err(StoreError::Write)?;
            root.write(children, &self.first)?;
            self.page.clear();
        }
        self.bytes = bytes;
        self.nodes += 1;
        self.records = 0;
        Ok(())
    }

    fn finish(
        mut self,
        file: &mut dyn Write,
        limit: usize,
    ) -> Result<(u64, DirectoryRoot, u8), StoreError> {
        self.flush()?;
        if self.nodes == 0 {
            return Ok((0, DirectoryRoot::default(), 0));
        }
        if let Some((page, root, _)) = self.held.take() {
            file.write_all(&page).map_err(StoreError::Write)?;
            return Ok((self.bytes, root, 1));
        }
        // reason: a nonempty directory flushed at least one leaf.
        let (mut scratch, mut children) =
            self.spill.take().expect("a nonempty directory flushed one leaf");
        scratch.rewind().map_err(StoreError::Read)?;
        reserve(&mut self.page, OUTPUT)?;
        self.page.resize(OUTPUT, 0);
        let mut left = self.bytes;
        while left != 0 {
            let step = left.min(u64::from(length(OUTPUT)?));
            let Some(chunk) = self.page.get_mut(..size(step)?) else {
                return Err(StoreError::MalformedPage);
            };
            scratch.read_exact(chunk).map_err(StoreError::Read)?;
            file.write_all(chunk).map_err(StoreError::Write)?;
            left -= step;
        }
        let mut height = 1_u8;
        let mut fence = Vec::new();
        while self.nodes > 1 {
            children.rewind().map_err(StoreError::Read)?;
            scratch.set_len(0).map_err(StoreError::Write)?;
            scratch.rewind().map_err(StoreError::Read)?;
            let nodes = self.nodes;
            self.nodes = 0;
            self.page.clear();
            self.records = 0;
            for ordinal in 0..nodes {
                let child = DirectoryRoot::read(&mut children, &mut fence, limit)?;
                let added = DIRECTORY_CHILD_BYTES + size_of::<u32>() + fence.len();
                let Some(with_child) = self.page.len().checked_add(added) else {
                    return Err(StoreError::InvalidExtent);
                };
                if self.records >= 2 && nodes - ordinal >= 2 && with_child > DIRECTORY_PAGE {
                    self.parent(height, file, &mut scratch)?;
                }
                let Some(required) = self.page.len().checked_add(added + DIRECTORY_PAGE_HEADER)
                else {
                    return Err(StoreError::InvalidExtent);
                };
                reserve(&mut self.page, required)?;
                if self.records == 0 {
                    self.page.extend([0; DIRECTORY_PAGE_HEADER]);
                    reserve(&mut self.first, fence.len())?;
                    self.first.clear();
                    self.first.extend_from_slice(&fence);
                }
                child.encode_to(&mut self.page);
                self.page.extend(length(fence.len())?.to_le_bytes());
                self.page.extend_from_slice(&fence);
                self.records += 1;
            }
            self.parent(height, file, &mut scratch)?;
            core::mem::swap(&mut children, &mut scratch);
            let Some(taller) = height.checked_add(1) else {
                return Err(StoreError::InvalidExtent);
            };
            height = taller;
        }
        children.rewind().map_err(StoreError::Read)?;
        let root = DirectoryRoot::read(&mut children, &mut fence, limit)?;
        Ok((self.bytes, root, height))
    }

    fn parent(
        &mut self,
        height: u8,
        file: &mut dyn Write,
        next: &mut File,
    ) -> Result<(), StoreError> {
        let Some(header) = self.page.first_chunk_mut::<DIRECTORY_PAGE_HEADER>() else {
            return Err(StoreError::MalformedPage);
        };
        let [tier, count @ ..] = header;
        *tier = height;
        *count = self.records.to_le_bytes();
        let root = DirectoryRoot {
            at: self.bytes,
            len: length(self.page.len())?,
            crc: checksum(&self.page),
        };
        file.write_all(&self.page).map_err(StoreError::Write)?;
        root.write(next, &self.first)?;
        self.bytes = add(self.bytes, u64::from(length(self.page.len())?))?;
        self.nodes += 1;
        self.page.clear();
        self.records = 0;
        Ok(())
    }
}

/// Streams sorted regions into one physical file. Finishing flushes its directory and footer
/// before exposing readers through the staged writer facts, without rereading region payloads.
pub(crate) struct Packed<'writer> {
    file: crate::file::Identity<BufWriter<&'writer mut File>>,
    input: File,
    footer: Footer,
    directory: DirectoryWriter<'writer>,
    previous: Option<RegionKey>,
    record: Vec<u8>,
    facts: Staged,
    /// The regions `facts` describes: every appended one, and no copied one.
    described: u64,
    /// The largest serialized facts record and native reader this writer emitted.
    facts_bytes: usize,
    reader_bytes: usize,
    budget: usize,
    active: Option<&'writer dyn Fn() -> bool>,
    /// Where paged writers stage array pages.
    pending: &'writer Path,
    /// The file's Keys dictionary and where its region starts.
    keys: Option<(Vec<u8>, u64)>,
    /// The (length, CRC32C) of the file's dictionary region, trained or copied, which every
    /// paged region binding a dictionary binds; (0, 0) before one is written.
    dictionary: (u64, u32),
}

/// Samples the Keys pages of a file's paged regions for its dictionary.
pub(crate) struct Sampling<'borrow> {
    sample: &'borrow mut crate::file::raw::paged::Sample,
}

impl Sampling<'_> {
    /// Samples the region of `kind` over `domain` that `source` delivers.
    pub(crate) fn region(
        &mut self,
        kind: PayloadKind,
        domain: Domain,
        source: crate::file::raw::paged::Source<'_, '_>,
    ) -> Result<(), StoreError> {
        self.sample.region(kind, domain, source)
    }
}

impl<'writer> Packed<'writer> {
    /// Writes the file bound by `binding` over `domain`; its directory can be read with `budget`.
    pub(crate) fn new(
        output: &'writer mut File,
        pending: &'writer Path,
        binding: &[u8],
        domain: Domain,
        budget: usize,
    ) -> Result<Self, StoreError> {
        if domain.first > domain.last {
            return Err(StoreError::InvalidOrder);
        }
        let input = output.try_clone().map_err(crate::error::access(pending))?;
        let mut file = crate::file::Identity::new(BufWriter::with_capacity(OUTPUT, output));
        let mut facts = Vec::new();
        if facts.try_reserve_exact(OUTPUT).is_err() {
            return Err(StoreError::OutOfMemory);
        }
        file.write_all(binding).map_err(StoreError::Write)?;
        Ok(Self {
            file,
            input,
            footer: Footer {
                domain,
                binding: (u64::from(length(binding.len())?), checksum(binding)),
                payload: 0,
                directory: 0,
                count: 0,
                largest: 0,
                root: DirectoryRoot::default(),
                height: 0,
            },
            directory: DirectoryWriter::new(pending),
            previous: None,
            record: Vec::new(),
            facts: Staged::Held(facts),
            described: 0,
            facts_bytes: 0,
            reader_bytes: 0,
            budget,
            active: None,
            pending,
            keys: None,
            dictionary: (0, 0),
        })
    }

    /// Trains the file's Keys dictionary over the Keys pages of the paged regions `regions`
    /// samples into one sample, before any region is written, and writes it as the file's first
    /// region when one is trained; the sample ends with the training.
    pub(crate) fn train_keys(
        mut self,
        regions: impl FnOnce(&mut Sampling<'_>) -> Result<(), StoreError>,
    ) -> Result<Self, StoreError> {
        if self.previous.is_some() {
            return Err(StoreError::MalformedPage);
        }
        let mut sample = crate::file::raw::paged::Sample::EMPTY;
        regions(&mut Sampling { sample: &mut sample })?;
        let dictionary = sample.train()?;
        if !dictionary.is_empty() {
            let domain = self.footer.domain;
            let key = RegionKey::dictionary(domain);
            self.follows(&key, domain)?;
            let base = add(self.footer.binding.0, self.footer.payload)?;
            self.file.write_all(&dictionary).map_err(StoreError::Write)?;
            let length = u64::from(length(dictionary.len())?);
            self.describe(
                Region {
                    key,
                    base,
                    length,
                    format: Format::Dictionary {
                        domain,
                        sections: [(length, checksum(&dictionary))],
                    },
                },
                None,
            )?;
            self.keys = Some((dictionary, base));
        }
        Ok(self)
    }

    /// Appends the paged region `key` over `domain` from `source`, compressed with the file's
    /// Keys dictionary; a segment region forms arrays when `arrays` says so. Returns the writer
    /// and the region's logical row counts by block.
    pub(crate) fn writing_index(mut self, active: &'writer dyn Fn() -> bool) -> Self {
        self.active = Some(active);
        self
    }

    pub(crate) fn append(
        mut self,
        key: RegionKey,
        domain: Domain,
        arrays: Arrays,
        source: crate::file::raw::paged::Source<'_, '_>,
    ) -> Result<(Self, std::collections::BTreeMap<u32, u32>), StoreError> {
        self.follows(&key, domain)?;
        if key.role == RegionRole::Dictionary {
            return Err(StoreError::MalformedPage);
        }
        let base = add(self.footer.binding.0, self.footer.payload)?;
        let dictionary = match &self.keys {
            Some((dictionary, _)) => dictionary.as_slice(),
            None => &[],
        };
        let (descriptor, blocks) = crate::file::raw::paged::write(
            &mut self.file,
            self.pending,
            &crate::file::raw::paged::write::Writing {
                kind: key.role.payload(),
                domain,
                arrays: matches!(arrays, Arrays::Formed),
                dictionary,
                active: self.active,
            },
            source,
        )?;
        let mut length = 0;
        for (section, _) in &descriptor.sections {
            length = add(length, *section)?;
        }
        self.describe(
            Region { key, base, length, format: Format::Paged { descriptor } },
            Some(&blocks),
        )?;
        Ok((self, blocks))
    }

    /// Checks that a region `key` over `domain` lies in this file's domain and follows the
    /// previous region in directory order and physical kind.
    fn follows(&self, key: &RegionKey, domain: Domain) -> Result<(), StoreError> {
        key.validate(domain)?;
        if domain.first < self.footer.domain.first
            || domain.last > self.footer.domain.last
            || domain.first > domain.last
        {
            return Err(StoreError::MalformedPage);
        }
        if let Some(previous) = &self.previous
            && (previous >= key || !key.role.follows(previous.role))
        {
            return Err(StoreError::InvalidOrder);
        }
        Ok(())
    }

    /// Records `region`, whose bytes this file now ends with, in the directory and the footer,
    /// and an appended region's writer facts with its logical counts by `blocks`.
    fn describe(
        &mut self,
        region: Region,
        blocks: Option<&std::collections::BTreeMap<u32, u32>>,
    ) -> Result<(), StoreError> {
        match &region.format {
            Format::Dictionary { domain: _, sections: [binding] } => self.dictionary = *binding,
            Format::Paged { descriptor } => {
                if descriptor.dictionary != (0, 0) && descriptor.dictionary != self.dictionary {
                    return Err(StoreError::MalformedPage);
                }
            }
        }
        let length = region.length;
        if blocks.is_some() {
            self.reader_bytes = self.reader_bytes.max(region.read_bytes()?);
        }
        let Some(encoded) = region.key.encoded_size().checked_add(REGION_DESCRIPTOR_BYTES) else {
            return Err(StoreError::InvalidExtent);
        };
        reserve(&mut self.record, encoded)?;
        self.record.clear();
        region.encode_to(&mut self.record);
        self.directory.push(&region.key, &self.record)?;
        self.previous = Some(region.key);
        self.footer.payload = add(self.footer.payload, length)?;
        self.footer.count = add(self.footer.count, 1)?;
        self.footer.largest = self.footer.largest.max(crate::file::raw::length(self.record.len())?);
        let Some(blocks) = blocks else { return Ok(()) };
        let descriptor = crate::file::raw::length(self.record.len())?;
        let blocks_bytes = crate::file::raw::length(blocks.encoded_size())?;
        let required = size(add(u64::from(descriptor), u64::from(blocks_bytes))?)?;
        self.facts_bytes = self.facts_bytes.max(required);
        reserve(&mut self.record, required)?;
        blocks.encode_to(&mut self.record);
        self.facts.write(&descriptor.to_le_bytes(), self.pending)?;
        self.facts.write(&blocks_bytes.to_le_bytes(), self.pending)?;
        self.facts.write(&self.record, self.pending)?;
        self.described += 1;
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<(Claim, Directory, Finished), StoreError> {
        let (directory_bytes, root, height) =
            self.directory.finish(&mut self.file, size(u64::from(self.footer.largest))?)?;
        self.footer.directory = directory_bytes;
        self.footer.root = root;
        self.footer.height = height;
        let (bytes, footer_crc) = self.footer.encode();
        self.file.write_all(&bytes).map_err(StoreError::Write)?;
        let (identity, mut file) = self.file.finish();
        file.flush().map_err(StoreError::Write)?;
        let staged = match self.facts {
            Staged::Held(held) => Unstaged::Held(std::io::Cursor::new(held)),
            Staged::Spilled(spilled) => {
                let mut staged = spilled
                    .into_inner()
                    .map_err(std::io::IntoInnerError::into_error)
                    .map_err(StoreError::Write)?;
                staged.rewind().map_err(StoreError::Read)?;
                Unstaged::Spilled(BufReader::with_capacity(OUTPUT, staged))
            }
        };
        let facts = Finished {
            dictionary: self.keys.map(|(_, base)| base),
            input: std::sync::Arc::new(self.input),
            identity,
            facts: staged,
            left: self.described,
            facts_bytes: self.facts_bytes,
            reader_bytes: self.reader_bytes,
        };
        Ok((
            Claim { file: identity, footer_crc },
            Directory { footer: self.footer, budget: self.budget, reads: Reads::default() },
            facts,
        ))
    }
}

/// Writer facts, held in memory up to `OUTPUT` bytes and spilled past them to a file under the
/// pending directory, so a file of few regions creates no staging file.
enum Staged {
    Held(Vec<u8>),
    Spilled(BufWriter<File>),
}

impl Staged {
    fn write(&mut self, bytes: &[u8], pending: &Path) -> Result<(), StoreError> {
        match self {
            Self::Held(held) if held.len().saturating_add(bytes.len()) <= OUTPUT => {
                held.extend_from_slice(bytes);
                Ok(())
            }
            Self::Held(held) => {
                let mut file =
                    tempfile::tempfile_in(pending).map_err(crate::error::access(pending))?;
                file.write_all(held).map_err(StoreError::Write)?;
                file.write_all(bytes).map_err(StoreError::Write)?;
                *self = Self::Spilled(BufWriter::with_capacity(OUTPUT, file));
                Ok(())
            }
            Self::Spilled(file) => file.write_all(bytes).map_err(StoreError::Write),
        }
    }
}

/// Staged writer facts read back in the order they were written.
enum Unstaged {
    Held(std::io::Cursor<Vec<u8>>),
    Spilled(BufReader<File>),
}

impl Unstaged {
    fn fill(&mut self, out: &mut [u8]) -> Result<(), StoreError> {
        match self {
            Self::Held(held) => held.read_exact(out),
            Self::Spilled(file) => file.read_exact(out),
        }
        .map_err(StoreError::Read)
    }
}

pub(crate) struct Finished {
    /// Where the file's Keys dictionary starts.
    dictionary: Option<u64>,
    input: std::sync::Arc<File>,
    identity: crate::File,
    facts: Unstaged,
    left: u64,
    facts_bytes: usize,
    reader_bytes: usize,
}

impl Finished {
    fn read(&mut self) -> Result<(Region, Facts), StoreError> {
        let mut header = [0; 2 * size_of::<u32>()];
        self.facts.fill(&mut header)?;
        let mut input = header.as_slice();
        let descriptor_bytes = size(u64::from(u32le(&mut input)?))?;
        let blocks_bytes = size(u64::from(u32le(&mut input)?))?;
        let Some(total) = descriptor_bytes.checked_add(blocks_bytes) else {
            return Err(StoreError::InvalidExtent);
        };
        if total > self.facts_bytes {
            return Err(StoreError::InvalidExtent);
        }
        let mut bytes = Vec::new();
        if bytes.try_reserve_exact(total).is_err() {
            return Err(StoreError::OutOfMemory);
        }
        bytes.resize(total, 0);
        self.facts.fill(&mut bytes)?;
        let Some((region_bytes, mut blocks_input)) = bytes.split_at_checked(descriptor_bytes)
        else {
            return Err(StoreError::InvalidExtent);
        };
        let mut pairs = blocks_input;
        let Compact(count) = Compact::<u32>::decode(&mut pairs)?;
        // reason: a writer facts map holds exactly two fixed-width integers per block.
        let sized = u64::from(count) * 8;
        if size(sized)? != pairs.len() {
            return Err(StoreError::InvalidExtent);
        }
        let region = Region::read(&mut &*region_bytes)?;
        let blocks = std::collections::BTreeMap::decode(&mut blocks_input)?;
        if !blocks_input.is_empty() {
            return Err(StoreError::UnexpectedBytes);
        }
        let descriptor = region.descriptor()?;
        let reader_bytes = size(descriptor.workspace()?)?;
        if reader_bytes > self.reader_bytes {
            return Err(StoreError::InvalidExtent);
        }
        let mut reader = Pages::open(
            crate::file::Input::Shared(std::sync::Arc::clone(&self.input)),
            region.base,
            descriptor.clone(),
            match descriptor.dictionary.0 {
                0 => None,
                _ => self.dictionary,
            },
            reader_bytes,
            None,
        )?;
        reader.mark_written(&self.identity.hash());
        let facts = Facts { blocks, reader };
        Ok((region, facts))
    }
}

impl Iterator for Finished {
    type Item = Result<(Region, Facts), StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        let result = self.read();
        self.left = if result.is_ok() { self.left - 1 } else { 0 };
        Some(result)
    }
}

#[cfg(test)]
mod tests {
    use super::{Arrays, Packed, Unstaged};
    use crate::StoreError;
    use crate::file::Domain;
    use crate::file::packed::directory::RegionKey;
    use crate::file::raw::Row;

    #[test]
    fn staged_facts_refuse_an_oversized_record_before_allocating() {
        let pending = shukuzo_test_utils::directory::scratch();
        let mut file = tempfile::tempfile().unwrap();
        let (_, _, mut facts) =
            Packed::new(&mut file, pending.path(), &[], Domain { first: 1, last: 1 }, 0)
                .unwrap()
                .finish()
                .unwrap();
        let mut header = Vec::from(u32::MAX.to_le_bytes());
        header.extend(0_u32.to_le_bytes());
        facts.facts = Unstaged::Held(std::io::Cursor::new(header));
        let (refusal, peak) = crate::tests::allocated(|| facts.read());
        assert!(matches!(refusal, Err(StoreError::InvalidExtent)));
        assert_eq!(peak, 0);
    }

    impl Packed<'_> {
        /// Appends a region of `rows`, which tests hold few of, so the writer's pass reads them
        /// from here.
        pub(crate) fn push(
            self,
            key: RegionKey,
            domain: Domain,
            rows: &[Row],
        ) -> Result<Self, StoreError> {
            self.append(
                key,
                domain,
                Arrays::Absent,
                crate::file::raw::paged::Source::Rows(&mut |sink| {
                    for row in rows {
                        sink(row.clone())?;
                    }
                    Ok(())
                }),
            )
            .map(|(writer, _)| writer)
        }
    }
}
