//! The packed writer: regions streamed into one file, then their directory and footer.

use std::fs::File;
use std::io::{BufWriter, Read as _, Seek as _, Write};
use std::path::Path;

use parity_scale_codec::Encode as _;

use crate::StoreError;
use crate::file::Domain;
use crate::file::packed::directory::{
    self, DIRECTORY_PAGE_HEADER, Directory, DirectoryRoot, Footer, Format, Region, RegionKey,
    RegionRole,
};
use crate::file::raw::paged::{Compression, Keys, Pages};
use crate::file::raw::{Claim, PayloadKind, Reads, length};

/// The writer's output buffer, and the chunk a region copy streams through.
pub(crate) const OUTPUT: usize = 64 << 10;

/// Whether a segment region's versions of a key form arrays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Arrays {
    Formed,
    Absent,
}

/// A region the writer wrote: its descriptor and logical writes per block, every row but an
/// Extrinsics file's empty-body markers, as `Pages::logical_counts` counts a kept file.
pub(crate) struct Facts {
    pub region: Region,
    pub blocks: std::collections::BTreeMap<u32, u32>,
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

    /// Records a completed part in file order, including its first fence in the parent.
    fn describe(
        &mut self,
        footer: &mut Footer,
        record: &mut Vec<u8>,
        region: &Region,
    ) -> Result<(), StoreError> {
        let fence = region.fence_len();
        let Some(encoded) = fence.checked_add(directory::REGION_DESCRIPTOR_BYTES) else {
            return Err(StoreError::InvalidExtent);
        };
        crate::file::raw::reserve(record, encoded)?;
        record.clear();
        region.encode_to(record);
        self.push(fence, record)?;
        footer.payload = crate::file::raw::add(footer.payload, region.length)?;
        footer.count = crate::file::raw::add(footer.count, 1)?;
        footer.largest = footer.largest.max(length(record.len())?);
        Ok(())
    }

    fn push(&mut self, fence: usize, record: &[u8]) -> Result<(), StoreError> {
        let Some(added) = record.len().checked_add(4) else {
            return Err(StoreError::InvalidExtent);
        };
        if self.records != 0 {
            let Some(next) = self.page.len().checked_add(added) else {
                return Err(StoreError::InvalidExtent);
            };
            if next > directory::DIRECTORY_PAGE {
                self.flush()?;
            }
        }
        let Some(required) = self.page.len().checked_add(added + DIRECTORY_PAGE_HEADER) else {
            return Err(StoreError::InvalidExtent);
        };
        crate::file::raw::reserve(&mut self.page, required)?;
        if self.records == 0 {
            self.first.clear();
            crate::file::raw::extend(
                &mut self.first,
                crate::file::raw::field(&mut &*record, fence)?,
            )?;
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
            crc: crate::file::raw::checksum(&self.page),
        };
        let bytes = crate::file::raw::add(self.bytes, u64::from(length(self.page.len())?))?;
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
        crate::file::raw::reserve(&mut self.page, OUTPUT)?;
        self.page.resize(OUTPUT, 0);
        let mut left = self.bytes;
        // Bound: each chunk consumes up to OUTPUT bytes until no spilled bytes remain.
        while left != 0 {
            let step = left.min(u64::from(length(OUTPUT)?));
            let Some(chunk) = self.page.get_mut(..crate::file::raw::host_len(step)?) else {
                return Err(StoreError::MalformedPage);
            };
            scratch.read_exact(chunk).map_err(StoreError::Read)?;
            file.write_all(chunk).map_err(StoreError::Write)?;
            left -= step;
        }
        let mut height: u8 = 1;
        let mut fence = Vec::new();
        // Bound: each level groups at least two children per parent until one root remains.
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
                let added = directory::DIRECTORY_CHILD_BYTES + size_of::<u32>() + fence.len();
                let Some(with_child) = self.page.len().checked_add(added) else {
                    return Err(StoreError::InvalidExtent);
                };
                let can_split = self.records >= 2 && nodes - ordinal >= 2;
                if can_split && with_child > directory::DIRECTORY_PAGE {
                    self.parent(height, file, &mut scratch)?;
                }
                let Some(required) = self.page.len().checked_add(added + DIRECTORY_PAGE_HEADER)
                else {
                    return Err(StoreError::InvalidExtent);
                };
                crate::file::raw::reserve(&mut self.page, required)?;
                if self.records == 0 {
                    self.page.extend([0; DIRECTORY_PAGE_HEADER]);
                    crate::file::raw::reserve(&mut self.first, fence.len())?;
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
            crc: crate::file::raw::checksum(&self.page),
        };
        file.write_all(&self.page).map_err(StoreError::Write)?;
        root.write(next, &self.first)?;
        self.bytes = crate::file::raw::add(self.bytes, u64::from(length(self.page.len())?))?;
        self.nodes += 1;
        self.page.clear();
        self.records = 0;
        Ok(())
    }
}

/// Streams sorted regions into one physical file. Finishing flushes its directory and footer
/// before exposing readers on request over regions this writer wrote.
pub(crate) struct Packed<'writer> {
    file: crate::file::Identity<BufWriter<&'writer mut File>>,
    input: File,
    footer: Footer,
    directory: DirectoryWriter<'writer>,
    previous: Option<RegionKey>,
    record: Vec<u8>,
    budget: usize,
    /// Where paged writers stage array pages.
    pending: &'writer Path,
    /// The file's compression context, with its trained Keys dictionary loaded when present.
    compression: Compression,
    /// Where the file's Keys dictionary region starts.
    keys: Option<u64>,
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
        source: crate::file::raw::paged::Source<'_>,
    ) -> Result<(), StoreError> {
        self.sample.region(kind, domain, source)
    }
}

impl<'writer> Packed<'writer> {
    /// Writes the file bound by `binding` over `domain`; its directory can be read with `budget`.
    pub(crate) fn try_new(
        pending: &'writer Path,
        binding: &[u8],
        domain: Domain,
        budget: usize,
        output: &'writer mut File,
    ) -> Result<Self, StoreError> {
        if domain.first > domain.last {
            return Err(StoreError::InvalidOrder);
        }
        let input = output.try_clone().map_err(crate::error::access(pending))?;
        let compression = Compression::try_new(&[])?;
        let mut file = crate::file::Identity::new(BufWriter::with_capacity(OUTPUT, output));
        file.write_all(binding).map_err(StoreError::Write)?;
        Ok(Self {
            file,
            input,
            footer: Footer {
                domain,
                binding: (u64::from(length(binding.len())?), crate::file::raw::checksum(binding)),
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
            budget,
            pending,
            compression,
            keys: None,
        })
    }

    /// Trains the file's Keys dictionary over the Keys pages of the paged regions `regions`
    /// samples into one sample, before any region is written, and writes it as the file's first
    /// region when one is trained; the sample ends with the training.
    pub(crate) fn train_keys<F: FnOnce(&mut Sampling<'_>) -> Result<(), StoreError>>(
        mut self,
        regions: F,
    ) -> Result<Self, StoreError> {
        if self.previous.is_some() {
            return Err(StoreError::MalformedPage);
        }
        let mut sample = crate::file::raw::paged::Sample::EMPTY;
        regions(&mut Sampling { sample: &mut sample })?;
        let dictionary = sample.train()?;
        if !dictionary.is_empty() {
            let compression = Compression::try_new(&dictionary)?;
            let domain = self.footer.domain;
            let key = RegionKey::dictionary(domain);
            self.follows(&key, domain)?;
            let base = crate::file::raw::add(self.footer.binding.0, self.footer.payload)?;
            self.file.write_all(&dictionary).map_err(StoreError::Write)?;
            let binding = compression.dictionary();
            let region = Region {
                key,
                first: Vec::new(),
                base,
                length: binding.0,
                format: Format::Dictionary { domain, sections: [binding] },
            };
            self.directory.describe(&mut self.footer, &mut self.record, &region)?;
            self.previous = Some(region.key);
            self.compression = compression;
            self.keys = Some(base);
        }
        Ok(self)
    }

    /// Appends the paged region `key` over `domain` from `source`, compressed with the file's
    /// Keys dictionary; a segment region forms arrays when `arrays` says so. Returns the writer
    /// and the appended region's descriptor and logical row counts by block.
    pub(crate) fn append(
        mut self,
        key: RegionKey,
        domain: Domain,
        arrays: Arrays,
        source: crate::file::raw::paged::Source<'_>,
    ) -> Result<(Self, Facts), StoreError> {
        self.follows(&key, domain)?;
        if key.role == RegionRole::Dictionary {
            return Err(StoreError::MalformedPage);
        }
        let mut parts = Parts {
            key: &key,
            first: Vec::new(),
            directory: &mut self.directory,
            footer: &mut self.footer,
            record: &mut self.record,
        };
        let (descriptor, blocks) = crate::file::raw::paged::write(
            &mut self.file,
            self.pending,
            &mut self.compression,
            &crate::file::raw::paged::write::Writing {
                kind: key.role.payload(),
                domain,
                arrays: matches!(arrays, Arrays::Formed),
            },
            source,
            &mut parts,
        )?;
        let region = parts.append(descriptor)?;
        self.previous = Some(key);
        Ok((self, Facts { region, blocks }))
    }

    pub(crate) fn finish(mut self) -> Result<(Claim, Directory, Finished), StoreError> {
        let (directory_bytes, root, height) = self
            .directory
            .finish(&mut self.file, crate::file::raw::host_len(u64::from(self.footer.largest))?)?;
        self.footer.directory = directory_bytes;
        self.footer.root = root;
        self.footer.height = height;
        let (bytes, footer_crc) = self.footer.encode();
        self.file.write_all(&bytes).map_err(StoreError::Write)?;
        let (identity, mut file) = self.file.finish();
        file.flush().map_err(StoreError::Write)?;
        let finished = Finished { dictionary: self.keys, input: std::sync::Arc::new(self.input) };
        Ok((
            Claim { file: identity, footer_crc },
            Directory { footer: self.footer, budget: self.budget, reads: Reads::default() },
            finished,
        ))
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
}

/// The directory entries of one source interval. Only a cut advances the lower fence.
struct Parts<'writing, 'pending> {
    key: &'writing RegionKey,
    first: Vec<u8>,
    directory: &'writing mut DirectoryWriter<'pending>,
    footer: &'writing mut Footer,
    record: &'writing mut Vec<u8>,
}

impl Parts<'_, '_> {
    fn append(
        &mut self,
        descriptor: crate::file::raw::paged::Descriptor,
    ) -> Result<Region, StoreError> {
        let base = crate::file::raw::add(self.footer.binding.0, self.footer.payload)?;
        let mut length = 0;
        for (section, _) in &descriptor.sections {
            length = crate::file::raw::add(length, *section)?;
        }
        let region = Region {
            key: self.key.clone(),
            first: core::mem::take(&mut self.first),
            base,
            length,
            format: Format::Paged { descriptor },
        };
        self.directory.describe(self.footer, self.record, &region)?;
        Ok(region)
    }
}

impl crate::file::raw::paged::write::Cut for Parts<'_, '_> {
    fn cut(
        &mut self,
        descriptor: crate::file::raw::paged::Descriptor,
        next: &[u8],
        version: u32,
    ) -> Result<(), StoreError> {
        let _ = self.append(descriptor)?;
        self.first = Region::position(next, version)?;
        Ok(())
    }
}

/// A finished packed file, opening readers on request over regions its writer wrote.
pub(crate) struct Finished {
    /// Where the file's Keys dictionary starts.
    dictionary: Option<u64>,
    input: std::sync::Arc<File>,
}

impl Finished {
    /// A reader over `region`, which this writer wrote, within its own workspace.
    pub(crate) fn reader(&self, region: &Region) -> Result<Pages<'static>, StoreError> {
        let descriptor = region.descriptor()?;
        let budget = crate::file::raw::host_len(descriptor.workspace()?)?;
        let reader = Pages::open(
            crate::file::Input::Shared(std::sync::Arc::clone(&self.input)),
            region.base,
            descriptor.clone(),
            match descriptor.dictionary.0 {
                0 => None,
                _ => self.dictionary.map(Keys::At),
            },
            budget,
            None,
        )?;
        Ok(reader)
    }
}

#[cfg(test)]
mod tests {
    use crate::StoreError;
    use crate::file::Domain;
    use crate::file::packed::directory::RegionKey;
    use crate::file::packed::write::{Arrays, Packed};
    use crate::file::raw::Row;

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
