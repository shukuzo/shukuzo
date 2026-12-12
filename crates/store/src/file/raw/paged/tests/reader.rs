use crate::cache::Cache;
use crate::file::packed::{Location, RegionKey, find_region};
use crate::file::raw::paged::{Array, Decoding, Pages, Place, Run, empty, head};
use crate::file::raw::{PayloadKind, size};
use shukuzo_core::merkle::StorageBytes;
use std::sync::Arc;

/// One version's stored value: a tag (1 plain, 2 hashed) and bytes, or empty for a deletion or an
/// available-empty body.
#[derive(Debug, Clone)]
pub(crate) struct Stored(pub Vec<u8>);

impl Stored {
    /// `None` for a deletion, else whether the value is hashed and its bytes.
    pub(crate) fn storage(&self) -> Option<StorageBytes<&[u8]>> {
        let (&tag, bytes) = self.0.split_first()?;
        Some(StorageBytes { hashed: tag == 2, bytes })
    }

    /// The native payload of this value in a region of `kind`.
    pub(crate) fn native(
        &self,
        kind: PayloadKind,
        out: &mut Vec<u8>,
    ) -> Result<(), crate::StoreError> {
        match self.0.split_first() {
            None => empty(kind, out),
            Some((&tag, bytes)) => {
                head(kind, tag, bytes.len(), out)?;
                out.extend_from_slice(bytes);
                Ok(())
            }
        }
    }
}

impl<'file> Pages<'file> {
    /// The reader of `key`'s region of the kept file `claim` names, found through its checked
    /// directory footer and recorded in `checked`.
    pub(crate) fn from_region_cached(
        file: crate::file::Input<'file>,
        claim: &crate::file::raw::Claim,
        location: Location<'_>,
        budget: usize,
        cache: Arc<Cache>,
        checked: Arc<parking_lot::Mutex<crate::pin::Checked>>,
    ) -> Result<Option<Self>, crate::StoreError> {
        let Location { footer, domain, key } = location;
        let (region, reads) = find_region(
            &file,
            &claim.file,
            Location { footer: footer.clone(), domain, key },
            budget,
            &checked,
        )?;
        let Some(region) = region else { return Ok(None) };
        let dictionary_length = region.region().descriptor()?.dictionary.0;
        let dictionary = match dictionary_length {
            0 => None,
            _ => find_region(
                &file,
                &claim.file,
                Location { footer, domain, key: &RegionKey::dictionary(domain) },
                budget,
                &checked,
            )?
            .0
            .map(|found| found.region().base()),
        };
        let mut pages =
            Self::from_region(file, &claim.file, &region, dictionary, budget, cache, checked)?;
        pages.add_reads(&reads);
        Ok(Some(pages))
    }

    /// The latest version of `key` at or before `block` and its native payload.
    pub(crate) fn point_at(
        &mut self,
        key: &[u8],
        block: u32,
        mut charge: impl FnMut(usize) -> Result<(), crate::StoreError>,
    ) -> Result<Option<(u32, Vec<u8>)>, crate::StoreError> {
        charge(self.required()?)?;
        let Some((at, value)) = self.version(key, block)? else { return Ok(None) };
        let mut payload = Vec::new();
        value.native(self.descriptor.kind, &mut payload)?;
        Ok(Some((at, payload)))
    }

    /// The region's base in its file, by which the read counters tell walks apart.
    pub(crate) fn region(&self) -> u64 {
        self.base
    }

    /// The identity of the reader's file, which the read counters tell readers apart by.
    pub(crate) fn hash(&self) -> Option<sp_core::H256> {
        self.written.or_else(|| self.cached.as_ref().map(|cached| cached.file.hash()))
    }

    /// Whether the writer returned this reader over the region it just wrote.
    pub(crate) fn writer_returned(&self) -> bool {
        self.written.is_some()
    }

    pub(crate) fn domain(&self) -> crate::file::Domain {
        self.descriptor.domain
    }

    /// The workspace one read of this region that assembles a value holds.
    pub(crate) fn required(&self) -> Result<usize, crate::StoreError> {
        size(self.descriptor.workspace()?)
    }

    /// The version of `key` at or before `block`: its block and value, a deletion's value empty.
    /// Decodes one Runs page, or a long run's header pages and the selected value's pages, and
    /// for a version in an array, its array page.
    pub(crate) fn version(
        &mut self,
        key: &[u8],
        block: u32,
    ) -> Result<Option<(u32, Stored)>, crate::StoreError> {
        let decoding = &mut Decoding::default();
        let result = (|| {
            let Some(mut loaded) = self.find(decoding, key)? else { return Ok(None) };
            let chosen = self.pick(decoding, &mut loaded, block)?;
            let Some((version, written)) = chosen else { return Ok(None) };
            Ok(Some((written, Stored(Vec::from(self.held(decoding, &loaded, version)?.bytes())))))
        })();
        result.map_err(|error| self.error(error))
    }
}

impl Array {
    /// An unresolved array at `place`, as a selection sees it.
    pub(crate) fn at(place: Place) -> Self {
        Self { place, resolved: None }
    }
}

impl Run<'_, '_> {
    /// Version `version`'s stored value, its tag and bytes; may read the run's value pages.
    pub(crate) fn value(&mut self, version: usize) -> Result<Vec<u8>, crate::StoreError> {
        let version = self.loaded.at(version);
        Ok(Vec::from(self.pages.held(self.decoding, &self.loaded, version)?.bytes()))
    }
}
