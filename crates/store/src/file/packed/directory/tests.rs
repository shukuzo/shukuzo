//! Reads of the directory's private fields for the packed tests.

use super::*;

impl Region {
    /// A region `key` of `length` bytes at base 0 in `format`, encoded and decoded as a
    /// directory's.
    pub(crate) fn decoded_test(
        key: RegionKey,
        length: u64,
        format: Format,
    ) -> Result<Self, StoreError> {
        let region = Self { key, first: Vec::new(), base: 0, length, format };
        let mut bytes = Vec::new();
        region.encode_to(&mut bytes);
        Self::decode(&bytes, region.domain())
    }

    pub(crate) fn extent(&self) -> core::ops::Range<u64> {
        self.base..self.base + self.length
    }

    pub(crate) fn rows(&self) -> u64 {
        match &self.format {
            Format::Paged { descriptor } => descriptor.counts.rows,
            Format::Dictionary { domain: _, sections: _ } => 0,
        }
    }
}

impl Directory {
    pub(crate) fn declared(
        file: &File,
        identity: &crate::File,
        footer_crc: u32,
        budget: usize,
    ) -> Result<(Self, Vec<u8>), StoreError> {
        let (mut directory, binding) =
            Self::read_declaration(file, identity.bytes(), footer_crc, budget)?;
        directory.visit(file, |_| Ok(()))?;
        Ok((directory, binding))
    }

    pub(crate) fn open(
        file: &File,
        identity: crate::File,
        footer_crc: u32,
        binding: &[u8],
        budget: usize,
    ) -> Result<Self, StoreError> {
        let (directory, stored) = Self::declared(file, &identity, footer_crc, budget)?;
        if stored != binding {
            return Err(StoreError::MalformedPage);
        }
        Ok(directory)
    }

    pub(crate) fn check(
        file: &File,
        identity: crate::File,
        footer_crc: u32,
        binding: &[u8],
        budget: usize,
        checked: &parking_lot::Mutex<crate::pin::Checked>,
    ) -> Result<(), StoreError> {
        let footer = checked
            .lock()
            .rows()
            .get(&identity.hash())
            .filter(|row| !row.damaged())
            .and_then(|row| row.directory().map(|(footer, _)| footer.clone()));
        let footer = match footer {
            Some(footer) => footer,
            None => {
                Self::open(file, identity, footer_crc, binding, budget)
                    .map_err(|error| {
                        crate::file::raw::local_error(&identity, Some(checked), error)
                    })?
                    .footer
            }
        };
        checked.lock().record_directory(&identity.hash(), footer, Arc::from(binding));
        Ok(())
    }

    pub(crate) fn len(&self) -> u64 {
        self.footer.count
    }
}
