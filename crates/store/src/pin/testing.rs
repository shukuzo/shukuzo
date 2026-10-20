//! File identities held independently by cross-crate tests.

use std::io;
use std::sync::Arc;

use crate::StoreError;
use crate::pin::{Identity, Pin};

/// One independent positional cursor over a kept identity.
///
/// Each read opens or reuses the identity's counted descriptor only for that read, so a cursor
/// kept between reads holds none. No raw filesystem handle is exposed.
pub struct Reader {
    identity: Arc<Identity>,
    position: u64,
    length: u64,
}

impl core::fmt::Debug for Reader {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Reader")
            .field("file", &self.identity.file)
            .field("position", &self.position)
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}

impl io::Read for Reader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        use std::os::unix::fs::FileExt as _;
        let remaining = self.length.saturating_sub(self.position);
        let length = match usize::try_from(remaining) {
            Ok(left) => left.min(buf.len()),
            Err(_) => buf.len(),
        };
        if length == 0 {
            return Ok(0);
        }
        let position = self.position;
        // reason: `length` is at most the buffer's length.
        let window = buf.get_mut(..length).expect("a length within the buffer");
        let read = self
            .identity
            .with(|input| input.read_at(window, position).map_err(StoreError::Read))
            .map_err(io::Error::other)?;
        // reason: a read never returns more bytes than the window it was given.
        self.position += u64::try_from(read).expect("a read count within the file length");
        Ok(read)
    }
}

impl io::Seek for Reader {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        let target = match pos {
            io::SeekFrom::Start(position) => Some(position),
            io::SeekFrom::End(offset) => self.length.checked_add_signed(offset),
            io::SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
        };
        let Some(position) = target else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid kept file position"));
        };
        self.position = position;
        Ok(position)
    }
}

impl Pin<'_> {
    pub(crate) fn identity(&self) -> &Arc<Identity> {
        self.identity.as_ref()
    }

    /// A cursor outliving this pin, which keeps a clone of its identity.
    pub fn reader(&self) -> Result<Reader, StoreError> {
        let identity = self.identity.as_ref().share();
        identity.with(|_| Ok(()))?;
        let length = identity.file.bytes();
        Ok(Reader { identity, position: 0, length })
    }

    /// The byte range of this pin's region's payloads in its file, for tests that damage the
    /// region's own bytes.
    #[cfg(feature = "testing")]
    pub fn payloads_test(&self) -> Result<core::ops::Range<u64>, StoreError> {
        Ok(self.raw(self.read_bytes()?)?.payloads())
    }

    /// The file offset of the Keys page holding the row of `key`.
    #[cfg(feature = "testing")]
    pub fn page_test(&self, key: &[u8]) -> Result<Option<u64>, StoreError> {
        self.raw(self.read_bytes()?)?.page_of(key)
    }
}
