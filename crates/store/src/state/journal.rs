use super::{BlockJournal, JournalFile};
use crate::StoreError;
use crate::changes::journal::JournalCursor;
use crate::store::{named, regular};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::fs::FileExt as _;

impl JournalFile {
    fn opened(&self) -> Result<File, StoreError> {
        let Some((mut file, metadata)) = regular(&self.path, rustix::fs::OFlags::RDONLY)? else {
            return Err(StoreError::MistypedEntry { name: named(&self.path) });
        };
        if metadata.len() != self.length {
            return Err(StoreError::MalformedJournal);
        }
        let mut hash = blake2b_simd::Params::new().hash_length(32).to_state();
        let copied =
            io::copy(&mut file.by_ref().take(self.length), &mut hash).map_err(StoreError::Read)?;
        if copied != self.length {
            return Err(StoreError::MalformedJournal);
        }
        if hash.finalize().as_bytes() != self.digest.as_slice() {
            return Err(StoreError::MalformedJournal);
        }
        Ok(file)
    }
}

pub(crate) enum Input<'bytes> {
    Memory(io::Cursor<&'bytes [u8]>),
    File(File),
}

impl Read for Input<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Memory(input) => input.read(buf),
            Self::File(input) => input.read(buf),
        }
    }
}

impl Seek for Input<'_> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        match self {
            Self::Memory(input) => input.seek(pos),
            Self::File(input) => input.seek(pos),
        }
    }
}

impl BlockJournal {
    /// One captured journal's ordered streams. A spilled source's complete length and digest
    /// are checked through a fixed buffer before its records can reach a writer.
    pub(crate) fn cursor(&self) -> Result<JournalCursor<Input<'_>>, StoreError> {
        match self {
            Self::Memory(journal) => {
                let reference = u64::try_from(journal.reference_offset())
                    .expect("a reference offset inside a slice fits in 64 bits");
                let length =
                    u64::try_from(journal.bytes().len()).expect("a slice length fits in 64 bits");
                Ok(JournalCursor::new(
                    Input::Memory(io::Cursor::new(journal.bytes())),
                    journal.node_count(),
                    journal.reference_count(),
                    reference,
                    length,
                )?)
            }
            Self::File(spilled) => {
                let file = spilled.opened()?;
                let reference = match spilled.offsets.last() {
                    Some(offset) => {
                        let mut header = [0; crate::changes::NODE_HEADER];
                        file.read_exact_at(&mut header, u64::from(*offset))
                            .map_err(StoreError::Read)?;
                        let (key, node) = crate::changes::node_lengths(header);
                        let lengths = u64::try_from(header.len() + key + node)
                            .expect("a node's lengths fit in 64 bits");
                        u64::from(*offset) + lengths
                    }
                    None => 0,
                };
                Ok(JournalCursor::new(
                    Input::File(file),
                    spilled.nodes,
                    spilled.references,
                    reference,
                    spilled.length,
                )?)
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    // claim(imports): the test module is its own module, so this declaration cannot join the file's own
    use super::*;
    use crate::state::NonCanonicalOverlay;

    /// Builds a source for the tests of `nodes::file`, which reach `BlockJournal` only through this module.
    pub(crate) fn source(
        held: &NonCanonicalOverlay,
        journal: crate::changes::Journal,
        spilled: bool,
    ) -> Result<std::sync::Arc<BlockJournal>, StoreError> {
        Ok(std::sync::Arc::new(if spilled {
            BlockJournal::File(held.written(&journal)?)
        } else {
            BlockJournal::Memory(journal)
        }))
    }
}
