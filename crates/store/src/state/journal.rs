use super::{BlockJournal, JournalFile};
use crate::StoreError;
use crate::changes::journal::JournalCursor;
use crate::store::{named, regular};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};

impl JournalFile {
    /// The file, refused unless it has the journal's length.
    fn opened(&self) -> Result<File, StoreError> {
        let Some((file, metadata)) = regular(&self.path, rustix::fs::OFlags::RDONLY)? else {
            return Err(StoreError::MistypedEntry { name: named(&self.path) });
        };
        if metadata.len() != self.length {
            return Err(StoreError::MalformedJournal);
        }
        Ok(file)
    }

    /// The journal's ordered streams. The reference section is checked against its digest
    /// through a fixed buffer, and each node record as the cursor reads it.
    pub(crate) fn cursor(&self) -> Result<JournalCursor<Input<'_>>, StoreError> {
        let mut file = self.opened()?;
        let Some(section) = self.length.checked_sub(self.reference) else {
            return Err(StoreError::MalformedJournal);
        };
        let _ = file.seek(SeekFrom::Start(self.reference)).map_err(StoreError::Read)?;
        let mut hash = blake2b_simd::Params::new().hash_length(32).to_state();
        let copied =
            io::copy(&mut file.by_ref().take(section), &mut hash).map_err(StoreError::Read)?;
        if copied != section || hash.finalize().as_bytes() != self.digest.as_slice() {
            return Err(StoreError::MalformedJournal);
        }
        JournalCursor::checked(
            Input::File(file),
            self.nodes,
            self.references,
            self.reference,
            self.length,
            Some(self.recorded.clone()),
        )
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
    /// One captured journal's ordered streams. A spilled source's length and reference section
    /// are checked before its first record, and each node record before it reaches a writer.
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
            Self::File(spilled) => spilled.cursor(),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    // claim(imports): the test module is its own module, so this declaration cannot join the file's own
    use super::*;
    use crate::state::NonCanonicalOverlay;
    use std::os::unix::fs::FileExt as _;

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

    /// A journal of four node records, whose keys sort before those of its `references`
    /// reference records.
    fn journal(references: u8) -> crate::changes::Journal {
        let nodes = (0..4_u8)
            .map(|index| crate::changes::NodeRow {
                key: vec![1, index],
                node: vec![index; 40],
                count: i32::from(index) + 1,
                branch: -i32::from(index),
            })
            .collect();
        let references = (0..references).map(|index| (vec![2, index], (-1, 1))).collect();
        crate::changes::Journal::new(nodes, references).unwrap()
    }

    /// The keys a cursor over `source` yields, and whether it read them all or refused.
    fn read(source: &BlockJournal) -> (Vec<Vec<u8>>, Result<(), StoreError>) {
        let mut keys = Vec::new();
        let mut cursor = match source.cursor() {
            Ok(cursor) => cursor,
            Err(error) => return (keys, Err(error)),
        };
        while let Some(record) = cursor.current() {
            keys.push(record.key().to_vec());
            if let Err(error) = cursor.advance() {
                return (keys, Err(error));
            }
        }
        (keys, Ok(()))
    }

    /// The scratch file of a spilled `source`, open for writing.
    fn scratch(source: &BlockJournal) -> File {
        let BlockJournal::File(spilled) = source else { panic!("the journal did not spill") };
        std::fs::OpenOptions::new().read(true).write(true).open(&spilled.path).unwrap()
    }

    /// A spilled journal's cursor checks each node record as it reads it: one changed byte in a
    /// record's header, key or node, or the record torn to zeros with every node record after
    /// it, refuses when the cursor reaches that record, after the records before it were read.
    /// The restored file reads whole.
    #[test]
    fn spilled_cursor_refuses_a_changed_node_record_at_its_read() {
        let chain = crate::store::backend::tests::Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        for references in [0, 3] {
            let journal = journal(references);
            let (expected, read_whole) = read(&BlockJournal::Memory(journal.clone()));
            read_whole.unwrap();
            let record = journal.nodes().nth(2).unwrap();
            let start = u64::from(record.offset());
            let key = start + crate::changes::NODE_HEADER as u64;
            let node = key + record.key().len() as u64;
            let last = node + record.node().len() as u64 - 1;
            let reference = journal.reference_offset() as u64;
            let source = source(&store.core().held, journal.clone(), true).unwrap();
            let scratch = scratch(&source);
            assert_eq!(read(&source).0, expected);
            for at in [start, start + 4, start + 8, start + 12, key, node - 1, node, last] {
                let mut byte = [0];
                scratch.read_exact_at(&mut byte, at).unwrap();
                scratch.write_all_at(&[byte[0] ^ 0x5A], at).unwrap();
                let (keys, refused) = read(&source);
                assert_eq!(keys, expected[..2], "byte {at}");
                assert!(
                    matches!(refused, Err(StoreError::MalformedJournal)),
                    "byte {at}: {refused:?}"
                );
                scratch.write_all_at(&byte, at).unwrap();
            }
            let mut torn = vec![0; usize::try_from(reference - start).unwrap()];
            scratch.read_exact_at(&mut torn, start).unwrap();
            scratch.write_all_at(&vec![0; torn.len()], start).unwrap();
            let (keys, refused) = read(&source);
            assert_eq!(keys, expected[..2]);
            assert!(matches!(refused, Err(StoreError::MalformedJournal)), "{refused:?}");
            scratch.write_all_at(&torn, start).unwrap();
            let (keys, read_whole) = read(&source);
            assert_eq!(keys, expected);
            read_whole.unwrap();
        }
    }

    /// One changed byte anywhere in a spilled journal's reference section refuses its cursor
    /// before any record is read, and the restored file reads whole.
    #[test]
    fn spilled_cursor_refuses_a_changed_reference_section() {
        let chain = crate::store::backend::tests::Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let journal = journal(3);
        let (expected, _) = read(&BlockJournal::Memory(journal.clone()));
        let reference = journal.reference_offset() as u64;
        let length = journal.bytes().len() as u64;
        let source = source(&store.core().held, journal, true).unwrap();
        let scratch = scratch(&source);
        for at in reference..length {
            let mut byte = [0];
            scratch.read_exact_at(&mut byte, at).unwrap();
            scratch.write_all_at(&[byte[0] ^ 0x5A], at).unwrap();
            let (keys, refused) = read(&source);
            assert!(keys.is_empty(), "byte {at}");
            assert!(matches!(refused, Err(StoreError::MalformedJournal)), "byte {at}: {refused:?}");
            scratch.write_all_at(&byte, at).unwrap();
        }
        let (keys, read_whole) = read(&source);
        assert_eq!(keys, expected);
        read_whole.unwrap();
    }
}
