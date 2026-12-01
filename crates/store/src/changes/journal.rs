use super::{NODE_HEADER, REFERENCE_HEADER, widen, word};
use crate::StoreError;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

cfg_select! {
    test => {
        /// The guard that counts a record or cursor alive, and a record's bytes.
        type Watched = crate::tests::journals::Owner;
    }
    _ => {
        /// Nothing: production counts no records or cursors.
        type Watched = ();
    }
}

/// Starts to watch a record of `bytes` bytes, for the tests that bound the records alive.
fn record_watched(bytes: usize) -> Watched {
    cfg_select! {
        test => crate::tests::journals::record(bytes),
        _ => {
            let _ = bytes;
        }
    }
}

/// Starts to watch a cursor, for the tests that bound the cursors alive.
fn cursor_watched() -> Watched {
    cfg_select! {
        test => crate::tests::journals::cursor(),
        _ => {}
    }
}

pub(crate) struct JournalRecord {
    _record: Watched,
    bytes: Vec<u8>,
    key: usize,
    node: bool,
    count: i32,
    branch: i32,
}

impl JournalRecord {
    pub(crate) const fn count(&self) -> i32 {
        self.count
    }

    pub(crate) const fn branch(&self) -> i32 {
        self.branch
    }

    pub(crate) fn key(&self) -> &[u8] {
        self.bytes.get(..self.key).expect("record key lies in its bytes")
    }

    pub(crate) fn node(&self) -> Option<&[u8]> {
        if self.node {
            Some(self.bytes.get(self.key..).expect("record key lies in its bytes"))
        } else {
            None
        }
    }
}

/// What each node record of a spilled journal hashed to when it spilled, under the hasher it
/// hashed with. A cursor over the journal's file refuses a record that hashes otherwise as it
/// reads it, so no record reaches a writer unchecked and the file is read once.
#[derive(Clone)]
pub(crate) struct Recorded {
    hasher: crate::SeedableRandomState,
    records: Arc<[u64]>,
}

impl Recorded {
    /// The hashes of `journal`'s node records under `hasher`.
    pub(crate) fn new(hasher: crate::SeedableRandomState, journal: &super::Journal) -> Self {
        let mut records = Vec::with_capacity(widen(journal.node_count()));
        for node in journal.nodes() {
            let at = widen(node.offset());
            // reason: a node yielded by the journal starts a record the buffer holds whole.
            let header =
                journal.bytes().get(at..at + NODE_HEADER).expect("a node record holds its header");
            records.push(hashed(hasher, header, node.key(), node.node()));
        }
        Self { hasher, records: Arc::<[u64]>::from(records) }
    }

    /// Refuses node record `index` unless its `header`, `key` and `node` hash as they did when the
    /// journal spilled.
    pub(crate) fn check(
        &self,
        index: u32,
        header: &[u8],
        key: &[u8],
        node: &[u8],
    ) -> Result<(), StoreError> {
        match self.records.get(widen(index)) {
            Some(recorded) if *recorded == hashed(self.hasher, header, key, node) => Ok(()),
            Some(_) | None => Err(StoreError::MalformedJournal),
        }
    }
}

/// The hash of a node record's `header`, `key` and `node` under `hasher`.
fn hashed(hasher: crate::SeedableRandomState, header: &[u8], key: &[u8], node: &[u8]) -> u64 {
    use core::hash::{BuildHasher as _, Hasher as _};
    let mut state = hasher.build_hasher();
    state.write(header);
    state.write(key);
    state.write(node);
    state.finish()
}

/// The error of a record outside its section: a spilled journal's damage when it is checked
/// against `recorded` hashes, else a malformed record.
fn malformed(recorded: Option<&Recorded>) -> StoreError {
    if recorded.is_some() { StoreError::MalformedJournal } else { StoreError::MalformedRecord }
}

struct Run {
    at: u64,
    end: u64,
    left: u32,
    /// The records read so far.
    index: u32,
    nodes: bool,
    current: Option<JournalRecord>,
}

impl Run {
    /// Reads the run's next record. A spilled journal's `recorded` hashes check each node record,
    /// and a record outside its section is the journal's damage.
    fn advance(
        &mut self,
        input: &mut (impl Read + Seek),
        recorded: Option<&Recorded>,
    ) -> Result<(), StoreError> {
        let mut bytes = match self.current.take() {
            Some(record) => record.bytes,
            None => Vec::new(),
        };
        if self.left == 0 {
            if self.at != self.end {
                return Err(malformed(recorded));
            }
            return Ok(());
        }
        let length = if self.nodes { NODE_HEADER } else { REFERENCE_HEADER };
        let wide = u64::try_from(length).expect("header length fits u64");
        let Some(body) = self.at.checked_add(wide) else { return Err(malformed(recorded)) };
        if body > self.end {
            return Err(malformed(recorded));
        }
        let _ = input.seek(SeekFrom::Start(self.at)).map_err(StoreError::Read)?;
        let mut header = [0; NODE_HEADER];
        input
            .read_exact(header.get_mut(..length).expect("header length is within the buffer"))
            .map_err(StoreError::Read)?;
        let key = u32::from_le_bytes(word(&header, 0));
        let (node, count_at) =
            if self.nodes { (u32::from_le_bytes(word(&header, 4)), 8) } else { (0, 4) };
        let Some(end) = body
            .checked_add(u64::from(key))
            .and_then(|end| end.checked_add(u64::from(node)))
            .filter(|end| *end <= self.end)
        else {
            return Err(malformed(recorded));
        };
        let (Ok(key), Ok(node)) = (usize::try_from(key), usize::try_from(node)) else {
            return Err(malformed(recorded));
        };
        bytes.resize(key + node, 0);
        input.read_exact(&mut bytes).map_err(StoreError::Read)?;
        if self.nodes
            && let Some(recorded) = recorded
        {
            let Some((stored, value)) = bytes.split_at_checked(key) else {
                return Err(malformed(Some(recorded)));
            };
            recorded.check(
                self.index,
                header.get(..length).expect("header length is within the buffer"),
                stored,
                value,
            )?;
        }
        self.at = end;
        self.left -= 1;
        self.index += 1;
        self.current = Some(JournalRecord {
            _record: record_watched(bytes.len()),
            bytes,
            key,
            node: self.nodes,
            count: i32::from_le_bytes(word(&header, count_at)),
            branch: i32::from_le_bytes(word(&header, count_at + 4)),
        });
        Ok(())
    }
}

/// One checked journal's separately ordered node and reference records, with one record from
/// each stream retained. `input` owns or borrows the captured journal for the cursor's lifetime.
pub(crate) struct JournalCursor<R> {
    input: R,
    nodes: Run,
    references: Run,
    recorded: Option<Recorded>,
    _cursor: Watched,
}

impl<R: Read + Seek> JournalCursor<R> {
    /// Reads the canonical journal sections supplied by their owner. Checks each record's
    /// declared extent before allocating it and refuses section lengths or counts that differ.
    pub(crate) fn new(
        input: R,
        nodes: u32,
        references: u32,
        reference: u64,
        length: u64,
    ) -> Result<Self, StoreError> {
        Self::checked(input, nodes, references, reference, length, None)
    }

    /// Reads a journal's sections as `new` does, checking each node record against `recorded`
    /// when the journal spilled.
    pub(crate) fn checked(
        mut input: R,
        nodes: u32,
        references: u32,
        reference: u64,
        length: u64,
        recorded: Option<Recorded>,
    ) -> Result<Self, StoreError> {
        if reference > length || length > u64::from(u32::MAX) {
            return Err(malformed(recorded.as_ref()));
        }
        let mut nodes =
            Run { at: 0, end: reference, left: nodes, index: 0, nodes: true, current: None };
        let mut references = Run {
            at: reference,
            end: length,
            left: references,
            index: 0,
            nodes: false,
            current: None,
        };
        nodes.advance(&mut input, recorded.as_ref())?;
        references.advance(&mut input, recorded.as_ref())?;
        Ok(Self { input, nodes, references, recorded, _cursor: cursor_watched() })
    }

    fn node_first(&self) -> bool {
        match (&self.nodes.current, &self.references.current) {
            (Some(node), Some(reference)) => node.key() <= reference.key(),
            (Some(_), None) => true,
            (None, Some(_) | None) => false,
        }
    }

    pub(crate) fn current(&self) -> Option<&JournalRecord> {
        if self.node_first() {
            self.nodes.current.as_ref()
        } else {
            self.references.current.as_ref()
        }
    }

    pub(crate) fn advance(&mut self) -> Result<(), StoreError> {
        if self.node_first() {
            self.nodes.advance(&mut self.input, self.recorded.as_ref())
        } else {
            self.references.advance(&mut self.input, self.recorded.as_ref())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::JournalCursor;

    #[test]
    fn journal_cursor_refuses_lengths_before_allocating_records() {
        let mut node_key = vec![0; super::NODE_HEADER];
        node_key[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        let mut node_value = vec![0; super::NODE_HEADER];
        node_value[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        let mut reference = vec![0; super::REFERENCE_HEADER];
        reference[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        for (bytes, nodes, references, boundary) in [
            (node_key, 1, 0, super::NODE_HEADER as u64),
            (node_value, 1, 0, super::NODE_HEADER as u64),
            (reference, 0, 1, 0),
            (vec![0], 0, 0, 0),
        ] {
            let (result, peak) = crate::tests::allocated(|| {
                JournalCursor::new(
                    std::io::Cursor::new(bytes.as_slice()),
                    nodes,
                    references,
                    boundary,
                    bytes.len() as u64,
                )
            });
            assert!(result.is_err());
            assert!(peak < 4096, "{peak}");
        }
    }
}
