use super::{NODE_HEADER, REFERENCE_HEADER, word};
use crate::StoreError;
use std::io::{Read, Seek, SeekFrom};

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

struct Run {
    at: u64,
    end: u64,
    left: u32,
    nodes: bool,
    current: Option<JournalRecord>,
}

impl Run {
    fn advance(&mut self, input: &mut (impl Read + Seek)) -> Result<(), StoreError> {
        let mut bytes = match self.current.take() {
            Some(record) => record.bytes,
            None => Vec::new(),
        };
        if self.left == 0 {
            if self.at != self.end {
                return Err(StoreError::MalformedRecord);
            }
            return Ok(());
        }
        let length = if self.nodes { NODE_HEADER } else { REFERENCE_HEADER };
        let wide = u64::try_from(length).expect("header length fits u64");
        let Some(body) = self.at.checked_add(wide) else { return Err(StoreError::MalformedRecord) };
        if body > self.end {
            return Err(StoreError::MalformedRecord);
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
            return Err(StoreError::MalformedRecord);
        };
        let (Ok(key), Ok(node)) = (usize::try_from(key), usize::try_from(node)) else {
            return Err(StoreError::MalformedRecord);
        };
        bytes.resize(key + node, 0);
        input.read_exact(&mut bytes).map_err(StoreError::Read)?;
        self.at = end;
        self.left -= 1;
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
    _cursor: Watched,
}

impl<R: Read + Seek> JournalCursor<R> {
    /// Reads the canonical journal sections supplied by their owner. Checks each record's
    /// declared extent before allocating it and refuses section lengths or counts that differ.
    pub(crate) fn new(
        mut input: R,
        nodes: u32,
        references: u32,
        reference: u64,
        length: u64,
    ) -> Result<Self, StoreError> {
        if reference > length || length > u64::from(u32::MAX) {
            return Err(StoreError::MalformedRecord);
        }
        let mut nodes = Run { at: 0, end: reference, left: nodes, nodes: true, current: None };
        let mut references =
            Run { at: reference, end: length, left: references, nodes: false, current: None };
        nodes.advance(&mut input)?;
        references.advance(&mut input)?;
        Ok(Self { input, nodes, references, _cursor: cursor_watched() })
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
            self.nodes.advance(&mut self.input)
        } else {
            self.references.advance(&mut self.input)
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
