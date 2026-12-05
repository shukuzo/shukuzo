use super::{NODE_HEADER, REFERENCE_HEADER, word};
use crate::StoreError;
use std::fs::File;
use std::os::unix::fs::FileExt as _;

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

/// The bytes a journal cursor reads: a journal in memory, or the scratch file a journal spilled to.
#[derive(Clone, Copy)]
pub(crate) enum Input<'journal> {
    Memory(&'journal [u8]),
    File(&'journal File),
}

/// The bytes one read of a spilled journal's file brings into a run's window, so a run reads its
/// records with a read per window rather than two per record, in a fixed workspace.
const WINDOW: usize = 1 << 12;

struct Run {
    at: u64,
    end: u64,
    left: u32,
    nodes: bool,
    current: Option<JournalRecord>,
    /// The section's bytes a spilled journal's run read last, from `window_at`.
    window: Vec<u8>,
    window_at: u64,
}

impl Run {
    /// Fills `into` with the bytes at `at`, which lie in the run's section.
    fn read(&mut self, input: Input<'_>, into: &mut [u8], at: u64) -> Result<(), StoreError> {
        let wide = |length: usize| u64::try_from(length).expect("a length fits in 64 bits");
        let narrow = |length: u64| usize::try_from(length).expect("a journal length fits in usize");
        match input {
            Input::Memory(bytes) => {
                let Some(read) = bytes.get(narrow(at)..narrow(at + wide(into.len()))) else {
                    return Err(StoreError::MalformedRecord);
                };
                #[expect(
                    clippy::disallowed_methods,
                    reason = "read was cut to into.len() bytes by the get above"
                )]
                into.copy_from_slice(read);
            }
            Input::File(file) => {
                let held = at >= self.window_at
                    && at + wide(into.len()) <= self.window_at + wide(self.window.len());
                if !held {
                    if into.len() >= WINDOW {
                        return file.read_exact_at(into, at).map_err(StoreError::Read);
                    }
                    self.window.clear();
                    self.window.reserve_exact(WINDOW);
                    self.window.resize(WINDOW.min(narrow(self.end - at)), 0);
                    file.read_exact_at(&mut self.window, at).map_err(StoreError::Read)?;
                    self.window_at = at;
                }
                let from = narrow(at - self.window_at);
                let read =
                    self.window.get(from..from + into.len()).expect("the window holds the read");
                #[expect(
                    clippy::disallowed_methods,
                    reason = "read was cut to into.len() bytes by the get above"
                )]
                into.copy_from_slice(read);
            }
        }
        Ok(())
    }

    /// Reads the run's next record; a record outside its section is malformed.
    fn advance(&mut self, input: Input<'_>) -> Result<(), StoreError> {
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
        let mut header = [0; NODE_HEADER];
        self.read(
            input,
            header.get_mut(..length).expect("header length is within the buffer"),
            self.at,
        )?;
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
        self.read(input, &mut bytes, body)?;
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

/// One journal's separately ordered node and reference records, with one record from each stream
/// retained. `input` borrows the captured journal for the cursor's lifetime.
pub(crate) struct JournalCursor<'journal> {
    input: Input<'journal>,
    nodes: Run,
    references: Run,
    _cursor: Watched,
}

impl<'journal> JournalCursor<'journal> {
    /// Reads the canonical journal sections supplied by their owner. Checks each record's
    /// declared extent before allocating it and refuses section lengths or counts that differ.
    pub(crate) fn new(
        input: Input<'journal>,
        nodes: u32,
        references: u32,
        reference: u64,
        length: u64,
    ) -> Result<Self, StoreError> {
        if reference > length || length > u64::from(u32::MAX) {
            return Err(StoreError::MalformedRecord);
        }
        let mut nodes = Run {
            at: 0,
            end: reference,
            left: nodes,
            nodes: true,
            current: None,
            window: Vec::new(),
            window_at: 0,
        };
        let mut references = Run {
            at: reference,
            end: length,
            left: references,
            nodes: false,
            current: None,
            window: Vec::new(),
            window_at: 0,
        };
        nodes.advance(input)?;
        references.advance(input)?;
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
            self.nodes.advance(self.input)
        } else {
            self.references.advance(self.input)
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
                    super::Input::Memory(bytes.as_slice()),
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
