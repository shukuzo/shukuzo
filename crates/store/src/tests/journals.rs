//! The journal records, cursors, buffers and loaded journals a measurement on one thread keeps
//! alive, read from the thread's probe table.

use core::marker::PhantomData;
use std::rc::Rc;

use crate::probe::Site;
use crate::probe::tests::{Held, Table};

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Counts {
    pub live: usize,
    pub live_bytes: usize,
    pub peak: usize,
    pub peak_bytes: usize,
    pub live_cursors: usize,
    pub peak_cursors: usize,
    pub live_records: usize,
    pub peak_records: usize,
    pub live_record_bytes: usize,
    pub peak_record_bytes: usize,
    pub encoded_bytes: usize,
    pub live_writer_bytes: usize,
    pub peak_writer_bytes: usize,
    pub live_reader_bytes: usize,
    pub peak_reader_bytes: usize,
}

/// A measurement of what this thread keeps alive from its start on.
pub(crate) struct Reading {
    table: Table,
    _thread: PhantomData<Rc<()>>,
}

impl Reading {
    pub(crate) fn new() -> Self {
        let table = crate::probe::tests::here();
        table.mark();
        Self { table, _thread: PhantomData }
    }

    pub(crate) fn counts(&self) -> Counts {
        let table = &self.table;
        Counts {
            live: table.guards(Site::JournalLoaded),
            live_bytes: table.live(Site::JournalLoaded),
            peak: table.peak_guards(Site::JournalLoaded),
            peak_bytes: table.peak(Site::JournalLoaded),
            live_cursors: table.guards(Site::JournalCursor),
            peak_cursors: table.peak_guards(Site::JournalCursor),
            live_records: table.guards(Site::JournalRecord),
            peak_records: table.peak_guards(Site::JournalRecord),
            live_record_bytes: table.live(Site::JournalRecord),
            peak_record_bytes: table.peak(Site::JournalRecord),
            encoded_bytes: table.largest(Site::NodeFileEncoded),
            live_writer_bytes: table.live(Site::WriterBuffer),
            peak_writer_bytes: table.peak(Site::WriterBuffer),
            live_reader_bytes: table.live(Site::ReaderBuffer),
            peak_reader_bytes: table.peak(Site::ReaderBuffer),
        }
    }
}

/// Counts a journal a test read whole alive until the guard drops; an empty journal owns no
/// allocated buffer.
pub(crate) fn loaded(bytes: &[u8]) -> Held {
    if bytes.is_empty() {
        return Held::default();
    }
    crate::probe::tests::held(Site::JournalLoaded, bytes.len())
}
