use core::cell::RefCell;
use core::marker::PhantomData;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use parking_lot::Mutex;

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

pub(crate) fn encoded(bytes: usize) {
    if let Some(counts) = ACTIVE.with(|active| active.borrow().clone()) {
        let mut counts = counts.lock();
        counts.encoded_bytes = counts.encoded_bytes.max(bytes);
    }
}

enum Kind {
    Cursor,
    Record(usize),
    Writer(usize),
    Reader(usize),
}

pub(crate) struct Owner {
    counts: Option<Arc<Mutex<Counts>>>,
    kind: Kind,
}

pub(crate) fn cursor() -> Owner {
    let counts = ACTIVE.with(|active| active.borrow().clone());
    if let Some(counts) = &counts {
        let mut counts = counts.lock();
        counts.live_cursors += 1;
        counts.peak_cursors = counts.peak_cursors.max(counts.live_cursors);
    }
    Owner { counts, kind: Kind::Cursor }
}

pub(crate) fn record(bytes: usize) -> Owner {
    let counts = ACTIVE.with(|active| active.borrow().clone());
    if let Some(counts) = &counts {
        let mut counts = counts.lock();
        counts.live_records += 1;
        counts.live_record_bytes += bytes;
        counts.peak_records = counts.peak_records.max(counts.live_records);
        counts.peak_record_bytes = counts.peak_record_bytes.max(counts.live_record_bytes);
    }
    Owner { counts, kind: Kind::Record(bytes) }
}

pub(crate) fn writer_buffer(bytes: usize) -> Owner {
    let counts = ACTIVE.with(|active| active.borrow().clone());
    if let Some(counts) = &counts {
        let mut counts = counts.lock();
        counts.live_writer_bytes += bytes;
        counts.peak_writer_bytes = counts.peak_writer_bytes.max(counts.live_writer_bytes);
    }
    Owner { counts, kind: Kind::Writer(bytes) }
}

pub(crate) fn reader_buffer(bytes: usize) -> Owner {
    let counts = ACTIVE.with(|active| active.borrow().clone());
    if let Some(counts) = &counts {
        let mut counts = counts.lock();
        counts.live_reader_bytes += bytes;
        counts.peak_reader_bytes = counts.peak_reader_bytes.max(counts.live_reader_bytes);
    }
    Owner { counts, kind: Kind::Reader(bytes) }
}

impl Drop for Owner {
    fn drop(&mut self) {
        if let Some(counts) = &self.counts {
            let mut counts = counts.lock();
            match self.kind {
                Kind::Cursor => counts.live_cursors -= 1,
                Kind::Record(bytes) => {
                    counts.live_records -= 1;
                    counts.live_record_bytes -= bytes;
                }
                Kind::Writer(bytes) => counts.live_writer_bytes -= bytes,
                Kind::Reader(bytes) => counts.live_reader_bytes -= bytes,
            }
        }
    }
}

thread_local! {
    static ACTIVE: RefCell<Option<Arc<Mutex<Counts>>>> = const { RefCell::new(None) };
}

static READS: Mutex<BTreeMap<usize, Arc<Mutex<Counts>>>> = Mutex::new(BTreeMap::new());

pub(crate) struct Reading {
    counts: Arc<Mutex<Counts>>,
    _thread: PhantomData<Rc<()>>,
}

impl Reading {
    pub(crate) fn new() -> Self {
        let counts = Arc::new(Mutex::new(Counts::default()));
        ACTIVE.with(|active| {
            assert!(active.borrow_mut().replace(Arc::clone(&counts)).is_none());
        });
        Self { counts, _thread: PhantomData }
    }

    pub(crate) fn counts(&self) -> Counts {
        *self.counts.lock()
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        ACTIVE.with(|active| *active.borrow_mut() = None);
    }
}

pub(crate) fn loaded(bytes: &[u8]) {
    // Empty journals own no allocated buffer.
    if bytes.is_empty() {
        return;
    }
    let Some(counts) = ACTIVE.with(|active| active.borrow().clone()) else {
        return;
    };
    {
        let mut counts = counts.lock();
        counts.live += 1;
        counts.live_bytes += bytes.len();
        counts.peak = counts.peak.max(counts.live);
        counts.peak_bytes = counts.peak_bytes.max(counts.live_bytes);
    }
    assert!(
        READS.lock().insert(bytes.as_ptr() as usize, counts).is_none(),
        "live journal allocations have distinct addresses"
    );
}

pub(crate) fn dropped(bytes: &[u8]) {
    let counts = READS.lock().remove(&(bytes.as_ptr() as usize));
    if let Some(counts) = counts {
        let mut counts = counts.lock();
        counts.live -= 1;
        counts.live_bytes -= bytes.len();
    }
}
