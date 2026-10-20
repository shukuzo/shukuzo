use core::cell::RefCell;
use core::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;

use parking_lot::Mutex;

#[derive(Default)]
struct Counts {
    live: usize,
    peak: usize,
}

thread_local! {
    static ACTIVE: RefCell<Option<Arc<Mutex<Counts>>>> = const { RefCell::new(None) };
}

pub(crate) struct Window {
    counts: Arc<Mutex<Counts>>,
    _thread: PhantomData<Rc<()>>,
}

impl Window {
    pub(crate) fn new() -> Self {
        let counts = Arc::new(Mutex::new(Counts::default()));
        ACTIVE.with(|active| {
            assert!(active.borrow_mut().replace(Arc::clone(&counts)).is_none());
        });
        Self { counts, _thread: PhantomData }
    }

    pub(crate) fn counts(&self) -> (usize, usize) {
        let counts = self.counts.lock();
        (counts.live, counts.peak)
    }
}

impl Drop for Window {
    fn drop(&mut self) {
        ACTIVE.with(|active| *active.borrow_mut() = None);
    }
}

pub(crate) struct Row(Option<Arc<Mutex<Counts>>>);

pub(crate) fn row() -> Row {
    let counts = ACTIVE.with(|active| active.borrow().clone());
    if let Some(counts) = &counts {
        let mut counts = counts.lock();
        counts.live += 1;
        counts.peak = counts.peak.max(counts.live);
    }
    Row(counts)
}

impl Drop for Row {
    fn drop(&mut self) {
        if let Some(counts) = &self.0 {
            counts.lock().live -= 1;
        }
    }
}
