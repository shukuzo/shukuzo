//! The merkle parent rows a measurement on one thread keeps alive, read from the thread's probe
//! table.

use core::marker::PhantomData;
use std::rc::Rc;

use crate::probe::Site;
use crate::probe::tests::Table;

/// A measurement of the rows this thread keeps alive from its start on.
pub(crate) struct Window {
    table: Table,
    _thread: PhantomData<Rc<()>>,
}

impl Window {
    pub(crate) fn new() -> Self {
        let table = crate::probe::tests::here();
        table.mark();
        Self { table, _thread: PhantomData }
    }

    pub(crate) fn counts(&self) -> (usize, usize) {
        (self.table.guards(Site::MerkleRow), self.table.peak_guards(Site::MerkleRow))
    }
}
