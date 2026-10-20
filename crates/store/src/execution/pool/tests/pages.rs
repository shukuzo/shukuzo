use crate::execution::pool::Completed;

impl Completed {
    /// The pages the reception's database holds, as redb counts them.
    #[expect(
        clippy::used_underscore_binding,
        reason = "the database field is held for its drop order and read only by this test helper"
    )]
    pub(crate) fn allocated_pages(&self) -> u64 {
        let write = self._db.begin_write().unwrap();
        let pages = write.stats().unwrap().allocated_pages();
        write.abort().unwrap();
        pages
    }
}
