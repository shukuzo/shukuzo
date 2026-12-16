use crate::execution::pool::Completed;

impl Completed {
    /// The pages the reception's database holds, as redb counts them.
    pub(crate) fn allocated_pages(&self) -> u64 {
        let write = self.database.begin_write().unwrap();
        let pages = write.stats().unwrap().allocated_pages();
        write.abort().unwrap();
        pages
    }
}
