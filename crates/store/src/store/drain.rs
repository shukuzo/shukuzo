use crate::close::{Flush, Removed, Written};
use crate::store::DRAINED;
use crate::store::blockchain::HASH_LEN;
use crate::{Store, StoreError};
use parking_lot::MutexGuard;
use std::sync::Arc;

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the drain is one stage of the store's close path and lives with its tests"
)]
impl Store {
    /// Records every frozen generation that ends at or before `through` in one transaction. Each
    /// generation's segments reach stable storage before the next is prepared, so the workspace
    /// stays one segment; the transaction then records them all with one sweep of the held maps.
    /// Their blocks are released after installation, before another drain can start. Flat rows
    /// wait for the range's close. The closing owner admits nothing.
    pub(crate) fn drain(
        &self,
        _closing: &MutexGuard<'_, Option<crate::store::CommittedHead>>,
        through: Option<u32>,
    ) -> Result<bool, StoreError> {
        let frozen: Vec<_> = self
            .overlay
            .read()
            .frozen()
            .take_while(|live| through.is_none_or(|last| *live.blocks.end() <= last))
            .collect();
        let (Some(oldest), Some(newest)) = (frozen.first(), frozen.last()) else {
            return Ok(false);
        };
        let (first, end, ordinal) = (*oldest.blocks.start(), *newest.blocks.end(), newest.ordinal);
        crate::probe::count(crate::probe::Site::DrainSelected, frozen.len());
        let published = self.core.published.load_full();
        let mut drained = published.published.drained_merkle.clone();
        let mut written = Vec::new();
        for live in &frozen {
            // reason: only the closing owner clears a frozen generation, after recording it.
            let payloads = live
                .generation
                .payloads()
                .expect("a frozen generation keeps its payloads until its drain");
            let segment = crate::close::segment::write(
                self,
                &self.core.directory,
                Flush::Synced,
                &payloads,
                &drained,
            )?;
            crate::probe::count(crate::probe::Site::DrainBlocks, payloads.len());
            crate::probe::count(crate::probe::Site::DrainOutputs, segment.len());
            written.extend(segment);
            for changes in &payloads {
                drained = crate::state::successor(&drained, changes.merkle_delta())?;
            }
        }
        crate::probe::reach(crate::probe::Site::DrainPreparing);
        crate::close::synced(&self.core.directory, &self.core.writes);
        let removed = self.removals(&written)?;
        // reason: minting the segments' identities needs the files lock; readers hold their
        // publications, so a drain excludes none of them.
        let files = self.core.files.read();
        let writing = self.core.writing.lock();
        let transaction = self.core.db.begin_write()?;
        crate::close::record(self, transaction, written, removed, None, |write, next, _, _| {
            if next.drained().checked_add(1) != Some(first) {
                return Err(StoreError::CatalogueMismatch);
            }
            let head = next.committed.expect("a frozen generation holds only finalized blocks");
            let head = crate::block::Key { number: head.number(), hash: head.hash().0 };
            next.held = next.held.drain(&head, end);
            next.generations = Arc::new(
                next.generations.iter().filter(|live| live.ordinal > ordinal).cloned().collect(),
            );
            next.drained_merkle = drained.clone();
            record_drained(write, ordinal, end)?;
            Ok(Vec::new())
        })?;
        let mut overlay = self.overlay.write();
        for live in &frozen {
            overlay.drained(live.ordinal);
        }
        drop(overlay);
        drop(writing);
        drop(files);
        self.progress.notify();
        Ok(true)
    }

    /// The identities each of `written` replaces.
    fn removals(&self, written: &[Written]) -> Result<Vec<Removed>, StoreError> {
        let mut removed = Vec::with_capacity(written.len());
        for segment in written {
            crate::close::checked(&self.core, &segment.record().file);
            removed.push(crate::close::removed(
                &self.core,
                segment.kind(),
                segment.record().range.blocks(),
            )?);
        }
        Ok(removed)
    }
}

/// Records in `write` that generation `ordinal` is drained through block `last`, and drops the
/// changes rows through it.
fn record_drained(
    write: &redb::WriteTransaction,
    ordinal: u32,
    last: u32,
) -> Result<(), StoreError> {
    let Some(following) = ordinal.checked_add(1) else {
        return Err(StoreError::OrdinalOverflow);
    };
    let _ = write.open_table(DRAINED)?.insert((), (last, following))?;
    write
        .open_table(crate::changes::CHANGES)?
        .retain_in(..=crate::block::Key { number: last, hash: [u8::MAX; HASH_LEN] }, |_, _| {
            false
        })?;
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
