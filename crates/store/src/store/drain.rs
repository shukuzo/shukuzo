use crate::close::{Flush, Removed, Written};
use crate::generation::Generation;
use crate::store::blockchain::HASH_LEN;
use crate::store::{DRAINED, LiveGeneration, MERKLE};
use crate::{Store, StoreError};
use parking_lot::MutexGuard;
use std::sync::Arc;

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the drain is one stage of the store's close path and lives with its tests"
)]
impl Store {
    /// Records the oldest frozen generation if it ends at or before `through`. Its segments
    /// and node file reach stable storage before one transaction records them with the drained
    /// state. Its blocks are released after installation, before another drain can start.
    /// Flat rows and branch rows wait for the range's close. The closing owner admits nothing.
    pub(crate) fn drain(
        &self,
        _closing: &MutexGuard<'_, Option<(u32, sp_core::H256)>>,
        through: Option<u32>,
    ) -> Result<bool, StoreError> {
        let frozen = self
            .overlay
            .read()
            .frozen()
            .filter(|live| through.is_none_or(|last| *live.blocks.end() <= last));
        let Some(LiveGeneration { ordinal, blocks, generation }) = frozen else {
            return Ok(false);
        };
        let first = *blocks.start();
        selected(1);
        let published = self.core.published.load_full();
        let base = published.read.open_table(MERKLE)?;
        // reason: only the closing owner changes the node indexes, at a drain or a close.
        let mut nodes = published.published.nodes.clone();
        // reason: only the closing owner clears a frozen generation, after recording it.
        let payloads =
            generation.payloads().expect("a frozen generation keeps its payloads until its drain");
        let written = crate::close::segment::write(
            self,
            &self.core.directory,
            Flush::Synced,
            &payloads,
            || crate::close::segment::merkle::parent(&base),
        )?;
        let file = self.write_nodes(&generation, first)?;
        crate::nodes::file::extend(&mut nodes, file, self.chain().blocks_per_file())?;
        self.sync_prepared(payloads.len(), written.len());
        let removed = self.removals(&written)?;
        // reason: minting the segments' identities needs the files lock; readers hold their
        // publications, so a drain excludes none of them.
        let files = self.core.files.read();
        let writing = self.core.writing.lock();
        let transaction = self.core.db.begin_write()?;
        let recorded = crate::close::record(
            self,
            transaction,
            written,
            removed,
            None,
            |write, next, _, _| {
                if next.drained().checked_add(1) != Some(first) {
                    return Err(StoreError::CatalogueMismatch);
                }
                let (number, hash) =
                    next.finalized.expect("a frozen generation holds only finalized blocks");
                let head = crate::block::Key { number, hash: hash.0 };
                next.held = next.held.drain(&head, *blocks.end());
                next.generations = Arc::new(
                    next.generations
                        .iter()
                        .filter(|live| live.ordinal != ordinal)
                        .cloned()
                        .collect(),
                );
                next.nodes = nodes.clone();
                crate::close::segment::merkle::apply(
                    &base,
                    &payloads,
                    &mut write.open_table(MERKLE)?,
                )?;
                record_drained(write, ordinal, *blocks.end())?;
                Ok(Vec::new())
            },
        )?;
        if !recorded {
            return Err(StoreError::CatalogueMismatch);
        }
        drop(payloads);
        self.overlay.write().drained(ordinal);
        drop(writing);
        drop(files);
        self.progress.notify();
        Ok(true)
    }

    /// Reports the prepared `blocks` and `segments`, then brings the segments and the node file
    /// to stable storage.
    fn sync_prepared(&self, blocks: usize, segments: usize) {
        prepared(blocks, segments);
        preparing();
        crate::close::synced(&self.core.directory, &self.core.writes);
        crate::nodes::file::synced(&self.core.directory, &self.core.writes);
    }

    /// Writes the node file of `generation`, whose first block is `first`, from its journals.
    fn write_nodes(
        &self,
        generation: &Generation,
        first: u32,
    ) -> Result<Arc<crate::nodes::file::File>, StoreError> {
        let journals: Vec<_> =
            generation.handles().iter().map(crate::state::BlockOverlay::journal_source).collect();
        let file = crate::nodes::file::write(
            &self.core.directory,
            &self.core.readers,
            &self.core.writes,
            first,
            journals.iter().map(|journal| journal.cursor()),
        )?;
        loaded(journals.len());
        drop(journals);
        Ok(file)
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

/// Records the generations the drain selected, for the tests that measure what it handles.
fn selected(generations: usize) {
    cfg_select! {
        test => tests::counts::selected(generations),
        _ => {
            let _ = generations;
        }
    }
}

/// Records the journals the drain loaded, for the tests that measure what it handles.
fn loaded(journals: usize) {
    cfg_select! {
        test => tests::counts::loaded(journals),
        _ => {
            let _ = journals;
        }
    }
}

/// Records the blocks and outputs the drain prepared, for the tests that measure what it handles.
fn prepared(blocks: usize, outputs: usize) {
    cfg_select! {
        test => tests::counts::prepared(blocks, outputs),
        _ => {
            let _ = blocks;
            let _ = outputs;
        }
    }
}

/// Records the memory held while the drain prepares, for the tests that measure what it handles.
fn preparing() {
    cfg_select! {
        test => tests::counts::preparing(),
        _ => {}
    }
}

#[cfg(test)]
pub(crate) mod tests;
