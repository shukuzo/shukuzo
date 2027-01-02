use core::fmt;
use core::ops::RangeInclusive;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};

use crate::StoreError;
use crate::file::{self, Kind};
use crate::finality::{self, Finalized};
use crate::import::Direction;

#[cfg(test)]
mod tests;

/// The headers of a block range with their sources fixed at capture.
pub struct Blocks {
    at: (u32, H256),
    blocks: RangeInclusive<u32>,
    #[expect(
        dead_code,
        reason = "keeps the store core and its opened files alive for the lifetime of the capture"
    )]
    core: Arc<crate::store::Core>,
    chain: Arc<crate::chain::Chain>,
    budget: Option<Arc<shukuzo_core::memory::Budget>>,
    hold: crate::store::Hold,
    headers: HeaderSources,
    appended: u64,
    #[expect(
        dead_code,
        reason = "keeps the capture's retained memory charged to the budget until the capture drops"
    )]
    charge: shukuzo_core::memory::Charge,
}

/// Which justification, if any, a header read returns.
#[derive(Debug, Clone, Copy)]
pub enum HeaderProof {
    /// The proof held in the captured read.
    Held,
    /// No proof.
    Omit,
}

/// Header files in the captured window and the original open rows.
struct HeaderSources {
    files: crate::store::Catalogue,
    rows: Arc<redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>>,
    committed: Option<u32>,
}

impl HeaderSources {
    fn capture(
        published: &crate::store::Committed,
        blocks: &RangeInclusive<u32>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Self, StoreError> {
        let kind = Kind::Chain(file::Chain::Block);
        let files = published.published.catalogue.blocks(&[kind], blocks);
        charge.grow(files.slice_bytes()?)?;
        Ok(Self {
            files,
            rows: Arc::clone(published.block_rows()?),
            committed: published.published.committed.map(|head| head.number()),
        })
    }
}

impl fmt::Debug for Blocks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Blocks").field("head", &self.at).field("blocks", &self.blocks).finish()
    }
}

impl Blocks {
    /// A hold of this view's owner at `block`, for a reader of the same capture.
    pub(crate) fn hold(&self, block: u32) -> crate::store::Hold {
        self.hold.at(block)
    }

    /// The captured block range.
    pub fn blocks(&self) -> RangeInclusive<u32> {
        self.blocks.clone()
    }

    /// Each step yields its row with the bytes the row holds, which the caller admits.
    /// `reads` accumulates this iterator's native header reads, including failed point reads.
    /// Genesis and headers kept in the flat tables contribute no native reads.
    pub fn headers<'call>(
        &'call self,
        blocks: RangeInclusive<u32>,
        direction: Direction,
        proof: HeaderProof,
        reads: Option<&'call mut file::Reads>,
    ) -> HeaderSteps<'call> {
        let range =
            (*blocks.start()).max(*self.blocks.start())..=(*blocks.end()).min(*self.blocks.end());
        let next = if !range.is_empty() {
            Some(if direction == Direction::Reverse { *range.end() } else { *range.start() })
        } else {
            None
        };
        let appended = match proof {
            HeaderProof::Held => Some(self.appended),
            HeaderProof::Omit => None,
        };
        let walk = self.walk(appended);
        HeaderSteps { captured: self, next, range, direction, reads, walk }
    }

    /// A walk over this capture's headers whose proofs are those of appended count `appended`.
    fn walk(&self, appended: Option<u64>) -> finality::HeaderWalk<'_> {
        let headers = &self.headers;
        finality::HeaderWalk::new(
            &self.chain.genesis_hash(),
            &headers.files,
            &headers.rows,
            headers.committed,
            appended,
            self.budget.as_ref(),
        )
    }

    /// The first captured header from `from` through `range` in reading order, with its number.
    /// A Block file covering `from` holds its row, so within the held file `from` is that header.
    fn step(
        &self,
        from: u32,
        range: &RangeInclusive<u32>,
        direction: Direction,
        admit: &mut shukuzo_core::memory::Charge,
        reads: Option<&mut file::Reads>,
        walk: &mut finality::HeaderWalk<'_>,
    ) -> Result<Option<(u32, finality::Row)>, StoreError> {
        if walk.holds(from) {
            return Ok(Some((from, self.header_row(from, admit, reads, walk)?)));
        }
        let reverse = direction == Direction::Reverse;
        let block_rows = &self.headers.rows;
        let open = if reverse {
            crate::block::rows_in(block_rows, *range.start()..=from, self.at.0)?.next_back()
        } else {
            crate::block::rows_in(block_rows, from..=*range.end(), self.at.0)?.next()
        }
        .transpose()?;
        let closed = closed_from(&self.headers.files, from, *range.end(), direction);
        let genesis = if range.contains(&0) && (reverse || from == 0) { Some(0) } else { None };
        let mut nearest: Option<u32> = None;
        let open_number = open.as_ref().map(|(key, _)| key.value().number);
        for candidate in [open_number, closed, genesis].into_iter().flatten() {
            nearest = Some(match nearest {
                Some(best) if reverse => best.max(candidate),
                Some(best) => best.min(candidate),
                None => candidate,
            });
        }
        let Some(number) = nearest.filter(|number| range.contains(number)) else {
            return Ok(None);
        };
        let row = match open {
            // reason: the open row found is read where neither a Block file nor the chain holds
            // its block, which a read takes first.
            Some((_, row))
                if open_number == Some(number)
                    && closed != Some(number)
                    && genesis != Some(number) =>
            {
                self.header_identity(number, walk.open(number, row, admit)?)?
            }
            Some(_) | None => self.header_row(number, admit, reads, walk)?,
        };
        Ok(Some((number, row)))
    }

    /// Reads a captured header and the proofs its captured revision holds through `walk`.
    fn header_row(
        &self,
        number: u32,
        admit: &mut shukuzo_core::memory::Charge,
        reads: Option<&mut file::Reads>,
        walk: &mut finality::HeaderWalk<'_>,
    ) -> Result<finality::Row, StoreError> {
        if number == 0 {
            return finality::decoded_header(&self.chain.genesis().encode(), 0, None, admit);
        }
        let Some(row) = walk.row(number, admit, reads)? else {
            return Err(StoreError::MissingHeader { block: number });
        };
        self.header_identity(number, row)
    }

    fn header_identity(
        &self,
        number: u32,
        row: finality::Row,
    ) -> Result<finality::Row, StoreError> {
        if number == self.at.0 && BlakeTwo256::hash(&row.encoded) != self.at.1 {
            return Err(StoreError::RecordMismatch);
        }
        Ok(row)
    }
}

/// Captures the headers and appended proof count of `published` under `hold`.
pub(crate) fn capture_view(
    view: &crate::ReadView,
    head: &Finalized,
    blocks: RangeInclusive<u32>,
    hold: crate::store::Hold,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
) -> Result<Blocks, StoreError> {
    let head_number = head.header().number;
    crate::availability::requested(&blocks, head)?;
    let store = view.store();
    let published = view.committed();
    let mut charge = crate::import::charge(budget, size_of::<Blocks>() + 2 * size_of::<usize>())?;
    let headers = HeaderSources::capture(published, &blocks, &mut charge)?;
    Ok(Blocks {
        at: (head_number, head.hash()),
        blocks,
        core: Arc::clone(store.core()),
        chain: Arc::clone(store.chain()),
        budget: budget.cloned(),
        hold: hold.captured(),
        headers,
        appended: u64::from(published.published.appended),
        charge,
    })
}

/// Headers of a captured range in reading order, one kept header per step.
pub struct HeaderSteps<'capture> {
    captured: &'capture Blocks,
    next: Option<u32>,
    range: RangeInclusive<u32>,
    direction: Direction,
    reads: Option<&'capture mut file::Reads>,
    walk: finality::HeaderWalk<'capture>,
}

impl fmt::Debug for HeaderSteps<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeaderSteps")
            .field("next", &self.next)
            .field("range", &self.range)
            .field("direction", &self.direction)
            .finish_non_exhaustive()
    }
}

impl Iterator for HeaderSteps<'_> {
    type Item = Result<(finality::Row, shukuzo_core::memory::Charge), StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        let from = self.next?;
        let mut admit = shukuzo_core::memory::Charge::default();
        let step = self
            .captured
            .step(
                from,
                &self.range,
                self.direction,
                &mut admit,
                self.reads.as_deref_mut(),
                &mut self.walk,
            )
            .transpose()?;
        self.next = match &step {
            Ok((number, _)) => (if self.direction == Direction::Reverse {
                number.checked_sub(1)
            } else {
                number.checked_add(1)
            })
            .filter(|number| self.range.contains(number)),
            Err(_) => None,
        };
        Some(step.map(|(_, row)| (row, admit)))
    }
}

/// The nearest header in the captured files, in the direction of the read.
fn closed_from(
    files: &crate::store::Catalogue,
    from: u32,
    end: u32,
    direction: Direction,
) -> Option<u32> {
    let kind = Kind::Chain(file::Chain::Block);
    let below = files
        .nearest(&kind, ..=from, Direction::Reverse)
        .map(|(_, record)| record.record().range.blocks());
    if direction == Direction::Reverse {
        return below.map(|blocks| from.min(*blocks.end()));
    }
    if below.is_some_and(|blocks| blocks.contains(&from)) {
        return Some(from);
    }
    let after = from.checked_add(1)?;
    files.nearest(&kind, after..=end, Direction::Forward).map(|((_, first), _)| *first)
}
