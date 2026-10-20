use std::sync::Arc;

use redb::{ReadableDatabase as _, ReadableTable};

use crate::store::{Committed, METADATA, VALIDATED};
use crate::{Store, StoreError};

/// The finality trust applicable to the store's current history start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trust {
    /// A pruning window above the first hard fork uses the SDK's verified warp target.
    Warp,
    /// History reaching the first hard fork also waits for the forward authority-set fold.
    Fold {
        /// The last block the fold has validated; an executed range ending above it waits.
        through: u32,
    },
}

pub(crate) struct Check {
    inputs: (u64, u64),
    floor: u32,
    trust: Trust,
    through: Option<u32>,
    previous: Option<u32>,
}

impl Trust {
    /// Whether this trust releases an executed range ending at `last`: the validated prefix ends
    /// only where a joined range does, so a range the fold has not passed waits whole.
    fn releases(self, last: u32) -> bool {
        match self {
            Self::Warp => true,
            Self::Fold { through } => last <= through,
        }
    }
}

/// The last block of the executed ranges joined from `floor`, which the first must hold; a range
/// starting at the block after the previous one's last joins it.
pub fn joined<Ranges: IntoIterator<Item = (u32, u32)>>(ranges: Ranges, floor: u32) -> Option<u32> {
    ends(ranges, floor).last().copied()
}

/// The last block of each executed range in `ranges`, in block order, that extends the ranges
/// joined from `floor`: the blocks a validated prefix can end at.
fn ends(ranges: impl IntoIterator<Item = (u32, u32)>, floor: u32) -> Vec<u32> {
    let mut through: Option<u32> = None;
    let mut ends = Vec::new();
    for (first, last) in ranges {
        let next = match through {
            Some(u32::MAX) => break,
            Some(joined) => joined + 1,
            None => floor,
        };
        if first > next {
            break;
        }
        if last >= next {
            through = Some(last);
            ends.push(last);
        }
    }
    ends
}

/// The executed ranges in block order.
pub(crate) fn ranges(table: &impl ReadableTable<u32, u32>) -> Result<Vec<(u32, u32)>, StoreError> {
    let mut ranges = Vec::new();
    for row in table.iter()? {
        let (first, last) = row?;
        ranges.push((first.value(), last.value()));
    }
    Ok(ranges)
}

/// The validated prefix after `previous`: the executed `ranges` in block order joined from
/// `floor` through at most one range that reaches past `previous`, each ending where `trust`
/// releases it. One range at a time keeps each joining transaction one execution record large;
/// a range the fold has not passed leaves the prefix at the range before it.
pub(crate) fn next(
    ranges: impl IntoIterator<Item = (u32, u32)>,
    floor: u32,
    trust: Trust,
    previous: Option<u32>,
) -> Option<u32> {
    let mut through = None;
    for last in ends(ranges, floor).into_iter().take_while(|last| trust.releases(*last)) {
        through = Some(last);
        if previous.is_none_or(|previous| last > previous) {
            break;
        }
    }
    through
}

/// Writes the validated prefix `next` to `metadata`.
pub(crate) fn write(
    metadata: &mut redb::Table<'_, u8, u32>,
    next: Option<u32>,
) -> Result<(), StoreError> {
    match next {
        Some(next) => {
            let _ = metadata.insert(VALIDATED, next)?;
        }
        None => {
            let _ = metadata.remove(VALIDATED)?;
        }
    }
    Ok(())
}

/// `writing` excludes both history-floor and finality-frontier writers: pin and unpin change the
/// SDK pin floor under it.
pub(crate) fn current(
    store: &Store,
    _writing: &parking_lot::MutexGuard<'_, ()>,
) -> Result<(u32, Trust), StoreError> {
    // reason: the pin floor is stored with Release when the SDK pin moves, so this load sees the
    // pin that the floor it derives from was published with.
    let checked = derive(store, &store.core().published.load_full(), store.lowest_pin())?;
    Ok((checked.floor, checked.trust))
}

/// The check of one publication at the pin floor `pin`, which together key the cache.
fn derive(store: &Store, published: &Committed, pin: u64) -> Result<Check, StoreError> {
    let (read, inputs) = (&published.read, (published.commit, pin));
    let head = crate::store::resume(read)?
        .map(|(number, _)| number)
        .or_else(|| published.published.authorities.head().map(|head| head.header().number));
    let floor = match head {
        None => 0,
        Some(head) => {
            let first =
                crate::prune::first(head, store.pruning().states, published.published.first_kept);
            if inputs.1 == u64::MAX {
                first
            } else {
                first.min(u32::try_from(inputs.1).expect("SDK pin is a u32 block"))
            }
        }
    };
    let first = store.chain().first_hard_fork().1;
    let trust = if floor > first {
        Trust::Warp
    } else {
        Trust::Fold {
            through: match store.finality_validated_from(published, floor)? {
                Some(through) => through,
                None => first,
            },
        }
    };
    let through = ends(ranges(&read.open_table(crate::execution::EXECUTED)?)?, floor)
        .into_iter()
        .take_while(|last| trust.releases(*last))
        .last();
    Ok(Check { inputs, floor, trust, through, previous: published.published.validated })
}

impl Store {
    pub(crate) fn pin_floor(&self) -> Option<u32> {
        // reason: the pin floor is stored with Release when the SDK pin moves, so this load sees
        // the pin that was published with it.
        let pinned = self.lowest_pin();
        if pinned != u64::MAX {
            Some(u32::try_from(pinned).expect("SDK pin is a u32 block"))
        } else {
            None
        }
    }

    fn check_validation(&self) -> Result<Arc<Check>, StoreError> {
        let published = self.core().published.load_full();
        // reason: the pin floor is stored with Release when the SDK pin moves, so this load sees
        // the pin that was published with it.
        let pin = self.lowest_pin();
        if let Some(previous) = self.validation().load_full()
            && previous.inputs == (published.commit, pin)
        {
            return Ok(previous);
        }
        let checked = Arc::new(derive(self, &published, pin)?);
        self.validation().store(Some(Arc::clone(&checked)));
        Ok(checked)
    }

    /// Trust and the installed prefix from the same captured committed read.
    pub fn execution_status(&self) -> Result<(Trust, Option<u32>), StoreError> {
        let checked = self.check_validation()?;
        Ok((checked.trust, checked.previous))
    }

    /// The executed ranges in block order, which [`joined`] joins.
    pub fn executed_ranges(&self) -> Result<Vec<(u32, u32)>, StoreError> {
        ranges(&self.core().db.begin_read()?.open_table(crate::execution::EXECUTED)?)
    }

    /// The original head starting state below which historical execution is needed.
    pub fn execution_target(&self) -> Result<Option<u32>, StoreError> {
        Ok(self
            .core()
            .db
            .begin_read()?
            .open_table(METADATA)?
            .get(crate::store::HISTORY_HEAD)?
            .map(|row| row.value()))
    }

    /// The contiguous recorded execution prefix, bounded by the applicable finality trust, as the
    /// current publication records it.
    #[cfg(any(test, feature = "testing"))]
    #[expect(
        clippy::unnecessary_wraps,
        reason = "callers in other crates and tests take the same Result as every other store accessor"
    )]
    pub fn validated(&self) -> Result<Option<u32>, StoreError> {
        Ok(self.core().published.load().published.validated)
    }

    /// A newly verified enactment proof releases already-executed history without executing it again.
    pub fn refresh_validated(&self) -> Result<(), StoreError> {
        let candidate = self.check_validation()?;
        if candidate.through == candidate.previous {
            return Ok(());
        }
        started();
        let previous = candidate.previous;
        drop(candidate);
        // reason: the prefix joins one executed range per transaction, each moving the records
        // it reaches into the view.
        let _closing_guard = self.closing().lock();
        while crate::close::validate(self, None)? {
            range_joined();
        }
        let through = self.core().published.load().published.validated;
        // reason: the first complete block lowers when the
        // validated prefix reaches the warp target, which a verified enactment proof can do without
        // an execution being recorded.
        let target = self.core().published.load().published.complete.filter(|target| {
            *target > self.chain().first_hard_fork().1
                && previous.is_none_or(|previous| previous <= *target)
                && through.is_some_and(|through| through >= *target)
        });
        if let Some(target) = target {
            crate::close::gap::derived(self, target)?;
        }
        Ok(())
    }
}

/// Counts a refresh that validates, for the test that proves an unchanged limit repeats none.
fn started() {
    cfg_select! {
        test => tests::CHECKS.set((tests::CHECKS.get().0 + 1, tests::CHECKS.get().1)),
        _ => {}
    }
}

/// Counts an executed range joined into the validated prefix.
fn range_joined() {
    cfg_select! {
        test => tests::CHECKS.set((tests::CHECKS.get().0, tests::CHECKS.get().1 + 1)),
        _ => {}
    }
}

#[cfg(test)]
mod tests;
