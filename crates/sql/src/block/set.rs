//! The blocks a statement wants or has read.
use core::ops::RangeInclusive;
use std::collections::VecDeque;

use either::Either;
use parity_scale_codec::{Decode, Encode, Input};
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_store::import::Direction;

/// Block numbers as sorted ranges, the first of each to its last, that neither touch nor overlap.
#[derive(Debug, Clone, Default, PartialEq, Eq, Encode)]
pub struct BlockSet(VecDeque<(u32, u32)>);

impl From<RangeInclusive<u32>> for BlockSet {
    fn from(range: RangeInclusive<u32>) -> Self {
        core::iter::once(range).collect()
    }
}

impl FromIterator<RangeInclusive<u32>> for BlockSet {
    fn from_iter<I: IntoIterator<Item = RangeInclusive<u32>>>(iter: I) -> Self {
        let ranges = iter.into_iter().filter(|range| !range.is_empty());
        Self::joined(ranges.map(RangeInclusive::into_inner).collect())
    }
}

impl Decode for BlockSet {
    fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        let mut ranges = Vec::<(u32, u32)>::decode(input)?;
        ranges.retain(|(first, last)| first <= last);
        Ok(Self::joined(ranges))
    }
}

impl BlockSet {
    /// Adds `more`, none of them empty, to the `ranges` of a set to come. They are joined before
    /// their memory grows, so it stays within twice what the set and `more` need.
    pub(crate) fn gather(
        ranges: &mut Vec<(u32, u32)>,
        more: &[RangeInclusive<u32>],
        charge: &mut Charge,
    ) -> Result<(), MemoryError> {
        if ranges.capacity() - ranges.len() < more.len() {
            ranges.sort_unstable();
            ranges.dedup_by(join);
            charge.reserve(ranges, ranges.len() + 2 * more.len())?;
        }
        ranges.extend(more.iter().map(|range| (*range.start(), *range.end())));
        Ok(())
    }

    /// The blocks of `ranges`, none of them empty, in the memory that holds them.
    pub(crate) fn joined(mut ranges: Vec<(u32, u32)>) -> Self {
        ranges.sort_unstable();
        ranges.dedup_by(join);
        Self(VecDeque::from(ranges))
    }

    pub(crate) fn ranges(&self) -> impl DoubleEndedIterator<Item = RangeInclusive<u32>> + Clone {
        self.0.iter().map(|&(first, last)| first..=last)
    }

    /// The ranges in reading order.
    pub(crate) fn read(
        &self,
        direction: Direction,
    ) -> impl Iterator<Item = RangeInclusive<u32>> + Clone {
        match direction {
            Direction::Forward => Either::Left(self.ranges()),
            Direction::Reverse => Either::Right(self.ranges().rev()),
        }
    }

    /// The blocks in reading order.
    pub(crate) fn numbers(&self, direction: Direction) -> impl Iterator<Item = u32> + Clone {
        self.read(direction).flat_map(move |range| numbers(range, direction))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn count(&self) -> usize {
        self.ranges().map(|range| length(*range.start(), *range.end())).sum()
    }

    /// The first block in reading order.
    pub(crate) fn first(&self, direction: Direction) -> Option<u32> {
        match direction {
            Direction::Forward => self.0.front().map(|&(first, _)| first),
            Direction::Reverse => self.0.back().map(|&(_, last)| last),
        }
    }

    /// The first range in reading order.
    pub(crate) fn first_range(&self, direction: Direction) -> Option<RangeInclusive<u32>> {
        self.read(direction).next()
    }

    /// The range from the lowest to the highest block, empty for an empty set.
    pub(crate) fn hull(&self) -> RangeInclusive<u32> {
        match (self.first(Direction::Forward), self.first(Direction::Reverse)) {
            (Some(first), Some(last)) => first..=last,
            _ => RangeInclusive::new(1, 0),
        }
    }

    pub(crate) fn contains(&self, block: u32) -> bool {
        self.meets(&(block..=block))
    }

    /// Whether a block of the set lies in `span`.
    pub(crate) fn meets(&self, span: &RangeInclusive<u32>) -> bool {
        self.overlaps(*span.start(), *span.end()).next().is_some()
    }

    /// The blocks of the set in `span`.
    pub(crate) fn within(&self, span: &RangeInclusive<u32>) -> Self {
        self.overlaps(*span.start(), *span.end()).collect()
    }

    pub(crate) fn union(&self, other: &Self) -> Self {
        self.ranges().chain(other.ranges()).collect()
    }

    pub(crate) fn intersect(&self, other: &Self) -> Self {
        other.0.iter().flat_map(|&(first, last)| self.overlaps(first, last)).collect()
    }

    /// Every block number that is not in the set.
    pub(crate) fn complement(&self) -> Self {
        let mut gaps = VecDeque::new();
        let mut next = Some(0);
        for &(first, last) in &self.0 {
            if let Some(start) = next
                && let Some(end) = first.checked_sub(1)
            {
                gaps.push_back((start, end));
            }
            next = last.checked_add(1);
        }
        if let Some(start) = next {
            gaps.push_back((start, u32::MAX));
        }
        Self(gaps)
    }

    /// Whether the block that follows `span` in reading order is in the set.
    pub(crate) fn follows(&self, span: &RangeInclusive<u32>, direction: Direction) -> bool {
        let next = match direction {
            Direction::Forward => span.end().checked_add(1),
            Direction::Reverse => span.start().checked_sub(1),
        };
        next.is_some_and(|block| self.contains(block))
    }

    /// Takes out the first blocks in reading order, at most `count` and none past `span`.
    pub(crate) fn take(
        &mut self,
        count: usize,
        span: &RangeInclusive<u32>,
        direction: Direction,
    ) -> Self {
        let (low, high) = (*span.start(), *span.end());
        let mut taken = VecDeque::new();
        let mut left = count;
        // Bound: each pass takes out a range, and leaves part of it only in the last one.
        while left > 0
            && let Some((start, end)) = match direction {
                Direction::Forward => self.0.pop_front_if(|(first, _)| *first <= high),
                Direction::Reverse => self.0.pop_back_if(|(_, last)| *last >= low),
            }
        {
            let more = u32::try_from(left - 1).unwrap_or(u32::MAX);
            match direction {
                Direction::Forward => {
                    let last = end.min(high).min(start.saturating_add(more));
                    taken.push_back((start, last));
                    left -= length(start, last);
                    if last < end {
                        self.0.push_front((last + 1, end));
                        break;
                    }
                }
                Direction::Reverse => {
                    let first = start.max(low).max(end.saturating_sub(more));
                    taken.push_front((first, end));
                    left -= length(first, end);
                    if start < first {
                        self.0.push_back((start, first - 1));
                        break;
                    }
                }
            }
        }
        Self(taken)
    }

    fn overlaps(&self, low: u32, high: u32) -> impl Iterator<Item = RangeInclusive<u32>> {
        let from = self.0.partition_point(|(_, last)| *last < low);
        let to = self.0.partition_point(|(first, _)| *first <= high);
        self.0
            .iter()
            .skip(from)
            .take(to.saturating_sub(from))
            .map(move |&(first, last)| first.max(low)..=last.min(high))
    }
}

/// The blocks of `range` in reading order.
pub(crate) fn numbers(
    range: RangeInclusive<u32>,
    direction: Direction,
) -> impl Iterator<Item = u32> + Clone {
    match direction {
        Direction::Forward => Either::Left(range),
        Direction::Reverse => Either::Right(range.rev()),
    }
}

/// Takes the range `next` into `held`, which starts no later, unless a block lies between them.
fn join(next: &mut (u32, u32), held: &mut (u32, u32)) -> bool {
    let touches = next.0 <= held.1.saturating_add(1);
    if touches {
        held.1 = held.1.max(next.1);
    }
    touches
}

fn length(first: u32, last: u32) -> usize {
    usize::try_from(last - first).expect("a block count fits the address space") + 1
}

#[cfg(test)]
mod tests;
