//! The blocks a statement wants or has read.
use core::ops::RangeInclusive;
use std::collections::BTreeMap;

use either::Either;
use parity_scale_codec::{Decode, Encode, Input};
use shukuzo_store::import::Direction;

/// Block numbers as sorted ranges, the first of each to its last, that neither touch nor overlap.
#[derive(Debug, Clone, Default, PartialEq, Eq, Encode)]
pub struct BlockSet(BTreeMap<u32, u32>);

impl From<RangeInclusive<u32>> for BlockSet {
    fn from(range: RangeInclusive<u32>) -> Self {
        core::iter::once(range).collect()
    }
}

impl FromIterator<RangeInclusive<u32>> for BlockSet {
    fn from_iter<I: IntoIterator<Item = RangeInclusive<u32>>>(iter: I) -> Self {
        let mut set = Self::default();
        for range in iter {
            set.insert_range(range);
        }
        set
    }
}

impl Decode for BlockSet {
    fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        let ranges = Vec::<(u32, u32)>::decode(input)?;
        Ok(ranges.into_iter().map(|(first, last)| first..=last).collect())
    }
}

impl BlockSet {
    pub(crate) fn ranges(&self) -> impl DoubleEndedIterator<Item = RangeInclusive<u32>> + Clone {
        self.0.iter().map(|(&first, &last)| first..=last)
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
            Direction::Forward => self.0.first_key_value().map(|(&first, _)| first),
            Direction::Reverse => self.0.last_key_value().map(|(_, &last)| last),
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
        other.0.iter().flat_map(|(&first, &last)| self.overlaps(first, last)).collect()
    }

    /// Every block number that is not in the set.
    pub(crate) fn complement(&self) -> Self {
        let mut gaps = Self::default();
        let mut from = Some(0);
        for (&first, &last) in &self.0 {
            if let (Some(from), Some(before)) = (from, first.checked_sub(1)) {
                gaps.insert_range(from..=before);
            }
            from = last.checked_add(1);
        }
        if let Some(from) = from {
            gaps.insert_range(from..=u32::MAX);
        }
        gaps
    }

    /// Whether the block that follows `span` in reading order is in the set.
    pub(crate) fn follows(&self, span: &RangeInclusive<u32>, direction: Direction) -> bool {
        let next = match direction {
            Direction::Forward => span.end().checked_add(1),
            Direction::Reverse => span.start().checked_sub(1),
        };
        next.is_some_and(|block| self.contains(block))
    }

    pub(crate) fn insert_range(&mut self, range: RangeInclusive<u32>) {
        if range.is_empty() {
            return;
        }
        let (mut first, mut last) = range.into_inner();
        #[expect(
            clippy::disallowed_methods,
            reason = "an unbounded lower bound, so BTreeMap::range cannot panic"
        )]
        // Bound: each pass removes one range that touches the new one.
        while let Some((&start, &end)) = self.0.range(..=last.saturating_add(1)).next_back()
            && end.saturating_add(1) >= first
        {
            let _ = self.0.remove(&start);
            first = first.min(start);
            last = last.max(end);
        }
        let _ = self.0.insert(first, last);
    }

    /// Takes out the first blocks in reading order, at most `count` and none past `span`.
    pub(crate) fn take(
        &mut self,
        count: usize,
        span: &RangeInclusive<u32>,
        direction: Direction,
    ) -> Self {
        let (low, high) = (*span.start(), *span.end());
        let mut taken = Self::default();
        let mut left = count;
        // Bound: each pass takes out a range, and leaves part of it only in the last one.
        while left > 0
            && let Some(at) = self.first(direction)
            && match direction {
                Direction::Forward => at <= high,
                Direction::Reverse => at >= low,
            }
            && let Some((start, end)) = match direction {
                Direction::Forward => self.0.pop_first(),
                Direction::Reverse => self.0.pop_last(),
            }
        {
            let more = u32::try_from(left - 1).unwrap_or(u32::MAX);
            let (first, last) = match direction {
                Direction::Forward => (start, end.min(high).min(start.saturating_add(more))),
                Direction::Reverse => (start.max(low).max(end.saturating_sub(more)), end),
            };
            if start < first {
                let _ = self.0.insert(start, first - 1);
            }
            if last < end {
                let _ = self.0.insert(last + 1, end);
            }
            left -= length(first, last);
            let _ = taken.0.insert(first, last);
            if (first, last) != (start, end) {
                break;
            }
        }
        taken
    }

    fn overlaps(&self, low: u32, high: u32) -> impl Iterator<Item = RangeInclusive<u32>> {
        #[expect(
            clippy::disallowed_methods,
            reason = "an unbounded lower bound, so BTreeMap::range cannot panic"
        )]
        self.0
            .range(..=high)
            .rev()
            .take_while(move |(_, last)| **last >= low)
            .map(move |(&first, &last)| first.max(low)..=last.min(high))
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

fn length(first: u32, last: u32) -> usize {
    usize::try_from(last - first).expect("a block count fits the address space") + 1
}

#[cfg(test)]
mod tests;
