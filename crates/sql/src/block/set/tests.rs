use std::collections::BTreeSet;
use std::sync::Arc;

use parity_scale_codec::{Decode as _, Encode as _};
use shukuzo_core::memory::Budget;
use shukuzo_store::import::Direction;

use crate::block::set::BlockSet;

const LAST: u32 = u32::MAX;

/// The sets over eight numbers at each end of the domain, as bits and as a set.
fn sets() -> impl Iterator<Item = (BTreeSet<u32>, BlockSet)> {
    [0, LAST - 7].into_iter().flat_map(|base| {
        (0..256_u32).map(move |bits| {
            let numbers: BTreeSet<_> =
                (0..8).filter(|bit| bits >> bit & 1 == 1).map(|bit| base + bit).collect();
            // Descending single blocks, each found again: the order and repetition do not matter.
            let set = numbers.iter().rev().chain(&numbers).map(|&block| block..=block).collect();
            (numbers, set)
        })
    })
}

fn blocks(set: &BlockSet) -> BTreeSet<u32> {
    let ranges: Vec<_> = set.ranges().collect();
    assert!(ranges.iter().all(|range| !range.is_empty()));
    assert!(ranges.windows(2).all(|pair| pair[1].start() - pair[0].end() > 1), "{ranges:?}");
    ranges.into_iter().flatten().collect()
}

#[test]
fn a_set_holds_its_blocks_in_ranges_that_never_touch() {
    for (numbers, set) in sets() {
        assert_eq!(blocks(&set), numbers);
        assert_eq!(set.count(), numbers.len());
        assert_eq!(set.is_empty(), numbers.is_empty());
        assert_eq!(set.first(Direction::Forward), numbers.first().copied());
        assert_eq!(set.first(Direction::Reverse), numbers.last().copied());
        let inverse = set.complement();
        assert_eq!(inverse.complement(), set);
        assert!(inverse.intersect(&set).is_empty());
        assert_eq!(
            inverse.ranges().chain(set.ranges()).collect::<BlockSet>(),
            BlockSet::from(0..=LAST)
        );
        assert_eq!(BlockSet::decode(&mut set.encode().as_slice()).unwrap(), set);
    }
    let shuffled = [(5, 9), (0, 3), (9, 2), (4, 6)].to_vec().encode();
    assert_eq!(BlockSet::decode(&mut shuffled.as_slice()).unwrap(), BlockSet::from(0..=9));
}

#[test]
fn gathered_ranges_take_the_memory_of_their_set() {
    let budget = Arc::new(Budget::try_new(4 * 64 * size_of::<(u32, u32)>()).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let mut ranges = Vec::new();
    // 64 ranges that do not touch, each run of eight of them given a hundred times.
    for start in (0..100).flat_map(|_| (0..64_u32).step_by(8)) {
        let more: Vec<_> = (start..start + 8).map(|at| 4 * at..=4 * at + 1).collect();
        BlockSet::gather(&mut ranges, &more, &mut charge).unwrap();
        assert_eq!(charge.bytes(), ranges.capacity() * size_of::<(u32, u32)>());
    }
    let expected = (0..64).map(|at| 4 * at..=4 * at + 1).collect();
    assert_eq!(BlockSet::joined(ranges), expected);
}

#[test]
fn blocks_common_to_two_sets() {
    for (left, set) in sets() {
        for (right, other) in sets().step_by(7) {
            assert_eq!(
                blocks(&set.intersect(&other)),
                left.intersection(&right).copied().collect()
            );
        }
        for span in [0..=LAST, 2..=5, LAST - 5..=LAST - 5, core::ops::RangeInclusive::new(5, 2)] {
            let expected = left.iter().copied().filter(|block| span.contains(block)).collect();
            assert_eq!(blocks(&set.within(&span)), expected);
        }
    }
}

#[test]
fn blocks_are_taken_in_reading_order() {
    for (numbers, set) in sets() {
        for (count, last) in [(0, 4), (1, 7), (3, 4), (3, LAST - 3), (usize::MAX, 5), (8, LAST - 2)]
        {
            for direction in [Direction::Forward, Direction::Reverse] {
                let expected: BTreeSet<_> = match direction {
                    Direction::Forward => {
                        numbers.iter().copied().take_while(|at| *at <= last).take(count).collect()
                    }
                    Direction::Reverse => numbers
                        .iter()
                        .copied()
                        .rev()
                        .take_while(|at| *at >= last)
                        .take(count)
                        .collect(),
                };
                let mut rest = set.clone();
                assert_eq!(blocks(&rest.take(count, &(last..=last), direction)), expected);
                assert_eq!(blocks(&rest), numbers.difference(&expected).copied().collect());
                assert!(
                    set.numbers(direction).take(expected.len()).all(|at| expected.contains(&at))
                );
                let next = match direction {
                    Direction::Forward => last.checked_add(1),
                    Direction::Reverse => last.checked_sub(1),
                };
                let follows = next.is_some_and(|block| numbers.contains(&block));
                assert_eq!(set.follows(&(last..=last), direction), follows);
            }
        }
    }
}
