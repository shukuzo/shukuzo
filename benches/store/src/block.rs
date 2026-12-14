//! A block's header, body and justification as the SDK client reads them from the store's
//! blockchain, at each place of the store `places` builds that holds a block: held, in the open
//! rows of the head's and the open range's segments, and in the block files of the newest and the
//! oldest closed range; the same block again and, in the head's segment and the newest closed
//! range, each of its blocks once. A justification is read at the first justified block of the
//! open range and of each closed range.

use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_core::H256;

use crate::places;

pub(crate) fn run() {
    let places = places::places();
    let store = &places.slice.store;
    for place in places.places.iter().filter(|place| place.name != "at the first kept block") {
        shukuzo_test_utils::bench::bench(
            &format!("header of a block {}", place.name),
            20_000,
            || store.header(place.hash).unwrap(),
        );
        shukuzo_test_utils::bench::bench(&format!("body of a block {}", place.name), 2_000, || {
            store.body(place.hash).unwrap()
        });
    }
    let hashes: Vec<(u32, H256, bool)> = places
        .deep
        .blocks
        .iter()
        .map(|block| {
            let header = &block.header;
            (header.number, header.hash(), block.justification.is_some())
        })
        .collect();
    let blocks = |range: core::ops::RangeInclusive<u32>| {
        hashes.iter().filter(move |(number, _, _)| range.contains(number)).copied()
    };
    for (name, range) in [
        ("in the head's segment", 8_870_688..=8_870_699),
        ("in the newest closed range", 8_870_592..=8_870_655),
    ] {
        let mut headers = blocks(range.clone()).map(|(_, hash, _)| hash).cycle();
        let calls = u32::try_from(blocks(range.clone()).count() - 1).unwrap();
        shukuzo_test_utils::bench::bench(&format!("header of each block {name}"), calls, || {
            store.header(headers.next().unwrap()).unwrap()
        });
        let mut bodies = blocks(range.clone()).map(|(_, hash, _)| hash).cycle();
        shukuzo_test_utils::bench::bench(&format!("body of each block {name}"), calls, || {
            store.body(bodies.next().unwrap()).unwrap()
        });
    }
    for (name, range) in [
        ("in the open range", 8_870_656..=8_870_687),
        ("in the newest closed range", 8_870_592..=8_870_655),
        ("in the oldest closed range", 8_870_576..=8_870_591),
    ] {
        let (_, justified, _) = blocks(range).find(|(_, _, justified)| *justified).unwrap();
        shukuzo_test_utils::bench::bench(
            &format!("justification of a block {name}"),
            20_000,
            || store.justifications(justified).unwrap().unwrap(),
        );
    }
}
