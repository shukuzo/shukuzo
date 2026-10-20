//! The warmed history captures' allocation counts, measured under the counting allocator.

use shukuzo_test_utils::allocations;

#[expect(
    dead_code,
    reason = "the generated history also exposes cache constants for the other benchmark subjects"
)]
#[path = "generated.rs"]
mod capture_history;

/// Whole warmed captures retain their selected header sources, agree before and after closing,
/// stay within their allocation limits and repeat their counts for each requested set size.
#[test]
fn history_capture_allocation_counts() {
    use parity_scale_codec::Encode as _;
    use shukuzo_core::merkle::{Entry, Key};
    use std::collections::BTreeSet;
    use std::io::Write as _;

    let (_directory, store, _) = capture_history::store(63);
    let head = store.finalized(None).unwrap().unwrap();
    let blocks = 31..=63;
    let mut expected = Vec::new();
    let mut exceeded = Vec::new();
    for (place, limits) in [
        ("open", [(160, 6_961), (184, 19_865), (541, 225_377)]),
        ("closed", [(122, 4_983), (134, 11_679), (333, 124_023)]),
    ] {
        assert_eq!(store.unclosed().unwrap().is_some(), place == "open");
        for (position, count) in [1_u32, 16, 256].into_iter().enumerate() {
            let requested: BTreeSet<_> = (0..count)
                .map(|index| {
                    let prefix = if index == 0 {
                        [7; 32]
                    } else {
                        let mut prefix = [145; 32];
                        prefix[..4].copy_from_slice(&index.to_be_bytes());
                        prefix
                    };
                    Entry::Main(Key::Prefix(prefix))
                })
                .collect();
            let inputs = [shukuzo_store::import::Requested {
                entries: Some(requested.clone()),
                blocks: blocks.clone(),
            }];
            let capture = || store.history(&head, &inputs, None).unwrap();
            for _ in 0..3 {
                drop(capture());
            }
            let mut sample = None;
            for _ in 0..4 {
                let process_before = allocations::process().unwrap();
                let thread_before = allocations::thread().unwrap();
                let captured = capture();
                let thread = allocations::thread().unwrap().since(thread_before);
                let process = allocations::process().unwrap().since(process_before);
                let (maximum_calls, maximum_bytes) = limits[position];
                if let Some(previous) = sample {
                    assert_eq!(
                        (thread.allocations, thread.bytes),
                        previous,
                        "{place}: {count} entries"
                    );
                } else {
                    if thread.allocations > maximum_calls || thread.bytes > maximum_bytes {
                        exceeded.push((place, count, thread));
                    }
                    writeln!(
                        std::io::stderr(),
                        "history capture {place} {count} entries: thread {thread:?}; process {process:?}"
                    )
                    .unwrap();
                    sample = Some((thread.allocations, thread.bytes));
                }
                let rows = captured.rows(&requested, blocks.clone(), None).unwrap();
                assert_ne!(rows.as_slice(), []);
                for shukuzo_store::availability::Row { available, at: _, absent: _ } in &rows {
                    assert!(requested.iter().all(|entry| available.contains(entry)));
                }
                if place == "open" && expected.len() == position {
                    expected.push(rows);
                } else {
                    assert_eq!(rows, expected[position]);
                }
                for (key, value) in [
                    (capture_history::key(0), 0_u32.encode()),
                    (capture_history::written(63).next().unwrap(), 63_u32.encode()),
                ] {
                    let entry = Entry::Main(Entry::of(&key).into_owned());
                    let (row, _) = captured.point_row(
                        &entry,
                        63,
                        &key,
                        shukuzo_store::availability::Provenance::Applied,
                        &mut shukuzo_core::memory::Charge::default(),
                    );
                    assert_eq!(
                        shukuzo_store::file::storage(row.unwrap().unwrap().payload())
                            .unwrap()
                            .unwrap()
                            .bytes,
                        value
                    );
                }
            }
        }
        store.close_all().unwrap();
        assert_eq!(store.finalized(None).unwrap().unwrap().hash(), head.hash());
    }
    assert!(exceeded.is_empty(), "history captures exceed their allocation limits: {exceeded:?}");
}
