#[test]
fn index_gaps_end_at_the_configured_last_file_range() {
    let first = u32::MAX - 4;
    for (blocks_per_file, expected) in [
        (1, (first..=u32::MAX).map(|number| number..=number).collect::<Vec<_>>()),
        (3, vec![first..=first, first + 1..=u32::MAX - 1, u32::MAX..=u32::MAX]),
        (16, core::iter::once(first..=u32::MAX).collect()),
        (4096, core::iter::once(first..=u32::MAX).collect()),
    ] {
        let mut next = Some(first);
        let mut scheduled = Vec::new();
        while let Some(from) = next {
            let end = super::gap_end(from, u32::MAX, blocks_per_file);
            scheduled.push(from..=end);
            next = end.checked_add(1);
        }
        assert_eq!(scheduled, expected, "blocks per file {blocks_per_file}");
    }
}
