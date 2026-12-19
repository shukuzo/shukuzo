use crate::boundary::remote::{Read, Trie};
use crate::boundary::scan::Batch;

#[test]
fn each_item_moves_one_rung_on_the_distinct_bytes_used() {
    let mut trie = Trie::default();
    let input = [7; 33];
    let mut next = input;
    next[32] += 1;
    assert_eq!(trie.miss(&input), 0);
    for size in [1, 2, 4, 8, 16, 32, 64, 64] {
        assert_eq!(trie.miss(&next), size * 1024);
        let mut row = next.to_vec();
        row.push(u8::try_from(trie.replies).unwrap());
        let rows = Batch(vec![(row.clone(), vec![1; row.len()])]);
        trie.keep(&next, &[], &next, (rows, false)).unwrap();
        let _ = trie.take(&input, &row, Read::Key);
    }
    assert_eq!(trie.miss(&[8; 33]), 0);
    for size in [64, 32, 16, 8, 4, 2, 1, 0, 0] {
        assert_eq!(trie.miss(&input), size * 1024);
        let mut row = next.to_vec();
        row.push(u8::try_from(trie.replies).unwrap());
        let rows = Batch(vec![(row.clone(), vec![1; row.len() + 1])]);
        trie.keep(&input, &[], &input, (rows, false)).unwrap();
        for _ in 0..2 {
            let _ = trie.take(&input, &row, Read::Key);
        }
    }
}

#[test]
fn overlapping_pages_keep_the_full_range_in_either_order() {
    for (first, last) in [(5, 8), (8, 5)] {
        let mut trie = Trie::default();
        for (start, end) in [(3, first), (1, last)] {
            let _ = trie.miss(&[start]);
            let rows = Batch(vec![(vec![end], vec![1])]);
            trie.keep(&[start], &[], &[start], (rows, false)).unwrap();
        }
        assert!(trie.coverage(&[7]).is_some());
        assert_eq!(trie.first(&[7]), Some(&vec![8]));
        assert!(trie.coverage(&[9]).is_none());
    }
}
