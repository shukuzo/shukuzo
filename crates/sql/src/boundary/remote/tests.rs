use crate::boundary::remote::Trie;
use crate::boundary::scan::Batch;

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
