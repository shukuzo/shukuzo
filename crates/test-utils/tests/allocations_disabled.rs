#[test]
fn peak_requires_a_counting_allocator() {
    let (value, bytes) =
        shukuzo_test_utils::allocations::peak(|| core::hint::black_box(vec![1_u8; 64]));
    assert_eq!(bytes, None);
    assert_eq!(value.len(), 64);
}
