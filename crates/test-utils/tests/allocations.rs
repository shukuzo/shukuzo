use core::hint::black_box;
use shukuzo_test_utils::allocations::{Counting, peak, thread};
use std::alloc::System;

#[global_allocator]
static ALLOCATOR: Counting<System> = Counting(System);

#[test]
fn peak_counts_allocations_and_release_without_changing_counts() {
    let before = thread().unwrap();
    let (held, bytes) = peak(|| {
        let first = vec![0_u8; 64];
        let second = vec![1_u8; 128];
        let _ = black_box((&first, &second));
        drop(second);
        let replacement = vec![2_u8; 96];
        let _ = black_box((&first, &replacement));
        (first, replacement)
    });
    let calls = thread().unwrap().since(before);
    assert_eq!(bytes, Some(192));
    assert_eq!((calls.allocations, calls.frees, calls.bytes), (3, 1, 288));
    drop(held);
}

#[test]
fn peak_counts_growing_reallocation_overlap() {
    let (held, bytes) = peak(|| {
        let mut value = Vec::with_capacity(64);
        value.resize(64, 1_u8);
        let _ = black_box(&value);
        value.reserve_exact(64);
        assert_eq!(value.capacity(), 128);
        let next = vec![2_u8; 32];
        let _ = black_box((&value, &next));
        (value, next)
    });
    assert_eq!(bytes, Some(192));
    drop(held);
}

#[test]
fn peak_counts_shrinking_reallocation_overlap() {
    let (held, bytes) = peak(|| {
        let mut value = Vec::with_capacity(256);
        value.resize(64, 1_u8);
        let _ = black_box(&value);
        value.shrink_to_fit();
        assert_eq!(value.capacity(), 64);
        let next = vec![2_u8; 128];
        let _ = black_box((&value, &next));
        (value, next)
    });
    assert_eq!(bytes, Some(320));
    drop(held);
}

#[test]
fn nested_peaks_include_returned_allocations_and_restore_the_parent() {
    let (held, bytes) = peak(|| {
        let first = vec![1_u8; 64];
        let _ = black_box(&first);
        let (second, inner) = peak(|| black_box(vec![2_u8; 128]));
        assert_eq!(inner, Some(128));
        drop(second);
        let replacement = vec![3_u8; 96];
        let _ = black_box((&first, &replacement));
        (first, replacement)
    });
    assert_eq!(bytes, Some(192));
    drop(held);
}

#[test]
fn peak_accounts_for_inputs_released_inside_the_scope() {
    let first = black_box(vec![1_u8; 64]);
    let (held, bytes) = peak(|| {
        drop(first);
        black_box(vec![2_u8; 96])
    });
    assert_eq!(bytes, Some(32));
    drop(held);
}

#[test]
fn nested_peak_unwinding_restores_the_parent() {
    let (held, bytes) = peak(|| {
        let first = black_box(vec![1_u8; 1 << 20]);
        let unwound = std::panic::catch_unwind(|| {
            peak(|| {
                let second = black_box(vec![2_u8; 2 << 20]);
                let _ = black_box(&second);
                std::panic::resume_unwind(Box::new(()));
            })
        });
        let _ = unwound.unwrap_err();
        let (next, inner) = peak(|| black_box(vec![3_u8; 96]));
        assert_eq!(inner, Some(96));
        (first, next)
    });
    assert!(bytes.unwrap() >= 3 << 20);
    drop(held);
}
