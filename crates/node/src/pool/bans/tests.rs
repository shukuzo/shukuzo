use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use sc_transaction_pool::Options;
use shukuzo_core::memory::Budget;
use shukuzo_test_utils::allocations;

use crate::pool::bans::Bans;
use crate::pool::tests::sdk;

fn now() -> Instant {
    #[expect(clippy::disallowed_methods, reason = "supply the ban record's monotonic time")]
    Instant::now()
}

fn new(count: usize, duration: Duration) -> (Bans, Arc<Budget>) {
    let budget = Arc::new(Budget::try_new(4 << 20).unwrap());
    (
        Bans::try_new(
            count,
            duration,
            Arc::clone(&budget),
            shukuzo_store::SeedableRandomState::fixed(),
        )
        .unwrap(),
        budget,
    )
}

#[test]
fn configured_ban_duration_and_explicit_cleanup_match_sdk() {
    let duration = Duration::from_secs(7);
    let (mut bans, _) = new(16, duration);
    let options = Options { ban_time: duration, ..Options::default() };
    let (pool, at) = sdk::new(&[], options);
    let live = sp_core::H256::repeat_byte(1);
    let expired = sp_core::H256::repeat_byte(2);
    let current = now();
    let past = current - duration - Duration::from_secs(1);
    bans.ban(current, &[live]).unwrap();
    bans.ban(past, &[expired]).unwrap();
    pool.validated_pool().ban(&current, [live]);
    pool.validated_pool().ban(&past, [expired]);
    for hash in [live, expired] {
        assert!(bans.contains(&hash));
        assert!(pool.validated_pool().is_banned(&hash));
    }
    bans.clear_timeouts(current);
    pool.validated_pool().clear_stale(&at);
    assert!(bans.contains(&live));
    assert!(!bans.contains(&expired));
    for hash in [live, expired] {
        assert_eq!(bans.contains(&hash), pool.validated_pool().is_banned(&hash));
    }
}

#[test]
fn expiry_is_inclusive_and_repeated_bans_refresh_without_growing_records() {
    let duration = Duration::from_secs(7);
    let (mut bans, _) = new(16, duration);
    let hash = sp_core::H256::repeat_byte(1);
    let start = now();
    bans.ban(start, &[hash]).unwrap();
    let bytes = bans.charge.bytes();
    let capacity = bans.since.capacity();
    let before = allocations::thread().unwrap();
    bans.ban(start + Duration::from_secs(1), &[hash; 1024]).unwrap();
    let allocated = allocations::thread().unwrap().since(before);
    assert_eq!(allocated.allocations, 0);
    assert_eq!(bans.since.len(), 1);
    assert_eq!(bans.since.capacity(), capacity);
    assert_eq!(bans.charge.bytes(), bytes);
    bans.clear_timeouts(start + duration);
    assert!(bans.contains(&hash));
    bans.clear_timeouts(start + duration + Duration::from_secs(1));
    assert!(bans.contains(&hash));
    bans.clear_timeouts(start + duration + Duration::from_secs(1) + Duration::from_nanos(1));
    assert!(!bans.contains(&hash));
    let (mut zero, _) = new(16, Duration::ZERO);
    zero.ban(start, &[hash]).unwrap();
    zero.clear_timeouts(start);
    assert!(zero.contains(&hash));
    zero.clear_timeouts(start + Duration::from_nanos(1));
    assert!(!zero.contains(&hash));
    let (mut long, _) = new(16, Duration::from_secs(u64::MAX));
    long.ban(start, &[hash]).unwrap();
    long.clear_timeouts(start + Duration::from_secs(1));
    assert!(long.contains(&hash));
}

#[test]
fn configured_count_keeps_sdk_pruning_counts_and_charges_table_growth_overlap() {
    let time = now();
    for count in [16, 64, 256] {
        let duration = Duration::from_secs(7);
        let (mut bans, budget) = new(count, duration);
        let mut options = Options::default();
        options.ready.count = count;
        options.future.count = 0;
        let (pool, _) = sdk::new(&[], options);
        for id in 0..=4 * count {
            let hash = sp_core::H256::from_low_u64_be(id as u64);
            let old_count = bans.since.len();
            let old_capacity = bans.since.capacity();
            let old_charge = bans.charge.bytes();
            let remaining = budget.remaining();
            let before = allocations::thread().unwrap();
            bans.ban(time, &[hash]).unwrap();
            let allocated = allocations::thread().unwrap().since(before);
            assert!(allocated.bytes as usize <= bans.charge.bytes());
            assert!(old_charge <= bans.charge.bytes());
            assert_eq!(remaining + old_charge, budget.remaining() + bans.charge.bytes());
            if old_capacity == bans.since.capacity() {
                assert_eq!(allocated.allocations, 0);
                assert_eq!(old_charge, bans.charge.bytes());
            }
            pool.validated_pool().ban(&time, [hash]);
            let sdk_count = (0..=id)
                .filter(|id| {
                    pool.validated_pool().is_banned(&sp_core::H256::from_low_u64_be(*id as u64))
                })
                .count();
            assert_eq!(bans.since.len(), sdk_count);
            if id < 2 * count {
                assert_eq!(bans.since.len(), id + 1);
                assert!(bans.contains(&hash));
            } else {
                assert_eq!(
                    bans.since.len(),
                    if old_count == 2 * count { count } else { old_count + 1 }
                );
                assert!(
                    bans.since
                        .keys()
                        .all(|hash| *hash <= sp_core::H256::from_low_u64_be(id as u64))
                );
            }
        }
        bans.clear_timeouts(time + duration + Duration::from_nanos(1));
        assert!(bans.since.is_empty());
        drop(bans);
        assert_eq!(budget.remaining(), budget.limit());
    }
}
