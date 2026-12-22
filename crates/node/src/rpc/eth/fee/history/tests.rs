use crate::rpc::eth::fee::history::{BoundedPercentiles, Reward};

#[test]
fn weighted_percentiles_preserve_wide_gas_prefixes_at_the_boundary() {
    let midpoint = sp_core::U256::one() << 80;
    let total = midpoint << 1;
    let light = Reward { tip: sp_core::U256::one(), gas: midpoint - sp_core::U256::one() };
    let heavy = Reward { tip: sp_core::U256::from(2), gas: total };
    let rewards = [light, heavy];
    let first = sp_core::U256::one();
    let last = sp_core::U256::from(2);
    for (point, reward) in
        [(0.0, first), (f64::from_bits(1), first), (49.5, first), (50.0, last), (100.0, last)]
    {
        assert_eq!(crate::rpc::eth::fee::history::percentile(&rewards, point), reward);
    }

    let at_midpoint = Reward { tip: first, gas: midpoint };
    let rewards = [at_midpoint, Reward { tip: last, gas: total }];
    assert_eq!(crate::rpc::eth::fee::history::percentile(&rewards, 50.0), first);
}

#[test]
fn fee_history_rejects_over_100_reward_percentiles_during_deserialization() {
    let ok_list = (0..100).map(|index| index.to_string()).collect::<Vec<_>>().join(",");
    let ok_json = format!("[{ok_list}]");
    let BoundedPercentiles(parsed) = serde_json::from_str(&ok_json).unwrap();
    assert_eq!(parsed.len(), 100);

    let over_list = (0..101)
        .map(|index| format!("{:.1}", f64::from(index) * 0.5))
        .collect::<Vec<_>>()
        .join(",");
    let over_json = format!("[{over_list}]");
    assert!(serde_json::from_str::<BoundedPercentiles>(&over_json).is_err());

    let huge_list = vec!["1.0"; 50_000].join(",");
    let huge_json = format!("[{huge_list}]");
    let peak = shukuzo_test_utils::allocations::peak(1);
    assert!(serde_json::from_str::<BoundedPercentiles>(&huge_json).is_err());
    let allocated = peak.bytes();
    drop(peak);
    assert!(
        allocated < 32 << 10,
        "excess reward_percentiles allocated {allocated} bytes before rejecting"
    );
}
