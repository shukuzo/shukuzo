use super::{Reward, percentile};
use sp_core::U256;

#[test]
fn weighted_percentiles_preserve_wide_gas_prefixes_at_the_boundary() {
    let midpoint = U256::one() << 80;
    let total = midpoint << 1;
    let light = Reward { tip: U256::one(), gas: midpoint - U256::one() };
    let heavy = Reward { tip: U256::from(2), gas: total };
    let rewards = [light, heavy];
    let first = U256::one();
    let last = U256::from(2);
    for (point, reward) in
        [(0.0, first), (f64::from_bits(1), first), (49.5, first), (50.0, last), (100.0, last)]
    {
        assert_eq!(percentile(&rewards, point), reward);
    }

    let at_midpoint = Reward { tip: first, gas: midpoint };
    let rewards = [at_midpoint, Reward { tip: last, gas: total }];
    assert_eq!(percentile(&rewards, 50.0), first);
}
