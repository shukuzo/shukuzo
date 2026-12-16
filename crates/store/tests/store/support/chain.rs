use sc_consensus_grandpa::AuthoritySetHardFork;
use shukuzo_store::chain::Request;
use shukuzo_test_support::spec;

pub(crate) fn chain(hard_forks: &[AuthoritySetHardFork<shukuzo_core::block::Block>]) -> Request {
    Request::try_new(
        &spec::small(hard_forks),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .expect("the small chain opens")
    .0
}
