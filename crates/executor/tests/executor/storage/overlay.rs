use sp_runtime_interface::pass_by::{AllocateAndReturnByCodec, PassFatPointerAndRead};

#[expect(
    unexpected_cfgs,
    unreachable_pub,
    reason = "the runtime_interface macro emits `cfg(substrate_runtime)` and `pub` items in the destination crate"
)]
#[sp_runtime_interface::runtime_interface]
pub(crate) trait Storage {
    fn get(
        &mut self,
        _key: PassFatPointerAndRead<&[u8]>,
    ) -> AllocateAndReturnByCodec<Option<Vec<u8>>> {
        None
    }

    fn set(&mut self, _key: PassFatPointerAndRead<&[u8]>, _value: PassFatPointerAndRead<&[u8]>) {}
}
