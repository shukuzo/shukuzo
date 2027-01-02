//! The host interfaces the executor declares itself: `frame-benchmarking`'s
//! (`substrate/frame/benchmarking/src/utils.rs` at the pinned revision), which Finney's genesis-era
//! code imports and only its `Benchmark_*` runtime APIs call, with the SDK's methods and versions, so
//! the host functions take no FRAME crate.

use sp_runtime_interface::pass_by::{
    AllocateAndReturnByCodec, AllocateAndReturnPointer, PassFatPointerAndDecode,
    PassFatPointerAndRead,
};
use sp_storage::TrackedStorageKey;

/// Ends the runtime's call at a function that only the state of a benchmark has. The SDK's bodies
/// take the call's changes before they ask the state, which leaves nothing for the call to end with.
#[expect(
    clippy::panic,
    reason = "the unwind is the refusal: the host-function boundary makes it the call's trap"
)]
fn only_in_benchmarks(name: &str) -> ! {
    panic!("`{name}` is available only in a benchmark")
}

/// The length of `current_time`'s result: a `u128` in bytes.
const TIME_BYTES: usize = size_of::<u128>();

#[expect(
    clippy::disallowed_methods,
    reason = "the SDK's `current_time` body reads the host's wall clock; only `Benchmark_*` runtime APIs call it"
)]
#[expect(
    unreachable_pub,
    reason = "the macro emits `pub` functions in its generated module whatever the trait's visibility"
)]
#[expect(
    unexpected_cfgs,
    reason = "the macro emits `cfg(substrate_runtime)` into the crate it expands in, which the SDK sets only when it builds the wasm runtime"
)]
// plainstyle-allow(attribute-macro): the macro emits the `HostFunctions` impl, the ABI glue and the versioned `ext_benchmarking_*` symbols the wasm runtime links by name; written out by hand they would drift from the SDK's.
#[sp_runtime_interface::runtime_interface]
pub(crate) trait Benchmarking {
    /// The nanoseconds since the UNIX epoch, as u128 little-endian bytes.
    fn current_time() -> AllocateAndReturnPointer<[u8; TIME_BYTES], TIME_BYTES> {
        std::time::SystemTime::now()
            .duration_since(std::time::SystemTime::UNIX_EPOCH)
            .expect("Unix time doesn't go backwards; qed")
            .as_nanos()
            .to_le_bytes()
    }

    fn wipe_db(&mut self) {
        only_in_benchmarks("wipe_db")
    }

    fn commit_db(&mut self) {
        only_in_benchmarks("commit_db")
    }

    // plainstyle-allow(recursion-limit): the body calls the Externalities method of the same name, not this function.
    fn read_write_count(
        &self,
        // plainstyle-allow(wide-tuple): the runtime interface fixes this return type, which the wasm runtime decodes.
    ) -> AllocateAndReturnByCodec<(u32, u32, u32, u32)> {
        self.read_write_count()
    }

    // plainstyle-allow(recursion-limit): the body calls the Externalities method of the same name, not this function.
    fn reset_read_write_count(&mut self) {
        self.reset_read_write_count()
    }

    // plainstyle-allow(accessor-prefix): the name is the SDK's, which fixes the `ext_benchmarking_get_whitelist_version_1` symbol the wasm runtime links.
    fn get_whitelist(&self) -> AllocateAndReturnByCodec<Vec<TrackedStorageKey>> {
        sp_externalities::Externalities::get_whitelist(&**self)
    }

    // plainstyle-allow(accessor-prefix): the name is the SDK's, which fixes the `ext_benchmarking_set_whitelist_version_1` symbol the wasm runtime links.
    fn set_whitelist(&mut self, new: PassFatPointerAndDecode<Vec<TrackedStorageKey>>) {
        sp_externalities::Externalities::set_whitelist(&mut **self, new)
    }

    /// Adds `add` to the whitelist, summing its counts into an entry with its key.
    fn add_to_whitelist(&mut self, add: PassFatPointerAndDecode<TrackedStorageKey>) {
        let mut whitelist = self.get_whitelist();
        match whitelist.iter_mut().find(|entry| entry.key == add.key) {
            Some(item) => {
                item.reads += add.reads;
                item.writes += add.writes;
                item.whitelisted = item.whitelisted || add.whitelisted;
            }
            None => {
                whitelist.push(add);
            }
        }
        self.set_whitelist(whitelist);
    }

    fn remove_from_whitelist(&mut self, remove: PassFatPointerAndRead<Vec<u8>>) {
        let mut whitelist = self.get_whitelist();
        whitelist.retain(|entry| entry.key != remove);
        self.set_whitelist(whitelist);
    }

    // plainstyle-allow(accessor-prefix): the name is the SDK's, which fixes the `ext_benchmarking_get_read_and_written_keys_version_1` symbol the wasm runtime links.
    fn get_read_and_written_keys(
        &self,
        // plainstyle-allow(wide-tuple): the runtime interface fixes this return type, which the wasm runtime decodes.
    ) -> AllocateAndReturnByCodec<Vec<(Vec<u8>, u32, u32, bool)>> {
        sp_externalities::Externalities::get_read_and_written_keys(&**self)
    }

    // plainstyle-allow(recursion-limit): the body calls the Externalities method of the same name, not this function.
    fn proof_size(&self) -> AllocateAndReturnByCodec<Option<u32>> {
        self.proof_size()
    }
}
