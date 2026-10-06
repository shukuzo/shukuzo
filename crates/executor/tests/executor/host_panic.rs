//! A host read against a missing trie root traps and leaves the same runtime usable.

use std::borrow::Cow;

use parity_scale_codec::Encode as _;
use sc_executor::error::Error;
use sp_core::H256;
use sp_core::storage::StateVersion;
use sp_core::traits::{CallContext, CodeExecutor, WrappedRuntimeCode};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, Ext, OverlayedChanges, TrieBackendBuilder, new_in_mem};

use crate::wasm::{HEAP_BASE, MEMORY, code, runtime};

#[track_caller]
pub(crate) fn check<E: CodeExecutor<Error = Error>>(executor: &E) -> String {
    let wasm = runtime(&[
        r#"(import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))"#,
        r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))"#,
        MEMORY,
        HEAP_BASE,
        r#"(data (i32.const 0) "abcdefstaged")
        (func (export "run") (param i32 i32) (result i64)
            (call $get (i64.const 0x600000000)))
        (func (export "stage_then_read") (param i32 i32) (result i64)
            (call $set (i64.const 0x600000006) (i64.const 0x600000000))
            (i32.store8 (i32.const 0) (i32.const 0))
            (call $get (i64.const 0x600000000)))"#,
    ]);
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
    let code = code(&fetcher, Some(0));

    let mut healthy = new_in_mem::<BlakeTwo256>();
    let value = b"value".to_vec();
    healthy.insert([(None, vec![(b"abcdef".to_vec(), Some(value.clone()))])], StateVersion::V1);
    let root = *healthy.root();
    let missing = TrieBackendBuilder::new(healthy.backend_storage(), H256::repeat_byte(1)).build();
    let refusal = {
        let mut overlay = OverlayedChanges::default();
        let mut ext = Ext::new(&mut overlay, &missing, None);
        let result = {
            // The SDK's corrupt-read assertion forces the hook to abort. The fixture isolates the
            // compiler's panic strategy; the store tests exercise root refusal under the stock hook.
            let _guard = sp_panic_handler::AbortGuard::never_abort();
            executor.call(&mut ext, &code, "stage_then_read", &[], CallContext::Onchain).0
        };
        assert_eq!(overlay.storage(b"staged"), Some(Some(b"abcdef".as_slice())));
        result.expect_err("the storage root has no trie node")
    };

    let Error::AbortedDueToTrap(trap) = &refusal else {
        panic!("expected the SDK host-panic trap, got {refusal:?}");
    };
    assert!(trap.message.starts_with("host code panicked while being called by the runtime: "));
    assert!(trap.message.contains("Externalities not allowed to fail within runtime"));
    assert!(trap.backtrace.is_some());
    assert!(sp_externalities::with_externalities(|_| ()).is_none());
    assert_eq!(*healthy.root(), root);
    assert_eq!(healthy.storage(b"staged").expect("read committed storage"), None);

    let mut overlay = OverlayedChanges::default();
    let mut ext = Ext::new(&mut overlay, &healthy, None);
    let answer = executor.call(&mut ext, &code, "run", &[], CallContext::Onchain).0;
    assert_eq!(answer.expect("same runtime after the failed call"), Some(value).encode());
    format!("{refusal:?}")
}
