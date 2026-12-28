//! Calls on many threads: the instance bound waits instead of failing, a runtime is prepared once,
//! and a preparation holds up no other runtime. Gates release their peers on failure; deadlines
//! only fail stalled calls and never establish an interleaving.

use core::num::NonZeroU32;
use core::sync::atomic::{AtomicU32, Ordering};
use std::borrow::Cow;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sp_core::offchain::{DbExternalities, OffchainDbExt, StorageKind};
use sp_core::traits::{CallContext, CodeExecutor, ReadRuntimeVersionExt, WrappedRuntimeCode};
use sp_state_machine::BasicExternalities;

use crate::wasm;

const TWO: NonZeroU32 = NonZeroU32::new(2).expect("two is not zero");
const ONE: NonZeroU32 = NonZeroU32::new(1).expect("one is not zero");

const HOOK_IMPORT: &str = r#"(import "env" "ext_offchain_local_storage_get_version_1" (func $hook (param i32 i64) (result i64)))"#;

/// Test hook routed through `sp_io::offchain::local_storage_get`, reacting to `pair` and `wait`
/// keys.
#[derive(Clone, Copy)]
enum Hook {
    Pair { gate: &'static Gate, inside: &'static AtomicU32, most: &'static AtomicU32 },
    Wait(&'static Gate),
}

impl DbExternalities for Hook {
    fn local_storage_set(&mut self, _kind: StorageKind, _key: &[u8], _value: &[u8]) {}

    fn local_storage_clear(&mut self, _kind: StorageKind, _key: &[u8]) {}

    fn local_storage_compare_and_set(
        &mut self,
        _kind: StorageKind,
        _key: &[u8],
        _old_value: Option<&[u8]>,
        _new_value: &[u8],
    ) -> bool {
        false
    }

    fn local_storage_get(&mut self, _kind: StorageKind, key: &[u8]) -> Option<Vec<u8>> {
        match (*self, key) {
            (Self::Pair { gate, inside, most }, b"pair") => {
                let active = inside.fetch_add(1, Ordering::SeqCst) + 1;
                let _ = most.fetch_max(active, Ordering::SeqCst);
                gate.wait().expect("paired calls entered");
                let _ = inside.fetch_sub(1, Ordering::SeqCst);
            }
            (Self::Wait(gate), b"wait") => {
                gate.wait().expect("both readers entered");
            }
            (_, other) => panic!("no hook for key {other:?}"),
        }
        None
    }
}

fn bounded() -> shukuzo_executor::Executor {
    shukuzo_executor::Executor::try_new(crate::HEAP_PAGES, TWO, ONE, None).expect("executor")
}

static INSIDE: AtomicU32 = AtomicU32::new(0);
static MOST_INSIDE: AtomicU32 = AtomicU32::new(0);
static PAIR: Gate = Gate::new(2);

const PAIR_DATA: &str = r#"(data (i32.const 0) "pair")"#;
const PAIR_CALL: &str = r#"(func (export "pair") (param i32 i32) (result i64)
    (drop (call $hook (i32.const 0) (i64.const 0x400000000)))
    (i64.const 0))"#;

#[test]
fn calls_beyond_the_instances_wait_and_all_complete() {
    let _pair = Owner(&PAIR);
    let executor = bounded();
    let wasm = wasm::runtime(&[HOOK_IMPORT, wasm::MEMORY, wasm::HEAP_BASE, PAIR_DATA, PAIR_CALL]);
    // All six call at once, so four find both instances taken.
    let start = Arc::new(Gate::new(6));
    let _start = Owner(&start);
    let hook = Hook::Pair { gate: &PAIR, inside: &INSIDE, most: &MOST_INSIDE };
    let calls: Vec<_> = (0..6)
        .map(|_| {
            let start = Arc::clone(&start);
            let executor = executor.clone();
            let wasm = wasm.clone();
            spawn(&PAIR, move || {
                start.wait().expect("all callers started");
                let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
                let mut ext = BasicExternalities::default();
                ext.register_extension(OffchainDbExt::new(hook));
                executor
                    .call(&mut ext, &wasm::code(&fetcher, None), "pair", &[], CallContext::Onchain)
                    .0
                    .map_err(Box::new)
            })
        })
        .collect();
    for call in calls {
        assert_eq!(completed(call).expect("paired call"), Vec::<u8>::new());
    }
    assert_eq!(MOST_INSIDE.load(Ordering::SeqCst), 2);
}

/// A call that can be stopped takes none of the instances that decide blocks.
#[test]
fn a_stopped_call_ends_beside_the_calls_of_other_threads() {
    let wasm = wasm::runtime(&[
        wasm::MEMORY,
        wasm::HEAP_BASE,
        r#"(func (export "spin") (param i32 i32) (result i64)
            (loop $more (drop (i32.load (i32.const 8))) (br $more)) (i64.const 0))"#,
        &crate::crafted::answering(b"answer"),
    ]);
    let executor =
        shukuzo_executor::Executor::try_new(crate::HEAP_PAGES, ONE, ONE, Some(&crate::cache()))
            .expect("executor");
    let call = |method, context| {
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
        let mut ext = BasicExternalities::default();
        executor
            .call(&mut ext, &wasm::code(&fetcher, None), method, &[], context)
            .0
            .map_err(Box::new)
    };
    let stop = Arc::new(shukuzo_wasm_memory::Stop::of_calls());
    std::thread::scope(|scope| {
        let spinning = scope.spawn(|| {
            shukuzo_executor::stopped_by(Arc::clone(&stop), || {
                assert_eq!(call("Core_version", CallContext::Offchain).unwrap(), b"answer");
                call("spin", CallContext::Offchain).unwrap_err()
            })
        });
        while stop.began().is_none() && !spinning.is_finished() {
            std::thread::yield_now();
        }
        assert_eq!(call("Core_version", CallContext::Onchain).unwrap(), b"answer");
        stop.stop();
        let error = spinning.join().unwrap().to_string();
        assert!(error.contains("the call was stopped"), "{error}");
    });
    // An already-stopped handle returns immediately without instantiating the guest.
    let error = shukuzo_executor::stopped_by(Arc::clone(&stop), || {
        call("Core_version", CallContext::Offchain).unwrap_err()
    });
    assert!(error.to_string().contains("the call was stopped"), "{error}");
    assert!(
        matches!(
            *error,
            sc_executor::error::Error::AbortedDueToTrap(ref trapped) if trapped.backtrace.is_none()
        ),
        "{error:?}"
    );
}

#[test]
fn stopped_worker_preserves_unpreparable_and_respects_configured_heap_pages() {
    let missing = wasm::runtime(&[
        r#"(import "env" "ext_unknown_host_version_1" (func $missing))"#,
        wasm::MEMORY,
        wasm::HEAP_BASE,
        r#"(func (export "run") (param i32 i32) (result i64) (call $missing) (i64.const 0))"#,
    ]);
    let executor =
        shukuzo_executor::Executor::try_new(8, ONE, ONE, Some(&crate::cache())).expect("executor");
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&missing));
    let mut ext = BasicExternalities::default();
    let stop = Arc::new(shukuzo_wasm_memory::Stop::of_calls());
    let failure = shukuzo_executor::stopped_by(Arc::clone(&stop), || {
        executor
            .execute_call(&mut ext, &wasm::code(&fetcher, None), "run", &[], CallContext::Offchain)
            .unwrap_err()
    });
    assert!(
        matches!(
            failure,
            shukuzo_executor::Failure::Unpreparable(ref code)
                if code.imports() == ["env:ext_unknown_host_version_1"]
        ),
        "{failure:?}"
    );

    // Configured heap_pages bounds total linear memory plus host allocations (initial + heap_pages).
    let storing = wasm::runtime(&[
        r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))"#,
        r#"(memory (export "memory") 2)"#,
        wasm::HEAP_BASE,
        r#"(func (export "store") (param $input i32) (param i32) (result i64)
            (local $key i32)
            (local.set $key (i32.load8_u (local.get $input)))
            (loop $more
                (i32.store (i32.const 0) (local.get $key))
                (call $set (i64.const 0x400000000) (i64.const 0x1000000000000))
                (br_if $more (local.tee $key (i32.sub (local.get $key) (i32.const 1)))))
            (i64.const 0))"#,
    ]);
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(&storing));
    let code = wasm::code(&fetcher, None);
    // 8 extra pages = 512 KiB; 16 * 64 KiB = 1 MiB must be refused.
    let mut ext = BasicExternalities::default();
    let failure =
        shukuzo_executor::stopped_by(Arc::new(shukuzo_wasm_memory::Stop::of_calls()), || {
            executor
                .execute_call(&mut ext, &code, "store", &[16], CallContext::Offchain)
                .unwrap_err()
        });
    assert!(failure.to_string().contains("memory grant refused"), "{failure}");
    // A second call uses the cached linked worker form and completes cleanly within budget.
    let mut ext = BasicExternalities::default();
    let answer =
        shukuzo_executor::stopped_by(Arc::new(shukuzo_wasm_memory::Stop::of_calls()), || {
            executor.execute_call(&mut ext, &code, "store", &[2], CallContext::Offchain).unwrap()
        });
    assert_eq!(answer, Vec::<u8>::new());
}

static READS: Gate = Gate::new(2);

/// Every instance is held by a call that reads, through `sp_io::misc::runtime_version`, the version
/// of a runtime that embeds none; each read prepares that runtime apart from the shared instances,
/// so all complete, with the SDK executor's answers.
#[test]
fn version_reads_inside_every_instance_complete() {
    let _meeting = Owner(&READS);
    let reading = wasm::runtime(&[
        HOOK_IMPORT,
        r#"(import "env" "ext_misc_runtime_version_version_1" (func $version (param i64) (result i64)))"#,
        wasm::MEMORY,
        wasm::HEAP_BASE,
        r#"(data (i32.const 0) "wait")"#,
        r#"(func (export "read") (param $ptr i32) (param $len i32) (result i64)
            (drop (call $hook (i32.const 0) (i64.const 0x400000000)))
            (call $version
                (i64.or
                    (i64.extend_i32_u (local.get $ptr))
                    (i64.shl (i64.extend_i32_u (local.get $len)) (i64.const 32)))))"#,
    ]);
    let answered = wasm::version(4).encode();
    let unversioned =
        wasm::legacy(&[wasm::MEMORY, wasm::HEAP_BASE, &crate::crafted::answering(&answered)]);
    let expected = Some(answered).encode();
    let ours = bounded();
    let sdk = crate::sdk();
    let ours = read_in_every_instance(&ours, &reading, &unversioned);
    assert_eq!(ours, [expected.clone(), expected]);
    assert_eq!(read_in_every_instance(&sdk, &reading, &unversioned), ours);
}

/// Two calls of `read` in `wasm` with `data`, which meet inside their instances before reading.
fn read_in_every_instance<E: CodeExecutor<Error = sc_executor::error::Error>>(
    executor: &E,
    wasm: &[u8],
    data: &[u8],
) -> Vec<Vec<u8>> {
    let calls: Vec<_> = (0..2)
        .map(|_| {
            let executor = executor.clone();
            let wasm = wasm.to_vec();
            let data = data.to_vec();
            spawn(&READS, move || {
                let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
                let mut ext = BasicExternalities::default();
                ext.register_extension(ReadRuntimeVersionExt::new(executor.clone()));
                ext.register_extension(OffchainDbExt::new(Hook::Wait(&READS)));
                executor
                    .call(
                        &mut ext,
                        &wasm::code(&fetcher, None),
                        "read",
                        &data,
                        CallContext::Onchain,
                    )
                    .0
                    .map_err(Box::new)
            })
        })
        .collect();
    calls.into_iter().map(|call| completed(call).expect("read")).collect()
}

const DEADLINE: core::time::Duration = core::time::Duration::from_secs(10);

struct Meeting {
    arrived: usize,
    round: usize,
    cancelled: bool,
}

struct Gate {
    count: usize,
    meeting: parking_lot::Mutex<Meeting>,
    changed: parking_lot::Condvar,
}

impl Gate {
    const fn new(count: usize) -> Self {
        Self {
            count,
            meeting: parking_lot::Mutex::new(Meeting { arrived: 0, round: 0, cancelled: false }),
            changed: parking_lot::Condvar::new(),
        }
    }

    #[expect(clippy::disallowed_methods, reason = "the deadline only fails a stalled test")]
    fn wait(&self) -> Result<(), &'static str> {
        let deadline = std::time::Instant::now() + DEADLINE;
        let mut meeting = self.meeting.lock();
        if meeting.cancelled {
            return Err("executor worker failed");
        }
        let round = meeting.round;
        meeting.arrived += 1;
        if meeting.arrived == self.count {
            meeting.arrived = 0;
            meeting.round += 1;
            let _ = self.changed.notify_all();
            return Ok(());
        }
        while meeting.round == round && !meeting.cancelled {
            if self.changed.wait_until(&mut meeting, deadline).timed_out() {
                return Err("executor gate deadline expired");
            }
        }
        if meeting.round != round { Ok(()) } else { Err("executor worker failed") }
    }

    fn cancel(&self) {
        self.meeting.lock().cancelled = true;
        let _ = self.changed.notify_all();
    }
}

struct Owner<'a>(&'a Gate);

impl Drop for Owner<'_> {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

type Answer<T> = std::thread::Result<Result<T, Box<sc_executor::error::Error>>>;

#[expect(
    clippy::disallowed_methods,
    reason = "completion deadlines must fail even when an executor worker stays blocked"
)]
fn spawn<T: Send + 'static>(
    gate: &'static Gate,
    call: impl FnOnce() -> Result<T, Box<sc_executor::error::Error>> + Send + 'static,
) -> std::sync::mpsc::Receiver<Answer<T>> {
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    let _worker = std::thread::spawn(move || {
        let answer = std::panic::catch_unwind(core::panic::AssertUnwindSafe(call));
        if !matches!(&answer, Ok(Ok(_))) {
            gate.cancel();
        }
        let _sent = send.send(answer);
    });
    receive
}

fn completed<T>(
    receive: std::sync::mpsc::Receiver<Answer<T>>,
) -> Result<T, Box<sc_executor::error::Error>> {
    match receive.recv_timeout(DEADLINE).expect("executor worker completed") {
        Ok(answer) => answer,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}
