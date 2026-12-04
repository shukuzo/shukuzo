//! Calls on many threads: the instance bound waits instead of failing, a runtime is prepared once,
//! and a preparation holds up no other runtime. Gates release their peers on failure; deadlines
//! only fail stalled calls and never establish an interleaving.

use core::num::NonZeroU32;
use core::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use parity_scale_codec::Encode as _;
use sc_executor::RuntimeVersionOf;
use sp_core::traits::{CallContext, CodeExecutor, ReadRuntimeVersionExt, WrappedRuntimeCode};
use sp_state_machine::BasicExternalities;
use sp_wasm_interface::{
    Function, FunctionContext, HostFunctionRegistry, HostFunctions, Signature, Value,
};
use std::borrow::Cow;
use std::sync::Arc;

use crate::crafted::answering;
use crate::wasm::{HEAP_BASE, MEMORY, code, legacy, runtime, version};

const TWO: NonZeroU32 = NonZeroU32::new(2).expect("two is not zero");
const ONE: NonZeroU32 = NonZeroU32::new(1).expect("one is not zero");

struct VoidFunction {
    name: &'static str,
    call: fn(),
}

impl Function for VoidFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> Signature {
        Signature::new_with_args(&[][..])
    }

    fn execute(
        &self,
        _context: &mut dyn FunctionContext,
        _args: &mut dyn Iterator<Item = Value>,
    ) -> sp_wasm_interface::Result<Option<Value>> {
        (self.call)();
        Ok(None)
    }
}

/// `pair`: two calls meet inside their instances before either returns.
struct Pairs;

static INSIDE: AtomicU32 = AtomicU32::new(0);
static MOST_INSIDE: AtomicU32 = AtomicU32::new(0);
static PAIR: Gate = Gate::new(2);

fn call_pair() {
    let inside = INSIDE.fetch_add(1, Ordering::SeqCst) + 1;
    let _ = MOST_INSIDE.fetch_max(inside, Ordering::SeqCst);
    PAIR.wait().expect("paired calls entered");
    let _ = INSIDE.fetch_sub(1, Ordering::SeqCst);
}

static PAIR_FN: VoidFunction = VoidFunction { name: "pair", call: call_pair };

impl HostFunctions for Pairs {
    fn host_functions() -> Vec<&'static dyn Function> {
        vec![&PAIR_FN]
    }

    fn register_static<T: HostFunctionRegistry>(registry: &mut T) -> Result<(), T::Error> {
        registry.register_static("pair", |_: sp_wasm_interface::wasmtime::Caller<'_, T::State>| {
            call_pair();
        })
    }
}

const PAIRED: &str = r#"(import "env" "pair" (func $pair))"#;
const PAIR_CALL: &str =
    r#"(func (export "pair") (param i32 i32) (result i64) (call $pair) (i64.const 0))"#;

#[test]
fn calls_beyond_the_instances_wait_and_all_complete() {
    let _pair = Owner(&PAIR);
    let executor = crate::ours_with::<Pairs>(crate::HEAP_PAGES, TWO, ONE);
    let wasm = runtime(&[PAIRED, MEMORY, HEAP_BASE, PAIR_CALL]);
    // All six call at once, so four find both instances taken.
    let start = Arc::new(Gate::new(6));
    let _start = Owner(&start);
    let calls: Vec<_> = (0..6)
        .map(|_| {
            let start = Arc::clone(&start);
            let executor = executor.clone();
            let wasm = wasm.clone();
            spawn(&PAIR, move || {
                start.wait().expect("all callers started");
                let fetcher = WrappedRuntimeCode(Cow::Borrowed(&wasm));
                executor
                    .call(
                        &mut BasicExternalities::default(),
                        &code(&fetcher, None),
                        "pair",
                        &[],
                        CallContext::Onchain,
                    )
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

/// `hold`: the first call meets the test thread twice, holding its caller between the meetings.
/// `count`: counts the calls, one per legacy runtime's preparation.
struct Held;

static PREPARED: AtomicU32 = AtomicU32::new(0);
static HOLDS: AtomicBool = AtomicBool::new(true);
static MEET: Gate = Gate::new(2);

fn call_held_hold() {
    if HOLDS.swap(false, Ordering::SeqCst) {
        MEET.wait().expect("preparation entered");
        MEET.wait().expect("preparation released");
    }
}

fn call_held_count() {
    let _ = PREPARED.fetch_add(1, Ordering::SeqCst);
}

static HELD_HOLD_FN: VoidFunction = VoidFunction { name: "hold", call: call_held_hold };
static HELD_COUNT_FN: VoidFunction = VoidFunction { name: "count", call: call_held_count };

impl HostFunctions for Held {
    fn host_functions() -> Vec<&'static dyn Function> {
        vec![&HELD_HOLD_FN, &HELD_COUNT_FN]
    }

    fn register_static<T: HostFunctionRegistry>(registry: &mut T) -> Result<(), T::Error> {
        registry.register_static(
            "hold",
            |_: sp_wasm_interface::wasmtime::Caller<'_, T::State>| {
                call_held_hold();
            },
        )?;
        registry.register_static("count", |_: sp_wasm_interface::wasmtime::Caller<'_, T::State>| {
            call_held_count();
        })
    }
}

/// A legacy runtime whose preparation, its one `Core_version` call, counts and, when `held`,
/// holds.
fn counted(spec_version: u32, held: bool) -> Vec<u8> {
    let answer = version(spec_version).encode();
    let bytes: String = answer.iter().map(|byte| format!("\\{byte:02x}")).collect();
    let hold = if held { "(call $hold)" } else { "" };
    legacy(&[
        r#"(import "env" "hold" (func $hold))"#,
        r#"(import "env" "count" (func $count))"#,
        MEMORY,
        HEAP_BASE,
        &format!(r#"(data (i32.const 0) "{bytes}")"#),
        &format!(
            r#"(func (export "Core_version") (param i32 i32) (result i64)
                (call $count)
                {hold}
                (i64.shl (i64.const {}) (i64.const 32)))"#,
            answer.len()
        ),
    ])
}

fn version_of<E: RuntimeVersionOf>(
    executor: &E,
    wasm: &[u8],
) -> Result<u32, Box<sc_executor::error::Error>> {
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(wasm));
    match executor.runtime_version(&mut BasicExternalities::default(), &code(&fetcher, None)) {
        Ok(version) => Ok(version.spec_version),
        Err(error) => Err(Box::new(error)),
    }
}

/// While one runtime is being prepared another is prepared and called; with one runtime kept,
/// the finished preparation still enters the cache, so the held runtime is prepared once and the
/// two runtimes twice in all.
#[test]
fn a_preparation_holds_up_no_other_runtime_and_runs_once() {
    let _meeting = Owner(&MEET);
    let executor = crate::ours_with::<Held>(crate::HEAP_PAGES, TWO, ONE);
    let held = counted(1, true);
    let other = counted(2, false);
    let preparing = spawn(&MEET, {
        let executor = executor.clone();
        let held = held.clone();
        move || version_of(&executor, &held)
    });
    MEET.wait().expect("preparation entered");
    let other = spawn(&MEET, {
        let executor = executor.clone();
        move || version_of(&executor, &other)
    });
    assert_eq!(completed(other).expect("other runtime version"), 2);
    // The other runtime filled the one place; the held one is asked for again while its
    // preparation is still held, and must take that preparation, not start another.
    let again = spawn(&MEET, {
        let executor = executor.clone();
        let held = held.clone();
        move || version_of(&executor, &held)
    });
    MEET.wait().expect("preparation released");
    assert_eq!(completed(preparing).expect("prepared version"), 1);
    assert_eq!(completed(again).expect("shared prepared version"), 1);
    assert_eq!(
        completed(spawn(&MEET, move || version_of(&executor, &held))).expect("cached version"),
        1
    );
    assert_eq!(PREPARED.load(Ordering::SeqCst), 2);
}

/// `wait`: like `hold`, for the test of two first calls.
struct Waits;

static WAITED: AtomicU32 = AtomicU32::new(0);
static WAITS: AtomicBool = AtomicBool::new(true);
static FIRST: Gate = Gate::new(2);

fn call_waits_hold() {
    if WAITS.swap(false, Ordering::SeqCst) {
        FIRST.wait().expect("first preparation entered");
        FIRST.wait().expect("first preparation released");
    }
}

fn call_waits_count() {
    let _ = WAITED.fetch_add(1, Ordering::SeqCst);
}

static WAITS_HOLD_FN: VoidFunction = VoidFunction { name: "hold", call: call_waits_hold };
static WAITS_COUNT_FN: VoidFunction = VoidFunction { name: "count", call: call_waits_count };

impl HostFunctions for Waits {
    fn host_functions() -> Vec<&'static dyn Function> {
        vec![&WAITS_HOLD_FN, &WAITS_COUNT_FN]
    }

    fn register_static<T: HostFunctionRegistry>(registry: &mut T) -> Result<(), T::Error> {
        registry.register_static(
            "hold",
            |_: sp_wasm_interface::wasmtime::Caller<'_, T::State>| {
                call_waits_hold();
            },
        )?;
        registry.register_static("count", |_: sp_wasm_interface::wasmtime::Caller<'_, T::State>| {
            call_waits_count();
        })
    }
}

/// A second first call of a runtime arriving while it is prepared, or after, takes the one
/// preparation.
#[test]
fn two_first_calls_prepare_once() {
    let _meeting = Owner(&FIRST);
    let executor = crate::ours_with::<Waits>(crate::HEAP_PAGES, TWO, ONE);
    let wasm = counted(3, true);
    let first = spawn(&FIRST, {
        let executor = executor.clone();
        let wasm = wasm.clone();
        move || version_of(&executor, &wasm)
    });
    FIRST.wait().expect("first preparation entered");
    let second = spawn(&FIRST, move || version_of(&executor, &wasm));
    FIRST.wait().expect("first preparation released");
    assert_eq!(completed(first).expect("first call"), 3);
    assert_eq!(completed(second).expect("second call"), 3);
    assert_eq!(WAITED.load(Ordering::SeqCst), 1);
}

/// `pair` for the version reads, and the runtime interface's `runtime_version`.
struct Reads;

static READS: Gate = Gate::new(2);

fn call_reads_pair() {
    READS.wait().expect("both readers entered");
}

static READS_PAIR_FN: VoidFunction = VoidFunction { name: "pair", call: call_reads_pair };

impl HostFunctions for Reads {
    fn host_functions() -> Vec<&'static dyn Function> {
        vec![&READS_PAIR_FN]
    }

    fn register_static<T: HostFunctionRegistry>(registry: &mut T) -> Result<(), T::Error> {
        registry.register_static("pair", |_: sp_wasm_interface::wasmtime::Caller<'_, T::State>| {
            call_reads_pair();
        })
    }
}

type ReadingHostFunctions = (sp_io::SubstrateHostFunctions, Reads);

/// Every instance is held by a call that reads, through `sp_io::misc::runtime_version`, the version
/// of a runtime that embeds none; each read prepares that runtime apart from the shared instances,
/// so all complete, with the SDK executor's answers.
#[test]
fn version_reads_inside_every_instance_complete() {
    let _meeting = Owner(&READS);
    let reading = runtime(&[
        PAIRED,
        r#"(import "env" "ext_misc_runtime_version_version_1" (func $version (param i64) (result i64)))"#,
        MEMORY,
        HEAP_BASE,
        r#"(func (export "read") (param $ptr i32) (param $len i32) (result i64)
            (call $pair)
            (call $version
                (i64.or
                    (i64.extend_i32_u (local.get $ptr))
                    (i64.shl (i64.extend_i32_u (local.get $len)) (i64.const 32)))))"#,
    ]);
    let answered = version(4).encode();
    let unversioned = legacy(&[MEMORY, HEAP_BASE, &answering(&answered)]);
    let expected = Some(answered).encode();
    let ours = crate::ours_with::<ReadingHostFunctions>(crate::HEAP_PAGES, TWO, ONE);
    let sdk = crate::sdk_with::<ReadingHostFunctions>(crate::HEAP_PAGES);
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
                executor
                    .call(&mut ext, &code(&fetcher, None), "read", &data, CallContext::Onchain)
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

static EARLY_FAILURE: Gate = Gate::new(2);

#[test]
fn preparation_errors_cancel_blocked_callers() {
    let _early = Owner(&EARLY_FAILURE);
    let executor = crate::ours_with::<()>(crate::HEAP_PAGES, TWO, ONE);
    let early = spawn(&EARLY_FAILURE, move || version_of(&executor, &[0]));
    assert_eq!(EARLY_FAILURE.wait(), Err("executor worker failed"));
    let _ = completed(early).unwrap_err();
}
