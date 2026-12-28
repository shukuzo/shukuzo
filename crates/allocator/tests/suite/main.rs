use core::sync::atomic::{AtomicUsize, Ordering};
use std::io::{Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Barrier};

use shukuzo_allocator::{Apart, Mapping};
use shukuzo_platform::memory;

#[test]
fn refused_grants_never_start_the_mapping() {
    let (socket, mut peer) = UnixStream::pair().unwrap();
    shukuzo_allocator::install(socket, 1 << 30).unwrap();
    peer.write_all(&0_u64.to_le_bytes()).unwrap();
    let result: Option<rustix::io::Result<()>> =
        shukuzo_allocator::try_granted(&Mapping::Memory(1 << 30), || {
            panic!("mapping without a grant")
        });
    assert_eq!(result, None);
    let mut request = [0; shukuzo_allocator::MESSAGE_BYTES];
    peer.read_exact(&mut request).unwrap();
    let shukuzo_allocator::GrantMessage { op, first: minimum, second: target } =
        shukuzo_allocator::decode_message(&request);
    assert_eq!(op, shukuzo_allocator::OP_UP);
    assert!(minimum > 1 << 30 && target >= minimum);
}

const POOL_BYTES: usize = 512 << 20;
const RESERVING_CHILD: &str = "SHUKUZO_TEST_RESERVING";

/// Answers grant requests within [`POOL_BYTES`] and counts them. It runs while the asking thread
/// holds the ledger, so it must not allocate.
fn serve(mut peer: UnixStream, asked: &AtomicUsize, ready: &Barrier) {
    let _ = ready.wait();
    let mut request = [0; shukuzo_allocator::MESSAGE_BYTES];
    // Bound: ends when the process closes the socket by exiting.
    while peer.read_exact(&mut request).is_ok() {
        let _ = asked.fetch_add(1, Ordering::Relaxed);
        let message = shukuzo_allocator::decode_message(&request);
        let granted =
            if matches!(message.op, shukuzo_allocator::OP_UP | shukuzo_allocator::OP_TRY_UP) {
                if message.first > POOL_BYTES { 0 } else { message.second.min(POOL_BYTES) }
            } else {
                message.first
            };
        peer.write_all(&u64::try_from(granted).unwrap().to_le_bytes()).unwrap();
    }
}

/// Has threads allocate and end together, again and again, when it is dropped.
#[clippy::has_significant_drop]
struct EndThreads;

impl Drop for EndThreads {
    fn drop(&mut self) {
        for _ in 0..8 {
            let allocated = Barrier::new(16);
            std::thread::scope(|scope| {
                for _ in 0..16 {
                    let thread = std::thread::Builder::new().stack_size(64 << 10);
                    let _ = thread
                        .spawn_scoped(scope, || {
                            // Small blocks stay in the thread's cache until it ends.
                            let blocks = vec![vec![1_u8; 4096]; 64];
                            let _ = allocated.wait();
                            drop(blocks);
                        })
                        .unwrap();
                }
            });
        }
    }
}

/// Memory a budget reserved first is mapped without asking the pool, and a refusal leaves the
/// process running.
#[test]
fn reserved_bytes_are_granted_before_they_are_mapped() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test re-runs itself to own a grant ledger and the variable tells the child"
    )]
    let parent = std::env::var_os(RESERVING_CHILD).is_none();
    if parent {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "reserved_bytes_are_granted_before_they_are_mapped", "--nocapture"])
            .env(RESERVING_CHILD, "1")
            .env(memory::JEMALLOC_OPTIONS, memory::BOUNDED_JEMALLOC)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        return;
    }
    let (socket, peer) = UnixStream::pair().unwrap();
    let asked = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&asked);
    // reason: a thread allocates while it starts, so the pool starts before the first grant.
    let ready = Arc::new(Barrier::new(2));
    let started = Arc::clone(&ready);
    let _pool = std::thread::Builder::new().spawn(move || serve(peer, &counter, &started)).unwrap();
    let _ = ready.wait();
    assert!(shukuzo_allocator::reserve_free(POOL_BYTES), "no grant bounds the process yet");
    shukuzo_allocator::record(0);
    shukuzo_allocator::install(socket, 32 << 20).unwrap();
    assert!(shukuzo_allocator::settle());
    let fixed = shukuzo_allocator::data_bytes().unwrap();
    shukuzo_allocator::account(fixed);
    let asks = || asked.load(Ordering::Relaxed);

    let charged = 128 << 20;
    assert!(shukuzo_allocator::reserve(charged));
    let granted = asks();
    let body = vec![1_u8; charged];
    drop(body);
    assert_eq!(asks(), granted, "a charged allocation asked the pool");
    assert!(!shukuzo_allocator::reserve(POOL_BYTES));
    assert_eq!(asks(), granted + 1);
    assert!(shukuzo_allocator::reserve(charged), "a refusal took the earlier reservation");
    assert_eq!(asks(), granted + 1);

    shukuzo_allocator::record(0);
    assert_eq!(asks(), granted + 2, "a release returns what no charge needs");
    let headroom = shukuzo_allocator::head_bytes(shukuzo_allocator::data_bytes().unwrap()).unwrap()
        - 2 * shukuzo_allocator::reserve_bytes();
    let spare = headroom / 5 * 4;
    assert!(spare > 0);
    assert!(shukuzo_allocator::reserve_free(spare), "a cache may use the headroom");
    assert_eq!(asks(), granted + 2, "a cache asked the pool");
    assert!(shukuzo_allocator::reserve_free(charged), "reserve_free grows from idle pool");
    assert_eq!(asks(), granted + 3);
    assert!(!shukuzo_allocator::reserve_free(POOL_BYTES));
    assert_eq!(asks(), granted + 4);
    shukuzo_allocator::record(0);
    assert_eq!(asks(), granted + 5);

    let uncharged = [(); 2].map(|()| vec![1_u8; charged]);
    assert!(asks() > granted + 5);
    drop(uncharged);

    let before = shukuzo_allocator::data_bytes().unwrap();
    #[expect(unsafe_code, reason = "UNSAFE-2 entry 1: allocate as linked C code does")]
    // SAFETY: C's `malloc` takes any size.
    let block = unsafe { libc::malloc(charged) };
    assert!(shukuzo_allocator::data_bytes().unwrap() >= before + charged);
    #[expect(unsafe_code, reason = "UNSAFE-2 entry 1: free as linked C code does")]
    // SAFETY: the block came from `malloc` and is freed once.
    unsafe {
        libc::free(block);
    }

    // A thread gives its memory back after its own variables are gone, also while another panics.
    let panicking = std::thread::Builder::new().spawn(|| {
        let _ending = EndThreads;
        panic!("threads end while this one unwinds");
    });
    let _ = panicking.unwrap().join().unwrap_err();
}

const WITHHELD_CHILD: &str = "SHUKUZO_TEST_WITHHELD_OP_UP";

/// While one thread blocks inside `OP_UP` waiting on the parent, covered `reserve_free` and
/// `record` never stall behind `GRANT`.
#[test]
fn covered_calls_and_record_do_not_block_on_withheld_op_up() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test re-runs itself to own a fresh grant ledger"
    )]
    let parent = std::env::var_os(WITHHELD_CHILD).is_none();
    if parent {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "covered_calls_and_record_do_not_block_on_withheld_op_up",
                "--nocapture",
            ])
            .env(WITHHELD_CHILD, "1")
            .env(memory::JEMALLOC_OPTIONS, memory::BOUNDED_JEMALLOC)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        return;
    }
    let (socket, mut peer) = UnixStream::pair().unwrap();
    shukuzo_allocator::install(socket, 32 << 20).unwrap();
    let fixed = shukuzo_allocator::data_bytes().unwrap();
    shukuzo_allocator::account(fixed);
    assert!(shukuzo_allocator::reserve(4 << 20));

    let waiter =
        std::thread::Builder::new().spawn(|| shukuzo_allocator::reserve(128 << 20)).unwrap();
    let mut request = [0_u8; shukuzo_allocator::MESSAGE_BYTES];
    peer.read_exact(&mut request).unwrap();
    let message = shukuzo_allocator::decode_message(&request);
    assert_eq!(message.op, shukuzo_allocator::OP_UP);

    // While OP_UP is withheld on `peer`, covered reservation, spare refusal, record, and an
    // already-covered allocation all proceed without blocking or inflating BASE_BLOCK.
    let before_reserve = shukuzo_allocator::reserve_bytes();
    assert!(shukuzo_allocator::reserve_free(4 << 20));
    assert!(!shukuzo_allocator::reserve_free(128 << 20));
    let concurrent = vec![1_u8; 4 << 20];
    shukuzo_allocator::record(0);

    peer.write_all(&u64::try_from(message.second.min(POOL_BYTES)).unwrap().to_le_bytes()).unwrap();
    assert!(waiter.join().unwrap());
    assert_eq!(shukuzo_allocator::reserve_bytes(), before_reserve);
    drop(concurrent);
}

const RESET_CHILD: &str = "SHUKUZO_TEST_RESET_REFUSED";

/// A refused `OP_UP` leaves `grew` clear so the worker can still reset to frozen, while an
/// accepted `OP_UP` latches `grew` even after `OP_DOWN` lowers the limit back to the floor.
#[test]
fn refused_grant_does_not_block_reset_to_frozen() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test re-runs itself to own a fresh grant ledger"
    )]
    let parent = std::env::var_os(RESET_CHILD).is_none();
    if parent {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "refused_grant_does_not_block_reset_to_frozen", "--nocapture"])
            .env(RESET_CHILD, "1")
            .env(memory::JEMALLOC_OPTIONS, memory::BOUNDED_JEMALLOC)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        return;
    }
    let (bootstrap, _bootstrap_peer) = UnixStream::pair().unwrap();
    let (grants, mut peer) = UnixStream::pair().unwrap();
    shukuzo_allocator::install(bootstrap, 32 << 20).unwrap();
    let image = shukuzo_allocator::freeze().unwrap();
    shukuzo_allocator::arm(grants).unwrap();

    peer.write_all(&0_u64.to_le_bytes()).unwrap();
    assert!(!shukuzo_allocator::reserve(128 << 20));
    let mut request = [0; shukuzo_allocator::MESSAGE_BYTES];
    peer.read_exact(&mut request).unwrap();
    assert_eq!(shukuzo_allocator::decode_message(&request).op, shukuzo_allocator::OP_UP);
    assert!(
        shukuzo_allocator::reset_to_frozen(),
        "a refused grant must not prevent resetting to the frozen image"
    );

    shukuzo_allocator::rearm().unwrap();
    let grown = image + (256 << 20);
    peer.write_all(&u64::try_from(grown).unwrap().to_le_bytes()).unwrap();
    assert!(shukuzo_allocator::reserve(128 << 20));
    peer.read_exact(&mut request).unwrap();
    assert_eq!(shukuzo_allocator::decode_message(&request).op, shukuzo_allocator::OP_UP);

    peer.write_all(&0_u64.to_le_bytes()).unwrap();
    shukuzo_allocator::record(0);
    peer.read_exact(&mut request).unwrap();
    assert_eq!(shukuzo_allocator::decode_message(&request).op, shukuzo_allocator::OP_DOWN);
    assert!(
        !shukuzo_allocator::reset_to_frozen(),
        "an accepted grant must keep blocking reset to frozen after shrinking back"
    );
}

const KEPT_CHILD: &str = "SHUKUZO_TEST_KEPT";

/// An armed process keeps what it frees while its floor covers it, gives all of it back before it
/// asks for a grant, and holds none of it after the reset.
#[test]
fn freed_memory_is_kept_within_the_floor() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test re-runs itself to own a fresh grant ledger"
    )]
    let parent = std::env::var_os(KEPT_CHILD).is_none();
    if parent {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "freed_memory_is_kept_within_the_floor", "--nocapture"])
            .env(KEPT_CHILD, "1")
            .env(memory::JEMALLOC_OPTIONS, memory::BOUNDED_JEMALLOC)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        return;
    }
    let (bootstrap, _bootstrap_peer) = UnixStream::pair().unwrap();
    // The closed peer ends the process at its first request.
    let (grants, _) = UnixStream::pair().unwrap();
    shukuzo_allocator::install(bootstrap, 32 << 20).unwrap();
    let image = shukuzo_allocator::freeze().unwrap();
    shukuzo_allocator::arm(grants).unwrap();
    for _ in 0..2 {
        drop(vec![1_u8; 16 << 20]);
        assert!(shukuzo_allocator::data_bytes().unwrap() >= image + (16 << 20));
        drop(vec![1_u8; 20 << 20]);
        assert!(shukuzo_allocator::data_bytes().unwrap() < image + (1 << 20));
        assert!(shukuzo_allocator::reset_to_frozen());
        shukuzo_allocator::rearm().unwrap();
    }
}

const APART_CHILD: &str = "SHUKUZO_TEST_APART";
const RANGE_BYTES: usize = 4 << 30;
const BODY_BYTES: usize = 256 << 20;

/// Maps a range of addresses that no access reaches.
fn range() -> *mut core::ffi::c_void {
    #[expect(unsafe_code, reason = "UNSAFE-2 entry 1: map a range as an instance's memory does")]
    // SAFETY: the kernel chooses the place, so the range replaces no other mapping.
    let mapped = unsafe {
        rustix::mm::mmap_anonymous(
            core::ptr::null_mut(),
            RANGE_BYTES,
            rustix::mm::ProtFlags::empty(),
            rustix::mm::MapFlags::PRIVATE,
        )
    };
    mapped.unwrap()
}

fn unmap(range: *mut core::ffi::c_void) {
    #[expect(unsafe_code, reason = "UNSAFE-2 entry 1: unmap that range")]
    // SAFETY: nothing refers to the range, and it is unmapped once.
    unsafe { rustix::mm::munmap(range, RANGE_BYTES) }.unwrap();
}

/// The grant covers what the process has mapped while a range that stands apart comes and goes.
#[test]
fn a_range_apart_leaves_the_grant_as_it_goes() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test re-runs itself to own a fresh grant ledger"
    )]
    let parent = std::env::var_os(APART_CHILD).is_none();
    if parent {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_range_apart_leaves_the_grant_as_it_goes", "--nocapture"])
            .env(APART_CHILD, "1")
            .env(memory::JEMALLOC_OPTIONS, memory::BOUNDED_JEMALLOC)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let (socket, peer) = UnixStream::pair().unwrap();
    let asked = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&asked);
    let ready = Arc::new(Barrier::new(2));
    let started = Arc::clone(&ready);
    let _pool = std::thread::Builder::new().spawn(move || serve(peer, &counter, &started)).unwrap();
    let _ = ready.wait();
    shukuzo_allocator::install(socket, 32 << 20).unwrap();
    assert!(shukuzo_allocator::reserve(BODY_BYTES));
    let body = vec![1_u8; BODY_BYTES];
    assert!(shukuzo_allocator::settle());
    let asks = asked.load(Ordering::Relaxed);

    let apart = Apart::default();
    let mapping = Mapping::Reserved { bytes: 0, rest: RANGE_BYTES, apart: &apart };
    let mapped = shukuzo_allocator::try_granted(&mapping, || Ok::<_, ()>(range())).unwrap();
    apart.unmap();
    unmap(mapped.unwrap());
    assert!(shukuzo_allocator::settle());
    drop(apart);

    let apart = Apart::default();
    let mapping = Mapping::Reserved { bytes: 0, rest: RANGE_BYTES, apart: &apart };
    let failed = shukuzo_allocator::try_granted(&mapping, || {
        unmap(range());
        Err::<(), ()>(())
    });
    assert_eq!(failed, Some(Err(())));
    assert!(shukuzo_allocator::settle());
    drop(apart);

    assert_eq!(asked.load(Ordering::Relaxed), asks, "the grant covers the body throughout");
    assert!(shukuzo_allocator::data_bytes().unwrap() >= body.len());

    let apart = Apart::default();
    let mapping = Mapping::File { bytes: BODY_BYTES, apart: &apart };
    let reserved = shukuzo_allocator::try_granted(&mapping, || {
        if shukuzo_allocator::reserve(BODY_BYTES + (64 << 20)) { Ok(()) } else { Err(()) }
    });
    assert_eq!(reserved, Some(Ok(())), "a file not mapped yet adds nothing to an ask");
}

#[test]
fn a_thread_counts_what_it_holds() {
    let balance = shukuzo_allocator::Balance::of_thread();
    let body = vec![1_u8; 1 << 20];
    #[expect(
        clippy::disallowed_methods,
        reason = "keeps the compiler from eliding the test allocation under release"
    )]
    let _ = core::hint::black_box(&body);
    assert_eq!(balance.bytes(), 1 << 20);
    drop(body);
    assert_eq!(balance.bytes(), 0);
}

#[test]
fn excluded_allocations_do_not_drift_the_thread_balance() {
    let slot = Arc::new(shukuzo_platform::lock::Lock::new(None::<Vec<u8>>));
    let handoff = Arc::new(Barrier::new(2));
    let slot_peer = Arc::clone(&slot);
    let handoff_peer = Arc::clone(&handoff);
    let dropper = std::thread::Builder::new()
        .spawn(move || {
            let _ = handoff_peer.wait();
            let buffer = shukuzo_platform::lock::take(&slot_peer).unwrap().take();
            drop(buffer);
            let _ = handoff_peer.wait();
        })
        .unwrap();
    let balance = shukuzo_allocator::Balance::of_thread();
    let (kept, counted) = shukuzo_allocator::balance_exclude(|| {
        let shared = shukuzo_allocator::balance_exclude(|| vec![7_u8; 1 << 20]);
        let own = shukuzo_allocator::balance_include(|| vec![3_u8; 256 << 10]);
        #[expect(
            clippy::disallowed_methods,
            reason = "keeps the compiler from eliding the test allocations under release"
        )]
        let _ = core::hint::black_box((&shared, &own));
        (shared, own)
    });
    assert_eq!(balance.bytes(), 256 << 10);
    // Dropping the excluded buffer on another thread must not drift this thread's balance.
    *shukuzo_platform::lock::take(&slot).unwrap() = Some(kept);
    // reason: std::sync::Barrier may lazily allocate its condvar on macOS on the first wait.
    shukuzo_allocator::balance_exclude(|| {
        let _ = handoff.wait();
        let _ = handoff.wait();
    });
    assert_eq!(balance.bytes(), 256 << 10);
    drop(counted);
    assert_eq!(balance.bytes(), 0);
    dropper.join().unwrap();

    // Unwinding out of an excluded scope restores balance accounting for later allocations.
    #[expect(clippy::disallowed_methods, reason = "verifies drop guards restore balance state")]
    let _ = std::panic::catch_unwind(|| {
        shukuzo_allocator::balance_exclude(|| {
            let temporary = vec![5_u8; 512 << 10];
            #[expect(
                clippy::disallowed_methods,
                reason = "keeps the compiler from eliding the test allocation under release"
            )]
            let _ = core::hint::black_box(&temporary);
            panic!("unwind out of exclusion")
        });
    })
    .unwrap_err();
    let after_unwind = shukuzo_allocator::Balance::of_thread();
    let after = vec![9_u8; 1 << 20];
    #[expect(
        clippy::disallowed_methods,
        reason = "keeps the compiler from eliding the test allocation under release"
    )]
    let _ = core::hint::black_box(&after);
    assert_eq!(after_unwind.bytes(), 1 << 20);
    drop(after);
    assert_eq!(after_unwind.bytes(), 0);
}
