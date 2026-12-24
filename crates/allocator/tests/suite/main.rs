#![cfg(target_os = "linux")]

use core::sync::atomic::{AtomicUsize, Ordering};
use std::io::{Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Barrier};

use rustix::process::{self, Resource, Rlimit};
use shukuzo_allocator::Mapping;

#[test]
fn refused_grants_never_start_the_mapping() {
    let maximum = Some(1 << 30);
    process::setrlimit(Resource::Data, Rlimit { current: maximum, maximum }).unwrap();
    let (socket, mut peer) = UnixStream::pair().unwrap();
    shukuzo_allocator::install(socket, 1 << 30).unwrap();
    peer.write_all(&0_u64.to_le_bytes()).unwrap();
    let result: Option<rustix::io::Result<()>> =
        shukuzo_allocator::try_granted(Mapping::Memory(1 << 30), || {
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
/// The serving process's own allocator settings.
const MALLOC_CONF: &str = "narenas:1,retain:false,background_thread:false,dirty_decay_ms:0,muzzy_decay_ms:0,oversize_threshold:0";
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
            .env("MALLOC_CONF", MALLOC_CONF)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        return;
    }
    let maximum = Some(1 << 30);
    process::setrlimit(Resource::Data, Rlimit { current: maximum, maximum }).unwrap();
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
    shukuzo_allocator::install(socket, 2 << 20).unwrap();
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
            .env("MALLOC_CONF", MALLOC_CONF)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        return;
    }
    let maximum = Some(1 << 30);
    process::setrlimit(Resource::Data, Rlimit { current: maximum, maximum }).unwrap();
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
            .env("MALLOC_CONF", MALLOC_CONF)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        return;
    }
    let maximum = Some(1 << 30);
    process::setrlimit(Resource::Data, Rlimit { current: maximum, maximum }).unwrap();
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
