use core::num::NonZero;
use core::time::Duration;
use core::{hint, ptr};
use std::fs::File;
use std::io::{Read as _, Write as _};
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt as _;
use std::process::{Command, Stdio};
use std::sync::Arc;

use rustix::fs::{self, Dir, FileType};
use rustix::io::Errno;
use rustix::mm::{self, MapFlags, ProtFlags};
use rustix::process::{self, Pid, Resource, Rlimit, Signal, WaitOptions};
use shukuzo_allocator::Mapping;
use shukuzo_platform::testing;
use shukuzo_workers::pool::{self, Call, Limits, Pool, Request, ServingReservation};
use tokio::runtime::Builder;
use tokio::sync::oneshot;

use crate::Zygote;

fn assert_single_thread() {
    assert_eq!(
        testing::threads(process::getpid()),
        1,
        "worker must remain single-threaded (no jemalloc background thread)"
    );
}

pub(crate) fn assert_child_policy() {
    assert!(testing::is_hardened());
    assert!(shukuzo_allocator::limit_bytes() >= shukuzo_allocator::image_bytes() + (2 << 20));
    let stack = process::getrlimit(Resource::Stack);
    assert!(stack.current.unwrap() >= (2 << 20));
}

pub(crate) fn assert_settle_bounds(floor: usize) {
    let count = shukuzo_allocator::data_bytes().unwrap();
    let soft = shukuzo_allocator::limit_bytes();
    let head = shukuzo_allocator::head_bytes(count).unwrap();
    assert!(soft >= count, "soft limit {soft} below count {count}");
    if soft > floor {
        let ceiling = count + 2 * head;
        assert!(soft < ceiling, "soft limit {soft} reached two heads above count ({ceiling})");
    }
}

pub(crate) fn compete(mut socket: UnixStream, held: usize) {
    let mut bytes: Vec<u8> = Vec::with_capacity(held);
    // 300 MiB per worker: two of four simultaneous askers fit in a 1 GiB budget.
    bytes.reserve_exact(300 << 20);
    assert!(shukuzo_allocator::limit_bytes() >= (300 << 20));
    socket.write_all(b"c").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    let _ = hint::black_box(bytes);
}

pub(crate) fn grow(mut hold: Option<UnixStream>) {
    let initial = shukuzo_allocator::limit_bytes();
    let mut blocks = Vec::new();
    for _ in 0..=crate::BUDGET.query_memory >> 20 {
        blocks.push(vec![1_u8; 1 << 20]);
        let _ = hint::black_box(&blocks);
        if let Some(socket) = &mut hold {
            let vm_bytes = shukuzo_allocator::data_bytes().unwrap();
            if vm_bytes + (4 << 20) >= initial {
                // Reserve past the admitted limit without touching the granted pages.
                let reserved: Vec<u8> = Vec::with_capacity(32 << 20);
                assert!(shukuzo_allocator::limit_bytes() > initial);
                let _ = hint::black_box(&reserved);
                socket.write_all(b"m").unwrap();
                let _ = socket.read(&mut [0]);
                return;
            }
        }
    }
}

pub(crate) fn non_data_failure(mut socket: UnixStream) {
    let before = shukuzo_allocator::limit_bytes();
    let as_limit = u64::try_from(testing::address_bytes() + (2 << 20)).unwrap();
    process::setrlimit(Resource::As, Rlimit { current: Some(as_limit), maximum: Some(as_limit) })
        .unwrap();
    // Request 128 MiB (fits in the pool, settles once, fails RLIMIT_AS, then settles down).
    let attempt = crate::CBuffer::allocate(128 << 20);
    assert!(attempt.is_none(), "mapping must fail under RLIMIT_AS");
    let after = shukuzo_allocator::limit_bytes();
    assert_eq!(after, before, "failed mapping must restore soft RLIMIT_DATA");
    socket.write_all(b"f").unwrap();
    socket.read_exact(&mut [0]).unwrap();
}

pub(crate) fn map_unmap(mut socket: UnixStream) {
    let initial = shukuzo_allocator::limit_bytes();
    let mut big = crate::CBuffer::allocate(128 << 20).expect("C malloc past limit must be granted");
    big.touch(0x7F);
    assert_single_thread();
    assert_settle_bounds(initial);
    let raised = shukuzo_allocator::limit_bytes();
    assert!(raised > initial, "128 MiB allocation did not trigger a grant");
    socket.write_all(b"1").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    drop(big);
    assert_single_thread();
    assert_settle_bounds(initial);
    let after = shukuzo_allocator::limit_bytes();
    assert_eq!(after, initial, "unmap must lower soft RLIMIT_DATA back to initial");
    let peak = shukuzo_allocator::peak_bytes().expect("a worker tracks its mapped peak");
    assert!(peak >= 128 << 20, "mapped high-water must retain the 128 MiB peak: {peak}");
    assert!(
        peak > shukuzo_allocator::data_bytes().unwrap(),
        "mapped high-water must stay above post-unmap data"
    );
    // An in-place realloc expansion through a hinted mapping must not inflate reserve_bytes.
    let reserve_before = shukuzo_allocator::reserve_bytes();
    let first = crate::CBuffer::allocate(48 << 20).expect("first 48 MiB buffer");
    let second = crate::CBuffer::allocate(48 << 20).expect("second 48 MiB buffer");
    let (mut low, high) =
        if first.addr() < second.addr() { (first, second) } else { (second, first) };
    drop(high);
    assert!(low.grow_in_place(96 << 20), "48 MiB to 96 MiB realloc must expand in place");
    assert!(shukuzo_allocator::settle(), "post-realloc settle must succeed");
    assert_eq!(
        shukuzo_allocator::reserve_bytes(),
        reserve_before,
        "in-place realloc expansion must not be recorded as a base block"
    );
    let realloc_limit = shukuzo_allocator::limit_bytes();
    assert!(realloc_limit > initial, "96 MiB in-place realloc must trigger a grant");
    drop(low);
    assert_eq!(
        shukuzo_allocator::limit_bytes(),
        initial,
        "dropping reallocated buffer must restore soft RLIMIT_DATA"
    );
    // Exercise the public try_granted() primitive directly over raw anonymous mappings.
    let direct = 80 << 20;
    let whole = Mapping::Memory(crate::BUDGET.query_memory);
    assert!(shukuzo_allocator::try_granted(&whole, || Ok::<(), ()>(())).is_none());
    let reserved = shukuzo_allocator::try_granted(&Mapping::Memory(direct), || {
        let reserved = shukuzo_allocator::limit_bytes();
        assert!(shukuzo_allocator::try_granted(&Mapping::Memory(1), || Ok::<(), ()>(())).is_some());
        assert_eq!(shukuzo_allocator::limit_bytes(), reserved);
        assert!(shukuzo_allocator::try_granted(&whole, || Ok::<(), ()>(())).is_none());
        Ok::<_, ()>(reserved)
    })
    .expect("direct try_granted() probe must succeed")
    .unwrap();
    assert_eq!(shukuzo_allocator::limit_bytes(), initial);
    let mapped = shukuzo_allocator::try_granted(&Mapping::Memory(direct), || {
        assert!(shukuzo_allocator::settle());
        assert_eq!(shukuzo_allocator::limit_bytes(), reserved);
        let prot = ProtFlags::READ | ProtFlags::WRITE;
        // SAFETY: anonymous private mapping with kernel-chosen address.
        unsafe { mm::mmap_anonymous(ptr::null_mut(), direct, prot, MapFlags::PRIVATE) }
    })
    .expect("direct try_granted() mapping must be admitted")
    .expect("direct try_granted() mapping must succeed");
    assert_settle_bounds(initial);
    assert!(shukuzo_allocator::limit_bytes() > initial);
    // SAFETY: unmaps the exact mapping just created above.
    unsafe { mm::munmap(mapped, direct) }.unwrap();
    assert!(shukuzo_allocator::settle());
    assert_settle_bounds(initial);
    assert_eq!(
        shukuzo_allocator::limit_bytes(),
        initial,
        "settle(0) after munmap must restore soft RLIMIT_DATA"
    );
    socket.write_all(b"2").unwrap();
    socket.read_exact(&mut [0]).unwrap();
}

pub(crate) fn map_fixed_settle(mut socket: UnixStream) {
    let initial = shukuzo_allocator::limit_bytes();
    let reserve_before = shukuzo_allocator::reserve_bytes();
    let size = 66 << 20;
    let before_res = shukuzo_allocator::data_bytes().unwrap();
    // SAFETY: anonymous PROT_NONE reservation with kernel-chosen address.
    let reserved =
        unsafe { mm::mmap_anonymous(ptr::null_mut(), size, ProtFlags::empty(), MapFlags::PRIVATE) }
            .unwrap();
    assert_eq!(
        shukuzo_allocator::data_bytes().unwrap(),
        before_res,
        "PROT_NONE reservation must not be counted in statm"
    );
    // SAFETY: replaces the exact PROT_NONE reservation just created above with writable pages.
    let replaced = unsafe {
        mm::mmap_anonymous(
            reserved,
            size,
            ProtFlags::READ | ProtFlags::WRITE,
            MapFlags::PRIVATE | MapFlags::FIXED,
        )
    }
    .unwrap();
    assert_eq!(replaced, reserved);
    assert!(shukuzo_allocator::data_bytes().unwrap() >= before_res + size);
    assert!(shukuzo_allocator::settle(), "settle after MAP_FIXED must take the difference");
    assert_eq!(
        shukuzo_allocator::reserve_bytes(),
        reserve_before,
        "MAP_FIXED jump above soft limit must not inflate reserve_bytes"
    );
    assert_settle_bounds(initial);
    let raised = shukuzo_allocator::limit_bytes();
    assert!(raised > initial, "settle after MAP_FIXED must raise soft limit");
    socket.write_all(b"1").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    // SAFETY: unmaps the exact 66 MiB mapping created above.
    unsafe { mm::munmap(replaced, size) }.unwrap();
    assert!(shukuzo_allocator::settle());
    assert_eq!(
        shukuzo_allocator::limit_bytes(),
        initial,
        "settle(0) after unmapping MAP_FIXED must restore soft limit"
    );
    socket.write_all(b"2").unwrap();
    socket.read_exact(&mut [0]).unwrap();
}

const WALK_CHUNK_BYTES: usize = 16 << 20;
const WALK_STEPS: usize = 8192;

pub(crate) fn walk_128g(mut socket: UnixStream) {
    let initial = shukuzo_allocator::limit_bytes();
    // Large allocations carry one hooked `sz_large_pad` page for cache-oblivious alignment.
    let extent_bytes = WALK_CHUNK_BYTES + rustix::param::page_size();
    let mut blocks: Vec<crate::CBuffer> = Vec::with_capacity(WALK_STEPS);
    for step in 0..WALK_STEPS {
        let before = shukuzo_allocator::data_bytes().unwrap();
        let reserve = shukuzo_allocator::reserve_bytes();
        let block = crate::CBuffer::allocate(WALK_CHUNK_BYTES)
            .unwrap_or_else(|| panic!("128 GiB C malloc failed at step {step}"));
        let after = shukuzo_allocator::data_bytes().unwrap();
        let non_hook = after.saturating_sub(before).saturating_sub(extent_bytes);
        if non_hook > 0 {
            assert!(
                non_hook + shukuzo_allocator::GRANT_BYTES <= reserve,
                "unhooked rise {non_hook} plus alignment exceeded reserve {reserve} at step {step} (count {before})"
            );
        }
        if step.is_multiple_of(256) {
            assert_settle_bounds(initial);
        }
        blocks.push(block);
    }
    let peak_count = shukuzo_allocator::data_bytes().unwrap();
    assert!(peak_count >= (128 << 30), "walk peak count {peak_count} below 128 GiB");
    assert!(
        shukuzo_allocator::head_bytes(peak_count).unwrap() > shukuzo_allocator::HEAD_BYTES,
        "walk must exercise the proportional headroom branch"
    );
    assert_settle_bounds(initial);
    assert_single_thread();
    drop(blocks);
    assert_settle_bounds(initial);
    socket.write_all(b"W").unwrap();
}

const SMALL_OBJECT_BYTES: usize = 64;
const SMALL_BATCH_OBJECTS: usize = 16_384;
const SMALL_BATCH_BYTES: usize = SMALL_OBJECT_BYTES * SMALL_BATCH_OBJECTS;
const SMALL_WALK_TARGET: usize = 6 << 30;

pub(crate) fn walk_small_6g(mut socket: UnixStream) {
    let initial = shukuzo_allocator::limit_bytes();
    let mut max_rise = 0_usize;
    let mut batch = 0_usize;
    let mut region = 0_usize;
    // Bound: each batch allocates 1 MiB of 64-byte objects until writable data reaches 6 GiB.
    while shukuzo_allocator::data_bytes().unwrap() < SMALL_WALK_TARGET {
        let before = shukuzo_allocator::data_bytes().unwrap();
        let reserve = shukuzo_allocator::reserve_bytes();
        let mut entered = false;
        for _ in 0..SMALL_BATCH_OBJECTS {
            // SAFETY: libc::malloc accepts any size; this worker exits at the end of the call.
            let raw = unsafe { libc::malloc(SMALL_OBJECT_BYTES) };
            assert!(!raw.is_null(), "64-byte malloc failed at batch {batch} (count {before})");
            let at = hint::black_box(raw).addr() >> 31_u32;
            entered |= at != region;
            region = at;
        }
        let after = shukuzo_allocator::data_bytes().unwrap();
        let non_hook = after.saturating_sub(before).saturating_sub(SMALL_BATCH_BYTES);
        // The reserve is for one block. On macOS the address index has blocks of its own, and maps one
        // where the heap enters another 2 GiB of addresses, which may be the batch that maps the other.
        if non_hook > 0 && (!cfg!(target_os = "macos") || !entered) {
            assert!(
                non_hook + shukuzo_allocator::GRANT_BYTES <= reserve,
                "64-byte unhooked rise {non_hook} plus alignment exceeded reserve {reserve} at batch {batch} (count {before})"
            );
        }
        max_rise = max_rise.max(non_hook);
        if batch.is_multiple_of(256) {
            assert_settle_bounds(initial);
        }
        batch += 1;
    }
    let final_count = shukuzo_allocator::data_bytes().unwrap();
    assert!(final_count >= SMALL_WALK_TARGET, "small walk count {final_count} below 6 GiB");
    assert!(
        max_rise >= (20 << 20),
        "64-byte walk did not cross a 20 MiB+ base block (max_rise={max_rise})"
    );
    assert_settle_bounds(initial);
    assert_single_thread();
    socket.write_all(b"S").unwrap();
}

pub(crate) fn walk_exact_need(mut socket: UnixStream) {
    // Phase 1: allocate 64-byte objects until block 12 (32 MiB) raises reserve to 42 MiB.
    // Bound: the 32 MiB base block is reached below 7 GiB of 64-byte objects, also with 16 KiB pages.
    while shukuzo_allocator::reserve_bytes() < (42 << 20) {
        for _ in 0..SMALL_BATCH_OBJECTS {
            let block = Box::<[u8; SMALL_OBJECT_BYTES]>::new_uninit();
            let _ = hint::black_box(Box::leak(block));
        }
    }
    assert_eq!(shukuzo_allocator::reserve_bytes(), 42 << 20);
    socket.write_all(b"R").unwrap();
    let mut command = [0];
    socket.read_exact(&mut command).unwrap();
    assert_eq!(command[0], b'D');
    // Drain any remaining Phase-1 head slack down to exact-need reserve before stepping.
    // Bound: at most one head (84 MiB) of slack exists above count + reserve.
    loop {
        let count = shukuzo_allocator::data_bytes().unwrap();
        let soft = shukuzo_allocator::limit_bytes();
        if soft.saturating_sub(count) <= (44 << 20) {
            break;
        }
        for _ in 0..SMALL_BATCH_OBJECTS {
            let block = Box::<[u8; SMALL_OBJECT_BYTES]>::new_uninit();
            let _ = hint::black_box(Box::leak(block));
        }
    }
    socket.write_all(b"D").unwrap();
    // Phase 2: step 16 MiB per turn while less than its head (84 MiB) is free.
    // Bound: crossing the 40 MiB block takes at most 2 GiB (128 turns) from block 12.
    while socket.read_exact(&mut command).is_ok() && command[0] == b'+' {
        for _ in 0..16 {
            let count = shukuzo_allocator::data_bytes().unwrap();
            let soft = shukuzo_allocator::limit_bytes();
            assert!(
                soft.saturating_sub(count) <= (44 << 20),
                "walker received a head grant instead of exact-need: count={count} soft={soft}"
            );
            for _ in 0..SMALL_BATCH_OBJECTS {
                let block = Box::<[u8; SMALL_OBJECT_BYTES]>::new_uninit();
                let _ = hint::black_box(Box::leak(block));
            }
        }
        socket.write_all(b"+").unwrap();
    }
}

pub(crate) fn hold_pool(mut socket: UnixStream) {
    // Hold 848 MiB (exact 768 + 80 MiB jemalloc classes) of the 1 GiB pool without touching
    // physical RAM so a key change starts a zygote, which waits for the 80 MiB catalogue until this
    // statement ends.
    let major: Vec<u8> = Vec::with_capacity(768 << 20);
    let minor: Vec<u8> = Vec::with_capacity(80 << 20);
    let _ = hint::black_box((&major, &minor));
    socket.write_all(b"H").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    drop((minor, major));
}

pub(crate) fn recurse(depth: usize) {
    let stack = [0_u8; 4096];
    if depth > 0 {
        recurse(depth - 1);
    }
    let _ = hint::black_box(&stack);
}

pub(crate) fn segfault() {
    let page = rustix::param::page_size();
    // SAFETY: maps one anonymous page that nothing else refers to.
    let mapped =
        unsafe { mm::mmap_anonymous(ptr::null_mut(), page, ProtFlags::empty(), MapFlags::PRIVATE) }
            .unwrap();
    // SAFETY: unmaps the page just mapped.
    unsafe { mm::munmap(mapped, page) }.unwrap();
    // SAFETY: intentional fault on the address just unmapped to verify non-stack SIGSEGV.
    let byte = unsafe { ptr::read_volatile(mapped.cast::<u8>()) };
    let _ = hint::black_box(byte);
}

/// Closes every descriptor but `calls`, and lives on.
pub(crate) fn close_grants(calls: &UnixStream) -> ! {
    for descriptor in 3..64 {
        if descriptor != calls.as_raw_fd() {
            // SAFETY: nothing in this worker uses another descriptor any more.
            let _ = unsafe { libc::close(descriptor) };
        }
    }
    loop {
        // SAFETY: `pause` allocates nothing and blocks until the pool sends `SIGKILL`.
        let _ = unsafe { libc::pause() };
    }
}

pub(crate) fn reuse_trivial(mut socket: &UnixStream) {
    let peak = u64::try_from(shukuzo_allocator::peak_bytes().unwrap()).unwrap();
    socket.write_all(&peak.to_le_bytes()).unwrap();
}

pub(crate) fn reuse_alloc_in_floor(mut socket: &UnixStream) {
    let mut buffer = crate::CBuffer::allocate(8 << 20).expect("8 MiB fits inside worker floor");
    buffer.touch(0x33);
    let peak = u64::try_from(shukuzo_allocator::peak_bytes().unwrap()).unwrap();
    drop(buffer);
    socket.write_all(&peak.to_le_bytes()).unwrap();
}

pub(crate) fn reuse_after_growth(mut socket: &UnixStream) {
    let mut buffer = crate::CBuffer::allocate(80 << 20).expect("80 MiB triggers OP_UP");
    buffer.touch(0x44);
    drop(buffer);
    assert!(
        !shukuzo_allocator::reset_to_frozen(),
        "reset_to_frozen must refuse reuse after OP_UP growth and OP_DOWN"
    );
    socket.write_all(b"G").unwrap();
}

pub(crate) fn open_descriptors() -> Vec<(i32, fs::Stat)> {
    // `fstat` inspects the process's own table directly; macOS `fdescfs` returns spurious `EBADF`
    // on concurrent `stat("/dev/fd/N")` lookups for sockets.
    let mut directory = Dir::new(File::open("/dev/fd").unwrap()).unwrap();
    let own = directory.fd().unwrap().as_raw_fd();
    let mut descriptors = Vec::new();
    for entry in &mut directory {
        let entry = entry.unwrap();
        let name = entry.file_name().to_str().unwrap();
        if let Ok(fd) = name.parse::<i32>()
            && fd != own
        {
            descriptors.push(fd);
        }
    }
    drop(directory);
    descriptors
        .into_iter()
        .map(|fd| {
            // SAFETY: `fd` was listed from this single-threaded process's `/dev/fd` (excluding the
            // closed directory descriptor) and stays open for the duration of `fstat`.
            let borrowed = unsafe { BorrowedFd::borrow_raw(fd) };
            (fd, fs::fstat(borrowed).expect("listed descriptor must stay open"))
        })
        .collect()
}

pub(crate) fn inherited() {
    assert_single_thread();
    assert_child_policy();
    assert!(testing::is_idle_class());
    let null = fs::stat("/dev/null").unwrap().st_rdev;
    let mut sockets = 0;
    let mut counts = 0;
    for (descriptor, stat) in open_descriptors() {
        let kind = FileType::from_raw_mode(stat.st_mode);
        if descriptor <= 2 {
            assert_eq!(stat.st_rdev, null, "worker descriptor {descriptor} must be /dev/null");
        } else if kind == FileType::Socket {
            sockets += 1;
        } else {
            assert_eq!(kind, FileType::RegularFile, "unexpected descriptor {descriptor}: {kind:?}");
            counts += 1;
        }
    }
    assert_eq!(sockets, 2, "a worker holds its call and its grants");
    assert_eq!(
        counts,
        usize::from(!shukuzo_platform::memory::COUNTS_ADDRESS_SPACE),
        "and its own count"
    );
}

fn assert_single_threads(workers: &[Pid]) {
    for worker in workers {
        assert_eq!(testing::threads(*worker), 1);
    }
}

pub(crate) fn node_death() {
    kill_node("node", |parent| {
        let workers = testing::children(parent);
        assert_ne!(workers.len(), 0);
        assert!(workers.len() <= pool::PER_CORE);
        assert_single_threads(&workers);
        [&[parent][..], &workers].concat()
    });
}

/// Starts this binary as a node, which reports one child. That one and all that `followers` finds
/// from it must end with the node.
pub(crate) fn kill_node<F: FnOnce(Pid) -> Vec<Pid>>(mode: &str, followers: F) {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test launches itself to observe loss of the node"
    )]
    let binary = std::env::current_exe().unwrap();
    let mut node = Command::new(binary).arg(mode).stdout(Stdio::piped()).spawn().unwrap();
    let mut bytes = [0; 4];
    node.stdout.take().unwrap().read_exact(&mut bytes).unwrap();
    let followers = followers(Pid::from_raw(i32::from_le_bytes(bytes)).unwrap());
    node.kill().unwrap();
    assert_eq!(node.wait().unwrap().signal(), Some(libc::SIGKILL));
    let runtime = Builder::new_current_thread().enable_time().build().unwrap();
    runtime.block_on(wait_orphans(&followers));
}

/// Waits until the zygote has forked its full idle burst.
async fn idle_burst(parent: Pid) {
    tokio::time::timeout(Duration::from_secs(15), async {
        // Bound: enclosed in an outer timeout; loops until the zygote forks its idle burst.
        while testing::children(parent).len() < crate::BURST {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("zygote did not reach idle burst");
}

const IDLE_WORKER_SLACK: usize =
    if shukuzo_platform::memory::COUNTS_ADDRESS_SPACE { 1 << 20 } else { 0 };

pub(crate) fn pre_fork_burst() {
    let limits = Limits { cpus: NonZero::new(3).unwrap(), ..crate::BUDGET };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (first, _, parent) = crate::take(&pool, 1).await;
            crate::finish(first).await;
            idle_burst(parent.pid).await;
            let idle = testing::children(parent.pid);
            assert_eq!(idle.len(), crate::BURST, "idle burst must stop at BURST={}", crate::BURST);
            let image = testing::counted_bytes(parent.pid);
            for worker in &idle {
                assert!(
                    testing::counted_bytes(*worker) <= image + IDLE_WORKER_SLACK,
                    "a waiting worker costs its image"
                );
            }
            assert_single_threads(&idle);
            // A worker that dies idle ends the forks ahead until another one ends a call well.
            let (next, busy, _) = crate::take(&pool, 1).await;
            let dying = *idle.iter().find(|worker| **worker != busy).unwrap();
            process::kill_process(dying, Signal::KILL).unwrap();
            wait_reaped(&[dying]).await;
            crate::finish(next).await;
            idle_burst(parent.pid).await;
            drop(pool);
        };
        let (outcome, ()) =
            tokio::join!(crate::run_supervisor(supervisor, crate::declaration, &mut output), test);
        let _ = outcome.unwrap();
    });
}

/// A statement has the stack it was promised, beyond the 8 MiB that a program starts with.
pub(crate) fn check_stack() {
    let limits = Limits {
        stack_bytes: 32 << 20,
        cpus: NonZero::new(1).unwrap(),
        pre_fork: 1,
        ..crate::BUDGET
    };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            for (command, code) in [(b'r', 0), (b'D', shukuzo_workers::zygote::EXIT_STACK)] {
                let (call, _, _) = crate::take(&pool, 1).await;
                call.request.socket().write_all(&[command]).unwrap();
                assert_eq!(call.status.await.unwrap().status.code(), Some(code));
            }
            drop(pool);
        };
        let (outcome, ()) =
            tokio::join!(crate::run_supervisor(supervisor, crate::declaration, &mut output), test);
        let _ = outcome.unwrap();
    });
}

/// Darwin empties a socket in flight that no process holds whenever another such socket closes.
pub(crate) fn check_beside_others_in_flight() {
    let limits = Limits { pre_fork: 1, ..crate::BUDGET };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let calls = async {
                for round in 0..1_000 {
                    // Every eighth call ends its worker, so workers start beside the others too.
                    let (call, _, _) = crate::take(&pool, 1).await;
                    if round % 8 == 0 {
                        crate::finish(call).await;
                    } else {
                        call.request.socket().write_all(b"R").unwrap();
                        let _ = read_u64(&call).await;
                        drop(give_back(call).await);
                    }
                }
            };
            let others = async {
                // Bound: dropped when the calls have ended.
                loop {
                    let (sender, receiver) = UnixStream::pair().unwrap();
                    shukuzo_platform::socket::send(&sender, &[0], &[receiver.as_fd()]).unwrap();
                    drop(receiver);
                    drop(sender);
                    tokio::task::yield_now().await;
                }
            };
            tokio::select! {
                () = calls => {}
                () = others => {}
            }
            drop(pool);
        };
        let supervised = crate::run_supervisor(supervisor, crate::declaration, &mut output);
        let (outcome, ()) = tokio::join!(supervised, test);
        let _ = outcome.unwrap();
    });
}

pub(crate) fn check_walk_128g() {
    let limits = Limits {
        query_memory: 140 << 30,
        query_bytes: 64 << 20,
        stack_bytes: 8 << 20,
        call_bytes: 32 << 20,
        cpus: NonZero::new(1).unwrap(),
        pre_fork: 1,
    };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (call, _, parent) = crate::take(&pool, 1).await;
            call.request.socket().write_all(b"W").unwrap();
            assert_eq!(reply(&call).await, Some(b'W'));
            let ending = call.status.await.unwrap();
            assert!(ending.status.success());
            assert!(ending.refusal.is_none());
            drop(call.request);
            call.released.await.unwrap_or(());
            assert_idle_pool(&pool, parent, &limits).await;
            drop(pool);
        };
        let (outcome, ()) =
            tokio::join!(crate::run_supervisor(supervisor, crate::declaration, &mut output), test);
        let _ = outcome.unwrap();
    });
}

pub(crate) fn check_small_6g() {
    let limits = Limits {
        query_memory: 9 << 30,
        query_bytes: 64 << 20,
        stack_bytes: 8 << 20,
        call_bytes: 32 << 20,
        cpus: NonZero::new(1).unwrap(),
        pre_fork: 1,
    };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (call, _, parent) = crate::take(&pool, 1).await;
            call.request.socket().write_all(b"S").unwrap();
            assert_eq!(reply(&call).await, Some(b'S'));
            let ending = call.status.await.unwrap();
            assert!(ending.status.success());
            assert!(ending.refusal.is_none());
            drop(call.request);
            call.released.await.unwrap_or(());
            assert_idle_pool(&pool, parent, &limits).await;
            // The serving process holds the rest, so the walker finds room for a turn and a block of the
            // address index, and less than the 42 MiB its head would add.
            let room = 36 << 20;
            let hold = pool.serving().reserve_initial().await.unwrap();
            let (walker, _, _) = crate::take(&pool, 1).await;
            walker.request.socket().write_all(b"T").unwrap();
            assert_eq!(reply(&walker).await, Some(b'R'));
            leave(&pool, &hold, room);
            walker.request.socket().write_all(b"D").unwrap();
            assert_eq!(reply(&walker).await, Some(b'D'));
            let mut exhausted_on_block = false;
            for _ in 0..128 {
                walker.request.socket().write_all(b"+").unwrap();
                match reply(&walker).await {
                    Some(b'+') => {}
                    None => {
                        exhausted_on_block = true;
                        break;
                    }
                    other => panic!("unexpected exact-need walker reply {other:?}"),
                }
                let used = room.saturating_sub(pool.free_bytes());
                let _ = hold.down(hold.granted_bytes() - used).unwrap();
            }
            assert!(exhausted_on_block, "walker did not hit the 40 MiB block within 128 turns");
            let exhausted = walker.status.await.unwrap();
            assert_eq!(exhausted.status.code(), Some(shukuzo_allocator::EXIT_ALLOCATION));
            let Some(refusal) = exhausted.refusal else {
                panic!("exact-need 40 MiB block must carry refusal figures: {exhausted:?}");
            };
            assert_eq!(refusal.budget, limits.query_memory);
            // Mapping the 40 MiB block raises count by 40 MiB and reserve by 10 MiB, so the
            // refused follow-up ask is ~48 MiB (versus 2 MiB if stopped before the block),
            // while free < 42 MiB proves the 84 MiB head grant could not fit.
            assert!(
                refusal.needed >= (40 << 20),
                "needed {} below 40 MiB block; walker stopped before mapping it: {refusal:?}",
                refusal.needed
            );
            assert!(
                refusal.free < (42 << 20),
                "free {} was not below the 42 MiB exact-need threshold: {refusal:?}",
                refusal.free
            );
            drop(walker.request);
            walker.released.await.unwrap_or(());
            drop(hold);
            assert_idle_pool(&pool, parent, &limits).await;
            drop(pool);
        };
        let (outcome, ()) =
            tokio::join!(crate::run_supervisor(supervisor, crate::declaration, &mut output), test);
        let _ = outcome.unwrap();
    });
}

/// Lets the serving process hold all that is free but `room`.
fn leave(pool: &Pool<u8>, hold: &ServingReservation, room: usize) {
    let rest = pool.free_bytes() - room;
    let filled = hold.granted_bytes() + rest - rest / 512;
    assert_eq!(hold.try_up(filled, filled), filled);
}

/// A statement that asks for more gets the bytes of kept workers before a new one starts in them.
pub(crate) fn check_ask_before_new() {
    let limits = Limits { pre_fork: 3, ..crate::BUDGET };
    for round in 0..8 {
        let (pool, supervisor) = pool::channel(&limits, crate::LARGE_KEY).unwrap();
        let mut output = Vec::new();
        Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let test = async {
                let (asker, _, parent) = crate::take(&pool, crate::LARGE_KEY).await;
                // Bound: the pool forks two spare workers of the idle budget.
                while testing::children(parent.pid).len() < 3 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let hold = pool.serving().reserve_initial().await.unwrap();
                leave(&pool, &hold, 195 << 20);
                asker.request.socket().write_all(b"c").unwrap();
                let grown = async {
                    assert_eq!(reply(&asker).await, Some(b'c'));
                    crate::finish(asker).await;
                };
                let next = async {
                    tokio::time::sleep(Duration::from_micros(250 * round)).await;
                    let (next, _, _) = crate::take(&pool, crate::LARGE_KEY).await;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    crate::finish(next).await;
                };
                let ((), ()) = tokio::join!(grown, next);
                drop((hold, pool));
            };
            let supervised = crate::run_supervisor(supervisor, crate::declaration, &mut output);
            let (outcome, ()) = tokio::join!(supervised, test);
            let _ = outcome.unwrap();
        });
    }
}

/// The bytes of a refused statement go to the one that has waited longer.
pub(crate) fn check_ask_after_refused() {
    let limits = Limits { pre_fork: 1, ..crate::BUDGET };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (first, _, _) = crate::take(&pool, 1).await;
            let (second, _, _) = crate::take(&pool, 1).await;
            let (older, _, _) = crate::take(&pool, 1).await;
            let hold = pool.serving().reserve_initial().await.unwrap();
            leave(&pool, &hold, 232 << 20);
            older.request.socket().write_all(b"c").unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
            let (younger, _, _) = crate::take(&pool, 1).await;
            // Its buffer grows: refused more bytes in place, it asks again for a new place.
            younger.request.socket().write_all(b"E").unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
            let (last, _, _) = crate::take(&pool, 1).await;
            crate::finish(first).await;
            crate::finish(second).await;
            let refused = async {
                let ending = younger.status.await.unwrap();
                assert!(ending.refusal.is_some());
                drop(younger.request);
            };
            let answers = async { tokio::join!(reply(&older), refused) };
            let (answer, ()) =
                tokio::time::timeout(Duration::from_secs(15), answers).await.unwrap();
            assert_eq!(answer, Some(b'c'));
            crate::finish(older).await;
            crate::finish(last).await;
            drop((hold, pool));
        };
        let (outcome, ()) =
            tokio::join!(crate::run_supervisor(supervisor, crate::declaration, &mut output), test);
        let _ = outcome.unwrap();
    });
}

/// The calls of all generations share the memory: one gets the bytes of the newer spares, and one
/// waits for the bytes of an older call.
pub(crate) fn check_asks_across_generations() {
    let limits = Limits { pre_fork: 5, ..crate::BUDGET };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (older, _, _) = crate::take(&pool, 1).await;
            crate::renew(&pool, crate::LARGE_KEY).await;
            let (newer, _, parent) = crate::take(&pool, crate::LARGE_KEY).await;
            // Bound: beside the two that run, the pool forks three spare workers.
            while testing::children(parent.pid).len() < 4 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let hold = pool.serving().reserve_initial().await.unwrap();
            leave(&pool, &hold, 100 << 20);
            older.request.socket().write_all(b"c").unwrap();
            assert_eq!(reply(&older).await, Some(b'c'));
            newer.request.socket().write_all(b"c").unwrap();
            let end = async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                crate::finish(older).await;
            };
            let (answer, ()) = tokio::join!(reply(&newer), end);
            assert_eq!(answer, Some(b'c'));
            crate::finish(newer).await;
            drop((hold, pool));
        };
        let (outcome, ()) =
            tokio::join!(crate::run_supervisor(supervisor, crate::declaration, &mut output), test);
        let _ = outcome.unwrap();
    });
}

/// Declarations that arrive when the test sends them, but for the first key.
fn declared_by(
    loads: tokio::sync::mpsc::UnboundedSender<UnixStream>,
) -> impl FnMut(&u8) -> std::io::Result<UnixStream> {
    move |key| {
        let (mut writer, reader) = UnixStream::pair()?;
        if *key == 1 {
            writer.write_all(&[1])?;
        } else {
            loads.send(writer).unwrap();
        }
        Ok(reader)
    }
}

/// The next generation loads again when anybody else lacks its memory: the serving process, a call
/// that grows, whatever runs beside it, or one that waits for a worker.
pub(crate) fn check_load_gives_way() {
    let limits = Limits { pre_fork: 1, ..crate::BUDGET };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let (loads, mut loading) = tokio::sync::mpsc::unbounded_channel::<UnixStream>();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (older, _, _) = crate::take(&pool, 1).await;
            let (call, _, _) = crate::take(&pool, 1).await;
            let hold = pool.serving().reserve_initial().await.unwrap();
            pool.finalized(2);
            let first = loading.recv().await.unwrap();
            leave(&pool, &hold, 10 << 20);
            let more = hold.granted_bytes() + (40 << 20);
            assert_eq!(hold.up(more, more).await, more);
            assert_eq!(hold.down(64 << 20).unwrap(), 64 << 20);
            let second = loading.recv().await.unwrap();
            leave(&pool, &hold, 225 << 20);
            call.request.socket().write_all(b"c").unwrap();
            assert_eq!(reply(&call).await, Some(b'c'));
            crate::finish(call).await;
            let third = loading.recv().await.unwrap();
            leave(&pool, &hold, 80 << 20);
            crate::finish(crate::take(&pool, 1).await.0).await;
            let mut fourth = loading.recv().await.unwrap();
            fourth.write_all(&[2]).unwrap();
            assert_eq!(hold.down(64 << 20).unwrap(), 64 << 20);
            crate::renew(&pool, 2).await;
            crate::finish(older).await;
            drop((first, second, third, hold, pool));
        };
        let supervised = crate::run_supervisor(supervisor, declared_by(loads), &mut output);
        let both = async { tokio::join!(supervised, test) };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(15), both).await.unwrap();
        assert_eq!(outcome.unwrap().len(), 2);
    });
    let report = String::from_utf8(output).unwrap();
    assert!(!report.contains("query zygote reload failed"), "{report}");
}

/// A loader failure returns the memory reserved for the next generation before the retry pause.
pub(crate) fn check_reload_error_releases_memory() {
    let limits = Limits { pre_fork: 0, ..crate::BUDGET };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let (failed, mut saw_failure) = tokio::sync::mpsc::unbounded_channel();
    let mut once = true;
    let load = move |key: &u8| {
        if *key == 2 && once {
            once = false;
            failed.send(()).unwrap();
            return Err(std::io::Error::other("simulated declaration error"));
        }
        crate::declaration(key)
    };
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (call, _, first) = crate::take(&pool, 1).await;
            crate::finish(call).await;
            assert_idle_pool(&pool, first, &limits).await;
            let hold = pool.serving().reserve_initial().await.unwrap();
            leave(&pool, &hold, 80 << 20);
            pool.finalized(2);
            saw_failure.recv().await.unwrap();
            // During the retry pause, the loader's reserved memory must already be back in the pool.
            let more = hold.granted_bytes() + (64 << 20);
            assert_eq!(hold.try_up(more, more), more);
            assert_eq!(hold.down(64 << 20).unwrap(), 64 << 20);
            crate::renew(&pool, 2).await;
            drop((hold, pool));
        };
        let supervised = crate::run_supervisor(supervisor, load, &mut output);
        let both = async { tokio::join!(supervised, test) };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(15), both).await.unwrap();
        assert_eq!(outcome.unwrap().len(), 2);
    });
}

/// The next generation loads in the memory of the last one where they do not fit beside each other.
pub(crate) fn check_load_in_place() {
    let limits = Limits { pre_fork: 0, ..crate::BUDGET };
    let (pool, supervisor) = pool::channel(&limits, crate::LARGE_KEY).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (call, _, last) = crate::take(&pool, crate::LARGE_KEY).await;
            crate::finish(call).await;
            assert_idle_pool(&pool, last, &limits).await;
            let hold = pool.serving().reserve_initial().await.unwrap();
            leave(&pool, &hold, 20 << 20);
            pool.finalized(2);
            wait_reaped(&[last.pid]).await;
            assert_eq!(hold.down(64 << 20).unwrap(), 64 << 20);
            crate::finish(crate::take(&pool, 2).await.0).await;
            drop((hold, pool));
        };
        let supervised = crate::run_supervisor(supervisor, crate::declaration, &mut output);
        let both = async { tokio::join!(supervised, test) };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(15), both).await.unwrap();
        assert_eq!(outcome.unwrap().len(), 2);
    });
}

/// A pool that closes answers the serving process until its last call has ended, and leaves no
/// process behind.
pub(crate) fn check_close() {
    let limits = Limits { pre_fork: 1, ..crate::BUDGET };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let (loads, mut loading) = tokio::sync::mpsc::unbounded_channel::<UnixStream>();
    let others = testing::children(process::getpid());
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (call, _, _) = crate::take(&pool, 1).await;
            let hold = pool.serving().reserve_initial().await.unwrap();
            pool.finalized(2);
            let declaration = loading.recv().await.unwrap();
            leave(&pool, &hold, 10 << 20);
            drop(pool);
            tokio::time::sleep(Duration::from_millis(200)).await;
            let more = hold.granted_bytes() + (100 << 20);
            assert_eq!(hold.up(more, more).await, more);
            assert!(call.status.await.unwrap().preempted);
            drop((hold, declaration));
        };
        let supervised = async {
            let ended = crate::run_supervisor(supervisor, declared_by(loads), &mut output).await;
            assert_eq!(testing::children(process::getpid()), others);
            ended
        };
        let both = async { tokio::join!(supervised, test) };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(5), both).await.unwrap();
        assert_eq!(outcome.unwrap().len(), 1);
    });
}

/// A worker that is dead when its ask is answered ends its call with its own status.
pub(crate) fn check_dead_asker() {
    let limits = Limits { pre_fork: 1, ..crate::BUDGET };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (running, _, _) = crate::take(&pool, 1).await;
            let (asker, pid, parent) = crate::take(&pool, 1).await;
            let hold = pool.serving().reserve_initial().await.unwrap();
            leave(&pool, &hold, 232 << 20);
            asker.request.socket().write_all(b"c").unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
            // A stopped zygote reports the end only after the ask was answered.
            process::kill_process(parent.pid, Signal::STOP).unwrap();
            process::kill_process(pid, Signal::KILL).unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
            drop(hold);
            tokio::time::sleep(Duration::from_millis(200)).await;
            process::kill_process(parent.pid, Signal::CONT).unwrap();
            let ending = asker.status.await.expect("a call must end with its dead worker");
            assert_eq!(ending.status.signal(), Some(libc::SIGKILL));
            drop(asker.request);
            crate::finish(running).await;
            drop(pool);
        };
        let (outcome, ()) =
            tokio::join!(crate::run_supervisor(supervisor, crate::declaration, &mut output), test);
        let _ = outcome.unwrap();
    });
}

pub(crate) async fn reply(call: &Call) -> Option<u8> {
    let request = Arc::clone(&call.request);
    tokio::task::spawn_blocking(move || {
        let mut answer = [0];
        request.socket().read_exact(&mut answer).ok()?;
        Some(answer[0])
    })
    .await
    .unwrap()
}

async fn assert_idle_pool(pool: &Pool<u8>, parent: Zygote, limits: &Limits) {
    let image = parent.image;
    let image_cost = pool::charge(image).unwrap();
    let Ok(()) = tokio::time::timeout(Duration::from_secs(15), async {
        // Bound: enclosed in an outer timeout; waits until in-flight warm forks/reaps settle.
        loop {
            let held = (1 + testing::children(parent.pid).len()) * image_cost;
            if pool.free_bytes() + held == limits.query_memory {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    else {
        panic!(
            "idle pool bytes did not conserve query_memory {}: free={}, children={}, image={image}",
            limits.query_memory,
            pool.free_bytes(),
            testing::children(parent.pid).len()
        );
    };
}

async fn read_u64(call: &Call) -> u64 {
    let request = Arc::clone(&call.request);
    tokio::task::spawn_blocking(move || {
        let mut raw = [0_u8; 8];
        request.socket().read_exact(&mut raw).unwrap();
        u64::from_le_bytes(raw)
    })
    .await
    .unwrap()
}

/// Ends `call` as the node does: its socket goes back once the worker's last word is read.
async fn give_back(call: Call) -> (Arc<Request>, oneshot::Receiver<()>) {
    let request = Arc::clone(&call.request);
    let word = tokio::task::spawn_blocking(move || {
        let mut word = [1_u8; 4];
        request.socket().read_exact(&mut word).map(|()| word).ok()
    });
    match word.await.unwrap() {
        Some(word) => {
            assert_eq!(word, [0; 4]);
            call.returned.send(()).unwrap();
        }
        None => drop(call.returned),
    }
    assert!(call.status.await.unwrap().status.success());
    (call.request, call.released)
}

#[derive(Clone, Copy)]
enum ReuseOp {
    Trivial,
    AllocInFloor,
    Grow,
}

async fn run_reuse(pool: &Pool<u8>, key: u8, op: ReuseOp) -> (Pid, Zygote, u64) {
    let (call, pid, parent) = crate::take(pool, key).await;
    let byte = match op {
        ReuseOp::Trivial => b'R',
        ReuseOp::AllocInFloor => b'A',
        ReuseOp::Grow => b'G',
    };
    call.request.socket().write_all(&[byte]).unwrap();
    let peak = match op {
        ReuseOp::Grow => {
            assert_eq!(reply(&call).await, Some(b'G'));
            0
        }
        ReuseOp::AllocInFloor | ReuseOp::Trivial => read_u64(&call).await,
    };
    let (request, released) = give_back(call).await;
    drop(request);
    released.await.unwrap_or(());
    (pid, parent, peak)
}

pub(crate) fn check_clean_reuse() {
    let limits = Limits {
        query_memory: 512 << 20,
        query_bytes: 24 << 20,
        stack_bytes: 8 << 20,
        call_bytes: 32 << 20,
        cpus: NonZero::new(1).unwrap(),
        pre_fork: 1,
    };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (first, parent, _) = run_reuse(&pool, 1, ReuseOp::Trivial).await;
            assert_idle_pool(&pool, parent, &limits).await;
            let warm_free = pool.free_bytes();
            let (held, pid, _) = crate::take(&pool, 1).await;
            assert_eq!(pid, first);
            held.request.socket().write_all(b"R").unwrap();
            let _ = read_u64(&held).await;
            let (request, released) = give_back(held).await;
            assert_eq!(pool.free_bytes(), warm_free - pool::charge(limits.call_bytes).unwrap());
            for round in 1..100_usize {
                let (pid, zygote, _) = run_reuse(&pool, 1, ReuseOp::Trivial).await;
                assert_eq!((pid, zygote), (first, parent), "round {round}");
            }
            drop(request);
            released.await.unwrap_or(());
            assert_eq!(pool.free_bytes(), warm_free);

            let (high_pid, _, high) = run_reuse(&pool, 1, ReuseOp::AllocInFloor).await;
            let (low_pid, _, low) = run_reuse(&pool, 1, ReuseOp::Trivial).await;
            assert_eq!((high_pid, low_pid), (first, first));
            assert!(low < 1 << 20, "trivial reuse must stay near frozen baseline: low={low}");
            assert!(high >= low + (6 << 20), "peak bled across reuse: high={high}, low={low}");

            let (grown, _, _) = run_reuse(&pool, 1, ReuseOp::Grow).await;
            assert_eq!(grown, first);
            wait_reaped(&[grown]).await;
            let (fresh, _, _) = run_reuse(&pool, 1, ReuseOp::Trivial).await;
            assert_ne!(fresh, grown, "growth must force worker exit");
            assert_idle_pool(&pool, parent, &limits).await;

            // What a call left unread goes with its worker.
            let (call, unread, _) = crate::take(&pool, 1).await;
            assert_eq!(unread, fresh);
            call.request.socket().write_all(b"R").unwrap();
            assert!(reply(&call).await.is_some());
            drop((call.returned, call.request));
            assert!(call.status.await.unwrap().status.success());
            wait_reaped(&[unread]).await;

            // The pool stops a worker that it can hear no more.
            let (call, unheard, _) = crate::take(&pool, 1).await;
            call.request.socket().write_all(b"C").unwrap();
            assert_eq!(call.status.await.unwrap().status.signal(), Some(libc::SIGKILL));
            drop((call.returned, call.request));
            wait_reaped(&[unheard]).await;

            let (old_pid, old_parent, _) = run_reuse(&pool, 1, ReuseOp::Trivial).await;
            crate::renew(&pool, 2).await;
            let (new_pid, new_parent, _) = run_reuse(&pool, 2, ReuseOp::Trivial).await;
            assert_ne!(new_parent, old_parent);
            assert_ne!(new_pid, old_pid);
            wait_reaped(&[old_pid, old_parent.pid]).await;
            let (pid, parent, _) = run_reuse(&pool, 2, ReuseOp::Trivial).await;
            assert_eq!((pid, parent), (new_pid, new_parent));
            assert_idle_pool(&pool, parent, &limits).await;

            // Clean workers stay past the pre-fork count until a call needs their memory.
            let mut pairs = Vec::new();
            for _ in 0..2 {
                let calls = [crate::take(&pool, 2).await, crate::take(&pool, 2).await];
                pairs.push(calls.each_ref().map(|(_, pid, _)| pid.as_raw_nonzero()));
                for (call, _, _) in calls {
                    call.request.socket().write_all(b"R").unwrap();
                    let _ = read_u64(&call).await;
                    let (request, released) = give_back(call).await;
                    drop(request);
                    released.await.unwrap_or(());
                }
                pairs.last_mut().unwrap().sort_unstable();
            }
            assert_eq!(pairs[0], pairs[1]);
            let (call, grown, _) = crate::take(&pool, 2).await;
            let kept = pairs[0].into_iter().find(|pid| *pid != grown.as_raw_nonzero()).unwrap();
            call.request.socket().write_all(b"g").unwrap();
            let ending = call.status.await.unwrap();
            assert_eq!(ending.status.code(), Some(shukuzo_allocator::EXIT_ALLOCATION));
            drop(call.request);
            wait_reaped(&[grown, Pid::from_raw(kept.get()).unwrap()]).await;
            assert_idle_pool(&pool, parent, &limits).await;
            drop(pool);
        };
        let (outcome, ()) =
            tokio::join!(crate::run_supervisor(supervisor, crate::declaration, &mut output), test);
        let _ = outcome.unwrap();
    });
}

async fn exhaust(pool: &Pool<u8>, key: u8) {
    let (call, _, _) = crate::take(pool, key).await;
    call.request.socket().write_all(b"g").unwrap();
    let ending = call.status.await.unwrap();
    assert_eq!(ending.status.code(), Some(shukuzo_allocator::EXIT_ALLOCATION));
    let Some(refusal) = ending.refusal else {
        panic!("exhaustion must carry refusal figures: {ending:?}");
    };
    assert_eq!(refusal.budget, crate::BUDGET.query_memory);
    assert!(refusal.needed >= shukuzo_allocator::GRANT_BYTES);
    let needed = pool::charge(refusal.needed).unwrap();
    assert!(refusal.free < needed);
}

async fn simultaneous(pool: &Pool<u8>) {
    let mut active = Vec::new();
    for _ in 0..4 {
        active.push(crate::take(pool, 2).await);
    }
    for (call, _, _) in &active {
        call.request.socket().write_all(b"c").unwrap();
    }
    // The budget has room for two of them at a time.
    let mut answers = tokio::task::JoinSet::new();
    for (call, _, _) in active {
        let _ = answers.spawn(async move {
            assert_eq!(reply(&call).await, Some(b'c'));
            crate::finish(call).await;
        });
    }
    let _ = answers.join_all().await;
}

async fn outgrow_together(pool: &Pool<u8>) {
    let (older, _, _) = crate::take(pool, 2).await;
    let (younger, _, _) = crate::take(pool, 2).await;
    for call in [&older, &younger] {
        call.request.socket().write_all(b"g").unwrap();
    }
    let refused = younger.status.await.unwrap();
    assert_eq!(refused.status.code(), Some(shukuzo_allocator::EXIT_ALLOCATION));
    assert!(refused.refusal.is_some());
    drop(younger.request);
    let alone = older.status.await.unwrap();
    assert_eq!(alone.status.code(), Some(shukuzo_allocator::EXIT_ALLOCATION));
    let held = alone.refusal.unwrap().held;
    assert!(held > crate::BUDGET.query_memory / 4 * 3, "the older got {held} bytes only");
}

async fn check_non_data_failure(pool: &Pool<u8>, parent: Zygote) {
    let (call, _, _) = crate::take(pool, 2).await;
    call.request.socket().write_all(b"f").unwrap();
    assert_eq!(reply(&call).await, Some(b'f'));
    call.request.socket().write_all(b"x").unwrap();
    let ending = call.status.await.unwrap();
    assert!(ending.status.success());
    assert!(ending.refusal.is_none());
    drop(call.request);
    call.released.await.unwrap_or(());
    assert_idle_pool(pool, parent, &crate::BUDGET).await;
}

async fn check_map_unmap(pool: &Pool<u8>, parent: Zygote) {
    let (call, _, _) = crate::take(pool, 2).await;
    call.request.socket().write_all(b"u").unwrap();
    assert_eq!(reply(&call).await, Some(b'1'));
    call.request.socket().write_all(b"d").unwrap();
    assert_eq!(reply(&call).await, Some(b'2'));
    let free_at_two = pool.free_bytes();
    call.request.socket().write_all(b"x").unwrap();
    let ending = call.status.await.unwrap();
    assert!(ending.status.success());
    let first = ending.refusal.unwrap();
    assert_eq!(first.held, parent.image + crate::BUDGET.query_bytes);
    assert_eq!(first.free, free_at_two);
    drop(call.request);
    call.released.await.unwrap_or(());
    assert_idle_pool(pool, parent, &crate::BUDGET).await;
}

async fn check_map_fixed(pool: &Pool<u8>, parent: Zygote) {
    let (call, _, _) = crate::take(pool, 2).await;
    call.request.socket().write_all(b"F").unwrap();
    assert_eq!(reply(&call).await, Some(b'1'));
    call.request.socket().write_all(b"d").unwrap();
    assert_eq!(reply(&call).await, Some(b'2'));
    call.request.socket().write_all(b"x").unwrap();
    let ending = call.status.await.unwrap();
    assert!(ending.status.success());
    drop(call.request);
    call.released.await.unwrap_or(());
    assert_idle_pool(pool, parent, &crate::BUDGET).await;
}

async fn check_large_catalogue_under_held_pool(pool: &Pool<u8>) {
    // Hold almost the whole 1 GiB pool in one statement while changing to the 80 MiB catalogue.
    let (holder, _, holder_parent) = crate::take(pool, 3).await;
    holder.request.socket().write_all(b"H").unwrap();
    assert_eq!(reply(&holder).await, Some(b'H'));
    let next = crate::renew(pool, crate::LARGE_KEY);
    tokio::pin!(next);
    // While the holder occupies the pool, the new zygote must spawn and wait for its catalogue.
    let self_pid = process::getpid();
    tokio::time::timeout(Duration::from_secs(15), async {
        // Bound: enclosed in an outer timeout; loops until the replacement zygote appears.
        loop {
            if testing::children(self_pid).into_iter().any(|pid| pid != holder_parent.pid) {
                break;
            }
            tokio::select! {
                _ = &mut next => panic!("large catalogue started while pool was held"),
                () = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
        }
    })
    .await
    .expect("new zygote must pass start reservation and wait inside handshake while pool is held");
    // End the holder; the waiting zygote now finishes loading and serves statements.
    holder.request.socket().write_all(b"x").unwrap();
    assert!(holder.status.await.unwrap().status.success());
    drop(holder.request);
    next.await;
    let (call, pid, parent) = crate::take(pool, crate::LARGE_KEY).await;
    assert!(parent.image >= crate::LARGE_CATALOGUE, "image {} without catalogue", parent.image);
    let image = testing::counted_bytes(parent.pid);
    for sibling in testing::children(parent.pid) {
        if sibling != pid {
            assert!(testing::counted_bytes(sibling) <= image + IDLE_WORKER_SLACK);
        }
    }
    crate::finish(call).await;
    wait_reaped(&[holder_parent.pid]).await;
    assert_idle_pool(pool, parent, &crate::BUDGET).await;
}

async fn full(pool: &Pool<u8>, key: u8) -> (Call, Pid, Zygote) {
    let (call, pid, parent) = crate::take(pool, key).await;
    call.request.socket().write_all(b"m").unwrap();
    assert_eq!(reply(&call).await, Some(b'm'));
    (call, pid, parent)
}

pub(crate) async fn wait_reaped(pids: &[Pid]) {
    wait_gone(pids, |_| ()).await;
}

/// Waits for processes whose parent has ended, which this process reaps where it adopts them.
async fn wait_orphans(pids: &[Pid]) {
    wait_gone(pids, |pid| match process::waitpid(Some(pid), WaitOptions::NOHANG) {
        Ok(_) | Err(Errno::CHILD) => {}
        Err(error) => panic!("wait failed for {pid:?}: {error}"),
    })
    .await;
}

async fn wait_gone(pids: &[Pid], reap: impl Fn(Pid)) {
    tokio::time::timeout(Duration::from_secs(15), async {
        for &pid in pids {
            // Bound: enclosed in an outer timeout; waits until the exited process is reaped.
            while process::test_kill_process(pid) != Err(Errno::SRCH) {
                reap(pid);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
    })
    .await
    .expect("processes did not exit and get reaped");
}

async fn replace(pool: &Pool<u8>, first: Zygote) {
    let mut calls = Vec::new();
    for _ in 0..4 {
        let (call, pid, _) = full(pool, 2).await;
        calls.push((call, pid));
    }
    assert!(testing::children(first.pid).len() <= pool::PER_CORE);
    let mut next_parent = first;
    for turn in 0..4 {
        let (old, old_pid) = calls.remove(0);
        crate::finish(old).await;
        wait_reaped(&[old_pid]).await;
        crate::renew(pool, 3).await;
        let (next, pid, current) = full(pool, 3).await;
        next_parent = current;
        calls.push((next, pid));
        let total = testing::children(first.pid).len() + testing::children(current.pid).len();
        assert!(
            total <= pool::PER_CORE,
            "exceeded PER_CORE={} on turn {turn} (total {total})",
            pool::PER_CORE
        );
    }
    let pids: Vec<Pid> = calls.iter().map(|(_, pid)| *pid).collect();
    drop(calls);
    wait_reaped(&pids).await;
    wait_reaped(&[first.pid]).await;
    assert_idle_pool(pool, next_parent, &crate::BUDGET).await;
    exhaust(pool, 3).await;
    assert_idle_pool(pool, next_parent, &crate::BUDGET).await;
}

pub(crate) async fn exits(pool: &Pool<u8>, parent: Zygote) {
    assert_idle_pool(pool, parent, &crate::BUDGET).await;
    exhaust(pool, 2).await;
    assert_idle_pool(pool, parent, &crate::BUDGET).await;
    simultaneous(pool).await;
    assert_idle_pool(pool, parent, &crate::BUDGET).await;
    outgrow_together(pool).await;
    assert_idle_pool(pool, parent, &crate::BUDGET).await;
    check_non_data_failure(pool, parent).await;
    check_map_unmap(pool, parent).await;
    // Address space that no access reaches counts at once on macOS, so nothing exceeds the limit.
    if !shukuzo_platform::memory::COUNTS_ADDRESS_SPACE {
        check_map_fixed(pool, parent).await;
    }
    // Stack guard-page faults exit with EXIT_STACK (no abnormal line); non-stack SIGSEGV
    // terminates by SIGSEGV and logs once even when repeated.
    for command in b"xrrssx" {
        let (call, _, _) = crate::take(pool, 2).await;
        call.request.socket().write_all(&[*command]).unwrap();
        let status = call.status.await.unwrap().status;
        match *command {
            b'r' => assert_eq!(status.code(), Some(shukuzo_workers::zygote::EXIT_STACK)),
            b's' => assert_eq!(status.signal(), Some(libc::SIGSEGV)),
            _ => assert!(status.success()),
        }
    }
    let mut active = Vec::new();
    for _ in 0..3 {
        active.push(full(pool, 2).await.0);
    }
    // This one reads no socket again, so only a signal ends it.
    let (busy, _, _) = crate::take(pool, 2).await;
    busy.request.socket().write_all(b"h").unwrap();
    active.push(busy);
    let workers = testing::children(parent.pid);
    assert!(workers.len() <= pool::PER_CORE);
    assert_single_threads(&workers);
    process::kill_process(parent.pid, Signal::KILL).unwrap();
    for call in active {
        let _ = call.status.await.unwrap_err();
    }
    let (next, _, replacement) = crate::take(pool, 2).await;
    assert_ne!(replacement, parent);
    wait_reaped(&[parent.pid]).await;
    wait_orphans(&workers).await;
    crate::finish(next).await;
    assert_idle_pool(pool, replacement, &crate::BUDGET).await;
    // Kill a retiring zygote and verify the current generation continues unaffected.
    let (old, _, _) = crate::take(pool, 2).await;
    crate::renew(pool, 4).await;
    let (live, _, current) = crate::take(pool, 4).await;
    let old_workers = testing::children(replacement.pid);
    process::kill_process(replacement.pid, Signal::KILL).unwrap();
    let _ = old.status.await.unwrap_err();
    drop(old.request);
    let (other, _, same) = crate::take(pool, 4).await;
    assert_eq!(same, current);
    crate::finish(live).await;
    crate::finish(other).await;
    wait_reaped(&[replacement.pid]).await;
    wait_orphans(&old_workers).await;
    assert_idle_pool(pool, current, &crate::BUDGET).await;
    crate::renew(pool, 2).await;
    let (ready, _, gen2) = crate::take(pool, 2).await;
    crate::finish(ready).await;
    wait_reaped(&[current.pid]).await;
    replace(pool, gen2).await;
    check_large_catalogue_under_held_pool(pool).await;
}
