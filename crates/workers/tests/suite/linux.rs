use core::num::NonZero;
use core::{hint, ptr};
use std::fs;
use std::io::{Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt as _;
use std::process::{Command, Stdio};
use std::sync::Arc;

use rustix::io::Errno;
use rustix::mm::{self, MapFlags, ProtFlags};
use rustix::process::{self, Pid, Resource, Rlimit, Signal, WaitOptions};
use shukuzo_workers::pool::{self, Call, Limits, Pool};
use tokio::runtime::Builder;

fn proc_kib(pid: Option<Pid>, key: &str) -> usize {
    let path = match pid {
        Some(pid) => format!("/proc/{}/status", pid.as_raw_pid()),
        None => String::from("/proc/self/status"),
    };
    let status = fs::read_to_string(path).unwrap();
    let line = status.lines().find(|line| line.starts_with(key)).unwrap();
    line.split_ascii_whitespace().nth(1).unwrap().parse().unwrap()
}

fn proc_soft_data_limit(pid: Pid) -> usize {
    let limits = fs::read_to_string(format!("/proc/{}/limits", pid.as_raw_pid())).unwrap();
    let line = limits.lines().find(|line| line.starts_with("Max data size")).unwrap();
    let rest = line.strip_prefix("Max data size").unwrap().trim_ascii_start();
    rest.split_ascii_whitespace().next().unwrap().parse().unwrap()
}

fn proc_sched_policy() -> u32 {
    let stat = fs::read_to_string("/proc/self/stat").unwrap();
    let after = stat.rsplit_once(')').unwrap().1;
    // Field 3 is index 0 after ')'; field 41 is scheduling policy (index 38).
    after.split_ascii_whitespace().nth(38).unwrap().parse().unwrap()
}

pub(crate) fn assert_zygote_dumpable() {
    // SAFETY: PR_GET_DUMPABLE takes no pointers and reads the calling process flag.
    let dumpable = unsafe { libc::prctl(libc::PR_GET_DUMPABLE, 0, 0, 0, 0) };
    assert_eq!(dumpable, 1, "zygote must stay dumpable");
}

fn assert_single_thread() {
    assert_eq!(
        fs::read_dir("/proc/self/task").unwrap().count(),
        1,
        "worker must remain single-threaded (no jemalloc background thread)"
    );
}

fn assert_settle_bounds(floor: usize, want: usize) {
    let count = shukuzo_allocator::data_bytes().unwrap();
    let soft = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    let head = shukuzo_allocator::HEAD_BYTES.max(count / 128);
    assert!(soft >= count + want, "soft limit {soft} below count+want {}", count + want);
    if soft > floor {
        let ceiling = count + want + 2 * head;
        assert!(soft < ceiling, "soft limit {soft} reached two heads above count+want ({ceiling})");
    }
}

pub(crate) fn compete(mut socket: UnixStream) {
    // 300 MiB per worker: at most two of four simultaneous askers can fit in a 1 GiB budget.
    let bytes: Vec<u8> = Vec::with_capacity(300 << 20);
    socket.write_all(b"c").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    let _ = hint::black_box(bytes);
}

pub(crate) fn grow(mut hold: Option<UnixStream>) {
    let initial = process::getrlimit(Resource::Data).current.unwrap();
    let mut blocks = Vec::new();
    for _ in 0..=crate::BUDGET.query_memory >> 20 {
        blocks.push(vec![1_u8; 1 << 20]);
        let _ = hint::black_box(&blocks);
        if let Some(socket) = &mut hold {
            let vm_bytes = shukuzo_allocator::data_bytes().unwrap();
            if vm_bytes + (4 << 20) >= usize::try_from(initial).unwrap() {
                // Reserve past the admitted limit without touching the granted pages.
                let reserved: Vec<u8> = Vec::with_capacity(32 << 20);
                assert!(process::getrlimit(Resource::Data).current.unwrap() > initial);
                let _ = hint::black_box(&reserved);
                socket.write_all(b"m").unwrap();
                loop {
                    std::thread::park();
                }
            }
        }
    }
}

pub(crate) fn c_malloc_grant(mut socket: UnixStream) {
    let initial = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    // Fill close to the admitted limit, then allocate past it with direct C malloc.
    let mut filler = Vec::new();
    while shukuzo_allocator::data_bytes().unwrap() + (8 << 20) < initial {
        filler.push(vec![1_u8; 2 << 20]);
    }
    let mut cbuf = crate::CBuffer::allocate(32 << 20).expect("C malloc past limit must be granted");
    cbuf.touch(0x42);
    assert_single_thread();
    assert_settle_bounds(initial, 0);
    let raised = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    assert!(raised > initial, "C malloc did not raise soft limit: {raised} <= {initial}");
    socket.write_all(b"C").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    drop(cbuf);
    let _ = hint::black_box(&filler);
}

pub(crate) fn non_data_failure(mut socket: UnixStream) {
    let before = process::getrlimit(Resource::Data).current.unwrap();
    let vm_size = u64::try_from(proc_kib(None, "VmSize:") * 1024).unwrap();
    let as_limit = vm_size + (2 << 20);
    process::setrlimit(Resource::As, Rlimit { current: Some(as_limit), maximum: Some(as_limit) })
        .unwrap();
    // Request 128 MiB (fits in the pool, settles once, fails RLIMIT_AS, then settles down).
    let attempt = crate::CBuffer::allocate(128 << 20);
    assert!(attempt.is_none(), "mapping must fail under RLIMIT_AS");
    let after = process::getrlimit(Resource::Data).current.unwrap();
    assert_eq!(after, before, "failed mapping must restore soft RLIMIT_DATA");
    socket.write_all(b"f").unwrap();
    socket.read_exact(&mut [0]).unwrap();
}

pub(crate) fn map_unmap(mut socket: UnixStream) {
    let initial = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    let big = vec![0x7F_u8; 128 << 20];
    let _ = hint::black_box(&big);
    assert_single_thread();
    assert_settle_bounds(initial, 0);
    let raised = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    assert!(raised > initial, "128 MiB allocation did not trigger a grant");
    socket.write_all(b"1").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    drop(big);
    assert_single_thread();
    assert_settle_bounds(initial, 0);
    let after = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    assert_eq!(after, initial, "unmap must lower soft RLIMIT_DATA back to initial");
    // Exercise the public granted() primitive directly over a raw anonymous mapping.
    let direct = 80 << 20;
    assert!(!shukuzo_allocator::settle(crate::BUDGET.query_memory));
    assert!(shukuzo_allocator::settle(direct));
    let reserved = process::getrlimit(Resource::Data).current;
    assert!(shukuzo_allocator::settle(1));
    assert_eq!(process::getrlimit(Resource::Data).current, reserved);
    assert!(!shukuzo_allocator::settle(crate::BUDGET.query_memory));
    assert!(shukuzo_allocator::settle(0));
    assert_eq!(process::getrlimit(Resource::Data).current, Some(u64::try_from(initial).unwrap()));
    let mapped = shukuzo_allocator::granted(direct, || {
        assert!(shukuzo_allocator::settle(0));
        assert_eq!(process::getrlimit(Resource::Data).current, reserved);
        let prot = ProtFlags::READ | ProtFlags::WRITE;
        // SAFETY: anonymous private mapping with kernel-chosen address.
        unsafe { mm::mmap_anonymous(ptr::null_mut(), direct, prot, MapFlags::PRIVATE) }
    })
    .expect("direct granted() mapping must succeed");
    assert_settle_bounds(initial, 0);
    assert!(
        usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap() > initial
    );
    // SAFETY: unmaps the exact mapping just created above.
    unsafe { mm::munmap(mapped, direct) }.unwrap();
    assert!(shukuzo_allocator::settle(0));
    assert_settle_bounds(initial, 0);
    assert_eq!(
        usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap(),
        initial,
        "settle(0) after munmap must restore soft RLIMIT_DATA"
    );
    socket.write_all(b"2").unwrap();
    socket.read_exact(&mut [0]).unwrap();
}

pub(crate) fn vec_push(mut socket: UnixStream) {
    let initial = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    let start_words = (1 << 20) / size_of::<u64>();
    let target_words = (256 << 20) / size_of::<u64>();
    let mut values: Vec<u64> = Vec::with_capacity(start_words);
    for step in 0..target_words {
        values.push(u64::try_from(step).unwrap());
    }
    assert_settle_bounds(initial, 0);
    let _ = hint::black_box(&values);
    socket.write_all(b"v").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    drop(values);
}

pub(crate) fn hysteresis_loop(mut socket: UnixStream) {
    let initial = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    // Hold filler past QUERY_BYTES so the loop runs above the floor.
    let filler = vec![1_u8; 64 << 20];
    let _ = hint::black_box(&filler);
    // First map/unmap (< 32 MiB head) establishes the high-water limit.
    let first: Vec<u8> = Vec::with_capacity(16 << 20);
    let _ = hint::black_box(&first);
    drop(first);
    assert_settle_bounds(initial, 0);
    socket.write_all(b"1").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    // 100 further map/unmap iterations of 16 MiB (< head) must make zero round trips.
    for _ in 0..100 {
        let scratch: Vec<u8> = Vec::with_capacity(16 << 20);
        let _ = hint::black_box(&scratch);
        drop(scratch);
    }
    assert_settle_bounds(initial, 0);
    socket.write_all(b"2").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    drop(filler);
}

pub(crate) fn map_fixed_settle(mut socket: UnixStream) {
    let initial = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    let size = 64 << 20;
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
    assert!(shukuzo_allocator::settle(0), "settle(0) after MAP_FIXED must take the difference");
    assert_settle_bounds(initial, 0);
    let raised = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    assert!(raised > initial, "settle(0) after MAP_FIXED must raise soft limit");
    socket.write_all(b"1").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    // SAFETY: unmaps the exact 64 MiB mapping created above.
    unsafe { mm::munmap(replaced, size) }.unwrap();
    assert!(shukuzo_allocator::settle(0));
    assert_eq!(
        usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap(),
        initial,
        "settle(0) after unmapping MAP_FIXED must restore soft limit"
    );
    socket.write_all(b"2").unwrap();
    socket.read_exact(&mut [0]).unwrap();
}

const WALK_CHUNK_BYTES: usize = 16 << 20;
const WALK_STEPS: usize = 8192;

pub(crate) fn walk_128g(mut socket: UnixStream) {
    let initial = usize::try_from(process::getrlimit(Resource::Data).current.unwrap()).unwrap();
    let mut blocks: Vec<crate::CBuffer> = Vec::with_capacity(WALK_STEPS);
    let mut max_rise = 0_usize;
    let mut head_at_max = 0_usize;
    let mut count_at_max = 0_usize;
    let mut worst_rise = 0_usize;
    let mut worst_head = 1_usize;
    let mut worst_count = 0_usize;
    for step in 0..WALK_STEPS {
        let before = shukuzo_allocator::data_bytes().unwrap();
        let head = shukuzo_allocator::HEAD_BYTES.max(before / 128);
        let block = crate::CBuffer::allocate(WALK_CHUNK_BYTES)
            .unwrap_or_else(|| panic!("128 GiB C malloc failed at step {step}"));
        let after = shukuzo_allocator::data_bytes().unwrap();
        let non_hook = after.saturating_sub(before).saturating_sub(WALK_CHUNK_BYTES);
        if non_hook > max_rise {
            max_rise = non_hook;
            head_at_max = head;
            count_at_max = before;
        }
        if u128::try_from(non_hook).unwrap() * u128::try_from(worst_head).unwrap()
            > u128::try_from(worst_rise).unwrap() * u128::try_from(head).unwrap()
        {
            worst_rise = non_hook;
            worst_head = head;
            worst_count = before;
        }
        if step % 256 == 0 {
            assert_settle_bounds(initial, 0);
        }
        blocks.push(block);
    }
    assert_single_thread();
    drop(blocks);
    assert_settle_bounds(initial, 0);
    let figures = [max_rise, head_at_max, count_at_max, worst_rise, worst_head, worst_count];
    for value in figures {
        socket.write_all(&u64::try_from(value).unwrap().to_le_bytes()).unwrap();
    }
    socket.read_exact(&mut [0]).unwrap();
}

pub(crate) fn hold_pool(mut socket: UnixStream) {
    // Hold 848 MiB (exact 768 + 80 MiB jemalloc classes) of the 1 GiB pool without touching
    // physical RAM so a key change passes Parent::start's 64 MiB reserve and waits inside
    // handshake/wait_up on the 80 MiB catalogue until this statement ends.
    let major: Vec<u8> = Vec::with_capacity(768 << 20);
    let minor: Vec<u8> = Vec::with_capacity(80 << 20);
    let _ = hint::black_box((&major, &minor));
    socket.write_all(b"H").unwrap();
    socket.read_exact(&mut [0]).unwrap();
    drop((minor, major));
}

pub(crate) fn probe_free() {
    // Requesting a huge size cannot fit in the pool, forcing one immediate refusal.
    let limit = usize::try_from(process::getrlimit(Resource::Data).maximum.unwrap()).unwrap();
    let probe: Vec<u8> = Vec::with_capacity(limit);
    let _ = hint::black_box(probe);
}

pub(crate) fn recurse(depth: usize) {
    let stack = [0_u8; 4096];
    if depth > 0 {
        recurse(depth - 1);
    }
    let _ = hint::black_box(&stack);
}

pub(crate) fn inherited() {
    assert_single_thread();
    // SAFETY: PR_GET_DUMPABLE takes no pointers and reads the calling process flag.
    let dumpable = unsafe { libc::prctl(libc::PR_GET_DUMPABLE, 0, 0, 0, 0) };
    assert_eq!(dumpable, 0, "worker must not be dumpable");
    let pid = process::getpid().as_raw_pid();
    let expected_statm = format!("/proc/{pid}/statm");
    let expected_fd_dir = format!("/proc/{pid}/fd");
    let mut sockets = 0;
    let mut statms = 0;
    let mut total = 0;
    for entry in fs::read_dir("/proc/self/fd").unwrap() {
        let entry = entry.unwrap();
        let fd: i32 = entry.file_name().to_str().unwrap().parse().unwrap();
        let Ok(link) = fs::read_link(entry.path()) else { continue };
        let target = link.to_string_lossy().into_owned();
        if target == expected_fd_dir {
            continue;
        }
        total += 1;
        match fd {
            0..=2 => assert_eq!(target, "/dev/null", "worker fd {fd} must be /dev/null"),
            _ if target.starts_with("socket:[") => sockets += 1,
            _ if target == expected_statm => statms += 1,
            _ => panic!("unexpected leaked descriptor fd {fd} -> {target} in worker {pid}"),
        }
    }
    assert_eq!(total, 6, "worker {pid} must hold exactly 6 descriptors");
    assert_eq!(sockets, 2, "worker {pid} must hold exactly 2 sockets");
    assert_eq!(statms, 1, "worker {pid} must hold its own {expected_statm}");
    assert_eq!(process::parent_process_death_signal().unwrap(), Some(Signal::KILL));
    assert_eq!(proc_sched_policy(), u32::try_from(libc::SCHED_IDLE).unwrap());
    assert_eq!(fs::read_to_string("/proc/self/oom_score_adj").unwrap().trim_ascii(), "1000");
    let data = process::getrlimit(Resource::Data);
    assert!(data.current.unwrap() >= (2 << 20));
    assert!(data.maximum.unwrap() >= data.current.unwrap());
    let stack = process::getrlimit(Resource::Stack);
    assert!(stack.current.unwrap() >= (2 << 20));
    assert_eq!(stack.maximum, stack.current);
}

fn children(parent: Pid) -> Vec<Pid> {
    let pid = parent.as_raw_pid();
    let path = format!("/proc/{pid}/task/{pid}/children");
    fs::read_to_string(path)
        .unwrap_or_default()
        .split_ascii_whitespace()
        .map(|id| Pid::from_raw(id.parse().unwrap()).unwrap())
        .collect()
}

async fn check_descriptors_and_threads(workers: &[Pid]) {
    let deadline = tokio::time::Instant::now() + core::time::Duration::from_secs(2);
    for worker in workers {
        let pid = worker.as_raw_pid();
        assert_eq!(fs::read_dir(format!("/proc/{pid}/task")).unwrap().count(), 1);
        // The fork can be visible before the child clears its dumpable flag.
        let path = format!("/proc/{pid}/fd");
        let mut access = fs::read_dir(&path).err();
        // Bound: all children share one deadline to finish isolation after fork.
        while access.is_none() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(core::time::Duration::from_millis(2)).await;
            access = fs::read_dir(&path).err();
        }
        assert_eq!(
            access.map(|error| error.kind()),
            Some(std::io::ErrorKind::PermissionDenied),
            "worker {pid} must be non-dumpable"
        );
    }
}

fn gone(pid: Pid) {
    match process::waitpid(Some(pid), WaitOptions::empty()) {
        Ok(Some(_)) | Err(Errno::CHILD) => {}
        other => panic!("wait failed for {pid:?}: {:?}", other.err()),
    }
    assert_eq!(process::test_kill_process(pid), Err(Errno::SRCH));
}

pub(crate) fn node_death() {
    process::set_child_subreaper(Some(Pid::INIT)).unwrap();
    #[expect(
        clippy::disallowed_methods,
        reason = "the test launches itself to observe loss of the node"
    )]
    let binary = std::env::current_exe().unwrap();
    let mut node = Command::new(binary).arg("node").stdout(Stdio::piped()).spawn().unwrap();
    let mut bytes = [0; 4];
    node.stdout.take().unwrap().read_exact(&mut bytes).unwrap();
    let parent = Pid::from_raw(i32::from_le_bytes(bytes)).unwrap();
    let workers = children(parent);
    assert_ne!(workers.len(), 0);
    assert!(workers.len() <= pool::PER_CORE);
    Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(check_descriptors_and_threads(&workers));
    node.kill().unwrap();
    assert_eq!(node.wait().unwrap().signal(), Some(libc::SIGKILL));
    gone(parent);
    for worker in workers {
        gone(worker);
    }
}

pub(crate) fn pre_fork_burst() {
    let limits = Limits { cpus: NonZero::new(3).unwrap(), ..crate::BUDGET };
    let (pool, supervisor) = pool::channel(&limits, 1_u8).unwrap();
    let mut output = Vec::new();
    Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let test = async {
            let (first, _, parent) = crate::take(&pool, 1).await;
            crate::finish(first).await;
            // Wait until the zygote has forked its full idle burst.
            for _ in 0..100 {
                if children(parent).len() >= crate::BURST {
                    break;
                }
                tokio::time::sleep(core::time::Duration::from_millis(10)).await;
            }
            let idle = children(parent);
            assert_eq!(idle.len(), crate::BURST, "idle burst must stop at BURST={}", crate::BURST);
            let zygote_vm = proc_kib(Some(parent), "VmData:");
            let zygote_soft = proc_soft_data_limit(parent);
            for worker in &idle {
                assert_eq!(
                    proc_kib(Some(*worker), "VmData:"),
                    zygote_vm,
                    "waiting worker VmData must equal zygote"
                );
                assert_eq!(
                    proc_soft_data_limit(*worker),
                    zygote_soft,
                    "waiting worker soft limit must equal zygote image"
                );
            }
            check_descriptors_and_threads(&idle).await;
            drop(pool);
        };
        let (outcome, ()) = tokio::join!(supervisor.run(crate::declaration, &mut output), test);
        outcome.unwrap();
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
            let baseline = measure_free_for(&pool, 1, limits.query_memory).await;
            let (call, _, _) = crate::take(&pool, 1).await;
            call.request.socket().write_all(b"W").unwrap();
            let request = Arc::clone(&call.request);
            let figures = tokio::task::spawn_blocking(move || {
                let mut raw = [0_u8; 48];
                request.socket().read_exact(&mut raw).unwrap();
                let mut figures = [0_u64; 6];
                for (index, slot) in figures.iter_mut().enumerate() {
                    let chunk = &raw[index * 8..(index + 1) * 8];
                    *slot = u64::from_le_bytes(chunk.try_into().unwrap());
                }
                figures
            })
            .await
            .unwrap();
            call.request.socket().write_all(b"x").unwrap();
            let ending = call.status.await.unwrap();
            assert!(ending.status.success());
            assert!(ending.refusal.is_none());
            assert!(ending.peak_bytes >= (128 << 30));
            drop(call.request);
            assert_eq!(measure_free_for(&pool, 1, limits.query_memory).await, baseline);
            println!(
                "128 GiB C malloc walk: max non-hook rise {} bytes against head {} bytes (at count {} bytes); tightest ratio {} / {} bytes (at count {} bytes)",
                figures[0], figures[1], figures[2], figures[3], figures[4], figures[5]
            );
            drop(pool);
        };
        let (outcome, ()) = tokio::join!(supervisor.run(crate::declaration, &mut output), test);
        outcome.unwrap();
    });
}

async fn reply(call: &Call) -> Option<u8> {
    let request = Arc::clone(&call.request);
    tokio::task::spawn_blocking(move || {
        let mut answer = [0];
        request.socket().read_exact(&mut answer).ok()?;
        Some(answer[0])
    })
    .await
    .unwrap()
}

async fn measure_free_for(pool: &Pool<u8>, key: u8, budget: usize) -> usize {
    let (call, _, _) = crate::take(pool, key).await;
    call.request.socket().write_all(b"p").unwrap();
    let ending = call.status.await.unwrap();
    assert_eq!(ending.status.code(), Some(shukuzo_allocator::EXIT_ALLOCATION));
    let refusal = ending.refusal.expect("probe refusal must populate ledger figures");
    assert_eq!(refusal.query_memory, budget);
    assert_eq!(refusal.limit_bytes, ending.limit_bytes);
    assert_eq!(refusal.peak_bytes, ending.peak_bytes);
    drop(call.request);
    refusal.free_bytes
}

async fn measure_free(pool: &Pool<u8>, key: u8) -> usize {
    measure_free_for(pool, key, crate::BUDGET.query_memory).await
}

async fn exhaust(pool: &Pool<u8>, key: u8) {
    let (call, pid, _) = crate::take(pool, key).await;
    assert_eq!(proc_soft_data_limit(pid), call.request.limit_bytes());
    call.request.socket().write_all(b"g").unwrap();
    let ending = call.status.await.unwrap();
    assert_eq!(ending.status.code(), Some(shukuzo_allocator::EXIT_ALLOCATION));
    let Some(refusal) = ending.refusal else {
        panic!("exhaustion must carry refusal figures: {ending:?}");
    };
    assert_eq!(refusal.limit_bytes, ending.limit_bytes);
    assert_eq!(refusal.peak_bytes, ending.peak_bytes);
    assert_eq!(refusal.query_memory, crate::BUDGET.query_memory);
    assert!(refusal.asked_bytes >= shukuzo_allocator::GRANT_BYTES);
    let needed = pool::charge(refusal.asked_bytes).unwrap();
    assert!(refusal.free_bytes < needed);
}

async fn simultaneous(pool: &Pool<u8>) {
    let mut active = Vec::new();
    for _ in 0..4 {
        active.push(crate::take(pool, 2).await);
    }
    for (call, _, _) in &active {
        call.request.socket().write_all(b"c").unwrap();
    }
    let mut winners = Vec::new();
    let mut losers = Vec::new();
    for (call, pid, _) in active {
        match reply(&call).await {
            Some(b'c') => {
                assert_eq!(proc_soft_data_limit(pid), call.request.limit_bytes());
                assert!(call.request.limit_bytes() >= (300 << 20));
                winners.push(call);
            }
            None => losers.push(call),
            other => panic!("unexpected compete reply {other:?}"),
        }
    }
    assert!(!winners.is_empty(), "at least one competitor must be granted");
    assert!(!losers.is_empty(), "not all four 300 MiB competitors can fit in 1 GiB");
    let total_limits: usize = winners.iter().map(|call| call.request.limit_bytes()).sum();
    assert!(
        pool::charge(total_limits).unwrap() <= crate::BUDGET.query_memory,
        "winners exceeded budget: {total_limits}"
    );
    for loser in losers {
        let refused = loser.status.await.unwrap();
        assert_eq!(refused.status.code(), Some(shukuzo_allocator::EXIT_ALLOCATION));
        assert!(refused.refusal.is_some());
    }
    for winner in winners {
        let held = winner.request.limit_bytes();
        winner.request.socket().write_all(b"x").unwrap();
        let granted = winner.status.await.unwrap();
        assert!(granted.status.success());
        assert!(granted.peak_bytes >= held);
        assert!(granted.limit_bytes < held, "dalloc must return grants before exit");
    }
}

async fn check_c_malloc(pool: &Pool<u8>) {
    let (call, pid, _) = crate::take(pool, 2).await;
    let initial = call.request.limit_bytes();
    assert_eq!(proc_soft_data_limit(pid), initial);
    call.request.socket().write_all(b"C").unwrap();
    assert_eq!(reply(&call).await, Some(b'C'));
    let raised = call.request.limit_bytes();
    assert!(raised > initial);
    assert_eq!(proc_soft_data_limit(pid), raised);
    call.request.socket().write_all(b"x").unwrap();
    let ending = call.status.await.unwrap();
    assert!(ending.status.success());
    assert!(ending.refusal.is_none());
    assert!(ending.peak_bytes >= raised);
}

async fn check_non_data_failure(pool: &Pool<u8>, baseline_free: usize) {
    let (call, pid, _) = crate::take(pool, 2).await;
    let initial = call.request.limit_bytes();
    call.request.socket().write_all(b"f").unwrap();
    assert_eq!(reply(&call).await, Some(b'f'));
    assert_eq!(call.request.asks(), 1, "non-data failure must ask exactly once");
    assert_eq!(call.request.limit_bytes(), initial);
    assert_eq!(proc_soft_data_limit(pid), initial);
    call.request.socket().write_all(b"x").unwrap();
    let ending = call.status.await.unwrap();
    assert!(ending.status.success());
    assert_eq!(ending.asks, 1);
    assert!(ending.refusal.is_none());
    drop(call.request);
    assert_eq!(measure_free(pool, 2).await, baseline_free);
}

async fn check_map_unmap(pool: &Pool<u8>, baseline_free: usize) {
    let (call, pid, _) = crate::take(pool, 2).await;
    let initial = call.request.limit_bytes();
    call.request.socket().write_all(b"u").unwrap();
    assert_eq!(reply(&call).await, Some(b'1'));
    let raised = call.request.limit_bytes();
    assert!(raised > initial);
    assert_eq!(proc_soft_data_limit(pid), raised);
    call.request.socket().write_all(b"d").unwrap();
    assert_eq!(reply(&call).await, Some(b'2'));
    assert_eq!(call.request.limit_bytes(), initial);
    assert_eq!(proc_soft_data_limit(pid), initial);
    call.request.socket().write_all(b"x").unwrap();
    let ending = call.status.await.unwrap();
    assert!(ending.status.success());
    assert_eq!(ending.limit_bytes, initial);
    assert!(ending.peak_bytes >= raised);
    let first = ending.refusal.unwrap();
    assert_eq!(first.limit_bytes, initial);
    assert_eq!(first.free_bytes, baseline_free);
    drop(call.request);
    assert_eq!(measure_free(pool, 2).await, baseline_free);
}

async fn check_vec_push(pool: &Pool<u8>, baseline_free: usize) {
    let (call, pid, _) = crate::take(pool, 2).await;
    call.request.socket().write_all(b"v").unwrap();
    assert_eq!(reply(&call).await, Some(b'v'));
    assert_eq!(proc_soft_data_limit(pid), call.request.limit_bytes());
    let asks = call.request.asks();
    assert_eq!(
        asks, 4,
        "Vec 1 MiB -> 256 MiB push must ask only for its 4 fresh extents above floor, got {asks}"
    );
    call.request.socket().write_all(b"x").unwrap();
    let ending = call.status.await.unwrap();
    assert!(ending.status.success());
    assert!(ending.refusal.is_none());
    assert!(ending.peak_bytes >= (256 << 20));
    drop(call.request);
    assert_eq!(measure_free(pool, 2).await, baseline_free);
}

async fn check_hysteresis_loop(pool: &Pool<u8>, baseline_free: usize) {
    let (call, _, _) = crate::take(pool, 2).await;
    call.request.socket().write_all(b"l").unwrap();
    assert_eq!(reply(&call).await, Some(b'1'));
    let asks_after_first = call.request.asks();
    let releases_after_first = call.request.releases();
    call.request.socket().write_all(b"g").unwrap();
    assert_eq!(reply(&call).await, Some(b'2'));
    assert_eq!(
        call.request.asks(),
        asks_after_first,
        "sub-head loop must make zero asks after the first"
    );
    assert_eq!(
        call.request.releases(),
        releases_after_first,
        "sub-head loop must make zero releases after the first"
    );
    call.request.socket().write_all(b"x").unwrap();
    let ending = call.status.await.unwrap();
    assert!(ending.status.success());
    drop(call.request);
    assert_eq!(measure_free(pool, 2).await, baseline_free);
}

async fn check_map_fixed(pool: &Pool<u8>, baseline_free: usize) {
    let (call, pid, _) = crate::take(pool, 2).await;
    let initial = call.request.limit_bytes();
    call.request.socket().write_all(b"F").unwrap();
    assert_eq!(reply(&call).await, Some(b'1'));
    let raised = call.request.limit_bytes();
    assert!(raised > initial);
    assert_eq!(proc_soft_data_limit(pid), raised);
    call.request.socket().write_all(b"d").unwrap();
    assert_eq!(reply(&call).await, Some(b'2'));
    assert_eq!(call.request.limit_bytes(), initial);
    assert_eq!(proc_soft_data_limit(pid), initial);
    call.request.socket().write_all(b"x").unwrap();
    let ending = call.status.await.unwrap();
    assert!(ending.status.success());
    drop(call.request);
    assert_eq!(measure_free(pool, 2).await, baseline_free);
}

async fn check_large_catalogue_under_held_pool(pool: &Pool<u8>) {
    // Hold almost the whole 1 GiB pool in one statement while changing to the 80 MiB catalogue.
    let (holder, _, holder_parent) = crate::take(pool, 3).await;
    holder.request.socket().write_all(b"H").unwrap();
    assert_eq!(reply(&holder).await, Some(b'H'));
    pool.finalized(crate::LARGE_KEY);
    let next = crate::take(pool, crate::LARGE_KEY);
    tokio::pin!(next);
    // While the holder occupies the pool, the new zygote must spawn and wait in handshake/wait_up.
    let self_pid = process::getpid();
    let mut new_zygote_spawned = false;
    for _ in 0..20 {
        tokio::select! {
            _ = &mut next => panic!("large catalogue started while pool was held"),
            () = tokio::time::sleep(core::time::Duration::from_millis(10)) => {}
        }
        if children(self_pid).into_iter().any(|pid| pid != holder_parent) {
            new_zygote_spawned = true;
            break;
        }
    }
    assert!(
        new_zygote_spawned,
        "new zygote must pass start reservation and wait inside handshake while pool is held"
    );
    // End the holder; the waiting zygote now finishes loading and serves statements.
    holder.request.socket().write_all(b"x").unwrap();
    assert!(holder.status.await.unwrap().status.success());
    drop(holder.request);
    let (call, pid, parent) = next.await;
    let zygote_vm = proc_kib(Some(parent), "VmData:") * 1024;
    assert!(
        zygote_vm >= crate::LARGE_CATALOGUE,
        "large catalogue zygote VmData {zygote_vm} below {}",
        crate::LARGE_CATALOGUE
    );
    assert_eq!(proc_soft_data_limit(pid), call.request.limit_bytes());
    assert!(call.request.limit_bytes() >= zygote_vm + crate::BUDGET.query_bytes);
    for sibling in children(parent) {
        if sibling != pid {
            assert_eq!(proc_kib(Some(sibling), "VmData:") * 1024, zygote_vm);
        }
    }
    crate::finish(call).await;
    let free_after = measure_free(pool, crate::LARGE_KEY).await;
    assert_eq!(measure_free(pool, crate::LARGE_KEY).await, free_after);
}

async fn full(pool: &Pool<u8>, key: u8) -> (Call, Pid, Pid) {
    let (call, pid, parent) = crate::take(pool, key).await;
    call.request.socket().write_all(b"m").unwrap();
    assert_eq!(reply(&call).await, Some(b'm'));
    assert_eq!(proc_soft_data_limit(pid), call.request.limit_bytes());
    (call, pid, parent)
}

async fn wait_reaped(pids: &[Pid]) {
    for &pid in pids {
        for _ in 0..500 {
            if process::test_kill_process(pid) == Err(Errno::SRCH) {
                break;
            }
            tokio::time::sleep(core::time::Duration::from_millis(2)).await;
        }
        assert_eq!(process::test_kill_process(pid), Err(Errno::SRCH));
    }
}

async fn replace(pool: &Pool<u8>, first: Pid, baseline_free: usize) {
    let mut calls = Vec::new();
    for _ in 0..4 {
        let (call, pid, _) = full(pool, 2).await;
        calls.push((call, pid));
    }
    assert!(children(first).len() <= pool::PER_CORE);
    pool.finalized(3);
    for turn in 0..1000 {
        let _ = calls.remove(0);
        let (next, pid, current) = full(pool, 3).await;
        calls.push((next, pid));
        let total = children(first).len() + children(current).len();
        assert!(
            total <= pool::PER_CORE,
            "exceeded PER_CORE={} on turn {turn} (total {total})",
            pool::PER_CORE
        );
    }
    let pids: Vec<Pid> = calls.iter().map(|(_, pid)| *pid).collect();
    drop(calls);
    wait_reaped(&pids).await;
    assert_eq!(measure_free(pool, 3).await, baseline_free);
    exhaust(pool, 3).await;
    assert_eq!(measure_free(pool, 3).await, baseline_free);
    println!("1000 replacements under load, full pool recovered");
}

pub(crate) async fn exits(pool: &Pool<u8>, parent: Pid) {
    let baseline_free = measure_free(pool, 2).await;
    exhaust(pool, 2).await;
    assert_eq!(measure_free(pool, 2).await, baseline_free);
    simultaneous(pool).await;
    assert_eq!(measure_free(pool, 2).await, baseline_free);
    check_c_malloc(pool).await;
    assert_eq!(measure_free(pool, 2).await, baseline_free);
    check_non_data_failure(pool, baseline_free).await;
    check_map_unmap(pool, baseline_free).await;
    check_vec_push(pool, baseline_free).await;
    check_hysteresis_loop(pool, baseline_free).await;
    check_map_fixed(pool, baseline_free).await;
    // Run recursion twice to verify duplicate abnormal endings write only one line.
    for command in b"xrrx" {
        let (call, _, _) = crate::take(pool, 2).await;
        call.request.socket().write_all(&[*command]).unwrap();
        let status = call.status.await.unwrap().status;
        match *command {
            b'r' => assert!(matches!(status.signal(), Some(libc::SIGABRT | libc::SIGSEGV))),
            _ => assert!(status.success()),
        }
    }
    assert_eq!(pool.abnormal_endings(), 2);
    let mut active = Vec::new();
    for _ in 0..3 {
        active.push(full(pool, 2).await.0);
    }
    let workers = children(parent);
    assert!(workers.len() <= pool::PER_CORE);
    check_descriptors_and_threads(&workers).await;
    process::kill_process(parent, Signal::KILL).unwrap();
    for call in active {
        let _ = call.status.await.unwrap_err();
    }
    let (next, _, replacement) = crate::take(pool, 2).await;
    assert_ne!(replacement, parent);
    for worker in workers {
        gone(worker);
    }
    crate::finish(next).await;
    assert_eq!(measure_free(pool, 2).await, baseline_free);
    // Kill a retiring zygote and verify the current generation continues unaffected.
    let (old, _, _) = crate::take(pool, 2).await;
    pool.finalized(4);
    let (live, _, current) = crate::take(pool, 4).await;
    let old_workers = children(replacement);
    process::kill_process(replacement, Signal::KILL).unwrap();
    let _ = old.status.await.unwrap_err();
    drop(old.request);
    let (other, _, same) = crate::take(pool, 4).await;
    assert_eq!(same, current);
    crate::finish(live).await;
    crate::finish(other).await;
    for worker in old_workers {
        gone(worker);
    }
    assert_eq!(measure_free(pool, 4).await, baseline_free);
    // Switch back to key 2, run 1,000 replacements across key change 2 -> 3, then large catalogue under held pool.
    pool.finalized(2);
    let (ready, _, gen2) = crate::take(pool, 2).await;
    crate::finish(ready).await;
    replace(pool, gen2, baseline_free).await;
    check_large_catalogue_under_held_pool(pool).await;
}
