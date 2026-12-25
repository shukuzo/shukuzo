//! The process's global allocator: jemalloc for every allocation in the process, C's included, as
//! Polkadot's binary installs it. glibc's malloc keeps the memory a node frees in its arenas, so a
//! node under sustained queries, or one that has closed a store, stays near its peak, where jemalloc
//! returns freed pages to the system. On Linux a background thread purges freed pages even when
//! their arenas go quiet, and disabling transparent huge pages keeps the kernel from refilling them.

use shukuzo_allocator::Allocator;

#[global_allocator]
static ALLOCATOR: Allocator = Allocator {};

#[cfg(target_os = "linux")]
#[cfg(test)]
mod tests {
    use std::fs;

    use shukuzo_test_utils::wait;

    #[test]
    fn purges_quiet_arenas_without_huge_pages() {
        let allocation = vec![0_u8; 64 * 1024 * 1024];
        let address = core::hint::black_box(&allocation).as_ptr().addr();
        // The thread names itself once it runs, which can be after this test has started.
        wait::until("jemalloc has a background thread", wait::STOP, String::new, || {
            let threads = fs::read_dir("/proc/self/task").expect("read process threads");
            threads.filter_map(Result::ok).any(|thread| {
                fs::read_to_string(thread.path().join("comm"))
                    .is_ok_and(|name| name.trim_end() == "jemalloc_bg_thd")
            })
        });

        // Jemalloc skips the advice when its THP option matches the host mode.
        match fs::read_to_string("/sys/kernel/mm/transparent_hugepage/enabled") {
            Ok(modes) => match modes.trim_end() {
                "[always] madvise never" | "always [madvise] never" => {}
                "always madvise [never]" => return,
                _ => panic!("unexpected transparent huge pages mode: {modes:?}"),
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
            Err(error) => panic!("read transparent huge pages mode: {error}"),
        }

        let mappings = fs::read_to_string("/proc/self/smaps").expect("read process mappings");
        let mut contains_allocation = false;
        for line in mappings.lines() {
            if let Some((range, _)) = line.split_once(' ')
                && let Some((start, end)) = range.split_once('-')
                && let (Ok(start), Ok(end)) =
                    (usize::from_str_radix(start, 16), usize::from_str_radix(end, 16))
            {
                contains_allocation = (start..end).contains(&address);
            }
            if contains_allocation && let Some(flags) = line.strip_prefix("VmFlags:") {
                assert!(
                    flags.split_ascii_whitespace().any(|flag| flag == "nh"),
                    "jemalloc allocation at {address:#x} allows huge pages: {flags}"
                );
                return;
            }
        }
        panic!("no mapping flags for jemalloc allocation at {address:#x}");
    }
}
