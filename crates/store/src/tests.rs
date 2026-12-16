use core::cell::Cell;
use std::alloc::System;

use shukuzo_test_utils::allocations::{Counting, Hooked, Hooks};

mod held_oracle;
pub(crate) mod prepared;

// reason: a test binary's tests run as threads of one process, so each measures its own thread:
// const-initialized cells without destructors, which the allocator reads without allocating.
thread_local! {
    static MEASURED: Cell<bool> = const { Cell::new(false) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<usize> = const { Cell::new(0) };
    static ALLOCATED: Cell<usize> = const { Cell::new(0) };
    static CALLS: Cell<usize> = const { Cell::new(0) };
    static ALLOCATIONS: Cell<[usize; 3]> = const { Cell::new([0; 3]) };
    static MEASURED_SIZES: Cell<[usize; 3]> = const { Cell::new([0; 3]) };
}

struct Probe;

#[global_allocator]
static ALLOCATOR: Hooked<System, Probe> = Hooked(Counting(System), Probe);

/// Measures the calling thread while `work` runs, from an empty account, and returns its heap peak.
pub(crate) fn allocated<T>(work: impl FnOnce() -> T) -> (T, usize) {
    assert!(!MEASURED.get());
    // reason: the thread's probes are built before the measurement, which then sees no
    // allocation of the probes.
    crate::probe::tests::prepare();
    LIVE.set(0);
    PEAK.set(0);
    ALLOCATED.set(0);
    CALLS.set(0);
    MEASURED.set(true);
    let value = work();
    MEASURED.set(false);
    (value, PEAK.get())
}

/// The measured thread's live heap change at the end of the last `allocated`.
pub(crate) fn live() -> isize {
    LIVE.get()
}

/// The measured thread's heap peak since the last `allocated` or `reset_peak`.
pub(crate) fn peak() -> usize {
    PEAK.get()
}

/// The measured thread's allocation calls in the last `allocated`.
pub(crate) fn calls() -> usize {
    CALLS.get()
}

/// Restarts the peak from the current live heap.
pub(crate) fn reset_peak() {
    PEAK.set(LIVE.get().max(0) as usize);
}

fn change(bytes: isize, calls: usize, size: usize) {
    if MEASURED.get() {
        let mut allocations = ALLOCATIONS.get();
        for (measured, count) in MEASURED_SIZES.get().iter().zip(&mut allocations) {
            if size == *measured {
                *count += calls;
            }
        }
        ALLOCATIONS.set(allocations);
        ALLOCATED.set(ALLOCATED.get() + bytes.max(0) as usize);
        CALLS.set(CALLS.get() + calls);
        let live = LIVE.get() + bytes;
        LIVE.set(live);
        PEAK.set(PEAK.get().max(live.max(0) as usize));
    }
}

impl Hooks for Probe {
    fn allocated(&self, _: usize, size: usize) {
        change(size as isize, 1, size);
    }

    fn freed(&self, _: usize, size: usize) {
        change(-(size as isize), 0, 0);
    }

    fn reallocated(&self, _: usize, old_size: usize, _: usize, new_size: usize) {
        change(new_size as isize - old_size as isize, 1, new_size);
    }
}

pub(crate) fn allocation_slope<T>(
    family: &str,
    mut measure: impl FnMut(usize) -> (T, usize),
    verify: impl Fn(usize, &T),
) {
    let measurements = [16, 32].map(|count| {
        let ((output, native_calls), _) = allocated(|| measure(count));
        let calls = calls();
        verify(count, &output);
        (calls, native_calls)
    });
    assert_eq!(measurements[1].0 - measurements[0].0, 16, "{family}");
}

/// Counts cumulative allocation growth, including copies below an earlier decoding peak.
pub(crate) fn allocated_bytes<T>(work: impl FnOnce() -> T) -> (T, usize) {
    let (value, _) = allocated(work);
    (value, ALLOCATED.get())
}

/// The heap peak and allocation counts for each requested size in the same operation.
pub(crate) fn allocated_sizes<T, const N: usize>(
    sizes: [usize; N],
    work: impl FnOnce() -> T,
) -> (T, usize, [usize; N]) {
    let mut measured = [0; 3];
    measured[..N].copy_from_slice(&sizes);
    ALLOCATIONS.set([0; 3]);
    MEASURED_SIZES.set(measured);
    let (value, peak) = allocated(work);
    MEASURED_SIZES.set([0; 3]);
    let allocations = ALLOCATIONS.get();
    (value, peak, core::array::from_fn(|index| allocations[index]))
}

/// Counts the calling thread's allocations of exactly `bytes` while `work` runs.
pub(crate) fn allocations_of<T>(bytes: usize, work: impl FnOnce() -> T) -> (T, usize) {
    let (value, [allocations]) = allocations_of_each([bytes], work);
    (value, allocations)
}

/// Counts the calling thread's allocations of each of `sizes` bytes while `work` runs.
pub(crate) fn allocations_of_each<T, const N: usize>(
    sizes: [usize; N],
    work: impl FnOnce() -> T,
) -> (T, [usize; N]) {
    assert!(!MEASURED.get());
    crate::probe::tests::prepare();
    let mut measured = [0; 3];
    measured[..N].copy_from_slice(&sizes);
    ALLOCATIONS.set([0; 3]);
    MEASURED_SIZES.set(measured);
    MEASURED.set(true);
    let value = work();
    MEASURED.set(false);
    MEASURED_SIZES.set([0; 3]);
    let allocations = ALLOCATIONS.get();
    (value, core::array::from_fn(|index| allocations[index]))
}

/// Writes `rows` as the one region `key` of a packed file bound by `binding` over `domain`,
/// within `bytes` of writer workspace, and returns the file's claim and its region.
pub(crate) fn write_rows(
    output: &mut std::fs::File,
    binding: &[u8],
    key: crate::file::packed::RegionKey,
    domain: crate::file::Domain,
    rows: &[crate::file::Row],
    bytes: usize,
) -> Result<(crate::file::raw::Claim, crate::file::packed::Region), crate::StoreError> {
    let pending = shukuzo_test_utils::directory::scratch();
    let (writer, facts) =
        crate::file::packed::Packed::try_new(pending.path(), binding, domain, bytes, output)?
            .append(
                key,
                domain,
                crate::file::packed::Arrays::Absent,
                crate::file::raw::paged::Source::Rows(&mut |sink| {
                    rows.iter().cloned().try_for_each(&mut *sink)
                }),
            )?;
    let (claim, _, _) = writer.finish()?;
    Ok((claim, facts.region))
}

pub(crate) trait RowReader {
    fn next_size(&mut self) -> Result<Option<usize>, crate::StoreError>;
    fn next_page(
        &mut self,
        allowance: usize,
    ) -> Result<Option<Vec<crate::file::Row>>, crate::StoreError>;
}

impl RowReader for crate::file::raw::paged::rows::KeyRows<'_> {
    fn next_size(&mut self) -> Result<Option<usize>, crate::StoreError> {
        Self::required(self)
    }

    fn next_page(
        &mut self,
        allowance: usize,
    ) -> Result<Option<Vec<crate::file::Row>>, crate::StoreError> {
        Self::read(self, allowance)
    }
}

impl RowReader for crate::file::raw::paged::rows::BlockRows<'_> {
    fn next_size(&mut self) -> Result<Option<usize>, crate::StoreError> {
        let workspace = self.block_scan_bytes()?;
        let next = self.next_bytes(&|| false)?;
        Ok(next.map(|bytes| workspace + bytes))
    }

    fn next_page(
        &mut self,
        allowance: usize,
    ) -> Result<Option<Vec<crate::file::Row>>, crate::StoreError> {
        Self::read(self, allowance)
    }
}

pub(crate) fn read_rows(
    mut rows: impl RowReader,
) -> Result<Vec<crate::file::Row>, crate::StoreError> {
    let mut output = Vec::new();
    while let Some(required) = rows.next_size()? {
        output.extend(rows.next_page(required)?.unwrap());
    }
    Ok(output)
}

pub(crate) fn write_file(
    output: &mut std::fs::File,
    (store, kind, range): (&crate::Store, &crate::file::Kind, &crate::file::Range),
    rows: &[crate::file::Row],
    bytes: usize,
) -> Result<crate::file::raw::Claim, crate::StoreError> {
    let pending = shukuzo_test_utils::directory::scratch();
    crate::file::testing::write_test_claim(
        output,
        pending.path(),
        &crate::file::testing::Declared {
            chain: store.chain().genesis_hash(),
            kind,
            range,
            blocks_per_file: store.chain().blocks_per_file(),
        },
        rows,
        bytes,
    )
}

/// A charge whose individual growth requests the allocation or ordering test observes.
pub(crate) fn observed_charge<F: Fn(usize) -> bool + Send + Sync + 'static>(
    observe: F,
) -> shukuzo_core::memory::Charge {
    let absolute = parking_lot::Mutex::new(0);
    let budget = shukuzo_core::memory::Budget::with_reservation(usize::MAX, move |bytes| {
        let mut previous = absolute.lock();
        if bytes > *previous && !observe(bytes - *previous) {
            return Err(shukuzo_core::memory::MemoryError::Exhausted);
        }
        *previous = bytes;
        Ok(())
    })
    .unwrap();
    std::sync::Arc::new(budget).charge(0).unwrap()
}

/// The storage versions `rows` hold.
pub(crate) fn versions(rows: &[crate::file::Row]) -> Vec<crate::file::Version<'_>> {
    rows.iter().map(|row| row.version().unwrap()).collect()
}

/// The body versions `rows` hold.
pub(crate) fn bodies(rows: &[crate::file::Row]) -> Vec<crate::file::Version<'_>> {
    rows.iter().map(|row| row.body_version().unwrap()).collect()
}
