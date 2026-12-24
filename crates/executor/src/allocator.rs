//! Freeing-bump allocator matching `sc-allocator`'s consensus policy bit-for-bit.
//!
//! Each allocation is rounded up to a power of two in `8..=33_554_432` bytes (orders `0..23`)
//! and preceded in linear memory by an 8-byte little-endian header:
//! - Occupied: bit 32 set, low 32 bits hold the order (`0..23`).
//! - Free: bit 32 clear, low 32 bits hold the next free header offset (`u32::MAX` ends the list).

use sc_allocator::Error;
use sp_wasm_interface::{Pointer, WordSize};

const _: () = assert!(
    size_of::<usize>() >= size_of::<u32>(),
    "every 32-bit guest address fits in a host slice index",
);

/// Minimum alignment and minimum allocation size in bytes (`2^3`).
const ALIGNMENT: u32 = 8;
/// Allocation header length in bytes.
const HEADER_BYTES: u32 = u64::BITS / u8::BITS;
/// Number of power-of-two size classes (`2^3..=2^25`).
const ORDERS: usize = 23;
/// Number of power-of-two size classes as `u32`.
const ORDERS_U32: u32 = 23;
/// End-of-list sentinel stored in free-list heads and free headers.
const NIL: u32 = u32::MAX;
/// Occupied header marker (bit 32).
const OCCUPIED_BIT: u64 = 0x0000_0001_0000_0000;

const POISONED: &str = "the allocator has been poisoned";
const INVALID_ORDER: &str = "invalid order";
const INVALID_HEADER_PTR: &str = "Invalid header pointer detected";
const FREE_LIST_OCCUPIED: &str = "free list points to a occupied header";
const INVALID_DEALLOC_PTR: &str = "Invalid pointer for deallocation";
const EMPTY_HEADER: &str = "the allocation points to an empty header";
const ALLOCATED_UNDERFLOW: &str = "underflow of the currently allocated bytes count";
const READ_OUT_OF_BOUNDS: &str = "read out of heap bounds";
const WRITE_OUT_OF_BOUNDS: &str = "write out of heap bounds";
const OVERFLOWED: &str = "the bumper overflowed the address space";

/// Freeing-bump allocator operating directly on a linear memory slice.
pub(crate) struct HeapAllocator {
    bumper: u32,
    free_lists: [u32; ORDERS],
    bytes_allocated: u32,
    poisoned: bool,
    /// An allocation overflowed the bumper, where sc-allocator's `bump` panics (`freeing_bump.rs:561`).
    overflowed: bool,
}

impl HeapAllocator {
    /// Creates an empty allocator starting at `heap_base`, aligned up to [`ALIGNMENT`].
    pub(crate) const fn new(heap_base: u32) -> Self {
        let aligned = heap_base.div_ceil(ALIGNMENT) * ALIGNMENT;
        Self {
            bumper: aligned,
            free_lists: [NIL; ORDERS],
            bytes_allocated: 0,
            poisoned: false,
            overflowed: false,
        }
    }

    /// Whether an allocation overflowed the bumper.
    pub(crate) const fn overflowed(&self) -> bool {
        self.overflowed
    }

    /// The end of a fresh bump. A free-list link never authorizes growth.
    pub(crate) fn required_end(&self, size: WordSize) -> u64 {
        let Ok(order) = order_of(size) else { return 0 };
        if self.poisoned || self.free_lists.get(to_usize(order)) != Some(&NIL) {
            return 0;
        }
        u64::from(self.bumper) + u64::from(order_bytes(order) + HEADER_BYTES)
    }

    /// Allocates `size` bytes from `memory`, returning the payload pointer after the 8-byte header.
    #[inline]
    pub(crate) fn allocate(
        &mut self,
        memory: &mut [u8],
        size: WordSize,
    ) -> Result<Pointer<u8>, Error> {
        if self.poisoned {
            return Err(Error::Other(POISONED));
        }
        match self.allocate_inner(memory, size) {
            Ok(pointer) => Ok(pointer),
            Err(error) => self.poison(error),
        }
    }

    /// Releases the allocation at `pointer` back onto its order's free list.
    #[inline]
    pub(crate) fn deallocate(
        &mut self,
        memory: &mut [u8],
        pointer: Pointer<u8>,
    ) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Other(POISONED));
        }
        match self.deallocate_inner(memory, pointer) {
            Ok(()) => Ok(()),
            Err(error) => self.poison(error),
        }
    }

    const fn poison<T>(&mut self, error: Error) -> Result<T, Error> {
        self.poisoned = true;
        Err(error)
    }

    // reason: only an allocation ending exactly at 2^32 overflows the bumper; keep it off the hot path.
    #[cold]
    const fn overflow<T>(&mut self) -> Result<T, Error> {
        self.overflowed = true;
        Err(Error::Other(OVERFLOWED))
    }

    #[inline]
    fn allocate_inner(&mut self, memory: &mut [u8], size: WordSize) -> Result<Pointer<u8>, Error> {
        let order = order_of(size)?;
        let total = order_bytes(order) + HEADER_BYTES;
        let slot = self.free_lists.get_mut(to_usize(order)).expect("an order is below ORDERS");
        let head = *slot;
        let occupied = (u64::from(order) | OCCUPIED_BIT).to_le_bytes();
        let header_ptr = if head != NIL {
            if u64::from(head) + u64::from(total) > slice_len(memory) {
                return Err(Error::Other(INVALID_HEADER_PTR));
            }
            let header = header_mut(memory, head, READ_OUT_OF_BOUNDS)?;
            let raw = u64::from_le_bytes(*header);
            let data = low_u32(raw);
            if raw & OCCUPIED_BIT != 0 {
                return Err(if data < ORDERS_U32 {
                    Error::Other(FREE_LIST_OCCUPIED)
                } else {
                    Error::Other(INVALID_ORDER)
                });
            }
            *slot = data;
            *header = occupied;
            head
        } else {
            if u64::from(self.bumper) + u64::from(total) > slice_len(memory) {
                return Err(Error::AllocatorOutOfSpace);
            }
            let pointer = self.bumper;
            *header_mut(memory, pointer, WRITE_OUT_OF_BOUNDS)? = occupied;
            let Some(bumped) = pointer.checked_add(total) else { return self.overflow() };
            self.bumper = bumped;
            pointer
        };
        self.bytes_allocated += total;
        Ok(Pointer::new(header_ptr + HEADER_BYTES))
    }

    #[inline]
    fn deallocate_inner(&mut self, memory: &mut [u8], pointer: Pointer<u8>) -> Result<(), Error> {
        let Some(header_ptr) = u32::from(pointer).checked_sub(HEADER_BYTES) else {
            return Err(Error::Other(INVALID_DEALLOC_PTR));
        };
        let header = header_mut(memory, header_ptr, READ_OUT_OF_BOUNDS)?;
        let raw = u64::from_le_bytes(*header);
        if raw & OCCUPIED_BIT == 0 {
            return Err(Error::Other(EMPTY_HEADER));
        }
        let order = low_u32(raw);
        if order >= ORDERS_U32 {
            return Err(Error::Other(INVALID_ORDER));
        }
        let slot =
            self.free_lists.get_mut(to_usize(order)).expect("a validated order is below ORDERS");
        let previous = core::mem::replace(slot, header_ptr);
        *header = u64::from(previous).to_le_bytes();
        let total = order_bytes(order) + HEADER_BYTES;
        let Some(remaining) = self.bytes_allocated.checked_sub(total) else {
            return Err(Error::Other(ALLOCATED_UNDERFLOW));
        };
        self.bytes_allocated = remaining;
        Ok(())
    }
}

#[inline]
const fn order_of(size: u32) -> Result<u32, Error> {
    if size > sp_core::MAX_POSSIBLE_ALLOCATION {
        return Err(Error::RequestedAllocationTooLarge);
    }
    let clamped = if size < ALIGNMENT { ALIGNMENT } else { size };
    Ok(clamped.next_power_of_two().trailing_zeros() - ALIGNMENT.trailing_zeros())
}

#[inline]
const fn order_bytes(order: u32) -> u32 {
    ALIGNMENT.wrapping_shl(order)
}

#[inline]
pub(crate) const fn low_u32(raw: u64) -> u32 {
    let [first, second, third, fourth, ..] = raw.to_le_bytes();
    u32::from_le_bytes([first, second, third, fourth])
}

#[inline]
fn to_usize(value: u32) -> usize {
    usize::try_from(value).expect("a u32 fits in usize")
}

#[inline]
fn slice_len(memory: &[u8]) -> u64 {
    u64::try_from(memory.len()).expect("a slice length fits in u64")
}

#[inline]
fn header_mut<'memory>(
    memory: &'memory mut [u8],
    offset: u32,
    out_of_bounds: &'static str,
) -> Result<&'memory mut [u8; size_of::<u64>()], Error> {
    if offset.checked_add(HEADER_BYTES).is_none() {
        return Err(Error::Other(out_of_bounds));
    }
    let Some(slot) = memory.get_mut(to_usize(offset)..).and_then(<[u8]>::first_chunk_mut) else {
        return Err(Error::Other(out_of_bounds));
    };
    Ok(slot)
}

#[cfg(test)]
mod tests {
    use sc_allocator::FreeingBumpHeapAllocator;
    use sp_wasm_interface::Pointer;

    use crate::allocator::{self, Error, HeapAllocator};

    struct StaticMemory<'memory> {
        bytes: &'memory mut [u8],
        pages: u32,
    }

    impl sc_allocator::Memory for StaticMemory<'_> {
        fn with_access_mut<R>(&mut self, run: impl FnOnce(&mut [u8]) -> R) -> R {
            run(self.bytes)
        }

        fn with_access<R>(&self, run: impl FnOnce(&[u8]) -> R) -> R {
            run(self.bytes)
        }

        fn grow(&mut self, _: u32) -> Result<(), ()> {
            Err(())
        }

        fn pages(&self) -> u32 {
            self.pages
        }

        fn max_pages(&self) -> Option<u32> {
            Some(self.pages)
        }
    }

    struct Oracle {
        ours: HeapAllocator,
        sdk: FreeingBumpHeapAllocator,
        ours_mem: Vec<u8>,
        sdk_mem: Vec<u8>,
        pages: u32,
    }

    impl Oracle {
        fn new(pages: u32, heap_base: u32) -> Self {
            let len = usize::try_from(pages).expect("pages fit in usize") * crate::PAGE_BYTES;
            Self {
                ours: HeapAllocator::new(heap_base),
                sdk: FreeingBumpHeapAllocator::new(heap_base),
                ours_mem: vec![0; len],
                sdk_mem: vec![0; len],
                pages,
            }
        }

        fn allocate(&mut self, size: u32) -> Result<Pointer<u8>, Error> {
            let ours = self.ours.allocate(&mut self.ours_mem, size);
            let sdk = self
                .sdk
                .allocate(&mut StaticMemory { bytes: &mut self.sdk_mem, pages: self.pages }, size);
            assert_eq!(ours, sdk, "allocate({size}) result mismatch");
            assert_eq!(
                self.ours.bytes_allocated,
                self.sdk.stats().bytes_allocated,
                "allocate({size}) bytes_allocated mismatch"
            );
            assert_eq!(self.ours_mem, self.sdk_mem, "allocate({size}) linear memory mismatch");
            ours
        }

        fn deallocate(&mut self, pointer: Pointer<u8>) -> Result<(), Error> {
            let ours = self.ours.deallocate(&mut self.ours_mem, pointer);
            let sdk = self.sdk.deallocate(
                &mut StaticMemory { bytes: &mut self.sdk_mem, pages: self.pages },
                pointer,
            );
            assert_eq!(ours, sdk, "deallocate({pointer:?}) result mismatch");
            assert_eq!(
                self.ours.bytes_allocated,
                self.sdk.stats().bytes_allocated,
                "deallocate({pointer:?}) bytes_allocated mismatch"
            );
            assert_eq!(
                self.ours_mem, self.sdk_mem,
                "deallocate({pointer:?}) linear memory mismatch"
            );
            ours
        }

        fn write_raw(&mut self, offset: usize, bytes: &[u8]) {
            if let Some(slot) = self.ours_mem.get_mut(offset..offset + bytes.len()) {
                // reason: slot was sliced to `bytes.len()`.
                for (target, byte) in slot.iter_mut().zip(bytes) {
                    *target = *byte;
                }
            }
            if let Some(slot) = self.sdk_mem.get_mut(offset..offset + bytes.len()) {
                // reason: slot was sliced to `bytes.len()`.
                for (target, byte) in slot.iter_mut().zip(bytes) {
                    *target = *byte;
                }
            }
        }

        fn assert_poisoned(&mut self) {
            let alloc = self.allocate(allocator::ALIGNMENT);
            assert_eq!(alloc, Err(Error::Other("the allocator has been poisoned")));
            let dealloc = self.deallocate(Pointer::new(allocator::HEADER_BYTES));
            assert_eq!(dealloc, Err(Error::Other("the allocator has been poisoned")));
        }
    }

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut state = self.0;
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            self.0 = state;
            state
        }

        fn u32(&mut self, upper: u32) -> u32 {
            let value = self.next() % u64::from(upper);
            u32::try_from(value).expect("remainder fits in u32")
        }

        fn usize(&mut self, upper: usize) -> usize {
            let value = self.next() % u64::try_from(upper).expect("usize fits in u64");
            usize::try_from(value).expect("remainder fits in usize")
        }
    }

    fn take_at<T: Copy>(items: &mut Vec<T>, index: usize) -> T {
        let last = items.pop().expect("vector holds the chosen index");
        let Some(slot) = items.get_mut(index) else {
            return last;
        };
        core::mem::replace(slot, last)
    }

    #[test]
    fn edge_sizes_alignments_oom_and_poison_match_sdk() {
        for heap_base in
            [0, 1, 7, 8, 9, 15, 16, 1023, 1024, 65_536 - 24, 65_536 - 16, 65_536 - 8, 65_536]
        {
            let mut oracle = Oracle::new(2, heap_base);
            let mut live = Vec::new();
            for size in [0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 255, 256, 257] {
                if let Ok(pointer) = oracle.allocate(size) {
                    live.push(pointer);
                } else {
                    oracle.assert_poisoned();
                    break;
                }
            }
            if !oracle.ours.poisoned {
                for pointer in live.into_iter().rev() {
                    oracle.deallocate(pointer).expect("valid deallocation");
                }
            }
        }

        // Power-of-two boundaries up to sp_core::MAX_POSSIBLE_ALLOCATION + 1.
        for shift in 3_u32..=25 {
            let power = 1_u32.wrapping_shl(shift);
            for size in [power - 1, power, power.saturating_add(1)] {
                let pages = if size > sp_core::MAX_POSSIBLE_ALLOCATION {
                    1
                } else {
                    (size.max(allocator::ALIGNMENT).next_power_of_two() + allocator::HEADER_BYTES)
                        .div_ceil(65_536)
                        + 1
                };
                let mut oracle = Oracle::new(pages, 0);
                let result = oracle.allocate(size);
                if size > sp_core::MAX_POSSIBLE_ALLOCATION {
                    assert_eq!(result, Err(Error::RequestedAllocationTooLarge));
                    oracle.assert_poisoned();
                } else {
                    let pointer = result.expect("in-range allocation should succeed");
                    oracle.deallocate(pointer).expect("freeing in-range allocation");
                    let reused = oracle.allocate(size).expect("reusing freed block succeeds");
                    assert_eq!(reused, pointer);
                }
            }
        }

        // Exact page-boundary exhaustion: fill to the last byte, then fail by 1 byte.
        let mut exact = Oracle::new(1, 0);
        let mut kept = Vec::new();
        while exact.ours.bumper + 16 <= 65_536 {
            kept.push(exact.allocate(8).expect("allocation fits in page"));
        }
        assert_eq!(exact.ours.bumper, 65_536);
        assert_eq!(exact.allocate(1), Err(Error::AllocatorOutOfSpace));
        exact.assert_poisoned();
    }

    #[test]
    fn invalid_frees_and_double_free_match_sdk() {
        for bad in [0, 1, 7, 8, 65_536, 65_536 + 4, u32::MAX] {
            let mut oracle = Oracle::new(1, 0);
            let _ =
                oracle.deallocate(Pointer::new(bad)).expect_err("invalid free pointer is refused");
            oracle.assert_poisoned();
        }
        let mut oracle = Oracle::new(1, 0);
        let pointer = oracle.allocate(16).expect("first allocation should succeed");
        oracle.deallocate(pointer).expect("first free should succeed");
        let _ = oracle.deallocate(pointer).expect_err("double free is refused");
        oracle.assert_poisoned();
    }

    #[test]
    fn corrupted_headers_and_underflow_match_sdk() {
        for (raw, expect_err) in [
            (allocator::OCCUPIED_BIT | 1, true),
            (allocator::OCCUPIED_BIT | u64::from(allocator::ORDERS_U32), true),
            (0xFFFF_FFFE_0000_0000 | u64::from(u32::MAX), false),
        ] {
            let mut oracle = Oracle::new(1, 0);
            let first = oracle.allocate(16).expect("initial allocation should succeed");
            oracle.deallocate(first).expect("initial free should succeed");
            let header = usize::try_from(u32::from(first) - allocator::HEADER_BYTES)
                .expect("header offset fits usize");
            oracle.write_raw(header, &raw.to_le_bytes());
            let next = oracle.allocate(16);
            if expect_err {
                let _ = next.expect_err("corrupted free list is refused");
                oracle.assert_poisoned();
            } else {
                let reused = next.expect("high bits without occupied bit stay valid");
                assert_eq!(reused, first);
            }
        }
        let mut oob = Oracle::new(1, 0);
        let first = oob.allocate(16).expect("initial allocation should succeed");
        oob.deallocate(first).expect("initial free should succeed");
        let header = usize::try_from(u32::from(first) - allocator::HEADER_BYTES)
            .expect("header offset fits usize");
        oob.write_raw(header, &u64::from(65_536_u32).to_le_bytes());
        assert_eq!(oob.allocate(16).expect("popping first installs corrupted next link"), first);
        assert_eq!(
            oob.allocate(16).expect_err("out-of-bounds free list head is refused"),
            Error::Other("Invalid header pointer detected")
        );
        oob.assert_poisoned();

        let mut bad_order = Oracle::new(1, 0);
        let pointer = bad_order.allocate(16).expect("initial allocation should succeed");
        let header = usize::try_from(u32::from(pointer) - allocator::HEADER_BYTES)
            .expect("header offset fits usize");
        bad_order.write_raw(
            header,
            &(allocator::OCCUPIED_BIT | u64::from(allocator::ORDERS_U32)).to_le_bytes(),
        );
        let _ = bad_order.deallocate(pointer).expect_err("invalid header order is refused");
        bad_order.assert_poisoned();

        let mut underflow = Oracle::new(1, 0);
        let pointer = underflow.allocate(8).expect("small allocation should succeed");
        let header = usize::try_from(u32::from(pointer) - allocator::HEADER_BYTES)
            .expect("header offset fits usize");
        underflow.write_raw(header, &(allocator::OCCUPIED_BIT | 4).to_le_bytes());
        let error =
            underflow.deallocate(pointer).expect_err("allocated bytes underflow is refused");
        assert_eq!(error, Error::Other("underflow of the currently allocated bytes count"));
        assert_eq!(
            underflow.ours_mem.get(header..header + size_of::<u64>()),
            Some(u64::from(u32::MAX).to_le_bytes().as_slice())
        );
        underflow.assert_poisoned();
    }

    #[test]
    fn random_sequences_match_sdk_bit_for_bit() {
        for seed in 1_u64..=128 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let pages = 1 + rng.u32(8);
            let heap_base = rng.u32(1024);
            let mut oracle = Oracle::new(pages, heap_base);
            let mut live: Vec<Pointer<u8>> = Vec::new();
            let mut freed: Vec<Pointer<u8>> = Vec::new();

            for _ in 0..400 {
                let action = rng.u32(100);
                if action < 55 {
                    let size = match rng.u32(10) {
                        0 => 0,
                        1..=5 => rng.u32(256),
                        6..=8 => 1_u32.wrapping_shl(rng.u32(16)),
                        _ => rng.u32(131_072),
                    };
                    if let Ok(pointer) = oracle.allocate(size) {
                        // Touch payload bytes to confirm allocator only uses the 8-byte header.
                        let payload_start =
                            usize::try_from(u32::from(pointer)).expect("payload offset fits usize");
                        let tag = [u8::try_from(seed & 0xFF).expect("masked seed fits u8"); 8];
                        oracle.write_raw(payload_start, &tag);
                        freed.retain(|&other| other != pointer);
                        live.push(pointer);
                    } else {
                        oracle.assert_poisoned();
                        break;
                    }
                } else if action < 97 && !live.is_empty() {
                    let index = rng.usize(live.len());
                    let pointer = take_at(&mut live, index);
                    oracle.deallocate(pointer).expect("live pointer frees cleanly");
                    freed.push(pointer);
                } else if action == 97 && !freed.is_empty() {
                    let index = rng.usize(freed.len());
                    let pointer = take_at(&mut freed, index);
                    if oracle.deallocate(pointer).is_err() {
                        oracle.assert_poisoned();
                        break;
                    }
                } else if action == 98 {
                    if oracle.allocate(sp_core::MAX_POSSIBLE_ALLOCATION + 1).is_err() {
                        oracle.assert_poisoned();
                        break;
                    }
                } else if let Some(&pointer) = live.first() {
                    let header = usize::try_from(u32::from(pointer) - allocator::HEADER_BYTES)
                        .expect("header offset fits usize");
                    let bad_order = u64::from(allocator::ORDERS_U32) | allocator::OCCUPIED_BIT;
                    oracle.write_raw(header, &bad_order.to_le_bytes());
                    let _ =
                        oracle.deallocate(pointer).expect_err("corrupted header order is refused");
                    oracle.assert_poisoned();
                    break;
                }
            }
        }
    }
}
