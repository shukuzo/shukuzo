//! Store-bound view of one Wasmtime linear memory.
//!
//! # Soundness invariant
//!
//! Both views cache the base and the length of the bound memory. A fixed memory never changes
//! either. A growing one changes them only inside `Growing::grow`, which reads them again before
//! it returns: its limiter refuses every other growth.
//!
//! `Bound` is `!Send + !Sync` (from `NonNull<u8>`). Its fields are private and it has no public
//! constructor, `Default`, or `Clone`. `BoundStore` owns the Wasmtime store privately, performs
//! one top-level instantiation, and never exposes the store, its payload by mutable reference,
//! `AsContextMut`, or `into_data`.
//!
//! Host closures receive `Caller` by value and are `'static` (wasmtime-50.0.3, linker.rs:413,540,
//! func.rs:377,1887). Although `Caller` exposes `&mut Bound` and `AsContextMut`, safe code cannot
//! hold two mutable payloads simultaneously to swap views across stores, construct a payload,
//! or move one out past store drop. A host function can still try to grow memory (it fails at
//! the declared maximum or the limiter) or instantiate again (the view stays on the first
//! instance's memory, which lives until store drop, store.rs:141-143). Neither invalidates the
//! view.
//!
//! # Measured basis
//!
//! `Memory::data_and_store_mut` accounts for 3.85% of live import samples (`d1f780b5`, 60 s at
//! 999 Hz) and 11.47% of production-profile block execution on block 8,513,830 (`7eea47e650`,
//! 29K samples at 2999 Hz). Disassembly of the production fat-LTO binary shows a non-inlined
//! 35-instruction, 6-hop dependent load chain in `Memory::data_and_store_mut` replaced by two
//! direct loads off `Caller::data_mut()` in `malloc`, with `free` inlined into
//! `array_call_trampoline` without any `call` instruction, saving 8.30% cycles/block on block
//! 8,513,830 and 8.23% cycles/block on block 9,330,688 in A/B/B/A.

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entry 4: removes Memory::data_and_store_mut (3.85% live import at d1f780b5, 11.47% production harness at 7eea47e650, -8.30%/-8.23% cycles/block in A/B/B/A, verified by production fat-LTO disassembly of malloc/free)"
)]

mod stop;

use core::ptr::NonNull;
use std::sync::Arc;

use parking_lot::Mutex;
use shukuzo_allocator::{Apart, Balance, Mapping};
use wasmtime::{
    AsContextMut as _, Caller, Extern, ExternType, Func, Global, Instance, InstancePre, Memory,
    Store, StoreContextMut, TypedFunc, Val, WasmParams, WasmResults,
};

/// Ends the calls that run under it, one after the other, from any thread.
///
/// The guest's code has no check for it: its memory becomes inaccessible, and its next access is a
/// trap as one out of bounds is. A host function that runs keeps the memory until it returns.
///
/// # Engine requirements
///
/// `Stop` revokes linear memory with `mprotect(PROT_NONE)` and relies on Wasmtime's signal handler
/// turning the guest's next access into a trap. The engine must therefore use on-demand
/// `MmapMemory` with signals-based traps and disable bulk memory, threads, and GC (whose
/// linear-memory operations may run outside JIT trap-table entries). Only one instance may attach
/// to a `Stop` at a time.
pub struct Stop {
    /// Zero while the guest runs, which no Rust borrow of its memory outlives.
    #[expect(
        clippy::disallowed_types,
        reason = "the thread that stops and the one that runs the guest change it at the same time"
    )]
    state: core::sync::atomic::AtomicU32,
    /// Locked while the protection of the memory changes.
    guest: Mutex<stop::Guest>,
}

/// Failure while creating a [`BoundStore`] and binding its linear memory.
#[derive(Debug)]
pub enum InstantiateError {
    /// Wasmtime failed to instantiate the module.
    Instantiate(wasmtime::Error),
    /// The named export is not a linear memory.
    InvalidMemory,
    /// The memory is growable (`maximum != Some(minimum)`).
    MemoryNotFixed,
    /// The module did not export the requested memory name.
    MissingMemory,
}

/// Cached raw base pointer and byte length of the store's single bound linear memory.
#[derive(Clone, Copy)]
struct RawView {
    base: NonNull<u8>,
    len: usize,
}

impl RawView {
    fn new<C: wasmtime::AsContext>(memory: &Memory, store: &C) -> Self {
        let base = NonNull::new(memory.data_ptr(store))
            .expect("VMMemoryDefinition::base is a NonZeroUsize VmPtr");
        Self { base, len: memory.data_size(store) }
    }

    /// # Safety
    ///
    /// `self` is the current view of the memory bound in a store that `'store` borrows shared.
    #[inline]
    unsafe fn read<'store>(self) -> &'store [u8] {
        // SAFETY: the same allocation as in `write`, shared for the duration of the borrow.
        unsafe { core::slice::from_raw_parts(self.base.as_ptr(), self.len) }
    }

    /// # Safety
    ///
    /// `self` is the current view of the memory bound in a store that `'store` borrows mutably.
    #[inline]
    unsafe fn write<'store>(self) -> &'store mut [u8] {
        // SAFETY: the bound memory lives as long as its store
        // (`wasmtime-50.0.3/src/runtime/store.rs:141-143,2496-2541`,
        // `vm/instance/allocator/pooling.rs:674-700`). `into_memory()` rejects shared
        // memories (`externals.rs:134-137`). `base` came from `Memory::data_ptr`
        // (`memory.rs:479-484`), returning `VmPtr`'s non-null exposed-provenance pointer
        // (`vm/provenance.rs:91-93,111-119`), linear memory is disjoint from
        // `StoreInner` (`memory.rs:449-468`, `store.rs:238-271,472,1404-1416`), and
        // `&mut Caller` prevents concurrent guest execution or overlapping host borrows.
        unsafe { core::slice::from_raw_parts_mut(self.base.as_ptr(), self.len) }
    }
}

/// The cached view of an immovable memory.
#[derive(Default)]
pub struct FixedView(Option<RawView>);

/// Opaque Wasmtime store payload pairing caller state `T` with its store-bound linear memory view.
pub struct Bound<T, V> {
    view: V,
    data: T,
}

/// Wasmtime [`Store`] bound at construction to one instance and its linear memory.
pub struct BoundStore<T: 'static, V: View> {
    store: Store<Bound<T, V>>,
    instance: Instance,
    memory: Memory,
    #[expect(dead_code, reason = "it ends after the store has unmapped the memory")]
    apart: V::Apart,
}

impl<T: 'static, V: View> BoundStore<T, V> {
    /// Instantiates `pre` once in a fresh store and binds its exported linear memory
    /// `memory_export` through `view`.
    pub fn instantiate(
        pre: &InstancePre<Bound<T, V>>,
        memory_export: &str,
        view: V,
        data: T,
    ) -> Result<Self, InstantiateError> {
        let apart = view.apart();
        let mut store = Store::new(pre.module().engine(), Bound { view, data });
        let (instance, memory) = V::instantiate(pre, memory_export, &mut store)?;
        Ok(Self { store, instance, memory, apart })
    }

    /// Returns a shared reference to the store's caller state.
    #[inline]
    #[must_use]
    pub fn data(&self) -> &T {
        &self.store.data().data
    }

    /// Type-checks `func` against `(Params) -> Results`.
    ///
    /// # Errors
    ///
    /// Returns an error if `func`'s WebAssembly signature does not match `(Params) -> Results`.
    pub fn func_typed<Params: WasmParams, Results: WasmResults>(
        &self,
        func: Func,
    ) -> wasmtime::Result<TypedFunc<Params, Results>> {
        func.typed(&self.store)
    }

    /// Returns a shared slice of the bound linear memory, or `None` once the call was stopped.
    #[inline]
    #[must_use]
    pub fn memory(&self) -> Option<&[u8]> {
        if self.store.data().view.has_memory() { Some(self.memory.data(&self.store)) } else { None }
    }

    /// Borrows the same context a host function receives, for the input allocation.
    pub fn context(&mut self) -> Access<'_, T, V> {
        Access::of(self.store.as_context_mut())
    }

    /// Returns a mutable reference to the store's caller state.
    #[inline]
    pub fn data_mut(&mut self) -> &mut T {
        &mut self.store.data_mut().data
    }

    /// Looks up export `name` on the store's instance.
    pub fn export(&mut self, name: &str) -> Option<Extern> {
        self.instance.get_export(&mut self.store, name)
    }

    /// Reads the current value of `global`.
    pub fn global_get(&mut self, global: &Global) -> Val {
        global.get(&mut self.store)
    }

    /// Returns a mutable slice of the bound linear memory, or `None` once the call was stopped.
    #[inline]
    pub fn memory_mut(&mut self) -> Option<&mut [u8]> {
        if self.store.data().view.has_memory() {
            Some(self.memory.data_mut(&mut self.store))
        } else {
            None
        }
    }

    /// Invokes a typed WebAssembly export in this store.
    ///
    /// # Errors
    ///
    /// Returns an error if the guest traps, a host call returns an error, or the call was stopped.
    pub fn call<Params: WasmParams, Results: WasmResults>(
        &mut self,
        func: &TypedFunc<Params, Results>,
        params: Params,
    ) -> wasmtime::Result<Results> {
        let guard = GuestCall::new(&mut self.store);
        if !guard.live {
            let _ = guard.finish();
            return Err(wasmtime::Error::msg("the call was stopped"));
        }
        let results = func.call(&mut *guard.store, params);
        if guard.finish() { results } else { Err(wasmtime::Error::msg("the call was stopped")) }
    }
}

/// Restores the host's borrow of linear memory even if a guest call unwinds.
#[clippy::has_significant_drop]
struct GuestCall<'store, T: 'static, V: View> {
    store: &'store mut Store<Bound<T, V>>,
    entered: bool,
    live: bool,
}

impl<'store, T: 'static, V: View> GuestCall<'store, T, V> {
    fn new(store: &'store mut Store<Bound<T, V>>) -> Self {
        let live = store.data_mut().view.leave();
        Self { store, entered: false, live }
    }

    fn finish(mut self) -> bool {
        self.entered = true;
        self.store.data_mut().view.enter()
    }
}

impl<T: 'static, V: View> Drop for GuestCall<'_, T, V> {
    fn drop(&mut self) {
        if !self.entered {
            let _ = self.store.data_mut().view.enter();
        }
    }
}

/// A host borrow that keeps the store and its bound view together.
#[clippy::has_significant_drop]
pub struct Access<'borrow, T: 'static, V: View>(StoreContextMut<'borrow, Bound<T, V>>);

impl<'borrow, T: 'static, V: View> Access<'borrow, T, V> {
    /// Borrows the caller for one host function.
    #[inline]
    pub fn new(caller: &'borrow mut Caller<'_, Bound<T, V>>) -> Self {
        Self::of(caller.as_context_mut())
    }

    /// Mutable caller state alone.
    #[inline]
    pub fn data_mut(&mut self) -> &mut T {
        &mut self.0.data_mut().data
    }

    /// Accounts for what the host function left allocated.
    ///
    /// # Errors
    ///
    /// Returns an error if the instance may not take as much.
    #[inline]
    pub fn hold(&mut self) -> wasmtime::Result<()> {
        if self.0.data_mut().view.hold() {
            Ok(())
        } else {
            Err(wasmtime::Error::msg("memory grant refused"))
        }
    }

    #[inline]
    fn of(mut store: StoreContextMut<'borrow, Bound<T, V>>) -> Self {
        // reason: a stopped call has no memory left, which the host function that asks for it reports.
        let _ = store.data_mut().view.enter();
        Self(store)
    }
}

impl<T: 'static, V: View> Drop for Access<'_, T, V> {
    #[inline]
    fn drop(&mut self) {
        let _ = self.0.data_mut().view.leave();
    }
}

/// The turns that a guest and its host functions take.
pub trait Turn {
    /// Whether the instance's linear memory is still accessible to the host.
    fn has_memory(&self) -> bool;

    /// Takes the memory from the guest until [`Self::leave`]. Returns whether it still has one,
    /// which a stopped call has not.
    fn enter(&mut self) -> bool;

    /// Gives the memory back to the guest. Returns whether it still has memory to run with.
    fn leave(&mut self) -> bool;

    /// Accounts for what the host left allocated. Returns whether the instance may take as much.
    fn hold(&mut self) -> bool;
}

/// The instance's linear memory policy.
pub trait View: Turn + Sized + 'static {
    /// Holds what the store maps beside the granted memory, and outlives the store.
    type Apart;

    /// What the store maps beside the granted memory, for [`BoundStore`] to hold past it.
    fn apart(&self) -> Self::Apart;

    /// Configures `store`, instantiates `pre`, and binds `memory_export` under this view's
    /// memory grant policy.
    fn instantiate<T: 'static>(
        pre: &InstancePre<Bound<T, Self>>,
        memory_export: &str,
        store: &mut Store<Bound<T, Self>>,
    ) -> Result<(Instance, Memory), InstantiateError>;

    /// The bound bytes, absent during the start function.
    fn read<'borrow, T>(access: &'borrow Access<'_, T, Self>) -> Option<&'borrow [u8]>;

    /// Borrows the bytes and caller state together.
    fn parts<'borrow, T>(
        access: &'borrow mut Access<'_, T, Self>,
    ) -> (Option<&'borrow mut [u8]>, &'borrow mut T);

    /// Makes a new bump allocation accessible up to the module's limit.
    fn grow<T, F: FnOnce(&T) -> u64>(access: &mut Access<'_, T, Self>, end: F);
}

fn exported_memory<T, V>(
    store: &mut Store<Bound<T, V>>,
    instance: Instance,
    memory_export: &str,
) -> Result<Memory, InstantiateError> {
    let Some(export) = instance.get_export(store, memory_export) else {
        return Err(InstantiateError::MissingMemory);
    };
    export.into_memory().ok_or(InstantiateError::InvalidMemory)
}

impl Turn for FixedView {
    #[inline]
    fn has_memory(&self) -> bool {
        self.0.is_some()
    }

    #[inline]
    fn enter(&mut self) -> bool {
        true
    }

    #[inline]
    fn leave(&mut self) -> bool {
        true
    }

    #[inline]
    fn hold(&mut self) -> bool {
        true
    }
}

impl View for FixedView {
    type Apart = ();

    fn apart(&self) {}

    fn instantiate<T: 'static>(
        pre: &InstancePre<Bound<T, Self>>,
        memory_export: &str,
        store: &mut Store<Bound<T, Self>>,
    ) -> Result<(Instance, Memory), InstantiateError> {
        let instance = pre.instantiate(&mut *store).map_err(InstantiateError::Instantiate)?;
        let memory = exported_memory(store, instance, memory_export)?;
        let memory_type = memory.ty(&*store);
        if memory_type.maximum() != Some(memory_type.minimum()) {
            return Err(InstantiateError::MemoryNotFixed);
        }
        store.data_mut().view.0 = Some(RawView::new(&memory, &*store));
        Ok((instance, memory))
    }

    #[inline]
    fn read<'borrow, T>(access: &'borrow Access<'_, T, Self>) -> Option<&'borrow [u8]> {
        let view = access.0.data().view.0?;
        // SAFETY: bound in this store, and `maximum == Some(minimum)` keeps it as it was bound.
        Some(unsafe { view.read() })
    }

    #[inline]
    fn parts<'borrow, T>(
        access: &'borrow mut Access<'_, T, Self>,
    ) -> (Option<&'borrow mut [u8]>, &'borrow mut T) {
        let bound = access.0.data_mut();
        // SAFETY: bound in this store. `bind` checked `maximum == Some(minimum)`, so
        // `LocalMemory::grow` is a no-op at zero (`wasmtime-50.0.3/src/runtime/vm/memory.rs:615-617`)
        // and rejects every `delta_pages > 0` before touching the allocation (`:668-672`).
        let bytes = bound.view.0.map(|view| unsafe { view.write() });
        (bytes, &mut bound.data)
    }

    #[inline]
    fn grow<T, F: FnOnce(&T) -> u64>(_: &mut Access<'_, T, Self>, _: F) {}
}

/// The bytes that a growing memory may take.
#[derive(Default)]
struct HeapEnd(usize);

/// Only an allocation by the host can raise the limit after creation.
#[derive(Default)]
#[clippy::has_significant_drop]
pub struct Growing {
    memory: Option<(Memory, RawView)>,
    heap_end: HeapEnd,
    apart: Arc<Apart>,
    admission: Option<Admission>,
    stop: Option<Attachment>,
}

/// A stop waiting for this instance's memory, or attached to it until drop.
enum Attachment {
    Pending(Arc<Stop>),
    Active(Arc<Stop>),
}

impl Attachment {
    fn active(&self) -> Option<&Stop> {
        match self {
            Self::Pending(_) => None,
            Self::Active(stop) => Some(stop),
        }
    }
}

/// Asks for all that one instance takes: its linear memory, and what the host functions it calls
/// leave allocated.
struct Admission {
    admit: Box<dyn FnMut(usize) -> bool + Send>,
    /// What the thread allocated since the instance was made.
    balance: Balance,
    /// The most that the host held for the instance so far.
    host: usize,
}

impl Growing {
    /// An instance whose bytes `admit` accepts before they are mapped. A growth that then fails
    /// returns to the size before it. What `admit` owns lives as long as the instance.
    pub fn admitted<F: FnMut(usize) -> bool + Send + 'static>(admit: F) -> Self {
        let balance = Balance::of_thread();
        let admission = Admission { admit: Box::new(admit), balance, host: 0 };
        Self {
            memory: None,
            heap_end: HeapEnd(0),
            apart: Arc::default(),
            admission: Some(admission),
            stop: None,
        }
    }

    /// The same memory in an instance whose call `stop` ends.
    ///
    /// The engine must meet the requirements documented on [`Stop`], and at most one instance may
    /// attach to `stop` at a time.
    #[must_use]
    pub fn stopped_by(mut self, stop: Arc<Stop>) -> Self {
        self.stop = Some(Attachment::Pending(stop));
        self
    }

    fn attach(&mut self, memory: &Memory, view: RawView) {
        if let Some(Attachment::Pending(stop)) = &self.stop {
            stop.attach(view);
            self.stop = Some(Attachment::Active(Arc::clone(stop)));
        }
        self.memory = Some((*memory, view));
    }

    fn resize(&mut self, memory: &Memory, view: RawView) {
        self.memory = Some((*memory, view));
        if let Some(stop) = self.stop.as_ref().and_then(Attachment::active) {
            stop.resize(view);
        }
    }

    fn admits(&mut self, memory: usize) -> bool {
        self.admission
            .as_mut()
            .is_none_or(|Admission { admit, balance: _, host }| admit(memory.saturating_add(*host)))
    }
}

impl Drop for Growing {
    /// A store drops its data before it unmaps its memories
    /// (`wasmtime-50.0.4/src/runtime/store.rs:2496-2506`).
    fn drop(&mut self) {
        if let Some(stop) = self.stop.as_ref().and_then(Attachment::active) {
            stop.end();
        }
        self.apart.unmap();
    }
}

impl wasmtime::ResourceLimiter for HeapEnd {
    fn memory_growing(
        &mut self,
        _: usize,
        desired: usize,
        _: Option<usize>,
    ) -> wasmtime::Result<bool> {
        Ok(desired <= self.0)
    }

    fn table_growing(&mut self, _: usize, _: usize, _: Option<usize>) -> wasmtime::Result<bool> {
        Ok(true)
    }
}

impl View for Growing {
    type Apart = Arc<Apart>;

    fn apart(&self) -> Arc<Apart> {
        Arc::clone(&self.apart)
    }

    fn instantiate<T: 'static>(
        pre: &InstancePre<Bound<T, Self>>,
        memory_export: &str,
        store: &mut Store<Bound<T, Self>>,
    ) -> Result<(Instance, Memory), InstantiateError> {
        store.limiter(|bound| &mut bound.view.heap_end);
        let initial = match pre.module().get_export(memory_export) {
            Some(ExternType::Memory(ty)) => {
                let Some(bytes) = ty
                    .minimum()
                    .checked_mul(ty.page_size())
                    .and_then(|value| usize::try_from(value).ok())
                else {
                    return Err(InstantiateError::Instantiate(wasmtime::Error::msg(
                        "initial linear memory exceeds addressable space",
                    )));
                };
                bytes
            }
            _ => 0,
        };
        let engine = store.engine();
        let mmap_backed = engine.get_memory_reservation() > 0 || engine.get_memory_guard_size() > 0;
        let stop_compatible =
            engine.pooling_allocator_metrics().is_none() && !engine.is_pulley() && mmap_backed;
        let guards = 2 * engine.get_memory_guard_size();
        let range = usize::try_from(engine.get_memory_reservation() + guards)
            .expect("a reservation fits the address space");
        let view = &mut store.data_mut().view;
        if view.stop.is_some() && !stop_compatible {
            return Err(InstantiateError::Instantiate(wasmtime::Error::msg(
                "Stop requires on-demand mmap linear memory with signal traps",
            )));
        }
        let granted = if view.admits(initial) {
            view.heap_end = HeapEnd(initial);
            let apart = Arc::clone(&view.apart);
            let mapping = Mapping::Reserved {
                bytes: initial,
                rest: range.saturating_sub(initial),
                apart: &apart,
            };
            shukuzo_allocator::try_granted(&mapping, || pre.instantiate(&mut *store))
        } else {
            None
        };
        let Some(result) = granted else {
            return Err(InstantiateError::Instantiate(wasmtime::Error::msg(
                "memory grant refused",
            )));
        };
        let instance = result.map_err(InstantiateError::Instantiate)?;
        let memory = exported_memory(store, instance, memory_export)?;
        let raw = RawView::new(&memory, &*store);
        let bound = &mut store.data_mut().view;
        assert_eq!(raw.len, bound.heap_end.0, "a start function cannot grow the memory");
        bound.attach(&memory, raw);
        Ok((instance, memory))
    }

    #[inline]
    fn read<'borrow, T>(access: &'borrow Access<'_, T, Self>) -> Option<&'borrow [u8]> {
        let (_, view) = access.0.data().view.memory?;
        // SAFETY: bound in this store, and `grow` replaces the view whenever the memory changes.
        Some(unsafe { view.read() })
    }

    #[inline]
    fn parts<'borrow, T>(
        access: &'borrow mut Access<'_, T, Self>,
    ) -> (Option<&'borrow mut [u8]>, &'borrow mut T) {
        let bound = access.0.data_mut();
        // SAFETY: bound in this store, and `grow` replaces the view whenever the memory changes.
        let bytes = bound.view.memory.map(|(_, view)| unsafe { view.write() });
        (bytes, &mut bound.data)
    }

    fn grow<T, F: FnOnce(&T) -> u64>(access: &mut Access<'_, T, Self>, end: F) {
        let Some((memory, RawView { base: _, len: current })) = access.0.data().view.memory else {
            return;
        };
        let end = end(&access.0.data().data);
        let bytes = u64::try_from(current).expect("a slice length fits in u64");
        if end <= bytes {
            return;
        }
        let page =
            core::num::NonZeroU64::new(memory.page_size(&access.0)).expect("a page has bytes");
        let pages = end.div_ceil(page.get());
        if memory.ty(&access.0).maximum().is_none_or(|max| pages > max) {
            return;
        }
        let limit = usize::try_from(pages * page.get()).expect("wasm32 memory fits the host");
        let view = &mut access.0.data_mut().view;
        if !view.admits(limit) {
            return;
        }
        view.heap_end = HeapEnd(limit);
        let _ = shukuzo_allocator::try_granted(&Mapping::Memory(limit - current), || {
            let grown = memory.grow(&mut access.0, pages - bytes / page)?;
            access.0.data().view.apart.commit(limit - current);
            Ok::<u64, wasmtime::Error>(grown)
        });
        let raw = RawView::new(&memory, &access.0);
        let bound = &mut access.0.data_mut().view;
        bound.resize(&memory, raw);
        bound.heap_end = HeapEnd(raw.len);
        if raw.len < limit {
            // The allocator reports out of space from the unchanged slice.
            let _ = bound.admits(raw.len);
        }
    }
}

impl Turn for Growing {
    #[inline]
    fn has_memory(&self) -> bool {
        self.memory.is_some()
    }

    #[inline]
    fn enter(&mut self) -> bool {
        let has_memory = self.stop.as_ref().and_then(Attachment::active).is_none_or(Stop::enter);
        if !has_memory {
            self.memory = None;
        }
        has_memory
    }

    #[inline]
    fn leave(&mut self) -> bool {
        self.stop.as_ref().and_then(Attachment::active).is_none_or(Stop::leave)
    }

    #[inline]
    fn hold(&mut self) -> bool {
        let Some(admission) = &mut self.admission else { return true };
        // reason: below zero the thread freed what the instance found allocated.
        let host = usize::try_from(admission.balance.bytes()).unwrap_or(0);
        if host <= admission.host {
            return true;
        }
        admission.host = host;
        self.admits(self.heap_end.0)
    }
}

#[cfg(test)]
mod tests {
    use core::assert_matches;
    use std::sync::Arc;

    use wasmtime::{Caller, Config, Engine, Linker, Module, PoolingAllocationConfig};

    use crate::{Access, Bound, BoundStore, FixedView, InstantiateError, Stop, View as _};

    #[test]
    fn only_the_host_extends_the_original_allocation() {
        let engine = Engine::default();
        let wasm = wat::parse_str(
            r#"(module
            (memory (export "memory") 1 3)
            (func (export "grow") (result i32) (memory.grow (i32.const 1))))"#,
        )
        .unwrap();
        let module = Module::new(&engine, wasm).unwrap();
        let pre =
            Linker::<Bound<(), crate::Growing>>::new(&engine).instantiate_pre(&module).unwrap();
        let mut store =
            BoundStore::instantiate(&pre, "memory", crate::Growing::default(), ()).unwrap();
        let grow = store.export("grow").unwrap().into_func().unwrap();
        let grow = store.func_typed::<(), i32>(grow).unwrap();
        let base = store.memory().unwrap().as_ptr();
        for (end, pages) in [(0, 1), (65537, 2), (196_608, 3), (196_609, 3)] {
            crate::Growing::grow(&mut store.context(), |()| end);
            assert_eq!(store.call(&grow, ()).unwrap(), -1);
            let mut access = store.context();
            let (bytes, ()) = crate::Growing::parts(&mut access);
            let bytes = bytes.unwrap();
            assert_eq!(bytes.len(), pages * 65536);
            assert_eq!(bytes.as_ptr(), base);
        }
    }

    fn stop_engine() -> Engine {
        let mut config = Config::new();
        let _ = config.wasm_features(
            wasmtime::WasmFeatures::BULK_MEMORY
                .union(wasmtime::WasmFeatures::THREADS)
                .union(wasmtime::WasmFeatures::GC),
            false,
        );
        Engine::new(&config).unwrap()
    }

    #[test]
    fn a_stop_ends_the_running_call_and_every_later_one() {
        let engine = stop_engine();
        let module = wat::parse_str(
            r#"(module
            (import "env" "begun" (func $begun))
            (import "env" "stop" (func $stop))
            (memory (export "memory") 1 1)
            (func $spin (loop $more (drop (i32.load (i32.const 8))) (br $more)))
            (func (export "spin") (call $begun) (call $spin))
            (func (export "stop and spin") (call $stop) (call $spin))
            (func (export "stop") (call $stop)))"#,
        )
        .unwrap();
        let module = Module::new(&engine, module).unwrap();
        let (sender, begun) = std::sync::mpsc::channel();
        let mut linker = Linker::<Bound<Arc<Stop>, crate::Growing>>::new(&engine);
        let _ = linker.func_wrap("env", "begun", move || sender.send(()).unwrap()).unwrap();
        let _ = linker
            .func_wrap("env", "stop", |mut caller: Caller<'_, Bound<Arc<Stop>, crate::Growing>>| {
                let mut access = Access::new(&mut caller);
                access.data_mut().stop();
                let (bytes, _) = crate::Growing::parts(&mut access);
                bytes.unwrap().fill(1);
            })
            .unwrap();
        let pre = linker.instantiate_pre(&module).unwrap();
        let ended = |stop: &Arc<Stop>, name: &str| {
            let view = crate::Growing::default().stopped_by(Arc::clone(stop));
            let mut store =
                BoundStore::instantiate(&pre, "memory", view, Arc::clone(stop)).unwrap();
            let entry = store.export(name).unwrap().into_func().unwrap();
            let entry = store.func_typed::<(), ()>(entry).unwrap();
            assert_eq!(store.call(&entry, ()).unwrap_err().to_string(), "the call was stopped");
            assert!(store.memory().is_none());
            assert!(store.memory_mut().is_none());
        };
        ended(&Arc::new(Stop::of_calls()), "stop");
        ended(&Arc::new(Stop::of_calls()), "stop and spin");
        let stop = Arc::new(Stop::of_calls());
        std::thread::scope(|scope| {
            let _ = scope.spawn(|| ended(&stop, "spin"));
            begun.recv().unwrap();
            stop.stop();
        });
        ended(&stop, "spin");
    }

    #[test]
    fn one_stop_refuses_a_second_concurrent_instance() {
        let engine = stop_engine();
        let module = Module::new(
            &engine,
            wat::parse_str(r#"(module (memory (export "memory") 1 1))"#).unwrap(),
        )
        .unwrap();
        let pre =
            Linker::<Bound<(), crate::Growing>>::new(&engine).instantiate_pre(&module).unwrap();
        let stop = Arc::new(Stop::of_calls());
        let first = BoundStore::instantiate(
            &pre,
            "memory",
            crate::Growing::default().stopped_by(Arc::clone(&stop)),
            (),
        )
        .unwrap();
        #[expect(
            clippy::disallowed_methods,
            reason = "verifies a second concurrent stop attachment panics"
        )]
        let _ = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            let _ = BoundStore::instantiate(
                &pre,
                "memory",
                crate::Growing::default().stopped_by(Arc::clone(&stop)),
                (),
            );
        }))
        .unwrap_err();
        // The failed attach must leave the first instance's memory intact.
        assert!(first.memory().is_some());
        drop(first);
        // After the first instance drops, a sequential instance attaches cleanly.
        let second = BoundStore::instantiate(
            &pre,
            "memory",
            crate::Growing::default().stopped_by(Arc::clone(&stop)),
            (),
        )
        .unwrap();
        assert!(second.memory().is_some());
    }

    #[test]
    fn unwinding_out_of_a_call_restores_stop_state() {
        let engine = stop_engine();
        let module = Module::new(
            &engine,
            wat::parse_str(
                r#"(module
                (import "env" "grow" (func $grow))
                (memory (export "memory") 1 3)
                (func (export "run") (call $grow))
                (func (export "noop")))"#,
            )
            .unwrap(),
        )
        .unwrap();
        let mut linker = Linker::<Bound<(), crate::Growing>>::new(&engine);
        let _ = linker
            .func_wrap("env", "grow", |mut caller: Caller<'_, Bound<(), crate::Growing>>| {
                let mut access = Access::new(&mut caller);
                crate::Growing::grow(&mut access, |()| 2 * PAGE as u64);
            })
            .unwrap();
        let pre = linker.instantiate_pre(&module).unwrap();
        let stop = Arc::new(Stop::of_calls());
        let mut calls = 0_usize;
        let view = crate::Growing::admitted(move |_| {
            calls += 1;
            assert!(calls < 2, "unwind during growth");
            true
        })
        .stopped_by(Arc::clone(&stop));
        let mut store = BoundStore::instantiate(&pre, "memory", view, ()).unwrap();
        let run = store.export("run").unwrap().into_func().unwrap();
        let run = store.func_typed::<(), ()>(run).unwrap();
        let noop = store.export("noop").unwrap().into_func().unwrap();
        let noop = store.func_typed::<(), ()>(noop).unwrap();
        #[expect(clippy::disallowed_methods, reason = "verifies call drop guard on unwind")]
        let _ = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            let _ = store.call(&run, ());
        }))
        .unwrap_err();
        // A later call must not underflow Stop::state or mark the call stopped.
        store.call(&noop, ()).unwrap();
        assert!(!stop.is_stopped());
        assert!(store.memory().is_some());
    }

    #[test]
    fn stop_rejects_pooling_and_unreserved_engines() {
        let module_src = wat::parse_str(r#"(module (memory (export "memory") 1 1))"#).unwrap();

        let mut pooling = Config::new();
        let _ = pooling.allocation_strategy(PoolingAllocationConfig::new());
        let engine = Engine::new(&pooling).unwrap();
        let module = Module::new(&engine, &module_src).unwrap();
        let pre =
            Linker::<Bound<(), crate::Growing>>::new(&engine).instantiate_pre(&module).unwrap();
        assert_matches!(
            BoundStore::instantiate(
                &pre,
                "memory",
                crate::Growing::default().stopped_by(Arc::new(Stop::of_calls())),
                (),
            )
            .map(drop),
            Err(InstantiateError::Instantiate(_))
        );

        let mut unreserved = Config::new();
        let _ = unreserved
            .signals_based_traps(false)
            .memory_guard_size(0)
            .memory_reservation(0)
            .memory_init_cow(false);
        let engine = Engine::new(&unreserved).unwrap();
        let module = Module::new(&engine, &module_src).unwrap();
        let pre =
            Linker::<Bound<(), crate::Growing>>::new(&engine).instantiate_pre(&module).unwrap();
        assert_matches!(
            BoundStore::instantiate(
                &pre,
                "memory",
                crate::Growing::default().stopped_by(Arc::new(Stop::of_calls())),
                (),
            )
            .map(drop),
            Err(InstantiateError::Instantiate(_))
        );
    }

    const PAGE: usize = 65_536;

    #[test]
    fn admission_bounds_the_whole_memory() {
        let engine = Engine::default();
        let module = Module::new(
            &engine,
            wat::parse_str(r#"(module (memory (export "memory") 1 9))"#).unwrap(),
        )
        .unwrap();
        let pre =
            Linker::<Bound<(), crate::Growing>>::new(&engine).instantiate_pre(&module).unwrap();
        let limited = |limit: usize| crate::Growing::admitted(move |bytes| bytes <= limit);
        assert_matches!(
            BoundStore::instantiate(&pre, "memory", limited(PAGE - 1), ()).map(drop),
            Err(InstantiateError::Instantiate(_))
        );
        let mut store = BoundStore::instantiate(&pre, "memory", limited(3 * PAGE), ()).unwrap();
        for (end, pages) in [(2 * PAGE, 2), (4 * PAGE, 2), (3 * PAGE, 3), (4 * PAGE, 3)] {
            crate::Growing::grow(&mut store.context(), |()| u64::try_from(end).unwrap());
            assert_eq!(store.memory().unwrap().len(), pages * PAGE);
        }
    }

    #[test]
    fn a_refused_growth_leaves_the_guest_no_room() {
        let mut slots = PoolingAllocationConfig::new();
        let _ = slots.max_memory_size(2 * PAGE);
        let mut config = Config::new();
        let _ = config.allocation_strategy(slots);
        let engine = Engine::new(&config).unwrap();
        let wasm = wat::parse_str(
            r#"(module
            (memory (export "memory") 1 3)
            (func (export "grow") (result i32) (memory.grow (i32.const 1))))"#,
        )
        .unwrap();
        let module = Module::new(&engine, wasm).unwrap();
        let pre =
            Linker::<Bound<(), crate::Growing>>::new(&engine).instantiate_pre(&module).unwrap();
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&seen);
        let mut sizes = vec![PAGE, 3 * PAGE, PAGE].into_iter();
        let admit = crate::Growing::admitted(move |bytes| {
            recorded.lock().push(bytes);
            assert_eq!(Some(bytes), sizes.next());
            assert_ne!(sizes.len(), 0, "rollback_observed");
            true
        });
        let mut store = BoundStore::instantiate(&pre, "memory", admit, ()).unwrap();
        let grow = store.export("grow").unwrap().into_func().unwrap();
        let grow = store.func_typed::<(), i32>(grow).unwrap();
        let caught = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            crate::Growing::grow(&mut store.context(), |()| 3 * PAGE as u64);
        }))
        .unwrap_err();
        assert!(
            caught
                .downcast_ref::<String>()
                .is_some_and(|message| message.contains("rollback_observed"))
        );
        assert_eq!(*seen.lock(), vec![PAGE, 3 * PAGE, PAGE]);
        assert_eq!(store.call(&grow, ()).unwrap(), -1);
        assert_eq!(store.memory().unwrap().len(), PAGE);
    }

    #[test]
    fn instantiate_rejects_growable_memory() {
        let engine = Engine::default();
        for wat_src in
            ["(module (memory (export \"memory\") 1))", "(module (memory (export \"memory\") 1 2))"]
        {
            let module = Module::new(&engine, wat::parse_str(wat_src).expect("wat")).expect("mod");
            let pre =
                Linker::<Bound<(), FixedView>>::new(&engine).instantiate_pre(&module).expect("pre");
            assert_matches!(
                BoundStore::instantiate(&pre, "memory", FixedView::default(), ()).map(drop),
                Err(InstantiateError::MemoryNotFixed),
                "{wat_src}"
            );
        }
    }

    #[test]
    fn instantiate_rejects_missing_or_non_memory_export() {
        let engine = Engine::default();
        let missing = Module::new(&engine, wat::parse_str("(module)").expect("wat")).expect("mod");
        let pre =
            Linker::<Bound<(), FixedView>>::new(&engine).instantiate_pre(&missing).expect("pre");
        assert_matches!(
            BoundStore::instantiate(&pre, "memory", FixedView::default(), ()).map(drop),
            Err(InstantiateError::MissingMemory)
        );

        let wrong = Module::new(
            &engine,
            wat::parse_str("(module (global (export \"memory\") i32 (i32.const 0)))").expect("wat"),
        )
        .expect("mod");
        let pre =
            Linker::<Bound<(), FixedView>>::new(&engine).instantiate_pre(&wrong).expect("pre");
        assert_matches!(
            BoundStore::instantiate(&pre, "memory", FixedView::default(), ()).map(drop),
            Err(InstantiateError::InvalidMemory)
        );
    }

    #[test]
    fn guest_grow_failure_keeps_view_valid_and_bytes_unchanged() {
        let engine = Engine::default();
        let wasm = wat::parse_str(
            r#"(module
                (import "env" "touch" (func $touch (param i32) (result i32)))
                (memory (export "memory") 1 1)
                (func (export "run") (result i32)
                    (local $grown i32)
                    (local.set $grown (memory.grow (i32.const 1)))
                    (if (i32.ne (local.get $grown) (i32.const -1))
                        (then (unreachable)))
                    (call $touch (i32.const 16))
                )
            )"#,
        )
        .expect("wat");
        let module = Module::new(&engine, wasm).expect("module");
        let mut linker = Linker::<Bound<u32, FixedView>>::new(&engine);
        let _ = linker
            .func_wrap(
                "env",
                "touch",
                |mut caller: Caller<'_, Bound<u32, FixedView>>, offset: u32| {
                    let mut access = Access::new(&mut caller);
                    let (bytes, seen) = FixedView::parts(&mut access);
                    let bytes = bytes.expect("bound memory");
                    let at = usize::try_from(offset).expect("offset fits usize");
                    let slot = bytes
                        .get_mut(at..)
                        .and_then(<[u8]>::first_chunk_mut::<4>)
                        .expect("four bytes in bounds");
                    assert_eq!(*slot, [0x11, 0x22, 0x33, 0x44]);
                    *slot = [0xAA, 0xBB, 0xCC, 0xDD];
                    *seen += 1;
                    i32::try_from(bytes.len()).expect("len fits i32")
                },
            )
            .expect("wrap");
        let pre = linker.instantiate_pre(&module).expect("pre");
        let mut store =
            BoundStore::instantiate(&pre, "memory", FixedView::default(), 0_u32).expect("store");
        *store
            .memory_mut()
            .unwrap()
            .get_mut(16..)
            .and_then(<[u8]>::first_chunk_mut::<4>)
            .expect("four bytes in bounds") = [0x11, 0x22, 0x33, 0x44];
        let run = store.export("run").and_then(wasmtime::Extern::into_func).expect("run");
        let run = store.func_typed::<(), i32>(run).expect("typed");
        let observed_len = store.call(&run, ()).expect("call");
        assert_eq!(observed_len, 65536);
        assert_eq!(*store.data(), 1);
        assert_eq!(store.memory().unwrap().get(16..20), Some(&[0xAA, 0xBB, 0xCC, 0xDD][..]));
    }

    type Probes = Vec<(u32, Option<usize>)>;

    #[test]
    fn start_function_host_call_sees_none_before_memory_binds() {
        let engine = Engine::default();
        for (pages, length) in [(0, 0), (1, 65_536)] {
            let wasm = wat::parse_str(format!(
                r#"(module
                    (import "env" "probe" (func $probe (param i32)))
                    (memory (export "memory") {pages} {pages})
                    (func $init (call $probe (i32.const 1)))
                    (start $init)
                    (func (export "run") (call $probe (i32.const 2)))
                )"#,
            ))
            .expect("wat");
            let module = Module::new(&engine, wasm).expect("module");
            let mut linker = Linker::<Bound<Probes, FixedView>>::new(&engine);
            let _ = linker
                .func_wrap(
                    "env",
                    "probe",
                    |mut caller: Caller<'_, Bound<Probes, FixedView>>, tag: u32| {
                        let mut access = Access::new(&mut caller);
                        let (bytes, seen) = FixedView::parts(&mut access);
                        seen.push((tag, bytes.map(|memory| memory.len())));
                    },
                )
                .expect("wrap");
            let pre = linker.instantiate_pre(&module).expect("pre");
            let mut store =
                BoundStore::instantiate(&pre, "memory", FixedView::default(), Vec::new())
                    .expect("store");
            let run = store.export("run").and_then(wasmtime::Extern::into_func).expect("run");
            let run = store.func_typed::<(), ()>(run).expect("typed");
            store.call(&run, ()).expect("call");
            assert_eq!(store.memory().unwrap().len(), length);
            assert_eq!(*store.data(), [(1, None), (2, Some(length))]);
        }
    }
}
