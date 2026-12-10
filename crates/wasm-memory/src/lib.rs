//! Store-bound view of one fixed-size Wasmtime linear memory.
//!
//! # Soundness invariant
//!
//! `Bound<T>` has private fields, no public constructor, `Default`, or `Clone`, and is
//! `!Send + !Sync` (from `NonNull<u8>`). `FixedStore<T>` owns `wasmtime::Store<Bound<T>>`
//! privately, performs one top-level instantiation, and never exposes `Store`, `&mut Bound<T>`,
//! `AsContextMut`, or `into_data`. Callers use Wasmtime's `Linker`, `InstancePre`, and `Caller`
//! directly over `Bound<T>`. Host closures receive `Caller<'_, Bound<T>>` by value and are
//! `'static` (`wasmtime-50.0.3/src/runtime/linker.rs:413,540`, `func.rs:377,1887`), so although
//! `Caller` exposes `&mut Bound<T>` and `AsContextMut`, safe code cannot hold two `&mut Bound<T>`
//! simultaneously to swap views across stores, construct a `Bound<T>`, or move one out past store
//! drop. `FixedStore` offers no second instantiation. A host function can still use its `Caller`'s
//! `AsContextMut` to grow a memory (it fails at the declared maximum) or to instantiate again (the
//! view stays on the first instance's memory, which lives until the store drops,
//! `store.rs:141-143`); neither invalidates the view.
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

use core::ptr::NonNull;
use wasmtime::{
    Caller, Extern, Func, Global, Instance, InstancePre, Memory, Store, TypedFunc, Val, WasmParams,
    WasmResults,
};

/// Failure while creating a [`FixedStore`] and binding its fixed-size linear memory.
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

/// Cached raw base pointer and byte length of the store's single bound fixed-size linear memory.
#[derive(Clone, Copy)]
struct FixedView {
    base: NonNull<u8>,
    len: usize,
}

/// Opaque Wasmtime store payload pairing caller state `T` with its store-bound linear memory view.
pub struct Bound<T> {
    view: Option<FixedView>,
    data: T,
}

/// Wasmtime [`Store`] bound at construction to one instance and its fixed-size linear memory.
pub struct FixedStore<T: 'static> {
    store: Store<Bound<T>>,
    instance: Instance,
    memory: Memory,
}

impl<T: 'static> FixedStore<T> {
    /// Instantiates `pre` once in a fresh store and binds its exported fixed-size linear memory
    /// `memory_export`.
    ///
    /// # Errors
    ///
    /// Returns [`InstantiateError`] if instantiation fails, `memory_export` is absent or not a
    /// linear memory, or the memory is growable.
    pub fn instantiate(
        pre: &InstancePre<Bound<T>>,
        memory_export: &str,
        data: T,
    ) -> Result<Self, InstantiateError> {
        let mut store = Store::new(pre.module().engine(), Bound { view: None, data });
        let instance = pre.instantiate(&mut store).map_err(InstantiateError::Instantiate)?;
        let Some(export) = instance.get_export(&mut store, memory_export) else {
            return Err(InstantiateError::MissingMemory);
        };
        let Some(memory) = export.into_memory() else {
            return Err(InstantiateError::InvalidMemory);
        };
        let memory_type = memory.ty(&store);
        if memory_type.maximum() != Some(memory_type.minimum()) {
            return Err(InstantiateError::MemoryNotFixed);
        }
        let len = memory.data_size(&store);
        let base = NonNull::new(memory.data_ptr(&store))
            .expect("VMMemoryDefinition::base is a NonZeroUsize VmPtr");
        store.data_mut().view = Some(FixedView { base, len });
        Ok(Self { store, instance, memory })
    }

    /// Returns a shared reference to the store's caller state.
    #[inline]
    #[must_use]
    pub fn data(&self) -> &T {
        &self.store.data().data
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

    /// Returns a shared slice of the bound linear memory.
    #[inline]
    #[must_use]
    pub fn memory(&self) -> &[u8] {
        self.memory.data(&self.store)
    }

    /// Returns a mutable slice of the bound linear memory.
    #[inline]
    pub fn memory_mut(&mut self) -> &mut [u8] {
        self.memory.data_mut(&mut self.store)
    }

    /// Invokes a typed WebAssembly export in this store.
    ///
    /// # Errors
    ///
    /// Returns an error if the guest traps or a host call returns an error.
    pub fn call<Params: WasmParams, Results: WasmResults>(
        &mut self,
        func: &TypedFunc<Params, Results>,
        params: Params,
    ) -> wasmtime::Result<Results> {
        func.call(&mut self.store, params)
    }
}

/// Returns the bound fixed-size linear memory slice (or `None` during a start function before
/// memory binds) together with a mutable reference to the store's caller state `T`.
#[inline]
pub fn memory_and_data_mut<'caller, T: 'static>(
    caller: &'caller mut Caller<'_, Bound<T>>,
) -> (Option<&'caller mut [u8]>, &'caller mut T) {
    let bound = caller.data_mut();
    let bytes = match bound.view {
        Some(view) => {
            // SAFETY: By the crate-level soundness invariant, `view` was bound in this store and
            // cannot outlive it (`wasmtime-50.0.3/src/runtime/store.rs:141-143,2496-2541`,
            // `vm/instance/allocator/pooling.rs:674-700`). `Extern::into_memory()` rejects shared
            // memories (`externals.rs:134-137`), `Memory::limit_new` allocates `minimum` bytes
            // (`vm/memory.rs:299-373`), and `FixedStore::instantiate` checked
            // `maximum == Some(minimum)`, so `LocalMemory::grow` is a no-op for `delta_pages == 0`
            // (`vm/memory.rs:615-617`) and rejects every `delta_pages > 0` before touching the
            // allocation (`vm/memory.rs:668-672`). `view.base` came from `Memory::data_ptr`
            // (`memory.rs:479-484`), returning `VmPtr`'s non-null exposed-provenance pointer
            // (`vm/provenance.rs:91-93,111-119`), linear memory is disjoint from
            // `StoreInner<Bound<T>>` (`memory.rs:449-468`, `store.rs:238-271,472,1404-1416`), and
            // `&mut Caller` prevents concurrent guest execution or overlapping host borrows.
            Some(unsafe { core::slice::from_raw_parts_mut(view.base.as_ptr(), view.len) })
        }
        None => None,
    };
    (bytes, &mut bound.data)
}

#[cfg(test)]
mod tests {
    use super::{Bound, FixedStore, InstantiateError, memory_and_data_mut};
    use core::assert_matches;
    use wasmtime::{Caller, Engine, Linker, Module};

    #[test]
    fn instantiate_rejects_growable_memory() {
        let engine = Engine::default();
        for wat_src in
            ["(module (memory (export \"memory\") 1))", "(module (memory (export \"memory\") 1 2))"]
        {
            let module = Module::new(&engine, wat::parse_str(wat_src).expect("wat")).expect("mod");
            let pre = Linker::<Bound<()>>::new(&engine).instantiate_pre(&module).expect("pre");
            assert_matches!(
                FixedStore::instantiate(&pre, "memory", ()).map(drop),
                Err(InstantiateError::MemoryNotFixed),
                "{wat_src}"
            );
        }
    }

    #[test]
    fn instantiate_rejects_missing_or_non_memory_export() {
        let engine = Engine::default();
        let missing = Module::new(&engine, wat::parse_str("(module)").expect("wat")).expect("mod");
        let pre = Linker::<Bound<()>>::new(&engine).instantiate_pre(&missing).expect("pre");
        assert_matches!(
            FixedStore::instantiate(&pre, "memory", ()).map(drop),
            Err(InstantiateError::MissingMemory)
        );

        let wrong = Module::new(
            &engine,
            wat::parse_str("(module (global (export \"memory\") i32 (i32.const 0)))").expect("wat"),
        )
        .expect("mod");
        let pre = Linker::<Bound<()>>::new(&engine).instantiate_pre(&wrong).expect("pre");
        assert_matches!(
            FixedStore::instantiate(&pre, "memory", ()).map(drop),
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
        let mut linker = Linker::<Bound<u32>>::new(&engine);
        let _ = linker
            .func_wrap("env", "touch", |mut caller: Caller<'_, Bound<u32>>, offset: u32| {
                let (bytes, seen) = memory_and_data_mut(&mut caller);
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
            })
            .expect("wrap");
        let pre = linker.instantiate_pre(&module).expect("pre");
        let mut store = FixedStore::instantiate(&pre, "memory", 0_u32).expect("store");
        *store
            .memory_mut()
            .get_mut(16..)
            .and_then(<[u8]>::first_chunk_mut::<4>)
            .expect("four bytes in bounds") = [0x11, 0x22, 0x33, 0x44];
        let run = store.export("run").and_then(wasmtime::Extern::into_func).expect("run");
        let run = store.func_typed::<(), i32>(run).expect("typed");
        let observed_len = store.call(&run, ()).expect("call");
        assert_eq!(observed_len, 65536);
        assert_eq!(*store.data(), 1);
        assert_eq!(store.memory().get(16..20), Some(&[0xAA, 0xBB, 0xCC, 0xDD][..]));
    }

    #[test]
    fn zero_page_fixed_memory_binds_empty_slice() {
        let engine = Engine::default();
        let wasm = wat::parse_str(
            r#"(module
                (import "env" "check" (func $check (param i32) (result i32)))
                (memory (export "memory") 0 0)
                (func (export "run") (result i32)
                    (call $check (i32.const 0))
                )
            )"#,
        )
        .expect("wat");
        let module = Module::new(&engine, wasm).expect("module");
        let mut linker = Linker::<Bound<()>>::new(&engine);
        let _ = linker
            .func_wrap("env", "check", |mut caller: Caller<'_, Bound<()>>, _: u32| {
                let (bytes, ()) = memory_and_data_mut(&mut caller);
                assert_eq!(bytes.expect("bound zero-page memory"), b"");
                0_i32
            })
            .expect("wrap");
        let pre = linker.instantiate_pre(&module).expect("pre");
        let mut store = FixedStore::instantiate(&pre, "memory", ()).expect("store");
        assert_eq!(store.memory(), b"");
        let run = store.export("run").and_then(wasmtime::Extern::into_func).expect("run");
        let run = store.func_typed::<(), i32>(run).expect("typed");
        assert_eq!(store.call(&run, ()).expect("call"), 0);
    }

    #[test]
    fn start_function_host_call_sees_none_before_memory_binds() {
        let engine = Engine::default();
        let wasm = wat::parse_str(
            r#"(module
                (import "env" "probe" (func $probe (param i32)))
                (memory (export "memory") 1 1)
                (func $init (call $probe (i32.const 1)))
                (start $init)
                (func (export "run") (call $probe (i32.const 2)))
            )"#,
        )
        .expect("wat");
        let module = Module::new(&engine, wasm).expect("module");
        let mut linker = Linker::<Bound<Vec<(u32, bool)>>>::new(&engine);
        let _ = linker
            .func_wrap(
                "env",
                "probe",
                |mut caller: Caller<'_, Bound<Vec<(u32, bool)>>>, tag: u32| {
                    let (bytes, seen) = memory_and_data_mut(&mut caller);
                    seen.push((tag, bytes.is_some()));
                },
            )
            .expect("wrap");
        let pre = linker.instantiate_pre(&module).expect("pre");
        let mut store = FixedStore::instantiate(&pre, "memory", Vec::new()).expect("store");
        let run = store.export("run").and_then(wasmtime::Extern::into_func).expect("run");
        let run = store.func_typed::<(), ()>(run).expect("typed");
        store.call(&run, ()).expect("call");
        assert_eq!(*store.data(), [(1, false), (2, true)]);
    }
}
