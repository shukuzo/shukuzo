use std::sync::Arc;

use parity_scale_codec::Encode as _;
use redb::{ReadableDatabase as _, ReadableTable as _, TableHandle as _};
use sp_runtime::traits::Hash as _;

use crate::code::declared::{Resolution, Unread};
use crate::runtime::{self, Cache, Call, Prepared, RuntimeRow};
use crate::{StoreError, limits};

impl Prepared {
    fn encode(&self) -> Vec<u8> {
        (&self.version, self.selected.get(), self.aura.get().map(|aura| &aura.response)).encode()
    }

    fn snapshot(&self) -> (Vec<u8>, Vec<(Call, Vec<u8>)>) {
        (self.encode(), self.responses().map(|(call, raw)| (call, raw.to_vec())).collect())
    }
}

fn restore<'response, R: Iterator<Item = (Call, &'response [u8])>>(
    encoded: &[u8],
    responses: R,
) -> Result<Prepared, StoreError> {
    let db =
        redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?;
    let write = db.begin_write()?;
    runtime::write_responses(&write, &[0; 32], responses)?;
    let row = shukuzo_core::scale::decode_all(encoded)?;
    Prepared::restore(row, &[0; 32], &write.open_table(runtime::RESPONSES)?)
}

impl Cache {
    pub(crate) fn forget_code(&self, hash: [u8; 32]) {
        let _ = self.codes.lock().remove(&hash);
    }

    /// Leaves `hash` as a store that recorded its version and selection alone holds it.
    pub(crate) fn forget_responses(&self, hash: [u8; 32]) {
        self.forget_code(hash);
        let store = self.store.upgrade().unwrap();
        let write = store.core().db.begin_write().unwrap();
        let responses = (hash, 0, 0)..=(hash, u8::MAX, u32::MAX);
        write.open_table(runtime::RESPONSES).unwrap().retain_in(responses, |_, _| false).unwrap();
        let durability = crate::store::Durability::Unflushed;
        store.core().publish(write, store.core().facts(), durability).unwrap();
    }
}

#[test]
fn aura_slot_duration_keeps_exact_bytes_and_counts_warm_allocations() {
    let version = shukuzo_test_support::runtime::version("aura", 1, 1, &[("Core", 5)]);
    let duration = 6000_u64.encode();
    let blob = shukuzo_test_support::runtime::module(&[
        ("Core_version", version.encode()),
        ("AuraApi_slot_duration", duration.clone()),
    ]);
    let executor = shukuzo_test_support::runtime::executor();
    let code = runtime::Code::try_new(&blob, &executor).unwrap();
    assert_eq!(code.aura_slot_duration().unwrap().as_millis(), 6000);
    let facts = code.record().unwrap();
    let encoded = facts.encode();
    assert_eq!(
        encoded,
        (&version, None::<runtime::Selection<Resolution>>, Some(duration)).encode()
    );
    assert!(facts.responses().next().is_none());
    let restored = runtime::Code::authenticated(
        &blob,
        &code.hash(),
        Some(Arc::new(restore(&encoded, facts.responses()).unwrap())),
        &executor,
        std::sync::Weak::new(),
    )
    .unwrap();
    for code in [&code, &restored] {
        let (duration, bytes) =
            crate::tests::allocated_bytes(|| code.aura_slot_duration().unwrap());
        let calls = crate::tests::calls();
        assert_eq!(duration.as_millis(), 6000);
        assert_eq!((calls, bytes), (0, 0));
        assert_eq!(code.record().unwrap().encode(), encoded);
    }
}

#[test]
fn aura_slot_duration_persists_before_sharing() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let version = shukuzo_test_support::runtime::version("aura", 1, 1, &[("Core", 5)]);
    let blob = shukuzo_test_support::runtime::module(&[
        ("Core_version", version.encode()),
        ("AuraApi_slot_duration", 6000_u64.encode()),
    ]);
    let code = store.runtime(&blob).unwrap();
    let facts = code.record().unwrap();
    let before = facts.snapshot();
    let wrong = redb::TableDefinition::<u8, u8>::new(runtime::PREPARED.name());
    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(runtime::PREPARED).unwrap();
    let _ = write.open_table(wrong).unwrap();
    write.commit().unwrap();
    for _ in 0..2 {
        let error = code.aura_slot_duration().err().unwrap();
        assert!(
            matches!(&error, StoreError::AccessDatabase(source) if matches!(**source, redb::Error::TableTypeMismatch { table: _, key: _, value: _ })),
            "{error}"
        );
        assert_eq!(facts.snapshot(), before);
        assert!(facts.aura.get().is_none());
    }
    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(wrong).unwrap();
    let _ = write.open_table(runtime::PREPARED).unwrap();
    write.commit().unwrap();
    assert_eq!(code.aura_slot_duration().unwrap().as_millis(), 6000);
    let read = store.core().db.begin_read().unwrap();
    let table = read.open_table(runtime::PREPARED).unwrap();
    let row = table.get(code.hash()).unwrap().unwrap();
    let durations = read.open_table(runtime::DURATIONS).unwrap();
    assert!(durations.get(code.hash()).unwrap().is_none());
    assert_eq!(row.value(), facts.encode());
    assert_ne!(row.value(), before.0);
}

#[test]
fn a_later_answer_restores_the_metadata_index_after_pruning() {
    let blob = crate::import::tests::kept::runtime(true);
    for cold in [false, true] {
        let mut history =
            crate::store::drain::tests::History::new(limits::SEGMENT_BLOCKS, Vec::new());
        let mut code = history.store.runtime(&blob).unwrap();
        let hash = code.hash();
        let identity = code.metadata().unwrap().identity();
        if cold {
            drop(code);
            history = history.reopened();
            code = history.store.runtime(&blob).unwrap();
        }
        let facts = code.record().unwrap();
        assert!(facts.selected.get().is_some());
        let write = history.store.core().db.begin_write().unwrap();
        runtime::follow_code(&write, &history.store).unwrap();
        write.commit().unwrap();

        {
            let read = history.store.core().db.begin_read().unwrap();
            assert!(read.open_table(runtime::PREPARED).unwrap().get(hash).unwrap().is_none());
        }
        let _ = code.aura_slot_duration().unwrap();
        {
            let read = history.store.core().db.begin_read().unwrap();
            assert!(
                read.open_table(runtime::PREPARED).unwrap().get(hash).unwrap().is_some(),
                "cold={cold}"
            );
        }
        let _ = history.commit(
            vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(blob.clone()))],
            Vec::new(),
        );
        let reopened = history.reopened();
        assert_eq!(reopened.store.prepared(&hash).unwrap().unwrap().1, identity);
    }
}

#[test]
fn cold_core_version_reads_one_record() {
    let mut history = crate::store::drain::tests::History::new(limits::SEGMENT_BLOCKS, Vec::new());
    let blob = crate::import::tests::kept::runtime(true);
    let _ =
        history.commit(vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(blob))], Vec::new());
    let history = history.reopened();
    let state = history.store.state().unwrap();
    let lookups = || crate::sync::testing::counts(&history.store).runtime_lookups;
    let before = lookups();
    let selection = state.execution_code().unwrap();
    let code = selection.code();
    let (version, _) = runtime::record(&history.store.read_view(), &code.hash(), None).unwrap();
    assert_eq!(*code.version(), version);
    assert_eq!(lookups() - before, 1);
    assert!(code.record().unwrap().selected.get().is_some());
}

#[test]
fn child_root_versions_reuse_the_selected_parent_code() {
    let history = crate::store::drain::tests::History::new(limits::SEGMENT_BLOCKS, Vec::new());
    let state = history.store.state().unwrap();
    let parent = state.code().unwrap();
    let version = parent.code().version();
    let before = crate::sync::testing::counts(&history.store).runtime_lookups;
    for _ in 0..2 {
        assert_eq!(
            state.execution_version().unwrap(),
            (version.state_version(), version.extrinsics_root_state_version())
        );
    }
    assert_eq!(crate::sync::testing::counts(&history.store).runtime_lookups, before);
}

#[test]
fn damaged_version_prefix_preserves_store_and_state_errors() {
    let history =
        crate::store::drain::tests::History::new(limits::SEGMENT_BLOCKS, Vec::new()).reopened();
    let store = &history.store;
    let hash = store.chain().code().hash();
    let write = store.core().db.begin_write().unwrap();
    let _ =
        write.open_table(runtime::PREPARED).unwrap().insert(hash, b"damaged".as_slice()).unwrap();
    store.commit_unfinalized(write).unwrap();

    let state = store.state().unwrap().code().unwrap().code().metadata().unwrap_err();
    assert!(
        matches!(state, StoreError::InvalidScale(shukuzo_core::scale::ScaleError::Decode(_))),
        "{state}"
    );
    let stored = runtime::record(&store.read_view(), &hash, None).unwrap_err();
    assert!(matches!(stored, StoreError::Decode(_)), "{stored}");
}

#[test]
fn version_and_recorded_answers_do_not_decode_the_type_registry() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let runtime = store.chain().code();
    let outcome: Resolution = Err(Unread::Version(13));
    let selected: Option<runtime::Selection<_>> = Some(Ok((outcome, None::<u32>)));
    let row = (runtime.version(), selected, None::<Vec<u8>>).encode();
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(runtime::PREPARED)
        .unwrap()
        .insert(runtime.hash(), row.as_slice())
        .unwrap();
    let mut calls = write.open_table(runtime::RESPONSES).unwrap();
    let _ = calls.insert(Call::CORE.key(&runtime.hash()), [42].as_slice()).unwrap();
    let _ = calls.insert(Call::METADATA.key(&runtime.hash()), [0].as_slice()).unwrap();
    drop(calls);
    write.commit().unwrap();
    store.runtimes().forget_code(runtime.hash());

    let code = store.runtime(runtime.blob()).unwrap();
    assert_eq!(code.version(), runtime.version());
    assert_eq!(code.record().unwrap().core.get().unwrap().as_ref(), [42]);
    assert!(matches!(code.metadata(), Err(StoreError::InvalidScale(_))));
}

#[test]
fn persisted_calls_keep_the_first_canonical_response() {
    let version = shukuzo_test_support::runtime::version("calls", 1, 1, &[("Core", 5)]);
    let encoded = (&version, None::<runtime::Selection<Resolution>>, None::<Vec<u8>>).encode();
    for count in [8, 32] {
        let calls: Vec<_> = (0..count).map(|index| [index as u8; 3]).collect();
        let prepared =
            restore(&encoded, calls.iter().map(|bytes| (Call::CORE, bytes.as_slice()))).unwrap();
        assert_eq!(prepared.core.get().unwrap().as_ref(), [0; 3]);
        assert!(prepared.aura.get().is_none());
    }
}

#[test]
fn persisted_aura_responses_are_validated_at_load() {
    let version = shukuzo_test_support::runtime::version("aura", 1, 1, &[("Core", 5)]);
    for (bytes, valid) in [(6000_u64.encode(), true), (vec![1], false), (vec![0; 9], false)] {
        let encoded = (&version, None::<runtime::Selection<Resolution>>, Some(bytes)).encode();
        let loaded = restore(&encoded, core::iter::empty());
        assert_eq!(loaded.is_ok(), valid, "{:?}", loaded.as_ref().err());
        if let Ok(loaded) = loaded {
            let aura = loaded.aura.get().unwrap();
            assert_eq!(aura.response, 6000_u64.encode());
            assert_eq!(aura.duration.as_millis(), 6000);
        }
    }
}

#[test]
fn a_response_only_row_records_the_first_selection_failure() {
    let directory = shukuzo_test_utils::directory::scratch();
    let open = || {
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()])
    };
    let version = shukuzo_test_support::runtime::version("calls", 1, 1, &[("Core", 5)]);
    let blob = shukuzo_test_support::runtime::module(&[("Core_version", version.encode())]);
    let hash = {
        let store = open();
        let hash = sp_crypto_hashing::blake2_256(&blob);
        let row = (&version, None::<runtime::Selection<Resolution>>, None::<Vec<u8>>).encode();
        let write = store.core().db.begin_write().unwrap();
        let _ = write.open_table(runtime::PREPARED).unwrap().insert(hash, row.as_slice()).unwrap();
        let answer = version.encode();
        runtime::write_responses(&write, &hash, [(Call::CORE, answer.as_slice())].into_iter())
            .unwrap();
        write.commit().unwrap();
        hash
    };
    {
        let store = open();
        let facts = runtime::stored_preparation(&store, &hash).unwrap().unwrap();
        assert_eq!(facts.core.get().unwrap().as_ref(), version.encode());
        assert!(facts.metadata().unwrap().is_none());
        let write = store.core().db.begin_write().unwrap();
        let cache = store.runtimes();
        let admitted = cache.admitted(&write, &hash, || Ok(Some(&blob))).unwrap().unwrap();
        let _ = cache.declared(&write, admitted).unwrap();
        write.commit().unwrap();
    }
    let store = open();
    let read = store.core().db.begin_read().unwrap();
    let table = read.open_table(runtime::PREPARED).unwrap();
    let row = table.get(hash).unwrap().unwrap();
    let row: RuntimeRow<Resolution> = shukuzo_core::scale::decode_all(row.value()).unwrap();
    assert_eq!(
        row.selected.unwrap(),
        Err(Unread::Invalid(StoreError::UnsupportedMetadata.to_string()))
    );
}

#[test]
fn a_live_caller_keeps_the_selection_and_responses_recorded_at_admission() {
    let directory = shukuzo_test_utils::directory::scratch();
    let open = || {
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()])
    };
    let metadata = shukuzo_test_support::runtime::empty_metadata();
    let bytes = metadata.encode();
    let blob = shukuzo_test_support::runtime::metadata_code(1, 1, metadata);
    let (hash, version, admitted) = {
        let store = open();
        let code = store.runtime(&blob).unwrap();
        let hash = code.hash();
        let _ = code.aura_slot_duration().unwrap();
        let write = store.core().db.begin_write().unwrap();
        let cache = store.runtimes();
        let selection = cache.admitted(&write, &hash, || Ok(Some(&blob))).unwrap().unwrap();
        let _ = cache.declared(&write, selection).unwrap();
        write.commit().unwrap();
        let admitted = runtime::stored_preparation(&store, &hash).unwrap().unwrap();
        assert_eq!(
            admitted.selected_bytes(admitted.selected.get().unwrap().as_ref().unwrap().1).unwrap(),
            bytes
        );
        let recorded = admitted.encode();
        let _ = code.metadata().unwrap();
        (hash, code.version().clone(), recorded)
    };
    let store = open();
    let held = runtime::stored_preparation(&store, &hash).unwrap().unwrap();
    assert_eq!(held.version, version);
    assert_eq!(held.legacy.get().unwrap().as_ref(), bytes.encode());
    assert_eq!(
        held.selected_bytes(held.selected.get().unwrap().as_ref().unwrap().1).unwrap(),
        bytes
    );
    assert_eq!(held.aura.get().unwrap().response, 1000_u64.encode());
    let read = store.core().db.begin_read().unwrap();
    assert_eq!(
        read.open_table(runtime::PREPARED).unwrap().get(hash).unwrap().unwrap().value(),
        admitted
    );
}

#[test]
fn metadata_preparation_flushes_before_sharing() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let runtime = |name| {
        let version =
            shukuzo_test_support::runtime::version(name, 1, 1, &[("Core", 5), ("Metadata", 1)]);
        store
            .runtime(&shukuzo_test_support::runtime::module(&[
                ("Core_version", version.encode()),
                (
                    "Metadata_metadata",
                    shukuzo_test_support::runtime::empty_metadata().encode().encode(),
                ),
                ("Metadata_metadata_versions", vec![123_u32].encode()),
                ("Metadata_metadata_at_version", vec![1]),
                ("AuraApi_slot_duration", 6000_u64.encode()),
            ]))
            .unwrap()
    };
    let code = runtime("warm");
    let cold = runtime("cold");
    let empty = cold.record().unwrap();
    let initial = empty.snapshot();
    let _ = code.aura_slot_duration().unwrap();
    let facts = code.record().unwrap();
    let before = facts.snapshot();
    let wrong = redb::TableDefinition::<u8, u8>::new(runtime::PREPARED.name());
    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(runtime::PREPARED).unwrap();
    let _ = write.open_table(wrong).unwrap();
    write.commit().unwrap();

    for _ in 0..2 {
        assert!(matches!(cold.metadata(), Err(StoreError::AccessDatabase(_))));
        assert_eq!(empty.snapshot(), initial);
    }
    let error = code.metadata().unwrap_err();
    assert!(
        matches!(&error, StoreError::AccessDatabase(source) if matches!(**source, redb::Error::TableTypeMismatch { table: _, key: _, value: _ })),
        "{error}"
    );
    assert_eq!(facts.snapshot(), before, "failed flush must not share raw facts");

    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(wrong).unwrap();
    let _ = write.open_table(runtime::PREPARED).unwrap();
    write.commit().unwrap();
    let _ = code.metadata().unwrap();
    let read = store.core().db.begin_read().unwrap();
    let table = read.open_table(runtime::PREPARED).unwrap();
    let row = table.get(code.hash()).unwrap().unwrap();
    let durations = read.open_table(runtime::DURATIONS).unwrap();
    assert!(durations.get(code.hash()).unwrap().is_none());
    let persisted = Prepared::restore(
        shukuzo_core::scale::decode_all(row.value()).unwrap(),
        &code.hash(),
        &read.open_table(runtime::RESPONSES).unwrap(),
    )
    .unwrap();
    assert!(persisted.metadata().unwrap().is_some());
    assert_eq!(persisted.aura.get().unwrap().response, 6000_u64.encode());
}

#[test]
fn blocked_preparation_survives_code_eviction() {
    let directory = tempfile::tempdir().unwrap();
    let chain = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let blob = chain.code().blob().to_vec();
    let store = crate::testing::open(
        directory.path(),
        chain,
        Some(crate::pruning::Pruning::default()),
        crate::sync::testing::observed,
    );
    let code = store.runtime(&blob).unwrap();
    let original = code.record().unwrap();
    let blocked = original.preparing.lock();
    let (ready, entered) = std::sync::mpsc::sync_channel(1);
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns concurrent callers and joins them before returning"
    )]
    std::thread::scope(|scope| {
        let first = scope.spawn({
            let code = Arc::clone(&code);
            move || {
                let _ = code.record().unwrap();
                ready.send(()).unwrap();
                code.metadata().unwrap().identity()
            }
        });
        let readiness = entered.recv_timeout(core::time::Duration::from_secs(30));
        let mut live = Vec::new();
        for number in 2..=runtime::RUNTIMES * 4 {
            let blob = shukuzo_test_support::runtime::metadata_code(
                number,
                1,
                shukuzo_test_support::runtime::empty_metadata(),
            );
            let code = store.runtime(&blob).unwrap();
            let _ = code.record().unwrap();
            live.push(code);
        }
        let replacement = store.runtime(&blob).unwrap();
        // Both owned records exist before either metadata call may pass the original mutex.
        let replacement_record = replacement.record().unwrap();
        let second = scope.spawn(move || replacement.metadata().unwrap().identity());
        drop(blocked);
        readiness.unwrap();
        assert_eq!(first.join().unwrap(), second.join().unwrap());
        assert!(Arc::ptr_eq(&original, &replacement_record));
        let evicted = live.first().unwrap().hash();
        assert!(store.runtimes().prepared(&evicted).is_some());
        drop((replacement_record, live));
        assert!(store.runtimes().prepared(&evicted).is_none());
    });
    drop((original, code));
    let hash = sp_crypto_hashing::blake2_256(&blob);
    let touched = runtime::stored_preparation(&store, &hash).unwrap().unwrap();
    assert!(Arc::ptr_eq(&touched, &store.runtimes().prepared(&hash).unwrap()));
}

#[test]
fn pruning_one_code_keeps_metadata_of_another_code() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let code = store.runtime(store.chain().code().blob()).unwrap();
    let identity = code.metadata().unwrap().identity();
    let obsolete = [0; 32];
    let facts = code.record().unwrap();
    let encoded = facts.encode();
    let write = store.core().db.begin_write().unwrap();
    let _ =
        write.open_table(runtime::PREPARED).unwrap().insert(obsolete, encoded.as_slice()).unwrap();
    runtime::write_responses(&write, &obsolete, facts.responses()).unwrap();
    runtime::follow_code(&write, &store).unwrap();
    write.commit().unwrap();

    let read = store.core().db.begin_read().unwrap();
    let prepared = read.open_table(runtime::PREPARED).unwrap();
    let responses = read.open_table(runtime::RESPONSES).unwrap();
    for (call, bytes) in facts.responses() {
        assert!(responses.get(call.key(&obsolete)).unwrap().is_none());
        assert_eq!(responses.get(call.key(&code.hash())).unwrap().unwrap().value(), bytes);
    }
    assert!(prepared.get(obsolete).unwrap().is_none());
    assert!(prepared.get(code.hash()).unwrap().is_some());
    assert_eq!(store.prepared(&code.hash()).unwrap().unwrap().1, identity);
}

/// Code this binary cannot prepare is refused at every runtime call the store makes, its version
/// read among them, with the one refusal the executor holds in place of its runtime, never as an
/// erased runtime failure.
#[test]
fn code_this_binary_cannot_prepare_is_refused_typed_at_every_call() {
    let blob = wat::parse_str(
        r#"(module (import "env" "ext_probe_missing_version_1" (func)) (memory (export "memory") 2) (global (export "__heap_base") i32 (i32.const 1024)))"#,
    )
    .unwrap();
    let executor = shukuzo_test_support::runtime::executor();
    let refused = runtime::Code::try_new(&blob, &executor).err();
    let Some(StoreError::Unpreparable(code)) = refused else { panic!("{refused:?}") };
    assert_eq!(code.imports(), ["env:ext_probe_missing_version_1"]);
    assert_eq!(
        format!("{}", StoreError::Unpreparable(Arc::clone(&code))),
        "code that needs host function env:ext_probe_missing_version_1, which this Shukuzo lacks; a newer Shukuzo runs it"
    );
    let called = runtime::call(
        &executor,
        &mut sp_state_machine::BasicExternalities::new_empty(),
        &sp_core::traits::RuntimeCode {
            code_fetcher: &sp_core::traits::WrappedRuntimeCode(std::borrow::Cow::Borrowed(&blob)),
            hash: Vec::from(crate::code::history::hash(&blob).0),
            heap_pages: None,
        },
        "Core_version",
        &[],
        sp_core::traits::CallContext::Offchain,
    );
    assert!(
        matches!(&called, Err(StoreError::Unpreparable(held)) if Arc::ptr_eq(held, &code)),
        "{called:?}"
    );
}

#[test]
fn unpreparable_code_with_embedded_version_is_not_persisted() {
    let blob = wat::parse_str(
        r#"(module (import "env" "ext_probe_missing_version_1" (func)) (memory (export "memory") 2) (global (export "__heap_base") i32 (i32.const 1024)))"#,
    )
    .unwrap();
    let version = shukuzo_test_support::runtime::version(
        "future",
        1,
        1,
        &[("Core", 4), ("Metadata", 1), ("AuraApi", 1)],
    );
    let blob = shukuzo_test_support::runtime::embedded(blob, &version);
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let code = store.runtime(&blob).unwrap();
    for attempt in 0..2 {
        let error = code.metadata().unwrap_err();
        assert!(matches!(error, StoreError::Unpreparable(_)), "attempt {attempt}: {error:?}");
    }
    let read = store.core().db.begin_read().unwrap();
    assert!(read.open_table(runtime::PREPARED).unwrap().get(code.hash()).unwrap().is_none());
    drop(read);
    let write = store.core().db.begin_write().unwrap();
    let admitted = store
        .runtimes()
        .admitted(&write, &code.hash(), || Ok(Some(blob.as_slice())))
        .unwrap()
        .unwrap();
    let Err(error) = store.runtimes().declared(&write, admitted) else {
        panic!("unpreparable code must fail declared");
    };
    assert!(matches!(error, StoreError::Unpreparable(_)), "{error:?}");
    assert!(write.open_table(runtime::DURATIONS).unwrap().get(code.hash()).unwrap().is_none());
    assert!(write.open_table(runtime::PREPARED).unwrap().get(code.hash()).unwrap().is_none());
}

#[test]
fn version_reads_only_runtime_row() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let code = store.runtime(&crate::import::tests::kept::runtime(true)).unwrap();
    let _ = code.metadata().unwrap();
    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(runtime::RESPONSES).unwrap();
    let wrong = redb::TableDefinition::<u8, u8>::new(runtime::RESPONSES.name());
    let _ = write.open_table(wrong).unwrap();
    store.core().publish(write, store.core().facts(), crate::store::Durability::Unflushed).unwrap();
    let view = store.read_view();
    let table = view.committed().read.open_table(runtime::PREPARED).unwrap();
    let row = table.get(code.hash()).unwrap().unwrap();
    let facts = code.record().unwrap();
    let selected = facts.selected.get().unwrap().as_ref().unwrap();
    let expected = Some(Ok::<_, Unread>((&selected.0, None::<u32>)));
    assert_eq!(row.value(), (code.version(), expected, None::<Vec<u8>>).encode());
    assert_eq!(runtime::record(&view, &code.hash(), None).unwrap(), (code.version().clone(), None));
}

#[test]
fn metadata_is_stored_once() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let metadata = shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale");
    let blob = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_core::scale::decode_all(&metadata).unwrap(),
    );
    let code = store.runtime(&blob).unwrap();
    let _ = code.metadata().unwrap();
    let hash = code.hash();
    let read = store.core().db.begin_read().unwrap();
    let table = read.open_table(runtime::PREPARED).unwrap();
    let row = table.get(hash).unwrap().unwrap();
    let mut bytes = row.value().len();
    assert!(bytes < metadata.len());
    let responses = read.open_table(runtime::RESPONSES).unwrap();
    for response in responses.range((hash, 0, 0)..=(hash, u8::MAX, u32::MAX)).unwrap() {
        bytes += response.unwrap().1.value().len();
    }
    assert!((metadata.len()..2 * metadata.len()).contains(&bytes));
}

#[test]
fn a_metadata_call_is_named_by_its_method_and_exact_input() {
    let four = 15_u32.encode();
    for (method, input, expected) in [
        ("Metadata_metadata", &[][..], Some(Call::METADATA)),
        ("Metadata_metadata_versions", &[], Some(Call::VERSIONS)),
        ("Metadata_metadata_at_version", &four, Some(Call::version(15))),
        ("Metadata_metadata", &[0], None),
        ("Metadata_metadata_versions", &four, None),
        ("Metadata_metadata_at_version", &four[..3], None),
        ("Metadata_metadata_at_version", &[15, 0, 0, 0, 0], None),
        ("Core_version", &[], None),
    ] {
        assert_eq!(Call::metadata_of(method, input), expected, "{method} {input:?}");
    }
}

#[test]
fn store_block_time_uses_head_without_compiling_genesis_and_handles_unpreparable_empty_genesis() {
    let genesis_version =
        shukuzo_test_support::runtime::version("genesis", 1, 1, &[("Core", 5), ("AuraApi", 1)]);
    let genesis_blob = shukuzo_test_support::runtime::embedded(
        shukuzo_test_support::runtime::module(&[
            ("Core_version", genesis_version.encode()),
            ("AuraApi_slot_duration", 12_000_u64.encode()),
        ]),
        &genesis_version,
    );
    let head_version =
        shukuzo_test_support::runtime::version("upgraded", 2, 1, &[("Core", 5), ("AuraApi", 1)]);
    let head_blob = shukuzo_test_support::runtime::embedded(
        shukuzo_test_support::runtime::module(&[
            ("Core_version", head_version.encode()),
            ("AuraApi_slot_duration", 6_000_u64.encode()),
        ]),
        &head_version,
    );
    let code_key = sp_storage::well_known_keys::CODE.to_vec();
    let head_top = vec![(code_key.clone(), head_blob)];
    let head_root =
        sp_runtime::traits::BlakeTwo256::trie_root(head_top.clone(), sp_storage::StateVersion::V1);
    let header = shukuzo_test_support::history::header(1, sp_core::H256::repeat_byte(1), head_root);
    let fork = shukuzo_test_support::spec::fork(0, (header.hash(), 1));
    let spec = serde_json::to_vec(&shukuzo_test_support::spec::document(
        "timed",
        [(code_key, genesis_blob)],
        &[fork],
    ))
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let open = |spec: &[u8]| {
        let executor = shukuzo_test_support::runtime::isolated_executor();
        let (chain, _) = crate::chain::Request::try_new(
            spec,
            &executor,
            Some(core::num::NonZeroU32::new(32).unwrap()),
            None,
        )
        .unwrap();
        crate::testing::open(directory.path(), chain, None, crate::sync::testing::observed)
    };
    let seeded = open(&spec);
    let import_guard = seeded.import_lock().write();
    let _ = seeded
        .bootstrap(
            head_top.into_iter().map(|(key, value)| {
                Ok(crate::Row {
                    child: None,
                    key,
                    value: shukuzo_core::merkle::StorageBytes::hashed(value),
                })
            }),
            &header,
            None,
        )
        .unwrap();
    drop(import_guard);
    drop(seeded);

    let reopened = open(&spec);
    let genesis_hash = reopened.chain().code().hash();
    assert!(!reopened.chain().executor().holds(&genesis_hash).unwrap());
    assert_eq!(reopened.block_time().unwrap(), Some(core::time::Duration::from_secs(6)));
    assert!(
        !reopened.chain().executor().holds(&genesis_hash).unwrap(),
        "reading head block_time must not compile or pin genesis"
    );

    // An empty store whose genesis code is unpreparable returns None rather than failing startup.
    let unpreparable_wasm = wat::parse_str(
        r#"(module (import "env" "ext_probe_missing_version_1" (func)) (memory (export "memory") 2) (global (export "__heap_base") i32 (i32.const 1024)))"#,
    )
    .unwrap();
    let unpreparable_version =
        shukuzo_test_support::runtime::version("future", 1, 1, &[("Core", 4), ("AuraApi", 1)]);
    let unpreparable =
        shukuzo_test_support::runtime::embedded(unpreparable_wasm, &unpreparable_version);
    let empty_top = vec![(sp_storage::well_known_keys::CODE.to_vec(), unpreparable)];
    let empty_root =
        sp_runtime::traits::BlakeTwo256::trie_root(empty_top.clone(), sp_storage::StateVersion::V1);
    let empty_header = shukuzo_test_support::history::header(0, sp_core::H256::zero(), empty_root);
    let empty_fork = shukuzo_test_support::spec::fork(0, (empty_header.hash(), 0));
    let empty_spec = serde_json::to_vec(&shukuzo_test_support::spec::document(
        "future",
        empty_top,
        &[empty_fork],
    ))
    .unwrap();
    let (chain, _) = crate::chain::Request::try_new(
        &empty_spec,
        &shukuzo_test_support::runtime::isolated_executor(),
        Some(core::num::NonZeroU32::new(32).unwrap()),
        None,
    )
    .unwrap();
    let empty_directory = tempfile::tempdir().unwrap();
    let empty =
        crate::testing::open(empty_directory.path(), chain, None, crate::sync::testing::observed);
    assert!(empty.head().is_none());
    assert_eq!(empty.block_time().unwrap(), None);
}
