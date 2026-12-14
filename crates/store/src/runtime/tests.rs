use std::sync::Arc;

use parity_scale_codec::Encode as _;
use redb::{ReadableDatabase as _, TableHandle as _};

use crate::StoreError;
use crate::runtime::{
    Cache, Call, Metadata, Prepared, RUNTIMES, Responses, RuntimeRow, idle_facts, idle_preparation,
    stored,
};

impl Prepared {
    /// The row these facts encode to in `runtimes/3`.
    fn encode(&self) -> Vec<u8> {
        self.encode_responses(&self.responses(), self.selected.get(), self.aura.get())
    }
}

impl Cache {
    pub(crate) fn forget_code(&self, hash: [u8; 32]) {
        let _ = self.codes.lock().remove(&hash);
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
    let code = crate::runtime::Code::new(&blob, &executor).unwrap();
    assert_eq!(code.aura_slot_duration().unwrap().as_millis(), 6000);
    let encoded = code.record().unwrap().encode();
    assert_eq!(
        encoded,
        (
            (
                &version,
                None::<
                    Result<
                        (crate::code::declared::Resolution, Vec<u8>),
                        crate::code::declared::Unread,
                    >,
                >,
                Responses::new()
            ),
            Some(duration)
        )
            .encode()
    );
    let restored = crate::runtime::Code::authenticated(
        &blob,
        &code.hash(),
        Some(Arc::new(Prepared::decode(&encoded).unwrap())),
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
    let before = facts.encode();
    let wrong = redb::TableDefinition::<u8, u8>::new(super::PREPARED.name());
    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(crate::runtime::PREPARED).unwrap();
    let _ = write.open_table(wrong).unwrap();
    write.commit().unwrap();
    for _ in 0..2 {
        let error = code.aura_slot_duration().err().unwrap();
        assert!(
            matches!(&error, StoreError::AccessDatabase(source) if matches!(**source, redb::Error::TableTypeMismatch { .. })),
            "{error}"
        );
        assert_eq!(facts.encode(), before);
        assert!(facts.aura.get().is_none());
    }
    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(wrong).unwrap();
    let _ = write.open_table(crate::runtime::PREPARED).unwrap();
    write.commit().unwrap();
    assert_eq!(code.aura_slot_duration().unwrap().as_millis(), 6000);
    let read = store.core().db.begin_read().unwrap();
    let table = read.open_table(crate::runtime::PREPARED).unwrap();
    let row = table.get(code.hash()).unwrap().unwrap();
    let durations = read.open_table(crate::runtime::DURATIONS).unwrap();
    assert!(durations.get(code.hash()).unwrap().is_none());
    assert_eq!(row.value(), facts.encode());
    assert_ne!(row.value(), before);
}

#[test]
fn raw_calls_restore_the_metadata_index_after_pruning() {
    let blob = crate::import::tests::kept::runtime(true);
    for typed in [true, false] {
        let mut history =
            crate::store::drain::tests::History::new(crate::store::SEGMENT_BLOCKS, Vec::new());
        let mut code = history.store.runtime(&blob).unwrap();
        let hash = code.hash();
        let identity = code.metadata().unwrap().identity();
        if !typed {
            drop(code);
            history = history.reopened();
            code = history.store.runtime(&blob).unwrap();
        }
        let facts = code.record().unwrap();
        assert!(facts.selected.get().is_some());
        assert_eq!(facts.typed.get().is_some(), typed);
        let write = history.store.core().db.begin_write().unwrap();
        crate::runtime::follow_code(&write, &history.store).unwrap();
        write.commit().unwrap();

        assert!(matches!(
            history.store.recorded_facts(&identity),
            Err(StoreError::UnknownMetadata)
        ));
        let _ = code.serialized_call(Call::parse("Core_version", &[]).unwrap()).unwrap();
        assert_eq!(facts.typed.get().is_some(), typed);
        {
            let read = history.store.core().db.begin_read().unwrap();
            let index = read.open_table(crate::runtime::METADATA_IDENTITIES).unwrap();
            assert!(index.get((identity, hash)).unwrap().is_some(), "typed={typed}");
        }
        let _ = history.commit(
            vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(blob.clone()))],
            Vec::new(),
        );
        let reopened = history.reopened();
        assert_eq!(reopened.store.metadata_identity(&hash).unwrap(), identity);
        assert_eq!(
            reopened.store.recorded_facts(&identity).unwrap().metadata().identity(),
            identity
        );
    }
}

#[test]
fn cold_core_version_reads_one_record_without_typing_metadata() {
    let mut history =
        crate::store::drain::tests::History::new(crate::store::SEGMENT_BLOCKS, Vec::new());
    let blob = crate::import::tests::kept::runtime(true);
    let _ =
        history.commit(vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(blob))], Vec::new());
    let history = history.reopened();
    let state = history.store.state().unwrap();
    let lookups = || crate::sync::testing::counts(&history.store).runtime_lookups;
    let before = lookups();
    let selection = state.execution_code(sp_core::traits::CallContext::Offchain).unwrap();
    let code = selection.code();
    let answer = code.serialized_call(Call::parse("Core_version", &[]).unwrap()).unwrap();
    assert_eq!(answer.get(), format!(r#""0x{}""#, hex::encode(code.version().encode())));
    assert_eq!(lookups() - before, 1);
    let facts = code.facts.get().unwrap();
    assert!(facts.selected.get().is_some());
    assert!(facts.typed.get().is_none());
}

#[test]
fn child_root_versions_reuse_the_selected_parent_code() {
    let history =
        crate::store::drain::tests::History::new(crate::store::SEGMENT_BLOCKS, Vec::new());
    let state = history.store.state().unwrap();
    let parent = state.code(sp_core::traits::CallContext::Onchain).unwrap();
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
        crate::store::drain::tests::History::new(crate::store::SEGMENT_BLOCKS, Vec::new())
            .reopened();
    let store = &history.store;
    let hash = store.chain().code().hash();
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::runtime::PREPARED)
        .unwrap()
        .insert(hash, b"damaged".as_slice())
        .unwrap();
    write.commit().unwrap();

    let state = store.state().unwrap().runtime_version().unwrap_err();
    assert!(
        matches!(state, StoreError::InvalidScale(shukuzo_core::scale::ScaleError::Decode(_))),
        "{state}"
    );
    let stored = store.runtime_version(&hash).unwrap_err();
    assert!(matches!(stored, StoreError::Decode(_)), "{stored}");
}

#[test]
fn version_and_raw_calls_do_not_decode_the_type_registry() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let runtime = store.chain().code();
    let calls: Responses = vec![(("Core_version".to_owned(), Vec::new()), vec![42])];
    let outcome: crate::code::declared::Resolution =
        Err(crate::code::declared::Unread::Version(13));
    let selected: crate::runtime::Choice<_> = Some(Ok((outcome, b"".as_slice())));
    let row = ((runtime.version(), selected, calls), None::<Vec<u8>>).encode();
    let write = store.core().db.begin_write().unwrap();
    crate::runtime::write_recording(&write, &runtime.hash(), &row, None).unwrap();
    write.commit().unwrap();
    store.runtimes().forget_code(runtime.hash());

    let code = store.runtime(runtime.blob()).unwrap();
    assert_eq!(code.version(), runtime.version());
    let call = Call::parse("Core_version", &[]).unwrap();
    assert_eq!(code.serialized_call(call).unwrap().get(), r#""0x2a""#);
    assert!(matches!(code.metadata(), Err(StoreError::InvalidScale(_))));
}

#[test]
fn persisted_calls_keep_one_directory_and_the_first_canonical_response() {
    let version = shukuzo_test_support::runtime::version("calls", 1, 1, &[("Core", 5)]);
    for count in [8, 32] {
        let calls: Responses = (0..count)
            .map(|index| (("Core_version".to_owned(), Vec::new()), vec![index as u8; 3]))
            .collect();
        let encoded = (
            (
                &version,
                None::<
                    Result<
                        (crate::code::declared::Resolution, Vec<u8>),
                        crate::code::declared::Unread,
                    >,
                >,
                &calls,
            ),
            None::<Vec<u8>>,
        )
            .encode();
        let sizes = [count * size_of::<((String, Vec<u8>), Vec<u8>)>()];
        let (_, decoded_allocations) = crate::tests::allocations_of_each(sizes, || {
            shukuzo_core::scale::decode_all::<RuntimeRow>(&encoded).unwrap()
        });
        let (prepared, allocations) =
            crate::tests::allocations_of_each(sizes, || Prepared::decode(&encoded).unwrap());
        assert_eq!(decoded_allocations, [1]);
        assert_eq!(allocations, decoded_allocations);
        assert_eq!(prepared.core.response.get().unwrap().as_ref(), [0; 3]);
        assert!(prepared.aura.get().is_none());
    }
}

#[test]
fn persisted_aura_responses_are_validated_at_load() {
    let version = shukuzo_test_support::runtime::version("aura", 1, 1, &[("Core", 5)]);
    for (bytes, valid) in [(6000_u64.encode(), true), (vec![1], false), (vec![0; 9], false)] {
        let encoded = (
            (
                &version,
                None::<
                    Result<
                        (crate::code::declared::Resolution, Vec<u8>),
                        crate::code::declared::Unread,
                    >,
                >,
                Responses::new(),
            ),
            Some(bytes),
        )
            .encode();
        let loaded = Prepared::decode(&encoded);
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
        let code = store.runtime(&blob).unwrap();
        let _ = code.serialized_call(Call::parse("Core_version", &[]).unwrap()).unwrap();
        code.hash()
    };
    {
        let store = open();
        let facts = stored(&store, &hash).unwrap().unwrap();
        assert_eq!(facts.core.response.get().unwrap().as_ref(), version.encode());
        assert!(facts.metadata().unwrap().is_none());
        let write = store.core().db.begin_write().unwrap();
        let cache = store.runtimes();
        let admitted = cache.admitted(&write, &hash, None, || Ok(Some(&blob))).unwrap().unwrap();
        let _ = cache.declared(&write, admitted).unwrap();
        write.commit().unwrap();
    }
    let store = open();
    let read = store.core().db.begin_read().unwrap();
    let table = read.open_table(crate::runtime::PREPARED).unwrap();
    let row = table.get(hash).unwrap().unwrap();
    let (_, resolution) =
        crate::runtime::head::<crate::code::declared::Resolution, _>(&mut row.value()).unwrap();
    assert_eq!(
        resolution.unwrap(),
        Err(crate::code::declared::Unread::Invalid(StoreError::UnsupportedMetadata.to_string()))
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
        let _ = code.serialized_call(Call::CORE).unwrap();
        let write = store.core().db.begin_write().unwrap();
        let cache = store.runtimes();
        let selection = cache.admitted(&write, &hash, None, || Ok(Some(&blob))).unwrap().unwrap();
        let _ = cache.declared(&write, selection).unwrap();
        write.commit().unwrap();
        let admitted = stored(&store, &hash).unwrap().unwrap();
        assert_eq!(admitted.selected.get().unwrap().as_ref().unwrap().1, bytes);
        let recorded = admitted.encode();
        let _ = code.serialized_call(Call::METADATA).unwrap();
        (hash, code.version().encode(), recorded)
    };
    let store = open();
    let held = stored(&store, &hash).unwrap().unwrap();
    assert_eq!(held.core.response.get().unwrap().as_ref(), version);
    assert_eq!(held.legacy.response.get().unwrap().as_ref(), bytes.encode());
    assert_eq!(held.selected.get().unwrap().as_ref().unwrap().1, bytes);
    assert_eq!(held.aura.get().unwrap().response, 1000_u64.encode());
    let read = store.core().db.begin_read().unwrap();
    assert_eq!(
        read.open_table(crate::runtime::PREPARED).unwrap().get(hash).unwrap().unwrap().value(),
        admitted
    );
}

#[test]
fn metadata_state_call_preparation_flushes_before_sharing() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let blob = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::empty_metadata(),
    );
    let code = store.runtime(&blob).unwrap();
    let raw = code.serialized_call(Call::parse("Core_version", &[]).unwrap()).unwrap();
    let facts = code.record().unwrap();
    let before = facts.encode();
    let wrong = redb::TableDefinition::<u8, u8>::new(super::PREPARED.name());
    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(super::PREPARED).unwrap();
    let _ = write.open_table(wrong).unwrap();
    write.commit().unwrap();

    let error = code.metadata().unwrap_err();
    assert!(
        matches!(&error, StoreError::AccessDatabase(source) if matches!(**source, redb::Error::TableTypeMismatch { .. })),
        "{error}"
    );
    assert!(facts.typed.get().is_none(), "failed flush must not share typing");
    assert_eq!(facts.encode(), before, "failed flush must not share raw facts");

    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(wrong).unwrap();
    let _ = write.open_table(super::PREPARED).unwrap();
    write.commit().unwrap();
    let _ = code.metadata().unwrap();
    let read = store.core().db.begin_read().unwrap();
    let table = read.open_table(super::PREPARED).unwrap();
    let row = table.get(code.hash()).unwrap().unwrap();
    let durations = read.open_table(crate::runtime::DURATIONS).unwrap();
    assert!(durations.get(code.hash()).unwrap().is_none());
    let persisted = Prepared::decode(row.value()).unwrap();
    assert!(persisted.metadata().unwrap().is_some());
    let response = &persisted.core;
    assert_eq!(response.serialized(response.response.get().unwrap()).unwrap().get(), raw.get());
}

/// Typed consumers and decoded runtime facts allocate no unused raw-RPC JSON view.
#[test]
fn metadata_state_call_serializes_only_on_rpc() {
    let unserialized = |facts: &Prepared| {
        facts.core.serialized.get().is_none()
            && facts.legacy.serialized.get().is_none()
            && facts.versions.response.serialized.get().is_none()
            && facts.versions.calls.get().is_none_or(|versions| match versions {
                Ok(calls) => calls.iter().all(|(_, response)| response.serialized.get().is_none()),
                Err(_) => true,
            })
    };
    let blob = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::empty_metadata(),
    );
    let executor = shukuzo_test_support::runtime::executor();
    let code = crate::runtime::Code::new(&blob, &executor).unwrap();
    let _ = code.metadata().unwrap();
    let facts = code.record().unwrap();
    assert!(unserialized(&facts));
    let encoded = facts.encode();
    let restored = Arc::new(Prepared::decode(&encoded).unwrap());
    assert!(unserialized(&restored));
    let reopened = crate::runtime::Code::authenticated(
        &blob,
        &code.hash(),
        Some(restored),
        &executor,
        std::sync::Weak::new(),
    )
    .unwrap();
    let _ = reopened.metadata().unwrap();
    let _ = reopened.serialized_metadata().unwrap();
    let facts = reopened.record().unwrap();
    assert!(unserialized(&facts));
    let first = reopened.serialized_call(Call::parse("Metadata_metadata", &[]).unwrap()).unwrap();
    let second = reopened.serialized_call(Call::parse("Metadata_metadata", &[]).unwrap()).unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    let (_, warm_bytes) = crate::tests::allocated_bytes(|| {
        let _ = reopened.serialized_metadata().unwrap();
        let _ = reopened.serialized_call(Call::parse("Metadata_metadata", &[]).unwrap()).unwrap();
    });
    assert_eq!((crate::tests::calls(), warm_bytes), (0, 0), "a warm answer is shared, not built");
    assert_eq!(facts.encode(), encoded);

    let raw_first = crate::runtime::Code::new(&blob, &executor).unwrap();
    let first = raw_first.serialized_call(Call::parse("Metadata_metadata", &[]).unwrap()).unwrap();
    let _ = raw_first.metadata().unwrap();
    let second = raw_first.serialized_call(Call::parse("Metadata_metadata", &[]).unwrap()).unwrap();
    assert!(Arc::ptr_eq(&first, &second));
}

fn metadata_calls(versions: Option<&[u8]>) -> Vec<u8> {
    let version =
        shukuzo_test_support::runtime::version("calls", 1, 1, &[("Core", 5), ("Metadata", 1)]);
    let versions = match versions {
        Some(bytes) => {
            let data: String = bytes.iter().map(|byte| format!("\\{byte:02x}")).collect();
            format!(
                r#"(data (i32.const 0) "{data}")
                (func (export "Metadata_metadata_versions") (param i32 i32) (result i64) i64.const {})"#,
                sp_runtime_interface::pack_ptr_and_len(0, bytes.len() as u32)
            )
        }
        None => String::new(),
    };
    let blob = wat::parse_str(format!(
        r#"(module
            (memory (export "memory") 2)
            (global (export "__heap_base") i32 (i32.const 65536))
            {versions}
            (func (export "Metadata_metadata") (param i32 i32) (result i64) i64.const 0)
            (func (export "Metadata_metadata_at_version")
                (param $ptr i32) (param $len i32) (result i64)
                (i64.or (i64.extend_i32_u (local.get $ptr))
                    (i64.shl (i64.extend_i32_u (local.get $len)) (i64.const 32)))))"#,
    ))
    .unwrap();
    sp_version::embed::embed_runtime_version(&blob, version).unwrap()
}

#[test]
fn metadata_state_call_retains_the_codes_list() {
    let versions: Vec<u32> = (100..132).chain([u32::MAX, 0, u32::MAX]).collect();
    let blob = metadata_calls(Some(&versions.encode()));
    let executor = shukuzo_test_support::runtime::executor();
    let code = crate::runtime::Code::new(&blob, &executor).unwrap();
    let responses: Vec<_> = versions
        .iter()
        .map(|version| {
            code.serialized_call(
                Call::parse("Metadata_metadata_at_version", &version.encode()).unwrap(),
            )
            .unwrap()
        })
        .collect();
    let facts = code.record().unwrap();
    assert!(facts.aura.get().is_none(), "metadata belongs only to its response owners");
    let encoded = facts.encode();
    let restored = Arc::new(Prepared::decode(&encoded).unwrap());
    let reopened = crate::runtime::Code::authenticated(
        &blob,
        &code.hash(),
        Some(restored),
        &executor,
        std::sync::Weak::new(),
    )
    .unwrap();
    for (version, response) in versions.iter().zip(responses) {
        let again = code
            .serialized_call(
                Call::parse("Metadata_metadata_at_version", &version.encode()).unwrap(),
            )
            .unwrap();
        assert!(Arc::ptr_eq(&response, &again), "listed version {version}");
        assert_eq!(
            reopened
                .serialized_call(
                    Call::parse("Metadata_metadata_at_version", &version.encode()).unwrap()
                )
                .unwrap()
                .get(),
            response.get()
        );
    }
}

#[test]
fn metadata_state_call_cold_flushes_before_sharing() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let blob = metadata_calls(Some(&parity_scale_codec::Encode::encode(&vec![123_u32])));
    let code = store.runtime(&blob).unwrap();
    let facts = code.record().unwrap();
    let before = facts.encode();
    let wrong = redb::TableDefinition::<u8, u8>::new(super::PREPARED.name());
    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(super::PREPARED).unwrap();
    let _ = write.open_table(wrong).unwrap();
    write.commit().unwrap();
    for (method, input) in [
        ("Metadata_metadata", Vec::new()),
        ("Metadata_metadata_versions", Vec::new()),
        ("Metadata_metadata_at_version", 123_u32.to_le_bytes().to_vec()),
    ] {
        for _ in 0..2 {
            assert!(
                code.serialized_call(Call::parse(method, &input).unwrap()).is_err(),
                "failed flush must remain unpublished: {method}"
            );
            assert_eq!(facts.encode(), before);
        }
    }
}

#[test]
fn metadata_state_call_keys_and_errors() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let code = store.runtime(&metadata_calls(Some(&vec![14_u32, 15, 17].encode()))).unwrap();
    let row = || {
        let read = store.core().db.begin_read().unwrap();
        let table = read.open_table(crate::runtime::PREPARED).unwrap();
        table.get(code.hash()).unwrap().map(|row| row.value().to_vec())
    };
    assert_eq!(
        code.serialized_call(
            Call::parse("Metadata_metadata_at_version", &16_u32.encode()).unwrap()
        )
        .unwrap()
        .get(),
        "\"0x10000000\""
    );
    assert!(row().is_none(), "an unlisted call must create no runtime record");
    let facts = code.record().unwrap();
    let call = Call::parse("Metadata_metadata_at_version", &17_u32.encode()).unwrap();
    let waiting = facts.requested(call);
    let listed = code
        .serialized_call(Call::parse("Metadata_metadata_at_version", &17_u32.encode()).unwrap())
        .unwrap();
    assert_eq!(listed.get(), "\"0x11000000\"");
    let written = row().unwrap();
    let shared = code.prepare_serialized_call(&facts, call, waiting).unwrap();
    assert!(Arc::ptr_eq(&listed, &shared));
    assert_eq!(row().unwrap(), written);
    assert_eq!(
        code.serialized_call(
            Call::parse("Metadata_metadata_at_version", &14_u32.encode()).unwrap()
        )
        .unwrap()
        .get(),
        "\"0x0e000000\""
    );
    assert_eq!(
        code.serialized_call(
            Call::parse("Metadata_metadata_at_version", &15_u32.encode()).unwrap()
        )
        .unwrap()
        .get(),
        "\"0x0f000000\""
    );
    let legacy = code.serialized_call(Call::parse("Metadata_metadata", &[]).unwrap()).unwrap();
    let before = row().expect("a cold listed call persists its facts");
    for version in 100_u32..120 {
        let _ = code
            .serialized_call(
                Call::parse("Metadata_metadata_at_version", &version.encode()).unwrap(),
            )
            .unwrap();
    }
    assert_eq!(row().unwrap(), before, "unlisted calls must not change runtime records");
    assert!(Arc::ptr_eq(
        &listed,
        &code
            .serialized_call(Call::parse("Metadata_metadata_at_version", &17_u32.encode()).unwrap())
            .unwrap()
    ));
    assert!(Arc::ptr_eq(
        &legacy,
        &code.serialized_call(Call::parse("Metadata_metadata", &[]).unwrap()).unwrap()
    ));

    for blob in [metadata_calls(Some(b"invalid")), metadata_calls(None)] {
        let uncached = store.runtime(&blob).unwrap();
        assert_eq!(
            uncached
                .serialized_call(
                    Call::parse("Metadata_metadata_at_version", &14_u32.encode()).unwrap()
                )
                .unwrap()
                .get(),
            "\"0x0e000000\""
        );
        let read = store.core().db.begin_read().unwrap();
        let table = read.open_table(crate::runtime::PREPARED).unwrap();
        assert!(table.get(uncached.hash()).unwrap().is_none());
    }
}

#[test]
fn concurrent_storage_entries_share_one_schema_owner() {
    let chain = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let cache = Cache::new(&chain, std::sync::Weak::new());
    let mut input = shukuzo_test_support::runtime::storage_metadata(
        ("Example", 0),
        "Physical",
        "Value",
        frame_metadata::v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    );
    let frame_metadata::RuntimeMetadata::V14(runtime) = &mut input.1 else {
        panic!("V14 metadata");
    };
    let entries = &mut runtime.pallets[0].storage.as_mut().unwrap().entries;
    let entry = entries[0].clone();
    *entries = (0..374)
        .map(|index| {
            let mut entry = entry.clone();
            entry.name = format!("Value{index}");
            entry
        })
        .collect();
    let metadata = Metadata::try_new(&parity_scale_codec::Encode::encode(&input)).unwrap();
    let starts = std::sync::Barrier::new(8);
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns concurrent callers and joins them before returning"
    )]
    std::thread::scope(|scope| {
        let mut threads = Vec::new();
        for worker in 0..8 {
            let cache = &cache;
            let metadata = &metadata;
            let starts = &starts;
            threads.push(scope.spawn(move || {
                let _ = starts.wait();

                let facts = cache
                    .facts(&metadata.identity(), || Ok(Some(metadata.clone())))
                    .unwrap()
                    .unwrap();
                let mut selected = 0;
                for (index, (_, entry, _)) in facts.pallets()[0].entries().enumerate() {
                    if index % 8 != worker {
                        continue;
                    }
                    let storage = cache
                        .storage(&metadata.identity(), entry, || Ok(Some(Arc::clone(&facts))))
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        storage.types().columns()[0].1.data_type(),
                        &arrow::datatypes::DataType::UInt32
                    );
                    selected += 1;
                }
                (selected, facts)
            }));
        }
        let observed: Vec<_> = threads.into_iter().map(|thread| thread.join().unwrap()).collect();
        assert_eq!(observed.iter().map(|(selected, _)| selected).sum::<usize>(), 374);
        assert!(
            observed.iter().all(|(_, facts)| Arc::ptr_eq(facts, &observed[0].1)),
            "all callers share the same returned schema owner"
        );
    });
}

fn named_metadata(number: u32) -> Metadata {
    let mut input = shukuzo_test_support::runtime::storage_metadata(
        ("Example", 0),
        "Physical",
        "Value",
        frame_metadata::v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    );
    let frame_metadata::RuntimeMetadata::V14(runtime) = &mut input.1 else {
        panic!("V14 metadata");
    };
    runtime.pallets[0].name = format!("Example{number}");
    Metadata::try_new(&parity_scale_codec::Encode::encode(&input)).unwrap()
}

#[test]
fn projected_schema_survives_owner_pressure_and_idle_contraction() {
    let chain = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let cache = Cache::new(&chain, std::sync::Weak::new());
    let metadata = named_metadata(0);
    let facts = cache.facts(&metadata.identity(), || Ok(Some(metadata.clone()))).unwrap().unwrap();
    let projection = facts.types().select(&[("value", 0)]).unwrap();
    assert!(facts.types().is_shared());
    drop(facts);
    let mut live = Vec::new();
    for number in 1..=RUNTIMES * 4 {
        let other = named_metadata(number);
        let key = other.identity();
        live.push(cache.facts(&key, || Ok(Some(other))).unwrap().unwrap());
    }

    let facts = cache.facts(&metadata.identity(), || Ok(Some(metadata.clone()))).unwrap().unwrap();
    assert!(projection.compatible(&facts.types().select(&[("value", 0)]).unwrap()));
    assert!(cache.facts.lock().len() > RUNTIMES as usize, "live owners follow consumer lifetime");
    drop((facts, projection, live));
    let other = named_metadata(1000);
    let key = other.identity();
    let touched = cache.facts(&key, || Ok(Some(other))).unwrap().unwrap();
    let owners = cache.facts.lock();
    assert!(owners.values().filter(|value| idle_facts(value)).count() <= RUNTIMES as usize);
    assert!(owners.len() <= RUNTIMES as usize + 1);
    assert!(
        owners.capacity() <= RUNTIMES as usize * 4,
        "contraction releases peak bucket capacity"
    );
    drop((owners, touched));
}

#[test]
fn blocked_preparation_survives_owner_pressure_and_idle_contraction() {
    let directory = tempfile::tempdir().unwrap();
    let chain = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let blob = chain.code().blob().to_vec();
    let store = crate::Store::open(
        directory.path(),
        chain,
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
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
        for number in 2..=RUNTIMES * 4 {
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
        drop((replacement_record, live));
    });
    drop((original, code));
    let touched = stored(&store, &sp_crypto_hashing::blake2_256(&blob)).unwrap().unwrap();
    let owners = store.runtimes().preparations.lock();
    assert_eq!(owners.values().filter(|value| idle_preparation(value)).count(), 0);
    assert!(
        owners.len() <= RUNTIMES as usize + 1,
        "only code-cache and current consumer ownership remains"
    );
    assert!(owners.capacity() <= owners.len().saturating_mul(4).max(RUNTIMES as usize * 4));
    drop((owners, touched));
}

#[test]
fn invalid_storage_is_unread_only_at_its_own_entry() {
    let chain = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let cache = Cache::new(&chain, std::sync::Weak::new());
    let mut input = shukuzo_test_support::runtime::storage_metadata(
        ("Example", 0),
        "Physical",
        "InvalidMap",
        frame_metadata::v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    );
    let frame_metadata::RuntimeMetadata::V14(runtime) = &mut input.1 else {
        panic!("V14 metadata");
    };
    let entry = &mut runtime.pallets[0].storage.as_mut().unwrap().entries[0];
    let frame_metadata::v14::StorageEntryType::Plain(value) = entry.ty.clone() else {
        panic!("plain entry");
    };
    let value_id = value.id;
    let mut clock = entry.clone();
    clock.name = "Clock".into();
    clock.ty = frame_metadata::v14::StorageEntryType::Plain(value);
    entry.ty = frame_metadata::v14::StorageEntryType::Map {
        hashers: vec![frame_metadata::v14::StorageHasher::Identity],
        key: u32::MAX.into(),
        value,
    };
    runtime.pallets[0].storage.as_mut().unwrap().entries.push(clock);
    let metadata = Metadata::try_new(&parity_scale_codec::Encode::encode(&input)).unwrap();
    let facts = cache.facts(&metadata.identity(), || Ok(Some(metadata.clone()))).unwrap().unwrap();
    let _ = facts.types().select(&[("value", value_id)]).unwrap();
    assert_eq!(metadata.resolution().as_ref().unwrap().event(), None);
    for _ in 0..2 {
        let pallet = &facts.pallets()[0];
        let (_, invalid) = pallet.entry(0).unwrap();
        let (_, clock) = pallet.entry(1).unwrap();
        let error = pallet.schema(invalid, facts.types()).unwrap().err().unwrap();
        assert_eq!(pallet.schema(clock, facts.types()).unwrap().unwrap().info().value_id, value_id);
        assert!(
            matches!(&error, StoreError::ReadMetadata(source) if matches!(**source, frame_decode::storage::StorageInfoError::StorageTypeNotFound { id, .. } if id == u32::MAX)),
            "{error}"
        );
        assert_eq!(facts.metadata().resolution().as_ref().unwrap().event(), None);
    }
    let _ = facts.types().select(&[("value", value_id)]).unwrap();
}

#[test]
fn schema_owner_failure_is_retryable() {
    let chain = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let cache = Cache::new(&chain, std::sync::Weak::new());
    let metadata = Metadata::try_new(&parity_scale_codec::Encode::encode(
        &shukuzo_test_support::runtime::empty_metadata(),
    ))
    .unwrap();
    let error =
        cache.facts(&metadata.identity(), || Err(StoreError::UnsupportedMetadata)).err().unwrap();
    assert!(matches!(error, StoreError::UnsupportedMetadata), "{error}");
    assert!(cache.facts(&metadata.identity(), || Ok(Some(metadata.clone()))).unwrap().is_some());
}

#[test]
fn runtime_calls_refuse_noncanonical_method_arguments() {
    for method in ["Core_version", "Metadata_metadata", "Metadata_metadata_versions"] {
        let call = Call::parse(method, &[]).unwrap();
        assert_eq!(call.method(), method);
        assert_eq!(call.input(), Vec::<u8>::new());
        assert_eq!(Call::parse(call.method(), &call.input()), Some(call));
        for input in [b"\0".as_slice(), &[0, 0, 0, 0]] {
            assert_eq!(Call::parse(method, input), None, "{method}: {input:?}");
        }
    }
    let method = "Metadata_metadata_at_version";
    for version in [0_u32, 1, 14, 16, 0x0102_0304, u32::MAX] {
        let input = version.to_le_bytes();
        let call = Call::parse(method, &input).unwrap();
        assert_eq!(call.method(), method);
        assert_eq!(call.input(), input);
        assert_eq!(Call::parse(call.method(), &call.input()), Some(call));
    }
    for length in [0, 1, 2, 3, 5, 8] {
        assert_eq!(Call::parse(method, &[0; 8][..length]), None, "{length}");
    }
    for method in ["", "Metadata_unknown", "core_version", "Core_version\0"] {
        for input in [b"".as_slice(), &[0, 0, 0, 0]] {
            assert_eq!(Call::parse(method, input), None, "{method:?}: {input:?}");
        }
    }
}

#[test]
fn recorded_metadata_ignores_unrelated_rows_and_observes_later_writes() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let metadata = shukuzo_test_support::runtime::storage_metadata(
        ("IndexTest", 0),
        "IndexTest",
        "Value",
        frame_metadata::v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    );
    let selected = metadata.encode();
    let identity = sp_crypto_hashing::blake2_256(&selected);
    let write = store.core().db.begin_write().unwrap();
    let _ =
        write.open_table(super::PREPARED).unwrap().insert([0; 32], b"damaged".as_slice()).unwrap();
    write.commit().unwrap();
    assert!(matches!(store.recorded_facts(&identity), Err(StoreError::UnknownMetadata)));
    let code =
        store.runtime(&shukuzo_test_support::runtime::metadata_code(99, 1, metadata)).unwrap();
    assert_eq!(code.metadata().unwrap().identity(), identity);
    let (declared, allocations) = crate::tests::allocations_of_each([selected.len()], || {
        store.declaring(&code.hash()).unwrap()
    });
    assert_eq!(declared, (identity, 99));
    assert_eq!(allocations, [0]);
    assert_eq!(store.recorded_facts(&identity).unwrap().metadata().identity(), identity);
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
    super::write_recording(
        &write,
        &obsolete,
        &encoded,
        Some(&facts.metadata().unwrap().unwrap().identity()),
    )
    .unwrap();
    super::follow_code(&write, &store).unwrap();
    write.commit().unwrap();

    let read = store.core().db.begin_read().unwrap();
    let identities = read.open_table(super::METADATA_IDENTITIES).unwrap();
    assert!(identities.get((identity, obsolete)).unwrap().is_none());
    assert!(identities.get((identity, code.hash())).unwrap().is_some());
    assert_eq!(store.recorded_facts(&identity).unwrap().metadata().identity(), identity);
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
    let refused = crate::runtime::Code::new(&blob, &executor).err();
    let Some(StoreError::Unpreparable(code)) = refused else { panic!("{refused:?}") };
    assert_eq!(code.imports(), ["env:ext_probe_missing_version_1"]);
    assert_eq!(
        format!("{}", StoreError::Unpreparable(Arc::clone(&code))),
        "code that needs host function env:ext_probe_missing_version_1, which this Shukuzo lacks; a newer Shukuzo runs it"
    );
    let called = crate::runtime::call(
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
