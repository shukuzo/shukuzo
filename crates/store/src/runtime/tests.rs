use std::sync::Arc;

use parity_scale_codec::Encode as _;
use redb::{ReadableDatabase as _, ReadableTable as _, TableHandle as _};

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
fn raw_calls_restore_the_metadata_index_after_pruning() {
    let blob = crate::import::tests::kept::runtime(true);
    for typed in [true, false] {
        let mut history =
            crate::store::drain::tests::History::new(limits::SEGMENT_BLOCKS, Vec::new());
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
        runtime::follow_code(&write, &history.store).unwrap();
        write.commit().unwrap();

        {
            let read = history.store.core().db.begin_read().unwrap();
            assert!(read.open_table(runtime::PREPARED).unwrap().get(hash).unwrap().is_none());
        }
        let _ = code.serialized_call(Call::parse("Core_version", &[]).unwrap()).unwrap();
        assert_eq!(facts.typed.get().is_some(), typed);
        {
            let read = history.store.core().db.begin_read().unwrap();
            assert!(
                read.open_table(runtime::PREPARED).unwrap().get(hash).unwrap().is_some(),
                "typed={typed}"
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
fn cold_core_version_reads_one_record_without_typing_metadata() {
    let mut history = crate::store::drain::tests::History::new(limits::SEGMENT_BLOCKS, Vec::new());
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
    let history = crate::store::drain::tests::History::new(limits::SEGMENT_BLOCKS, Vec::new());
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
        crate::store::drain::tests::History::new(limits::SEGMENT_BLOCKS, Vec::new()).reopened();
    let store = &history.store;
    let hash = store.chain().code().hash();
    let write = store.core().db.begin_write().unwrap();
    let _ =
        write.open_table(runtime::PREPARED).unwrap().insert(hash, b"damaged".as_slice()).unwrap();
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
    let outcome: Resolution = Err(Unread::Version(13));
    let selected: runtime::Choice<_> = Some(Ok((outcome, None::<u32>)));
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
    let call = Call::parse("Core_version", &[]).unwrap();
    assert_eq!(code.serialized_call(call).unwrap().get(), r#""0x2a""#);
    assert!(matches!(code.metadata(), Err(StoreError::InvalidScale(_))));
}

#[test]
fn persisted_calls_keep_the_first_canonical_response() {
    let version = shukuzo_test_support::runtime::version("calls", 1, 1, &[("Core", 5)]);
    let encoded = (&version, None::<runtime::Selection<Resolution>>, None::<Vec<u8>>).encode();
    for count in [8, 32] {
        let calls: Vec<_> = (0..count).map(|index| [index as u8; 3]).collect();
        let sizes = [count * size_of::<((String, Vec<u8>), Vec<u8>)>()];
        let (prepared, allocations) = crate::tests::allocations_of_each(sizes, || {
            restore(&encoded, calls.iter().map(|bytes| (Call::CORE, bytes.as_slice()))).unwrap()
        });
        assert_eq!(allocations, [0]);
        assert_eq!(prepared.core.response.get().unwrap().as_ref(), [0; 3]);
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
        let code = store.runtime(&blob).unwrap();
        let _ = code.serialized_call(Call::parse("Core_version", &[]).unwrap()).unwrap();
        code.hash()
    };
    {
        let store = open();
        let facts = runtime::stored_preparation(&store, &hash).unwrap().unwrap();
        assert_eq!(facts.core.response.get().unwrap().as_ref(), version.encode());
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
        let _ = code.serialized_call(Call::CORE).unwrap();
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
        let _ = code.serialized_call(Call::METADATA).unwrap();
        (hash, code.version().encode(), recorded)
    };
    let store = open();
    let held = runtime::stored_preparation(&store, &hash).unwrap().unwrap();
    assert_eq!(held.core.response.get().unwrap().as_ref(), version);
    assert_eq!(held.legacy.response.get().unwrap().as_ref(), bytes.encode());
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
fn metadata_state_call_preparation_flushes_before_sharing() {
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
            ]))
            .unwrap()
    };
    let code = runtime("warm");
    let cold = runtime("cold");
    let empty = cold.record().unwrap();
    let initial = empty.snapshot();
    let raw = code.serialized_call(Call::CORE).unwrap();
    let facts = code.record().unwrap();
    let before = facts.snapshot();
    let wrong = redb::TableDefinition::<u8, u8>::new(runtime::PREPARED.name());
    let write = store.core().db.begin_write().unwrap();
    let _ = write.delete_table(runtime::PREPARED).unwrap();
    let _ = write.open_table(wrong).unwrap();
    write.commit().unwrap();

    for call in [Call::CORE, Call::METADATA, Call::VERSIONS, Call::version(123)] {
        for _ in 0..2 {
            assert!(matches!(cold.serialized_call(call), Err(StoreError::AccessDatabase(_))));
            assert_eq!(empty.snapshot(), initial);
        }
    }
    let error = code.metadata().unwrap_err();
    assert!(
        matches!(&error, StoreError::AccessDatabase(source) if matches!(**source, redb::Error::TableTypeMismatch { table: _, key: _, value: _ })),
        "{error}"
    );
    assert!(facts.typed.get().is_none(), "failed flush must not share typing");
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
    let code = runtime::Code::try_new(&blob, &executor).unwrap();
    let _ = code.metadata().unwrap();
    let facts = code.record().unwrap();
    assert!(unserialized(&facts));
    let encoded = facts.snapshot();
    let restored = Arc::new(restore(&encoded.0, facts.responses()).unwrap());
    assert!(unserialized(&restored));
    let reopened = runtime::Code::authenticated(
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
    assert_eq!(facts.snapshot(), encoded);

    let raw_first = runtime::Code::try_new(&blob, &executor).unwrap();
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
    let code = runtime::Code::try_new(&blob, &executor).unwrap();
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
    let restored = Arc::new(restore(&facts.encode(), facts.responses()).unwrap());
    let reopened = runtime::Code::authenticated(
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
fn metadata_state_call_keys_and_errors() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let code = store.runtime(&metadata_calls(Some(&vec![14_u32, 15, 17].encode()))).unwrap();
    let row = || {
        let read = store.core().db.begin_read().unwrap();
        runtime::load(&read, &code.hash()).unwrap().map(|facts| facts.snapshot())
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
    assert!(matches!(facts.requested(call), runtime::Requested::Version(17)));
    let listed = code
        .serialized_call(Call::parse("Metadata_metadata_at_version", &17_u32.encode()).unwrap())
        .unwrap();
    assert_eq!(listed.get(), "\"0x11000000\"");
    let written = row().unwrap();
    let shared = code.unserialized_call(call).unwrap();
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
        let table = read.open_table(runtime::PREPARED).unwrap();
        assert!(table.get(uncached.hash()).unwrap().is_none());
    }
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
