use std::io;

use sp_core::H256;

use crate::{ErrorKind, StoreError};

#[test]
fn core_trie_cause_survives_store_conversion() {
    let key = vec![0, 128, 255];
    let key_pointer = key.as_ptr();
    let core = shukuzo_core::merkle::MerkleError::from(sp_trie::Error::<H256>::InvalidRecording(
        key, true,
    ));
    let error = StoreError::from(core);
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(core::error::Error::source(&error).unwrap().is::<shukuzo_core::merkle::MerkleError>());
    let StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::Decode(
        sp_trie::Error::InvalidRecording(key, true),
    )) = &error
    else {
        panic!("store changed native cause: {error:?}");
    };
    assert_eq!(key.as_ptr(), key_pointer);
    assert_eq!(key, &[0, 128, 255]);
}

/// The SDK's blockchain backend errors, its database's among them, are the store's own backend
/// failures, so a caller sees a storage fault as one and not as bad input from a peer; every
/// other SDK blockchain error, a bad justification among them, stays a source failure.
#[test]
fn sdk_backend_errors_are_backend_failures() {
    for backend in [
        sp_blockchain::Error::Backend("backend".into()),
        sp_blockchain::Error::DatabaseError(sp_database::error::DatabaseError(Box::new(
            io::Error::other("database"),
        ))),
        sp_blockchain::Error::StateDatabase("state database".into()),
    ] {
        let shown = backend.to_string();
        assert_eq!(StoreError::from(backend).kind(), ErrorKind::Backend, "{shown}");
    }
    let justification = sp_blockchain::Error::BadJustification("justification".into());
    assert_eq!(StoreError::from(justification).kind(), ErrorKind::Source);
}

fn kept_file() -> crate::File {
    crate::File::import(&mut b"kept".as_slice()).unwrap()
}

/// Every variant fits 48 bytes, the one naming a kept file and those naming a block hash among
/// them.
#[test]
fn store_error_stays_within_48_bytes() {
    assert!(size_of::<StoreError>() <= 48, "StoreError takes {} bytes", size_of::<StoreError>());
}

/// The foreign errors the enum boxes are the ones over 48 bytes, and it holds the others by
/// value.
#[test]
fn only_foreign_errors_over_48_bytes_are_boxed() {
    for (name, size) in [
        ("redb::Error", size_of::<redb::Error>()),
        ("sp_blockchain::Error", size_of::<sp_blockchain::Error>()),
        ("sc_executor::error::Error", size_of::<sc_executor::error::Error>()),
        ("StorageInfoError", size_of::<frame_decode::storage::StorageInfoError<'static>>()),
    ] {
        assert!(size > 48, "{name} takes {size} bytes and is boxed");
    }
    for (name, size) in [
        ("ArrowError", size_of::<arrow::error::ArrowError>()),
        ("WasmError", size_of::<sc_executor::error::WasmError>()),
        ("sp_maybe_compressed_blob::Error", size_of::<sp_maybe_compressed_blob::Error>()),
        ("PrometheusError", size_of::<substrate_prometheus_endpoint::PrometheusError>()),
        ("parity_scale_codec::Error", size_of::<parity_scale_codec::Error>()),
        ("serde_json::Error", size_of::<serde_json::Error>()),
        ("io::Error", size_of::<io::Error>()),
    ] {
        assert!(size <= 48, "{name} takes {size} bytes and is held by value");
    }
}

/// A message is a clause built from the payload, and never repeats the wrapped error's text,
/// which the report adds once from `source()`.
#[test]
fn messages_name_the_payload_and_not_the_cause() {
    assert_eq!(
        StoreError::MissingHistory { block: 7 }.to_string(),
        "no history is kept at block 7; `shukuzo status` names the history this store keeps"
    );
    assert_eq!(
        format!("{}", StoreError::MissingStore { path: std::path::PathBuf::from("/x/store") }),
        "no store at /x/store; pass the --base-path and --chain the node runs with"
    );
    assert_eq!(
        format!("{}", StoreError::OccupiedPath { path: std::path::PathBuf::from("/x/store") }),
        "/x/store is taken; a new store needs an absent path or an empty directory"
    );
    assert_eq!(
        format!("{}", StoreError::CheckpointMismatch { block: 42 }),
        "the warp sync checkpoint at block 42 contradicts the stored canonical chain; pass the checkpoint this store was synced with, or sync into a new base path"
    );
    assert_eq!(
        format!("{}", StoreError::StoreBusy),
        "another Shukuzo process has this store open; stop it, or query it through its Flight SQL URI"
    );
    assert_eq!(
        format!("{}", StoreError::UnsupportedGenesis),
        "the chain spec's genesis is not raw; pass the chain's raw spec (its node's `build-spec --raw`)"
    );
    let access =
        crate::error::access(std::path::Path::new("/x/pending"))(io::Error::other("refused"));
    assert_eq!(access.kind(), ErrorKind::Backend);
    assert_eq!(format!("{access}"), "the file system refused /x/pending");
    assert_eq!(shukuzo_core::error::report(&access), "the file system refused /x/pending: refused");
    let found = H256::repeat_byte(1);
    assert_eq!(
        StoreError::StateRootMismatch { block: 3, found }.to_string(),
        format!("state root at block 3 is {found:?}, another than its header's")
    );
    assert_eq!(
        StoreError::UnsupportedVersion { found: None, opens: crate::format::STORE }.to_string(),
        "the database records no store version; keep it and sync into a new base path"
    );
    assert_eq!(
        StoreError::MistypedEntry { name: String::from("aux") }.to_string(),
        "the store holds aux with another type than its format declares; keep it and sync into a new base path"
    );
    assert_eq!(
        StoreError::UnexpectedEntry { name: String::from("rebuild") }.to_string(),
        "the store holds rebuild, which its format does not declare; keep it and sync into a new base path"
    );
    assert_eq!(
        StoreError::UnsupportedDerivedTable { name: String::from("code/0") }.to_string(),
        "derived table code/0 is another version than the one this binary keeps; keep it and sync into a new base path"
    );
    assert_eq!(
        StoreError::UnsupportedFlatRevision { found: Some(0) }.to_string(),
        "flat row derivation version 0 is unsupported; keep it and sync into a new base path"
    );
    assert_eq!(
        StoreError::UnsupportedVersion {
            found: Some(crate::format::STORE + 1),
            opens: crate::format::STORE
        }
        .to_string(),
        format!(
            "store version {} is not one this binary opens, up to version {}; keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it",
            crate::format::STORE + 1,
            crate::format::STORE
        )
    );
    assert_eq!(
        StoreError::UnsupportedVersion { found: Some(0), opens: crate::format::STORE }.to_string(),
        format!(
            "store version 0 is not one this binary opens, up to version {}; keep it and sync into a new base path",
            crate::format::STORE
        )
    );
    assert_eq!(
        StoreError::MissingHardFork { block: 3_606_000 }.to_string(),
        "#3,606,000 forces a GRANDPA authority change, which this Shukuzo lacks; a newer Shukuzo declares it"
    );
    assert_eq!(
        StoreError::BranchBelowCommitted(crate::BelowCommitted {
            block: 3_605_000,
            branch: 3_604_999,
            committed: 3_605_504
        })
        .to_string(),
        "#3,605,000 branches at #3,604,999 below committed #3,605,504; if the network finalized that chain, sync into a new base path"
    );
    assert_eq!(
        StoreError::StoreClosed { cause: crate::Cause::Interrupt }.to_string(),
        "the node is stopping: interrupt"
    );
    let read = StoreError::Read(io::Error::other("disk"));
    assert_eq!(read.to_string(), "file read failed");
    assert_eq!(shukuzo_core::error::report(&read), "file read failed: disk");
}

/// Each class callers act on: the store's own variants by their condition, and the wrapping
/// variants by their inner error.
/// Damage to the store's own records and kept files names the one remedy its other unreadable
/// states name.
#[test]
fn damage_names_the_new_base_path() {
    let remedy = "; keep it and sync into a new base path";
    let file = kept_file();
    for (error, text) in [
        (StoreError::MissingFile { file }, format!("kept file {} is absent", file.name())),
        (
            StoreError::FileLengthMismatch { file },
            format!("kept file {} has another length than catalogued", file.name()),
        ),
        (
            StoreError::MalformedFile { file },
            format!("kept file {} holds bytes other than the store wrote", file.name()),
        ),
        (StoreError::RecordMismatch, String::from("database records disagree")),
        (StoreError::MissingRecord, String::from("database lacks a record")),
        (StoreError::StoreEmpty, String::from("store database is empty")),
    ] {
        assert_eq!(error.to_string(), format!("{text}{remedy}"));
        let wrapped = StoreError::ProgressClosed(std::sync::Arc::new(error));
        assert_eq!(
            shukuzo_core::error::report(&wrapped),
            format!("the store's progress ended by its own failure: {text}{remedy}")
        );
    }
    // A kept file's region that fails its checksum, is absent or contradicts its declaration is
    // a source failure, which a fetched file is refused for; in the store's own file it is the
    // file's damage.
    for (error, text) in [
        (StoreError::ChecksumMismatch, "kept file region does not match its checksum"),
        (StoreError::MissingRegion, "kept file lacks its catalogued region"),
        (StoreError::BindingMismatch, "kept file declaration differs from its catalogue record"),
    ] {
        assert_eq!(error.to_string(), text);
        assert_eq!(error.kind(), ErrorKind::Source);
        assert_eq!(
            crate::file::raw::local_error(&file, None, error).to_string(),
            format!("kept file {} holds bytes other than the store wrote{remedy}", file.name())
        );
    }
}

#[test]
fn kind_classifies_each_failure() {
    for (error, kind) in [
        (StoreError::MissingHeader { block: 1 }, ErrorKind::Unavailable),
        (StoreError::QueryClosed, ErrorKind::Request),
        (StoreError::InvalidProof, ErrorKind::Source),
        (StoreError::OutOfMemory, ErrorKind::Exhausted),
        (StoreError::Read(io::Error::other("disk")), ErrorKind::Backend),
        (StoreError::MalformedFile { file: kept_file() }, ErrorKind::Damaged),
        (StoreError::UnsupportedVersion { found: Some(0), opens: 1 }, ErrorKind::Damaged),
        (StoreError::UnsupportedVersion { found: Some(2), opens: 1 }, ErrorKind::Newer),
        (
            StoreError::UnsupportedFlatRevision { found: Some(crate::state::flat::VERSION + 1) },
            ErrorKind::Newer,
        ),
        (StoreError::StoreClosed { cause: crate::Cause::Terminate }, ErrorKind::Ended),
        (StoreError::AuthoritySetExpired { block: 2, set: 7 }, ErrorKind::Ended),
        (
            StoreError::from(shukuzo_core::decode::DecodeError::InsufficientMemory {
                requested: 8,
            }),
            ErrorKind::Exhausted,
        ),
        (
            StoreError::from(arrow::error::ArrowError::MemoryError("arrays".into())),
            ErrorKind::Exhausted,
        ),
        (
            StoreError::from(arrow::error::ArrowError::ComputeError("arrays".into())),
            ErrorKind::Source,
        ),
        (StoreError::from(sp_blockchain::Error::Backend("backend".into())), ErrorKind::Backend),
        (
            StoreError::from(sp_blockchain::Error::BadJustification("justification".into())),
            ErrorKind::Source,
        ),
    ] {
        let shown = error.to_string();
        assert_eq!(error.kind(), kind, "{shown}");
    }
}

/// A wrapping variant returns its inner error as its source, and a variant of the store's own
/// condition returns none.
#[test]
fn source_returns_the_wrapped_error() {
    let read = StoreError::Read(io::Error::other("disk"));
    assert!(core::error::Error::source(&read).unwrap().is::<io::Error>());
    let merkle = StoreError::from(shukuzo_core::merkle::MerkleError::DuplicateKey);
    assert!(core::error::Error::source(&merkle).unwrap().is::<shukuzo_core::merkle::MerkleError>());
    assert!(core::error::Error::source(&StoreError::InvalidRange).is_none());
}

/// A store failure reaches the SDK as a backend error that renders its cause chain.
#[test]
fn sdk_errors_render_the_store_failure() {
    let sdk = sp_blockchain::Error::from(StoreError::Read(io::Error::other("disk")));
    let sp_blockchain::Error::Backend(message) = sdk else {
        panic!("a store failure reaches the SDK as a backend error");
    };
    assert_eq!(message, "file read failed: disk");
}

/// A blockchain error the store holds reaches the SDK as it was raised, its variant and its text.
#[test]
fn sdk_errors_the_store_holds_return_unchanged() {
    let unknown = sp_blockchain::Error::UnknownBlock(String::from("State already discarded"));
    let sdk = sp_blockchain::Error::from(StoreError::from(unknown));
    let sp_blockchain::Error::UnknownBlock(message) = sdk else {
        panic!("a held blockchain error keeps its variant");
    };
    assert_eq!(message, "State already discarded");
}

/// Every redb sub-error converts into `AccessDatabase`, where layout mismatches classify as
/// damaged and storage faults flag `storage_failed`.
#[test]
fn access_database_classifies_layout_and_storage_failures() {
    let mismatched = StoreError::from(redb::TableError::TableTypeMismatch {
        table: String::from("chain"),
        key: redb::TypeName::new("u8"),
        value: redb::TypeName::new("u8"),
    });
    let changed = StoreError::from(redb::TableError::TypeDefinitionChanged {
        name: redb::TypeName::new("u8"),
        alignment: 1,
        width: Some(1),
    });
    for layout_error in [mismatched, changed] {
        assert_eq!(layout_error.kind(), ErrorKind::Damaged);
        assert!(!layout_error.storage_failed());
        assert_eq!(
            format!("{layout_error}"),
            "database table has another store layout; keep it and sync into a new base path"
        );
    }

    for failed in [
        StoreError::from(redb::StorageError::Io(io::Error::other("disk"))),
        StoreError::from(redb::TransactionError::Storage(redb::StorageError::PreviousIo)),
        StoreError::from(redb::CommitError::Storage(redb::StorageError::Corrupted(String::from(
            "corrupt",
        )))),
        StoreError::from(redb::DatabaseError::Storage(redb::StorageError::LockPoisoned(
            core::panic::Location::caller(),
        ))),
    ] {
        assert_eq!(failed.kind(), ErrorKind::Backend);
        assert!(failed.storage_failed(), "{failed:?}");
        assert!(core::error::Error::source(&failed).unwrap().is::<redb::Error>());
        assert_eq!(format!("{failed}"), "the database refused the operation");
    }

    for benign in [
        StoreError::from(redb::Error::DatabaseClosed),
        StoreError::from(redb::TableError::TableDoesNotExist(String::from("missing"))),
    ] {
        assert_eq!(benign.kind(), ErrorKind::Backend);
        assert!(!benign.storage_failed(), "{benign:?}");
        assert_eq!(format!("{benign}"), "the database refused the operation");
    }
}

/// A damaged execution checkpoint reports its fact and recomputation at the next start rather than
/// resyncing the whole store, while non-recomputable artifacts keep their store-level remedies.
#[test]
fn damaged_checkpoint_names_recomputation_not_resync() {
    let newer_checkpoint = StoreError::UnsupportedArtifactVersion {
        artifact: crate::VersionedArtifact::ExecutionCheckpoint,
        found: Some(3),
        expected: 2,
    };
    assert_eq!(newer_checkpoint.kind(), ErrorKind::Newer);
    assert_eq!(
        newer_checkpoint.to_string(),
        "execution checkpoint version 3 is not version 2, the one this binary opens; \
         keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it"
    );

    let older_ledger = StoreError::UnsupportedArtifactVersion {
        artifact: crate::VersionedArtifact::RequestLedger,
        found: Some(0),
        expected: 1,
    };
    assert_eq!(older_ledger.kind(), ErrorKind::Damaged);
    assert_eq!(
        older_ledger.to_string(),
        "request ledger version 0 is not version 1, the one this binary opens; \
         keep it and sync into a new base path"
    );

    let layout = StoreError::from(redb::TableError::TableTypeMismatch {
        table: String::from("metadata"),
        key: redb::TypeName::new("u64"),
        value: redb::TypeName::new("u64"),
    });
    let checkpoint = StoreError::MalformedCheckpoint {
        path: std::path::PathBuf::from("/x/executions/0/state.redb"),
        cause: std::sync::Arc::new(layout),
    };
    assert_eq!(checkpoint.kind(), ErrorKind::Backend);
    assert!(core::error::Error::source(&checkpoint).unwrap().is::<redb::Error>());
    let summary = "execution checkpoint /x/executions/0/state.redb is damaged: \
         database table has another store layout; the next start discards and recomputes it";
    assert_eq!(checkpoint.to_string(), summary);
    let reported = shukuzo_core::error::report(&checkpoint);
    assert!(reported.starts_with(&format!("{summary}: ")), "{reported}");
    assert!(!reported.contains("sync into a new base path"), "{reported}");
}
