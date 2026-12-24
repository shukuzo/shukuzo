use std::io;

use sp_core::H256;

use crate::{ErrorKind, StoreError};

fn kept_file() -> crate::File {
    crate::File::import(&mut b"kept".as_slice()).unwrap()
}

#[test]
fn damage_in_a_local_file_is_attributed_to_the_file() {
    let file = kept_file();
    for error in
        [StoreError::ChecksumMismatch, StoreError::MissingRegion, StoreError::BindingMismatch]
    {
        assert_eq!(error.kind(), ErrorKind::Source);
        assert!(matches!(crate::file::raw::local_error(&file, None, error),
            StoreError::MalformedFile { file: damaged } if damaged == file));
    }
}

#[test]
fn kind_classifies_each_failure() {
    for (error, kind) in [
        (StoreError::from(sp_blockchain::Error::Backend("backend".into())), ErrorKind::Backend),
        (
            StoreError::from(sp_blockchain::Error::DatabaseError(
                sp_database::error::DatabaseError(Box::new(io::Error::other("database"))),
            )),
            ErrorKind::Backend,
        ),
        (
            StoreError::from(sp_blockchain::Error::StateDatabase("state database".into())),
            ErrorKind::Backend,
        ),
        (
            StoreError::from(sp_blockchain::Error::BadJustification("justification".into())),
            ErrorKind::Source,
        ),
        (StoreError::MissingHeader { block: 1 }, ErrorKind::Unavailable),
        (StoreError::QueryClosed, ErrorKind::Request),
        (StoreError::InvalidProof, ErrorKind::Source),
        (StoreError::OutOfMemory, ErrorKind::Exhausted),
        (StoreError::Read(io::Error::other("disk")), ErrorKind::Backend),
        (StoreError::MalformedFile { file: kept_file() }, ErrorKind::Damaged),
        (StoreError::UnsupportedVersion { found: None, opens: 1 }, ErrorKind::Damaged),
        (StoreError::UnsupportedVersion { found: Some(0), opens: 1 }, ErrorKind::Damaged),
        (StoreError::UnsupportedVersion { found: Some(2), opens: 1 }, ErrorKind::Newer),
        (
            StoreError::UnsupportedArtifactVersion {
                artifact: crate::VersionedArtifact::RequestLedger,
                found: None,
                expected: 1,
            },
            ErrorKind::Damaged,
        ),
        (
            StoreError::UnsupportedArtifactVersion {
                artifact: crate::VersionedArtifact::RequestLedger,
                found: Some(0),
                expected: 1,
            },
            ErrorKind::Damaged,
        ),
        (
            StoreError::UnsupportedArtifactVersion {
                artifact: crate::VersionedArtifact::RequestLedger,
                found: Some(2),
                expected: 1,
            },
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
        (StoreError::from(shukuzo_core::memory::MemoryError::CannotWait), ErrorKind::Exhausted),
        (
            StoreError::InvalidValue(shukuzo_core::decode::DecodeError::Memory(
                shukuzo_core::memory::MemoryError::CannotWait,
            ))
            .reservation(),
            ErrorKind::Exhausted,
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
    let key = vec![0, 128, 255];
    let key_pointer = key.as_ptr();
    let merkle = StoreError::from(shukuzo_core::merkle::MerkleError::from(
        sp_trie::Error::<H256>::InvalidRecording(key, true),
    ));
    assert_eq!(merkle.kind(), ErrorKind::Source);
    assert!(core::error::Error::source(&merkle).unwrap().is::<shukuzo_core::merkle::MerkleError>());
    let StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::Decode(
        sp_trie::Error::InvalidRecording(key, true),
    )) = &merkle
    else {
        panic!("store changed native cause: {merkle:?}");
    };
    assert_eq!((key.as_ptr(), key.as_slice()), (key_pointer, &[0, 128, 255][..]));
    assert!(core::error::Error::source(&StoreError::InvalidRange).is_none());
}

/// A store failure reaches the SDK as a backend error that renders its cause chain.
#[test]
fn sdk_errors_render_the_store_failure() {
    let sdk = sp_blockchain::Error::from(StoreError::Read(io::Error::other("disk")));
    assert_eq!(sdk.to_string(), "Backend error: file read failed: disk");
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
    assert_eq!(
        StoreError::UnsupportedArtifactVersion {
            artifact: crate::VersionedArtifact::RequestLedger,
            found: Some(0),
            expected: 1,
        }
        .to_string(),
        "request ledger version 0 is not version 1, the one this binary opens; \
         keep it and sync into a new base path"
    );
}

#[test]
fn invalid_index_input_reports_its_cause_once() {
    let error = StoreError::InvalidIndexInput {
        block: 10,
        input: crate::IndexInput::Event(Some(0)),
        cause: std::sync::Arc::new(StoreError::Read(io::Error::other("disk"))),
    };
    assert_eq!(
        shukuzo_core::error::report(&error),
        "event 0 at block 10 cannot be indexed: file read failed: disk"
    );
}
