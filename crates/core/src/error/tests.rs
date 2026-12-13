use super::{ErrorKind, joined, report};
use crate::merkle::MerkleError;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::LayoutV1;
use trie_db::NodeCodec as _;

#[test]
fn joined_omits_only_complete_cause_layers() {
    for (outer, cause, expected) in [
        ("transport", "port", "transport: port"),
        ("port", "port", "port"),
        ("open: port", "port", "open: port"),
        ("open: bind: port", "bind: port", "open: bind: port"),
    ] {
        assert_eq!(joined([outer, cause].into_iter().map(String::from)), expected);
    }
}

#[test]
fn errors_stay_within_48_bytes() {
    for (name, size) in [
        ("DecodeError", size_of::<crate::decode::DecodeError>()),
        ("EncodeError", size_of::<crate::encode::EncodeError>()),
        ("ExtrinsicError", size_of::<crate::extrinsic::ExtrinsicError>()),
        ("MerkleError", size_of::<MerkleError>()),
        ("SchemaError", size_of::<crate::schema::SchemaError>()),
        ("StorageError", size_of::<crate::storage::StorageError>()),
        ("ScaleError", size_of::<crate::scale::ScaleError>()),
    ] {
        assert!(size <= 48, "{name} takes {size} bytes");
    }
}

#[test]
fn trie_decode_keeps_the_native_cause() {
    let native = match sp_trie::NodeCodec::<BlakeTwo256>::decode(&[0xFF]) {
        Err(native) => native,
        Ok(_) => panic!("malformed trie node accepted"),
    };
    let expected = native.clone();
    let error = MerkleError::from(native);
    assert_eq!(error.kind(), ErrorKind::Source);
    assert_eq!(error, MerkleError::Decode(expected));
    assert_eq!(report(&error), "trie node does not decode");
}

#[test]
fn trie_traversal_keeps_the_owned_native_box() {
    let hash = H256::from([7; 32]);
    for native in [
        trie_db::TrieError::InvalidStateRoot(hash),
        trie_db::TrieError::IncompleteDatabase(hash),
        trie_db::TrieError::ValueAtIncompleteKey(vec![0, 128, 255], 7),
        trie_db::TrieError::DecoderError(
            hash,
            sp_trie::Error::Decode(parity_scale_codec::Error::from("nested decode")),
        ),
        trie_db::TrieError::InvalidHash(hash, vec![0, 128, 255]),
    ] {
        let native: Box<sp_trie::TrieError<LayoutV1<BlakeTwo256>>> = Box::new(native);
        let pointer: *const _ = &raw const *native;
        let expected = native.clone();
        let error = MerkleError::from(native);
        assert_eq!(error.kind(), ErrorKind::Source);
        let MerkleError::Traverse(native) = &error else {
            panic!("native traversal cause changed: {error:?}");
        };
        assert!(core::ptr::eq(&raw const **native, pointer));
        assert_eq!(native, &expected);
        assert_eq!(report(&error), "trie traversal failed");
    }
}

#[test]
fn trie_decode_retains_all_native_payloads() {
    for native in [
        sp_trie::Error::BadFormat,
        sp_trie::Error::Decode(parity_scale_codec::Error::from("native decode")),
        sp_trie::Error::InvalidRecording(vec![0, 128, 255], true),
        sp_trie::Error::InvalidRecording(Vec::new(), false),
        sp_trie::Error::TrieError(Box::new(trie_db::TrieError::DecoderError(
            H256::from([9; 32]),
            sp_trie::Error::Decode(parity_scale_codec::Error::from("nested decode")),
        ))),
    ] {
        let expected = native.clone();
        let error = MerkleError::from(native);
        assert_eq!(error, MerkleError::Decode(expected));
        assert!(core::error::Error::source(&error).is_none());
    }
}

#[test]
fn trie_decode_keeps_recording_allocation_and_std_capabilities() {
    fn std_error<T: core::error::Error + Send + Sync + 'static>() {}
    std_error::<MerkleError>();
    let key = vec![0, 128, 255];
    let pointer = key.as_ptr();
    let error = MerkleError::from(sp_trie::Error::InvalidRecording(key, true));
    let MerkleError::Decode(sp_trie::Error::InvalidRecording(key, true)) = &error else {
        panic!("recording cause changed: {error:?}");
    };
    assert_eq!(key.as_ptr(), pointer);
    assert_eq!(key, &[0, 128, 255]);
}

#[test]
fn decode_memory_layer_does_not_repeat_its_source() {
    let errors = [
        crate::decode::DecodeError::Memory(crate::memory::MemoryError::Overflow),
        crate::decode::DecodeError::Memory(crate::memory::MemoryError::Reservation(Box::new(
            std::io::Error::other("reservation refused"),
        ))),
    ];
    for error in &errors {
        let mut current: &(dyn core::error::Error + 'static) = error;
        while let Some(next) = current.source() {
            let outer = format!("{current}");
            let inner = format!("{next}");
            assert!(!outer.ends_with(&inner), "layer repeated its source: {outer} -> {inner}");
            current = next;
        }
    }
    assert_eq!(report(&errors[0]), "memory size overflow");
    assert_eq!(
        report(&errors[1]),
        "external memory reservation refused growth: reservation refused"
    );
}
