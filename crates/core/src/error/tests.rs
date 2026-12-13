use sp_runtime::traits::BlakeTwo256;
use sp_trie::LayoutV1;
use trie_db::NodeCodec as _;

use crate::error::ErrorKind;
use crate::merkle::MerkleError;

#[test]
fn joined_omits_only_complete_cause_layers() {
    for (outer, cause, expected) in [
        ("transport", "port", "transport: port"),
        ("port", "port", "port"),
        ("open: port", "port", "open: port"),
        ("open: bind: port", "bind: port", "open: bind: port"),
    ] {
        assert_eq!(crate::error::joined([outer, cause].into_iter().map(String::from)), expected);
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
    assert_eq!(crate::error::report(&error), "trie node does not decode");
}

#[test]
fn trie_traversal_keeps_the_owned_native_box() {
    let hash = sp_core::H256::from([7; 32]);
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
        assert_eq!(crate::error::report(&error), "trie traversal failed");
    }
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
    assert_eq!(crate::error::report(&errors[0]), "memory size overflow");
    assert_eq!(
        crate::error::report(&errors[1]),
        "external memory reservation refused growth: reservation refused"
    );
}
