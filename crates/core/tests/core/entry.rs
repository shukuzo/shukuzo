use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::Path;
use shukuzo_core::merkle::{Entry, Key, MerkleError, MerkleValues, Row, StorageBytes};
use shukuzo_core::scale::ScaleError;
use sp_storage::well_known_keys;

#[test]
fn entry_identities_preserve_commitment_routes() {
    let path = Path { segments: vec!["first".into(), "Account".into()] };
    let other_path = Path { segments: vec!["second".into(), "Account".into()] };
    let entries = [
        Entry::Main(Entry::of(&[0; 32]).into_owned()),
        Entry::Main(Entry::of(b"child").into_owned()),
        Entry::Main(Entry::of(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned()),
        Entry::Child((b"child").to_vec().into_boxed_slice()),
        Entry::Extrinsics,
        Entry::Index(path),
        Entry::Index(other_path),
    ];
    for (entry, discriminant) in entries.iter().zip([0, 1, 2, 3, 4, 5, 5]) {
        let encoded = entry.encode();
        assert_eq!(encoded[0], discriminant);
        assert_eq!(Entry::decode_all(&mut encoded.as_slice()).unwrap(), *entry);
    }
}

#[test]
fn merkle_values_refuse_other_commitment_routes() {
    for entry in [
        Entry::Child((b"child").to_vec().into_boxed_slice()),
        Entry::Extrinsics,
        Entry::Index(Path { segments: vec!["types".into(), "Key".into()] }),
    ] {
        let encoded = vec![(entry, true, vec![0_u8; 32])].encode();
        assert!(
            matches!(shukuzo_core::scale::decode_all::<Vec<Row>>(&encoded), Err(ScaleError::Decode(source)) if format!("{source}") == "invalid Key variant")
        );
    }
    assert!(
        Entry::decode_all(&mut [6].as_slice())
            .is_err_and(|error| error.to_string() == "invalid Entry variant")
    );
    let _ = Entry::decode_all(&mut [0_u8; 32].as_slice()).unwrap_err();
    let _ = Entry::decode_all(&mut [255_u8].as_slice()).unwrap_err();
    let mut child_prefix = [0; 32];
    child_prefix[..well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX.len()]
        .copy_from_slice(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX);
    for key in [
        Key::Short(vec![0; 32].into()),
        Key::Short(vec![0; 33].into()),
        Key::Short(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX.into()),
        Key::Prefix(child_prefix),
    ] {
        assert!(matches!(
            MerkleValues::try_new(vec![Row {
                entry: key.clone(),
                value: StorageBytes::inline(vec![1]),
            }]),
            Err(MerkleError::NonCanonicalKey)
        ));
        let encoded = vec![(key.clone(), false, vec![1_u8])].encode();
        assert!(
            matches!(shukuzo_core::scale::decode_all::<Vec<Row>>(&encoded), Err(ScaleError::Decode(source)) if format!("{source}") == "noncanonical main-trie entry")
        );
        assert!(
            Entry::decode_all(&mut Entry::Main(key).encode().as_slice())
                .is_err_and(|error| error.to_string() == "noncanonical main-trie entry")
        );
    }
}

#[test]
fn classification_borrows_short_input() {
    let input = b":code".to_vec();
    let Key::Short(key) = Entry::of(&input) else { panic!("short key") };
    assert_eq!(key.as_ptr(), input.as_ptr());
    assert_eq!(key, input.as_slice());
}

#[test]
fn borrowed_and_owned_classification_order_and_encode_identically() {
    let keys: &[&[u8]] = &[&[255; 32], b"", well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX];
    for (left, key) in keys.iter().enumerate() {
        let borrowed = Entry::of(key);
        let owned = borrowed.clone().into_owned();
        assert_eq!(borrowed.encode(), owned.encode());
        assert_eq!(Key::decode_all(&mut borrowed.encode().as_slice()).unwrap(), owned);
        for (right, key) in keys.iter().enumerate() {
            let other = Entry::of(key);
            let other_owned = other.clone().into_owned();
            let order = left.cmp(&right);
            assert_eq!(borrowed.cmp(&other), order);
            assert_eq!(owned.cmp(&other_owned), order);
            assert_eq!(borrowed.partial_cmp(&other_owned), Some(order));
            assert_eq!(owned.partial_cmp(&other), Some(order));
            assert_eq!(borrowed == other, left == right);
            assert_eq!(owned == other_owned, left == right);
            assert_eq!(borrowed == other_owned, left == right);
            assert_eq!(owned == other, left == right);
        }
    }
}
