use core::cmp::Ordering;

use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::Path;
use shukuzo_core::merkle::{Entry, Key, MerkleError, MerkleValues, Row, StorageBytes};
use shukuzo_core::scale::ScaleError;
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;

#[test]
fn entry_identities_preserve_commitment_routes() {
    let path = Path { segments: vec!["first".into(), "Account".into()] };
    let other_path = Path { segments: vec!["second".into(), "Account".into()] };
    let entries = [
        Entry::Main(Entry::of(&[0; 32]).into_owned()),
        Entry::Main(Entry::of(b"child").into_owned()),
        Entry::Main(Entry::of(DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned()),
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
        let encoded = vec![(entry, 42u32, true, vec![0u8; 32])].encode();
        assert!(
            matches!(MerkleValues::decode(42, &encoded), Err(MerkleError::InvalidRows(ScaleError::Decode(source))) if source.to_string() == "invalid Key variant")
        );
    }
    assert!(
        Entry::decode_all(&mut [6].as_slice())
            .is_err_and(|error| error.to_string() == "invalid Entry variant")
    );
    let mut child_prefix = [0; 32];
    child_prefix[..DEFAULT_CHILD_STORAGE_KEY_PREFIX.len()]
        .copy_from_slice(DEFAULT_CHILD_STORAGE_KEY_PREFIX);
    for key in [
        Key::Short(vec![0; 32].into()),
        Key::Short(vec![0; 33].into()),
        Key::Short(DEFAULT_CHILD_STORAGE_KEY_PREFIX.into()),
        Key::Prefix(child_prefix),
    ] {
        assert!(matches!(
            MerkleValues::new(vec![Row {
                entry: key.clone(),
                value: StorageBytes::inline(vec![1]),
            }]),
            Err(MerkleError::NonCanonicalKey)
        ));
        let encoded = vec![(key.clone(), 42u32, false, vec![1u8])].encode();
        assert!(
            matches!(MerkleValues::decode(42, &encoded), Err(MerkleError::InvalidRows(ScaleError::Decode(source))) if source.to_string() == "noncanonical main-trie entry")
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
    let keys: &[&[u8]] =
        &[&[0; 32], &[1; 33], b"", b":code", b"short", DEFAULT_CHILD_STORAGE_KEY_PREFIX];
    for left in keys {
        let borrowed = Entry::of(left);
        let owned = borrowed.clone().into_owned();
        assert_eq!(borrowed, owned);
        assert_eq!(owned, borrowed);
        assert_eq!(borrowed.encode(), owned.encode());
        assert_eq!(Key::decode_all(&mut borrowed.encode().as_slice()).unwrap(), owned);
        for right in keys {
            let other = Entry::of(right);
            assert_eq!(
                borrowed.partial_cmp(&other),
                owned.partial_cmp(&other.clone().into_owned())
            );
            assert_eq!(
                borrowed.partial_cmp(&other.clone().into_owned()),
                owned.partial_cmp(&other)
            );
        }
    }
}

#[test]
fn key_order_distinguishes_prefixes_short_keys_and_child_roots() {
    let borrowed: [Key<&[u8]>; 7] = [
        Key::Prefix([0; 32]),
        Key::Prefix([255; 32]),
        Key::Short(b""),
        Key::Short(b"a"),
        Key::Short(b"aa"),
        Key::Short(b"b"),
        Key::ChildRoots,
    ];
    let owned = borrowed.clone().map(Key::into_owned);
    let expected = [
        [
            Ordering::Equal,
            Ordering::Less,
            Ordering::Less,
            Ordering::Less,
            Ordering::Less,
            Ordering::Less,
            Ordering::Less,
        ],
        [
            Ordering::Greater,
            Ordering::Equal,
            Ordering::Less,
            Ordering::Less,
            Ordering::Less,
            Ordering::Less,
            Ordering::Less,
        ],
        [
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Equal,
            Ordering::Less,
            Ordering::Less,
            Ordering::Less,
            Ordering::Less,
        ],
        [
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Equal,
            Ordering::Less,
            Ordering::Less,
            Ordering::Less,
        ],
        [
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Equal,
            Ordering::Less,
            Ordering::Less,
        ],
        [
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Equal,
            Ordering::Less,
        ],
        [
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Greater,
            Ordering::Equal,
        ],
    ];
    for (left, orders) in expected.iter().enumerate() {
        for (right, &order) in orders.iter().enumerate() {
            assert_eq!(borrowed[left].cmp(&borrowed[right]), order);
            assert_eq!(owned[left].cmp(&owned[right]), order);
            assert_eq!(borrowed[left].partial_cmp(&owned[right]), Some(order));
            assert_eq!(owned[left].partial_cmp(&borrowed[right]), Some(order));
            assert_eq!(borrowed[left] == borrowed[right], order == Ordering::Equal);
            assert_eq!(owned[left] == owned[right], order == Ordering::Equal);
            assert_eq!(borrowed[left] == owned[right], order == Ordering::Equal);
            assert_eq!(owned[left] == borrowed[right], order == Ordering::Equal);
        }
    }
}
