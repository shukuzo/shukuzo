use std::path::Path;

use sc_service::KeystoreContainer;
use sc_service::config::KeystoreConfig;
use sp_core::crypto::{KeyTypeId, key_types};
use sp_keystore::Keystore as _;

fn container(path: &Path) -> KeystoreContainer {
    KeystoreContainer::new(&KeystoreConfig::Path { path: path.to_path_buf(), password: None })
        .unwrap()
}

/// Every Aura key BABE lacks is copied with its phrase; a BABE key already held under the same
/// public key keeps its own phrase, and a second copy changes nothing.
#[test]
fn aura_keys_missing_under_babe_are_copied_without_overwriting() {
    let directory = shukuzo_test_utils::directory::scratch();
    let keys = container(directory.path());
    for (key_type, phrase, public) in
        [(key_types::AURA, "copied", [7; 32]), (key_types::AURA, "source", [8; 32])]
    {
        keys.keystore().insert(key_type, phrase, &public).unwrap();
    }
    keys.keystore().insert(key_types::BABE, "existing", &[8; 32]).unwrap();
    for _ in 0..2 {
        crate::rpc::keystore::copy_aura(&keys).unwrap();
        let local = keys.local_keystore();
        for (public, phrase) in [([7; 32], "copied"), ([8; 32], "existing")] {
            assert_eq!(
                local.key_phrase_by_type(&public, KeyTypeId(*b"babe")).unwrap().as_deref(),
                Some(phrase)
            );
        }
        assert_eq!(local.raw_public_keys(key_types::BABE).unwrap().len(), 2);
    }
}
