use sc_service::KeystoreContainer;
use sc_service::config::KeystoreConfig;
use sp_core::crypto::{KeyTypeId, key_types};
use sp_keystore::Keystore as _;
use std::path::Path;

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
        super::copy_aura(&keys).unwrap();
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

/// A keystore directory with the earlier generational layout's `HEAD` is refused, naming it,
/// before any key is read or written.
#[tokio::test]
async fn a_generational_keystore_is_refused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("keystore");
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("HEAD"), [1, 0, 0, 0, 1, 0, 0, 0]).unwrap();
    let chain = directory.path().join("chain.json");
    std::fs::write(&chain, shukuzo_test_support::generated::document(&[])).unwrap();
    let cli = crate::cli::Cli::try_from_iter([
        "shukuzo",
        "--chain",
        chain.to_str().unwrap(),
        "--base-path",
        directory.path().to_str().unwrap(),
    ])
    .unwrap();
    let mut config = crate::cli::configuration(&cli, tokio::runtime::Handle::current()).unwrap();
    config.keystore = KeystoreConfig::Path { path: path.clone(), password: None };
    let refusal = super::prepare(&config).map(drop).unwrap_err().to_string();
    assert!(refusal.contains(&format!("keystore {}", path.display())), "{refusal}");
    assert_eq!(std::fs::read_dir(&path).unwrap().count(), 1);
}
