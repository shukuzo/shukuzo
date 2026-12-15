pub(crate) mod babe;

use std::collections::BTreeSet;
use std::io;
use std::path::PathBuf;

use sc_service::config::KeystoreConfig;
use sc_service::{Configuration, KeystoreContainer};
use sp_core::crypto::{SecretString, key_types};
use sp_keystore::Keystore as _;

/// The SDK's keystore at the configured path, or at the data directory's `keystore` where the
/// configuration keeps keys in memory, with every Aura key that BABE lacks copied to BABE, as
/// Subtensor's move from Aura to BABE signs with the same keys.
pub(crate) fn prepare(config: &Configuration) -> Result<KeystoreContainer, io::Error> {
    let (path, password) = location(config)?;
    let container = KeystoreContainer::new(&KeystoreConfig::Path { path, password })
        // plainstyle-allow(io-error-constructor): an enum would only rewrap the SDK open error.
        .map_err(io::Error::other)?;
    copy_aura(&container)?;
    Ok(container)
}

/// The keystore path of `config` and its password, refused where the path names a file.
pub(crate) fn location(
    config: &Configuration,
) -> Result<(PathBuf, Option<SecretString>), io::Error> {
    let (path, password) = match &config.keystore {
        KeystoreConfig::Path { path, password } => (path.clone(), password.clone()),
        KeystoreConfig::InMemory => (config.data_path.join("keystore"), None),
    };
    // reason: the SDK's keystore opening would report the existing file without naming the path's role.
    if path.exists() && !path.is_dir() {
        // plainstyle-allow(io-error-constructor): an enum still needs InvalidData for inputs.
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "keystore path must be a directory",
        ));
    }
    Ok((path, password))
}

/// Inserts under BABE every Aura key BABE does not hold, with the Aura key's phrase.
fn copy_aura(container: &KeystoreContainer) -> Result<(), io::Error> {
    let keys = container.local_keystore();
    let babe: BTreeSet<_> =
        // plainstyle-allow(io-error-constructor): an enum would only rewrap the BABE read error.
        keys.raw_public_keys(key_types::BABE).map_err(io::Error::other)?.into_iter().collect();
    // plainstyle-allow(io-error-constructor): an enum would only rewrap the Aura read error.
    for public in keys.raw_public_keys(key_types::AURA).map_err(io::Error::other)? {
        if babe.contains(&public) {
            continue;
        }
        let Some(phrase) =
            // plainstyle-allow(io-error-constructor): an enum would only rewrap the phrase error.
            keys.key_phrase_by_type(&public, key_types::AURA).map_err(io::Error::other)?
        else {
            // plainstyle-allow(io-error-constructor): a new variant still needs this I/O error.
            return Err(io::Error::other("Aura key phrase is absent"));
        };
        keys.insert(key_types::BABE, &phrase, &public)
            // plainstyle-allow(io-error-constructor): a new variant still needs this I/O error.
            .map_err(|()| io::Error::other("the keystore refused a BABE key"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
