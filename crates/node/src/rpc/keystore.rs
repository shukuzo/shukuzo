pub(crate) mod babe;

use sc_service::config::KeystoreConfig;
use sc_service::{Configuration, KeystoreContainer};
use sp_core::crypto::{SecretString, key_types};
use sp_keystore::Keystore as _;
use std::collections::BTreeSet;
use std::io;
use std::path::PathBuf;

/// The SDK's keystore at the configured path, or at the data directory's `keystore` where the
/// configuration keeps keys in memory, with every Aura key that BABE lacks copied to BABE, as
/// Subtensor's move from Aura to BABE signs with the same keys. A directory holding a `HEAD`
/// file has the earlier generational layout, whose keys the SDK's flat layout cannot see, and is
/// refused.
pub(crate) fn prepare(config: &Configuration) -> Result<KeystoreContainer, io::Error> {
    let (path, password) = location(config)?;
    let container = KeystoreContainer::new(&KeystoreConfig::Path { path, password })
        .map_err(io::Error::other)?;
    copy_aura(&container)?;
    Ok(container)
}

/// The keystore path of `config` and its password, refused where the path names a file or a
/// directory of the earlier generational layout.
pub(crate) fn location(
    config: &Configuration,
) -> Result<(PathBuf, Option<SecretString>), io::Error> {
    let (path, password) = match &config.keystore {
        KeystoreConfig::Path { path, password } => (path.clone(), password.clone()),
        KeystoreConfig::InMemory => (config.data_path.join("keystore"), None),
    };
    // reason: the SDK's keystore opening would report the existing file without naming the path's role.
    if path.exists() && !path.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "keystore path must be a directory",
        ));
    }
    if path.join("HEAD").exists() {
        return Err(io::Error::other(format!(
            "keystore {} has the generational layout of a development release; move its keys into the SDK's flat layout or remove the directory",
            path.display()
        )));
    }
    Ok((path, password))
}

/// Inserts under BABE every Aura key BABE does not hold, with the Aura key's phrase.
fn copy_aura(container: &KeystoreContainer) -> Result<(), io::Error> {
    let keys = container.local_keystore();
    let babe: BTreeSet<_> =
        keys.raw_public_keys(key_types::BABE).map_err(io::Error::other)?.into_iter().collect();
    for public in keys.raw_public_keys(key_types::AURA).map_err(io::Error::other)? {
        if babe.contains(&public) {
            continue;
        }
        let Some(phrase) =
            keys.key_phrase_by_type(&public, key_types::AURA).map_err(io::Error::other)?
        else {
            return Err(io::Error::other("Aura key phrase is absent"));
        };
        keys.insert(key_types::BABE, &phrase, &public)
            .map_err(|()| io::Error::other("the keystore refused a BABE key"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
