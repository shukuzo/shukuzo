//! Tagged consensus keys from Subtensor's `node/src/pq_keystore.rs` and
//! `node/src/pq_author_rpc.rs` at c105acbefb (Apache-2.0).

use std::collections::BTreeSet;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::HeaderBackend as _;
use sc_service::config::KeystoreConfig;
use sc_service::{ChainType, Configuration, KeystoreContainer};
use shukuzo_core::block::Block;
use sp_api::{ApiExt as _, ProvideRuntimeApi as _};
use sp_consensus_aura::PqConsensusApi as _;
use sp_consensus_grandpa::PqGrandpaConsensusApi as _;
use sp_core::crypto::{
    CryptoTypeId, ExposeSecret as _, KeyTypeId, SecretString, SecretUri, Zeroize as _, key_types,
};
use sp_core::{Pair as _, ecdsa, ed25519, sr25519};
use sp_keystore::{Error, Keystore};
use subtensor_pq_consensus::{
    ConsensusSchemeId, MlDsa44, MlDsa65, MlDsa87, PqAuthorityId, PqConsensusScheme as _,
    SlhDsaShake128s,
};

use crate::service::Client;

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

pub(crate) struct Keys(KeystoreContainer);

pub(crate) const ROSTER_VERSION: u32 = 3;
const ML_AURA: KeyTypeId = KeyTypeId(*b"mlsa");
const ML_GRANDPA: KeyTypeId = KeyTypeId(*b"mlsg");

pub(crate) const SCHEMES: [(ConsensusSchemeId, &str); 4] = [
    (ConsensusSchemeId::MlDsa44, MlDsa44::NAME),
    (ConsensusSchemeId::MlDsa65, MlDsa65::NAME),
    (ConsensusSchemeId::MlDsa87, MlDsa87::NAME),
    (ConsensusSchemeId::SlhDsaShake128s, SlhDsaShake128s::NAME),
];

#[derive(Clone, Copy)]
pub(crate) enum Role {
    Aura,
    Grandpa,
}

impl Role {
    fn storage(self) -> KeyTypeId {
        match self {
            Self::Aura => ML_AURA,
            Self::Grandpa => ML_GRANDPA,
        }
    }

    fn suri(self, base: &str, label: &str) -> SecretString {
        let role = match self {
            Self::Aura => "aura",
            Self::Grandpa => "grandpa",
        };
        SecretString::new(match base.split_once("///") {
            Some((path, password)) => format!("{path}//{label}//{role}///{password}"),
            None => format!("{base}//{label}//{role}"),
        })
    }
}

#[clippy::has_significant_drop]
struct Secret(Vec<u8>);

impl Drop for Secret {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

fn invalid(message: &str) -> Error {
    Error::ValidationError(String::from(message))
}

fn secret(scheme: ConsensusSchemeId, suri: &str, password: Option<&str>) -> Result<Secret, Error> {
    #[expect(
        clippy::disallowed_methods,
        reason = "Subtensor rejects all Unicode whitespace in a blank secret URI"
    )]
    if suri.trim().is_empty() {
        return Err(invalid("secret URI cannot be empty; omit seed to generate random keys"));
    }
    let (pair, mut seed) = sr25519::Pair::from_string_with_seed(suri, password)
        .map_err(|_error| invalid("invalid PQ secret URI"))?;
    let mini = match seed.as_mut() {
        Some(seed) => seed,
        None => {
            // Soft derivation randomizes the nonce half of the expanded secret on every read.
            let raw = Secret(pair.to_raw_vec());
            let Some(scalar) = raw.0.get(..32) else {
                return Err(invalid("invalid expanded PQ secret"));
            };
            let mut input = Secret(Vec::from(b"bittensor/pq-consensus/soft-secret/v1"));
            input.0.extend_from_slice(scalar);
            seed.insert(sp_core::hashing::blake2_256(&input.0))
        }
    };
    let bytes = if scheme == ConsensusSchemeId::SlhDsaShake128s {
        let mut derived = subtensor_pq_consensus::derive_seed(mini);
        let bytes = Secret(Vec::from(derived.as_slice()));
        derived.zeroize();
        bytes
    } else {
        Secret(Vec::from(mini.as_slice()))
    };
    mini.zeroize();
    Ok(bytes)
}

fn public_key(scheme: ConsensusSchemeId, seed: &[u8]) -> Result<PqAuthorityId, Error> {
    let Some(public) = scheme.public_from_seed(seed) else {
        return Err(invalid("invalid PQ secret"));
    };
    let Some(id) = PqAuthorityId::new(scheme, public) else {
        return Err(invalid("PQ public key length mismatch"));
    };
    Ok(id)
}

impl Keys {
    pub(crate) fn generate(
        &self,
        role: Role,
        algorithm: &(ConsensusSchemeId, &str),
        base: Option<&str>,
    ) -> Result<PqAuthorityId, Error> {
        let (scheme, label) = *algorithm;
        let local = self.0.local_keystore();
        let suri = match base {
            Some(base) => role.suri(base, label),
            None => {
                let password = local.password();
                let (_, phrase, mut seed) = sr25519::Pair::generate_with_phrase(
                    password.as_ref().map(|value| value.expose_secret().as_str()),
                );
                seed.zeroize();
                SecretString::new(phrase)
            }
        };
        let public = self.import(scheme, suri.expose_secret())?;
        local.insert_anonymous(role.storage(), suri.expose_secret(), &public.encode())?;
        Ok(public)
    }

    pub(crate) fn proof(
        &self,
        role: Role,
        public: &PqAuthorityId,
        account: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        let message = subtensor_pq_consensus::pop_message(account, public.raw_public_bytes());
        self.sign(role, public, &message, subtensor_pq_consensus::POP_ACCOUNT_CONTEXT)
    }

    fn import(&self, scheme: ConsensusSchemeId, suri: &str) -> Result<PqAuthorityId, Error> {
        let password = self.0.local_keystore().password();
        let parsed =
            suri.parse::<SecretUri>().map_err(|_error| invalid("invalid PQ secret URI"))?;
        let phrase = parsed.phrase.expose_secret();
        if phrase.starts_with("0x") || phrase.starts_with("0X") {
            if password.is_some() {
                return Err(invalid(
                    "raw hex seed URIs cannot be imported when a keystore password is configured; \
                    use a BIP-39 mnemonic phrase or omit the seed to generate password-protected keys",
                ));
            }
            if parsed.password.is_some() {
                return Err(invalid("raw hex seed URIs do not support ///password suffixes"));
            }
        }
        let seed =
            secret(scheme, suri, password.as_ref().map(|value| value.expose_secret().as_str()))?;
        public_key(scheme, &seed.0)
    }

    fn signing_key(
        &self,
        storage: KeyTypeId,
        authority: &PqAuthorityId,
    ) -> Result<Option<Secret>, Error> {
        let Some(scheme) = authority.scheme() else { return Ok(None) };
        let local = self.0.local_keystore();
        let Some(phrase) =
            local.key_phrase_by_type(&authority.encode(), storage)?.map(SecretString::new)
        else {
            return Ok(None);
        };
        let password = local.password();
        let seed = secret(
            scheme,
            phrase.expose_secret(),
            password.as_ref().map(|value| value.expose_secret().as_str()),
        )?;
        if scheme.public_from_seed(&seed.0).as_deref() != Some(authority.raw_public_bytes()) {
            return Err(invalid("stored PQ secret does not match public key"));
        }
        Ok(Some(seed))
    }

    fn sign(
        &self,
        role: Role,
        authority: &PqAuthorityId,
        message: &[u8],
        context: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        let Some(scheme) = authority.scheme() else { return Ok(None) };
        let Some(seed) = self.signing_key(role.storage(), authority)? else { return Ok(None) };
        Ok(scheme.sign(&seed.0, message, context, None))
    }

    fn provision(&self, name: &str, role: Role, roster: &[PqAuthorityId]) -> Result<(), Error> {
        for (scheme, label) in SCHEMES {
            if !roster.iter().any(|key| key.scheme() == Some(scheme)) {
                continue;
            }
            // Genesis uses the development phrase without a password. Persist the raw seed so
            // a configured keystore password cannot change the key when the node restarts.
            let suri = role.suri(&format!("//{name}"), label);
            let (_, mut seed) = sr25519::Pair::from_string_with_seed(suri.expose_secret(), None)
                .map_err(|_error| invalid("invalid development key seed"))?;
            let Some(mini) = seed.as_mut() else {
                return Err(invalid("missing development mini-secret"));
            };
            let raw =
                SecretString::new(format!("0x{}", sp_core::hexdisplay::HexDisplay::from(mini)));
            mini.zeroize();
            let derived = secret(scheme, raw.expose_secret(), None)?;
            let public = public_key(scheme, &derived.0)?;
            if roster.contains(&public) && self.signing_key(role.storage(), &public)?.is_none() {
                self.0.local_keystore().insert_anonymous(
                    role.storage(),
                    raw.expose_secret(),
                    &public.encode(),
                )?;
            }
        }
        Ok(())
    }

    fn has(&self, key: &(Vec<u8>, KeyTypeId)) -> bool {
        let (public, kind) = key;
        let storage = match *kind {
            key_types::AURA | ML_AURA => ML_AURA,
            key_types::GRANDPA | ML_GRANDPA => ML_GRANDPA,
            _ => return self.0.local_keystore().has_keys(core::slice::from_ref(key)),
        };
        let authority = match PqAuthorityId::from_raw_vec(public) {
            Some(PqAuthorityId::Legacy(bytes)) => {
                return *kind != storage
                    && self.0.local_keystore().has_keys(&[(Vec::from(bytes), *kind)]);
            }
            Some(authority) => authority,
            None => {
                if public.len() == size_of::<sr25519::Public>()
                    && *kind != storage
                    && self.0.local_keystore().has_keys(core::slice::from_ref(key))
                {
                    return true;
                }
                let Some((scheme, _)) =
                    SCHEMES.into_iter().find(|(scheme, _)| scheme.public_len() == public.len())
                else {
                    return false;
                };
                PqAuthorityId::Pq { scheme, public: public.clone() }
            }
        };
        self.signing_key(storage, &authority).is_ok_and(|seed| seed.is_some())
    }
}

impl Keystore for Keys {
    fn sign_with(
        &self,
        id: KeyTypeId,
        crypto_id: CryptoTypeId,
        public: &[u8],
        msg: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        if crypto_id != subtensor_pq_consensus::PQ_CRYPTO_ID {
            return (*self.0.local_keystore()).sign_with(id, crypto_id, public, msg);
        }
        let Some(authority @ PqAuthorityId::Pq { scheme: _, public: _ }) =
            PqAuthorityId::from_raw_vec(public)
        else {
            return Err(invalid("invalid scheme-tagged PQ public key"));
        };
        match id {
            key_types::AURA => {
                self.sign(Role::Aura, &authority, msg, subtensor_pq_consensus::AURA_CONTEXT)
            }
            key_types::GRANDPA => {
                self.sign(Role::Grandpa, &authority, msg, subtensor_pq_consensus::GRANDPA_CONTEXT)
            }
            _ => Ok(None),
        }
    }

    fn keys(&self, key_type: KeyTypeId) -> Result<Vec<Vec<u8>>, Error> {
        let local = self.0.local_keystore();
        let mut keys = local.keys(key_type)?;
        let storage = match key_type {
            key_types::AURA => Some(ML_AURA),
            key_types::GRANDPA => Some(ML_GRANDPA),
            _ => None,
        };
        if let Some(storage) = storage {
            for bytes in local.keys(storage)? {
                if let Some(PqAuthorityId::Pq { scheme: _, public }) =
                    PqAuthorityId::from_raw_vec(&bytes)
                {
                    keys.push(public);
                }
            }
        }
        keys.sort_unstable();
        keys.dedup();
        Ok(keys)
    }

    fn has_keys(&self, public_keys: &[(Vec<u8>, KeyTypeId)]) -> bool {
        !public_keys.is_empty() && public_keys.iter().all(|key| self.has(key))
    }

    // plainstyle-allow(erased-error): the SDK Keystore trait requires a unit error.
    fn insert(&self, key_type: KeyTypeId, suri: &str, public: &[u8]) -> Result<(), ()> {
        if matches!(key_type, ML_AURA | ML_GRANDPA) {
            let authority = PqAuthorityId::from_raw_vec(public).ok_or(())?;
            let scheme = authority.scheme().ok_or(())?;
            if self.import(scheme, suri).map_err(|_error| ())? != authority {
                return Err(());
            }
        }
        self.0.local_keystore().insert(key_type, suri, public)
    }

    fn sr25519_public_keys(&self, key_type: KeyTypeId) -> Vec<sr25519::Public> {
        self.0.local_keystore().sr25519_public_keys(key_type)
    }
    fn sr25519_generate_new(
        &self,
        key_type: KeyTypeId,
        seed: Option<&str>,
    ) -> Result<sr25519::Public, Error> {
        self.0.local_keystore().sr25519_generate_new(key_type, seed)
    }
    fn sr25519_sign(
        &self,
        key_type: KeyTypeId,
        public: &sr25519::Public,
        msg: &[u8],
    ) -> Result<Option<sr25519::Signature>, Error> {
        self.0.local_keystore().sr25519_sign(key_type, public, msg)
    }
    fn sr25519_vrf_sign(
        &self,
        key_type: KeyTypeId,
        public: &sr25519::Public,
        data: &sr25519::vrf::VrfSignData,
    ) -> Result<Option<sr25519::vrf::VrfSignature>, Error> {
        self.0.local_keystore().sr25519_vrf_sign(key_type, public, data)
    }
    fn sr25519_vrf_pre_output(
        &self,
        key_type: KeyTypeId,
        public: &sr25519::Public,
        input: &sr25519::vrf::VrfInput,
    ) -> Result<Option<sr25519::vrf::VrfPreOutput>, Error> {
        self.0.local_keystore().sr25519_vrf_pre_output(key_type, public, input)
    }
    fn ed25519_public_keys(&self, key_type: KeyTypeId) -> Vec<ed25519::Public> {
        self.0.local_keystore().ed25519_public_keys(key_type)
    }
    fn ed25519_generate_new(
        &self,
        key_type: KeyTypeId,
        seed: Option<&str>,
    ) -> Result<ed25519::Public, Error> {
        self.0.local_keystore().ed25519_generate_new(key_type, seed)
    }
    fn ed25519_sign(
        &self,
        key_type: KeyTypeId,
        public: &ed25519::Public,
        msg: &[u8],
    ) -> Result<Option<ed25519::Signature>, Error> {
        self.0.local_keystore().ed25519_sign(key_type, public, msg)
    }
    fn ecdsa_public_keys(&self, key_type: KeyTypeId) -> Vec<ecdsa::Public> {
        self.0.local_keystore().ecdsa_public_keys(key_type)
    }
    fn ecdsa_generate_new(
        &self,
        key_type: KeyTypeId,
        seed: Option<&str>,
    ) -> Result<ecdsa::Public, Error> {
        self.0.local_keystore().ecdsa_generate_new(key_type, seed)
    }
    fn ecdsa_sign(
        &self,
        key_type: KeyTypeId,
        public: &ecdsa::Public,
        msg: &[u8],
    ) -> Result<Option<ecdsa::Signature>, Error> {
        self.0.local_keystore().ecdsa_sign(key_type, public, msg)
    }
    fn ecdsa_sign_prehashed(
        &self,
        key_type: KeyTypeId,
        public: &ecdsa::Public,
        // plainstyle-allow(magic-number): the SDK Keystore trait fixes the digest width.
        msg: &[u8; 32],
    ) -> Result<Option<ecdsa::Signature>, Error> {
        self.0.local_keystore().ecdsa_sign_prehashed(key_type, public, msg)
    }
}

fn api_error(error: sp_api::ApiError) -> sc_service::Error {
    sc_service::Error::Application(Box::new(error))
}

/// Session keys come from the runtime. Only named local authorities install additional PQ keys.
#[expect(clippy::result_large_err, reason = "the service propagates the SDK error to new_full")]
pub(crate) fn authorities(
    config: &Configuration,
    client: &Arc<Client>,
    container: KeystoreContainer,
) -> Result<Arc<Keys>, sc_service::Error> {
    let keys = Arc::new(Keys(container));
    if let Some(seed) = &config.dev_key_seed {
        sp_session::generate_initial_session_keys(
            Arc::clone(client),
            client.info().best_hash,
            vec![seed.clone()],
            Arc::<Keys>::clone(&keys),
        )
        .map_err(api_error)?;
    }
    if !config.role.is_authority() || config.chain_spec.chain_type() != ChainType::Local {
        return Ok(keys);
    }
    let name = match &config.dev_key_seed {
        Some(seed) => seed.strip_prefix("//"),
        None => Some(config.network.node_name.as_str()),
    };
    let Some(name @ ("One" | "Two" | "Three" | "Four")) = name else { return Ok(keys) };
    let at = client.info().best_hash;
    let api = client.runtime_api();
    if api
        .has_api_with::<dyn sp_consensus_aura::PqConsensusApi<Block>, _>(at, |version| {
            version >= ROSTER_VERSION
        })
        .map_err(api_error)?
    {
        let encoded = api.aura_authorities(at).map_err(api_error)?;
        let authors: Result<Vec<_>, _> =
            encoded.iter().map(|bytes| PqAuthorityId::decode_all(&mut bytes.as_slice())).collect();
        let authors = authors
            .map_err(|error| sc_service::Error::Other(format!("Invalid Aura roster: {error}")))?;
        keys.provision(name, Role::Aura, &authors).map_err(|error| {
            sc_service::Error::Other(format!("Provision local Aura key: {error}"))
        })?;
    }
    if api
        .has_api_with::<dyn sp_consensus_grandpa::PqGrandpaConsensusApi<Block>, _>(at, |version| {
            version >= ROSTER_VERSION
        })
        .map_err(api_error)?
    {
        let voters = api.pq_grandpa_authorities(at).map_err(api_error)?;
        let roster: Vec<_> = voters.into_iter().map(|(id, _)| id).collect();
        keys.provision(name, Role::Grandpa, &roster).map_err(|error| {
            sc_service::Error::Other(format!("Provision local GRANDPA key: {error}"))
        })?;
    }
    Ok(keys)
}

#[cfg(test)]
mod tests;
