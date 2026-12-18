//! Subtensor's `node/src/pq_author_rpc.rs` and `node/src/pq_keystore.rs` at c105acbefb (Apache-2.0).

use std::sync::Arc;

use jsonrpsee::types::{ErrorObjectOwned, Params};
use jsonrpsee::{Extensions, RpcModule};
use parity_scale_codec::Encode as _;
use serde::Deserialize;
use sp_core::Bytes;
use sp_core::crypto::{AccountId32, ExposeSecret as _, SecretString, SecretUri, Ss58Codec as _};

use crate::service::keystore::{Keys, Role};

#[derive(Deserialize)]
struct Arguments {
    #[serde(default, deserialize_with = "secret_uri")]
    suri: Option<SecretString>,
    scheme: Option<String>,
    account: String,
}

#[expect(
    clippy::result_large_err,
    reason = "the SDK passes its service and JSON-RPC errors by value"
)]
pub(crate) fn register<Context: Send + Sync + 'static>(
    module: &mut RpcModule<Context>,
    keys: Arc<Keys>,
) -> Result<(), sc_service::Error> {
    let _ = module
        .register_blocking_method("author_generatePqConsensusKeys", move |params, _, extensions| {
            generate(&keys, &params, &extensions).map_err(|error| *error)
        })
        .map_err(crate::rpc::application)?;
    Ok(())
}

fn secret_uri<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<SecretString>, D::Error> {
    Ok(Option::<String>::deserialize(input)?.map(SecretString::new))
}

fn error<Message: core::fmt::Display>(message: Message) -> ErrorObjectOwned {
    ErrorObjectOwned::owned(-32000, format!("{message}"), None::<()>)
}

fn payout(account: &str) -> Result<AccountId32, Box<ErrorObjectOwned>> {
    #[expect(
        clippy::disallowed_methods,
        reason = "Subtensor trims Unicode whitespace around human-entered accounts"
    )]
    let account = account.trim();
    if account.is_empty() {
        return Err(Box::new(error("payout account is required")));
    }
    if let [b'0', b'x' | b'X', value @ ..] = account.as_bytes() {
        let bytes = hex::decode(value).map_err(|_error| error("invalid hex payout account"))?;
        let raw = <[u8; size_of::<AccountId32>()]>::try_from(bytes)
            .map_err(|_error| error("hex payout account must be 32 bytes"))?;
        return Ok(AccountId32::new(raw));
    }
    AccountId32::from_ss58check(account)
        .map_err(|_error| Box::new(error("invalid SS58 payout account")))
}

fn generate(
    keys: &Keys,
    params: &Params<'_>,
    extensions: &Extensions,
) -> Result<Bytes, Box<ErrorObjectOwned>> {
    let args = crate::rpc::parameters(params, |sequence| {
        Ok(Arguments {
            suri: sequence.optional_next()?.map(SecretString::new),
            scheme: sequence.optional_next()?,
            account: sequence.next()?,
        })
    })?;
    sc_rpc_api::check_if_safe(extensions).map_err(ErrorObjectOwned::from)?;
    let suri = args.suri.as_ref().map(|value| value.expose_secret().as_str());
    let name = args.scheme.as_deref().unwrap_or("ml-dsa-44");
    let Some(algorithm) =
        crate::service::keystore::SCHEMES.iter().find(|(_, label)| *label == name)
    else {
        return Err(Box::new(error("unsupported PQ consensus scheme")));
    };
    let account = payout(&args.account)?;
    if let Some(base) = suri {
        #[expect(
            clippy::disallowed_methods,
            reason = "Subtensor rejects all Unicode whitespace in a blank secret URI"
        )]
        if base.trim().is_empty() {
            return Err(Box::new(error(
                "secret URI cannot be empty; omit suri to generate random keys",
            )));
        }
        let parsed = base.parse::<SecretUri>().map_err(|_error| error("invalid secret URI"))?;
        if parsed.phrase.expose_secret().starts_with("0x") && parsed.password.is_some() {
            return Err(Box::new(error("raw hex seed URIs do not support ///password suffixes")));
        }
    }
    let aura = keys
        .generate(Role::Aura, algorithm, suri)
        .map_err(|source| error(format!("generate Aura key: {source}")))?;
    let grandpa = keys.generate(Role::Grandpa, algorithm, suri).map_err(error)?;
    if aura == grandpa {
        return Err(Box::new(error("derived Aura and GRANDPA keys must be distinct")));
    }
    let Some(aura_proof) = keys.proof(Role::Aura, &aura, account.as_ref()).map_err(error)? else {
        return Err(Box::new(error("generated Aura key is unavailable")));
    };
    let Some(grandpa_proof) =
        keys.proof(Role::Grandpa, &grandpa, account.as_ref()).map_err(error)?
    else {
        return Err(Box::new(error("generated GRANDPA key is unavailable")));
    };
    // plainstyle-allow(wide-tuple): Subtensor defines this SCALE tuple as the RPC result.
    Ok(Bytes((aura, grandpa, aura_proof, grandpa_proof).encode()))
}
