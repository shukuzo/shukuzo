//! Subtensor's `node/src/pq_author_rpc.rs` and `node/src/pq_keystore.rs` at c105acbefb (Apache-2.0).

use jsonrpsee::types::{ErrorObjectOwned, Params};
use jsonrpsee::{Extensions, RpcModule};
use serde::Deserialize;
use sp_core::Bytes;
use sp_core::crypto::{AccountId32, ExposeSecret as _, SecretString, Ss58Codec as _};

use crate::boundary::wire::{PqGenerateKeysRequest, WireError};
use crate::boundary::{BoundaryClient, BoundaryError};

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
    boundary: BoundaryClient,
) -> Result<(), sc_service::Error> {
    let _ = module
        .register_blocking_method("author_generatePqConsensusKeys", move |params, _, extensions| {
            generate(&boundary, &params, &extensions).map_err(|error| *error)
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
    boundary: &BoundaryClient,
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
    let name = args.scheme.as_deref().unwrap_or("ml-dsa-44");
    let Some(&(scheme, _)) =
        crate::service::keystore::SCHEMES.iter().find(|(_, label)| *label == name)
    else {
        return Err(Box::new(error("unsupported PQ consensus scheme")));
    };
    let account = payout(&args.account)?;
    if let Some(secret) = &args.suri {
        #[expect(
            clippy::disallowed_methods,
            reason = "Subtensor rejects all Unicode whitespace in a blank secret URI"
        )]
        if secret.expose_secret().trim().is_empty() {
            return Err(Box::new(error(
                "secret URI cannot be empty; omit suri to generate random keys",
            )));
        }
    }
    let request = PqGenerateKeysRequest {
        suri: args.suri.as_ref().map(|secret| String::from(secret.expose_secret().as_str())),
        scheme,
        account: <[u8; crate::boundary::wire::ACCOUNT_BYTES]>::from(account),
    };
    let encoded = boundary.call(request).map_err(|failure| match failure {
        BoundaryError::Remote(WireError::UnsafeDenied) => {
            Box::new(ErrorObjectOwned::from(sc_rpc_api::UnsafeRpcError))
        }
        BoundaryError::Frame(_)
        | BoundaryError::ReadOnly
        | BoundaryError::Remote(_)
        | BoundaryError::Unsupported => Box::new(error(failure)),
    })?;
    Ok(Bytes(encoded))
}
