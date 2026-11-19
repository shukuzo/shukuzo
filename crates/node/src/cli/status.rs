//! One request for the running node's published status.

use crate::informant::rpc::{REPLY_BYTES, Response};
use bytes::Bytes;
use clap::Args;
use clap::builder::TypedValueParser;
use core::{error, fmt};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use jsonrpsee::core::ClientError;
use jsonrpsee::types::{Id, ResponsePayload};
use sc_cli::{CliConfiguration, SharedParams};

/// The running node's status was not read.
#[derive(Debug)]
pub struct StatusError {
    /// The node's URI.
    uri: Box<str>,
    /// Why its request failed.
    source: Box<ClientError>,
}

impl fmt::Display for StatusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "query shukuzo_status at {}", self.uri)
    }
}

impl error::Error for StatusError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        Some(&*self.source)
    }
}

#[derive(Debug, Args)]
#[command(mut_args(hide_local_sources))]
pub struct Status {
    #[command(flatten)]
    shared_params: SharedParams,
    /// The running node's HTTP JSON-RPC URI.
    #[arg(long, value_name = "URI", default_value = "http://127.0.0.1:9944", value_parser = Uri)]
    uri: url::Url,
    #[arg(id = "prometheus_uri", long = "prometheus-uri", hide = true)]
    _prometheus_uri: Option<String>,
}

fn hide_local_sources(arg: clap::Arg) -> clap::Arg {
    if matches!(arg.get_id().as_str(), "chain" | "base_path") { arg.hide(true) } else { arg }
}

impl CliConfiguration for Status {
    fn shared_params(&self) -> &SharedParams {
        &self.shared_params
    }
}

#[derive(Clone)]
struct Uri;

impl TypedValueParser for Uri {
    type Value = url::Url;

    fn parse_ref(
        &self,
        _: &clap::Command,
        _: Option<&clap::Arg>,
        value: &std::ffi::OsStr,
    ) -> Result<url::Url, clap::Error> {
        let Some(text) = value.to_str() else {
            return Err(refused(String::from("status --uri requires a UTF-8 HTTP URI")));
        };
        let uri =
            url::Url::parse(text).map_err(|error| refused(format!("status --uri: {error}")))?;
        if uri.scheme() != "http" || !uri.username().is_empty() || uri.password().is_some() {
            return Err(refused(String::from(
                "status --uri requires an HTTP JSON-RPC URI without user information",
            )));
        }
        Ok(uri)
    }
}

fn refused(cause: String) -> clap::Error {
    clap::Error::raw(clap::error::ErrorKind::ValueValidation, cause)
}

impl Status {
    /// Reads the node once, independently of its storage path and metrics endpoint.
    pub async fn run(&self) -> Result<String, StatusError> {
        let status = self
            .request()
            .await
            .map_err(|source| StatusError { uri: Box::from(self.uri.as_str()), source })?;
        Ok(status.render(&self.uri))
    }

    async fn request(&self) -> Result<Response, Box<ClientError>> {
        // reason: the pinned jsonrpsee client accepts a successful reply without `jsonrpc`.
        let client = Client::builder(TokioExecutor::new()).build_http();
        let request = hyper::Request::post(&self.uri[..url::Position::AfterQuery])
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::CONNECTION, "close")
            .body(Full::new(Bytes::from_static(
                br#"{"jsonrpc":"2.0","id":1,"method":"shukuzo_status","params":[]}"#,
            )))
            .map_err(|error| Box::new(transport(error)))?;
        let read = async {
            let response =
                client.request(request).await.map_err(|error| Box::new(transport(error)))?;
            let status = response.status();
            if !status.is_success() {
                return Err(Box::new(ClientError::Custom(format!(
                    "server returned HTTP {status}"
                ))));
            }
            let body = Limited::new(response.into_body(), REPLY_BYTES);
            Ok(body.collect().await.map_err(|error| Box::new(transport(error)))?.to_bytes())
        };
        let body = tokio::time::timeout(crate::sockets::FIRST_REQUEST, read)
            .await
            .map_err(|error| Box::new(transport(error)))??;
        let reply: jsonrpsee::types::Response<'_, Response> = serde_json::from_slice(&body)
            .map_err(|source| Box::new(ClientError::ParseError(source)))?;
        if reply.jsonrpc.is_none() || reply.id != Id::Number(1) {
            return Err(Box::new(ClientError::Custom(String::from(
                "expected JSON-RPC 2.0 and the request ID",
            ))));
        }
        match reply.payload {
            ResponsePayload::Success(status) => Ok(status.into_owned()),
            ResponsePayload::Error(error) => Err(Box::new(ClientError::Call(error.into_owned()))),
        }
    }
}

fn transport<E>(source: E) -> ClientError
where
    Box<dyn error::Error + Send + Sync>: From<E>,
{
    ClientError::Transport(Box::from(source))
}
