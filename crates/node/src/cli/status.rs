//! One request for the running node's published status.

use core::{error, fmt};

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full, Limited};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use jsonrpsee::core::ClientError;
use jsonrpsee::types::{Id, ResponsePayload};

use crate::informant::rpc::Response;

/// The largest JSON-RPC status response body the CLI client accepts.
pub(crate) const REPLY_BYTES: usize = 64 * 1024;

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

/// One request for the running node's status.
#[derive(Debug)]
pub struct Status {
    /// The JSON-RPC URI of the running node, or of the proxy that adds TLS to it.
    pub uri: url::Url,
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
        let request = hyper::Request::post(&self.uri[..url::Position::AfterQuery])
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::CONNECTION, "close")
            .body(Full::new(Bytes::from_static(
                br#"{"jsonrpc":"2.0","id":1,"method":"shukuzo_status","params":[]}"#,
            )))
            .map_err(|error| Box::new(transport(error)))?;
        let client = Client::builder(TokioExecutor::new());
        let response = if self.uri.scheme() == "https" {
            let connector = HttpsConnectorBuilder::new()
                .with_native_roots()
                .map_err(|error| Box::new(transport(error)))?;
            client.build(connector.https_only().enable_http1().build()).request(request)
        } else {
            client.build_http().request(request)
        };
        let read = async {
            let response = response.await.map_err(|error| Box::new(transport(error)))?;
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
