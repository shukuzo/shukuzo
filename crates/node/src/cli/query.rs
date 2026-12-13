use std::path::PathBuf;

use crate::cli::Format;

/// SQL against the running node; without SQL, a prompt.
#[derive(Debug)]
pub struct Query {
    /// The running node's Flight SQL URI.
    pub uri: url::Url,
    /// The statement, such as "SELECT number, hash FROM blocks LIMIT 10"; absent, the prompt.
    pub sql: Option<String>,
    /// A table on standard output, or the rows as JSON, CSV or Parquet.
    pub format: Format,
    /// The file the rows are written to; standard output otherwise.
    pub output: Option<PathBuf>,
}

/// The local node's Flight SQL URI, at its default port.
pub fn default_uri() -> url::Url {
    url::Url::parse(&format!("http://127.0.0.1:{}", crate::cli::FLIGHT_PORT))
        .expect("the default Flight SQL URI parses")
}
