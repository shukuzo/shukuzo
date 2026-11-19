use crate::cli::{Connection, Format, output};
use std::path::PathBuf;

#[derive(Debug, clap::Args)]
pub struct Query {
    #[command(flatten)]
    pub connection: Connection,
    /// The SQL statement, such as "SELECT number, hash FROM blocks LIMIT 10" (required).
    pub sql: String,
    /// A table on standard output, or the rows as JSON, CSV or Parquet.
    #[arg(long, value_enum, default_value = "table")]
    pub format: Format,
    /// The file the rows are written to (required for Parquet); standard output otherwise.
    #[arg(long, value_name = "PATH", required_if_eq("format", "parquet"))]
    pub output: Option<PathBuf>,
}

impl Query {
    pub async fn write(
        &self,
        batches: Box<dyn arrow::array::RecordBatchReader + Send>,
        stdout: Box<dyn std::io::Write + Send>,
    ) -> Result<(arrow::datatypes::SchemaRef, usize), output::OutputError> {
        match &self.output {
            Some(path) => output::write(path.clone(), self.format, batches).await,
            None => output::render(stdout, self.format, batches).await,
        }
    }
}
