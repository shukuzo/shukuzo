//! Parquet construction, one batch write and closing, beside Arrow's writer on identical
//! batches and sinks. Each write starts with an empty writer; each close starts with one batch
//! already written. Batches and the seventeen writers each operation consumes are prepared
//! outside its count. Row count and text width vary independently; storage place is immaterial.
use std::io::Write;

use arrow::datatypes::SchemaRef;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use shukuzo_sql::export::Format;

use crate::output;

fn native<W: Write + Send>(sink: W, schema: SchemaRef) -> ArrowWriter<W> {
    ArrowWriter::try_new(
        sink,
        schema,
        Some(
            WriterProperties::builder()
                .set_max_row_group_bytes(Some(128 << 20))
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
                .build(),
        ),
    )
    .unwrap()
}

pub(crate) fn run() {
    output::run(
        Format::Parquet,
        [
            "create a Parquet export",
            "construct an Arrow Parquet writer",
            "write {size} to Parquet",
            "append {size} with Arrow",
            "close Parquet after {size}",
            "finish Arrow after {size}",
        ],
        |schema| native(std::io::sink(), schema.clone()),
        |batch, sink| output::finish(native(sink, batch.schema()), batch),
    );
}
