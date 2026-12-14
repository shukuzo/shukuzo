//! CSV construction including its header, one batch write and closing, beside Arrow's writer
//! on identical batches and sinks. The five shared batches vary row count and text width
//! independently. Each isolated write or close prepares seventeen writers outside its count;
//! a close also prepares their first batch. Storage place is immaterial.
use std::io::Write;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use shukuzo_sql::export::Format;

use crate::output;

fn native<W: Write>(sink: W, schema: SchemaRef) -> arrow_csv::Writer<W> {
    let mut writer = arrow_csv::WriterBuilder::new()
        .with_quote_style(arrow_csv::QuoteStyle::NonNumeric)
        .build(sink);
    writer.write(&RecordBatch::new_empty(schema)).unwrap();
    writer
}

pub(crate) fn run() {
    output::run(
        Format::Csv,
        [
            "create a CSV export with its header",
            "construct an Arrow CSV writer with its header",
            "write {size} to CSV",
            "append {size} as CSV with Arrow",
            "close CSV after {size}",
            "finish Arrow CSV after {size}",
        ],
        |schema| native(std::io::sink(), schema.clone()),
        |batch, sink| output::finish(native(sink, batch.schema()), batch),
    );
}
