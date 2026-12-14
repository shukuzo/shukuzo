//! JSON construction, one batch write and closing, beside Arrow's JSON array writer with
//! explicit nulls on identical batches and sinks. The five shared batches vary row count and
//! text width independently. Each isolated write or close prepares seventeen writers outside
//! its count; a close also prepares their first batch. Storage place is immaterial.
use std::io::Write;

use arrow_json::writer::JsonArray;
use shukuzo_sql::export::Format;

use crate::output;

fn native<W: Write>(sink: W) -> arrow_json::Writer<W, JsonArray> {
    arrow_json::WriterBuilder::new().with_explicit_nulls(true).build(sink)
}

pub(crate) fn run() {
    output::run(
        Format::Json,
        [
            "create a JSON export",
            "construct an Arrow JSON writer",
            "write {size} to JSON",
            "append {size} as JSON with Arrow",
            "close JSON after {size}",
            "finish Arrow JSON after {size}",
        ],
        |_| native(std::io::sink()),
        |batch, sink| output::finish(native(sink), batch),
    );
}
