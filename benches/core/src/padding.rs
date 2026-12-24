//! Null rows appended to columns that hold nothing else, beside arrow's own null arrays.

use scale_info::TypeInfo;
use shukuzo_core::memory::Charge;

use crate::support::schema;
use crate::{columns, payload_cases};

pub(crate) fn run() {
    measure::<u32>("u32");
    measure::<Vec<u8>>("byte string");
    measure::<String>("text");
    measure::<Vec<u32>>("u32 list");
    measure::<(u32, Vec<u8>)>("struct");
    measure::<[u32; 4]>("fixed u32 array");
}

fn measure<T: TypeInfo + 'static>(shape: &str) {
    let declared = schema::schema::<T>();
    let program = declared.program();
    for count in payload_cases::BATCHES {
        let ours = || {
            let mut charge = Charge::default();
            let mut decoder = program.decoder(count, &mut charge).unwrap();
            for _ in 0..count {
                decoder.append_null(&mut charge).unwrap();
            }
            columns::finish((decoder, charge))
        };
        let library = || arrow::array::new_null_array(declared.field.data_type(), count);
        assert_eq!(ours().value().as_ref(), library().as_ref());
        let name = format!("{count} null {shape} rows");
        let iterations = columns::iterations(count);
        shukuzo_test_utils::bench::bench(&format!("append {name}"), iterations, ours);
        shukuzo_test_utils::bench::bench(&format!("build {name} with arrow"), iterations, library);
    }
}
