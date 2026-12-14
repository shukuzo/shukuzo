//! Null rows and finishing unwritten columns, beside direct Arrow null-array construction.
//! Finish-only calls receive decoders whose null rows were appended before measurement.

use scale_info::TypeInfo;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;

use crate::columns;

const ROWS: usize = 4096;

pub(crate) fn run() {
    measure::<u32>("u32");
    measure::<Vec<u8>>("byte string");
    measure::<String>("text");
    measure::<Vec<u32>>("u32 list");
    measure::<(u32, Vec<u8>)>("struct");
    measure::<[u32; 4]>("fixed u32 array");
}

fn measure<T: TypeInfo + 'static>(shape: &str) {
    let schema = columns::schema::<T>();
    let program = Program::try_new(&schema, 0).unwrap();
    let field = &schema.columns()[0].1;
    for count in [1, 16, 256] {
        let filled = || {
            let mut charge = Charge::default();
            let mut decoder = program.decoder(count, 0, &mut charge).unwrap();
            for _ in 0..count {
                decoder.append_null(&mut charge).unwrap();
            }
            (decoder, charge)
        };
        let finish = || columns::finish(filled());
        let arrow = || arrow::array::new_null_array(field.data_type(), count);
        let column = finish();
        assert_eq!(column.value().as_ref(), arrow().as_ref());
        assert_eq!(column.value().len(), count);
        assert_eq!(column.value().null_count(), count);
        let name = format!("{count} null {shape} rows");
        let iterations = (ROWS / count) as u32;
        shukuzo_test_utils::bench::bench(&format!("append and finish {name}"), iterations, finish);
        shukuzo_test_utils::bench::bench(
            &format!("append and finish {name} with arrow"),
            iterations,
            arrow,
        );
        let mut decoders: Vec<_> = (0..=iterations).map(|_| filled()).collect();
        shukuzo_test_utils::bench::bench(&format!("finish {name}"), iterations, || {
            columns::finish(decoders.pop().unwrap())
        });
        shukuzo_test_utils::bench::bench(&format!("finish {name} with arrow"), iterations, arrow);
    }
}
