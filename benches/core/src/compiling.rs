//! Compiling a record of integers to decode the selected members or to report where they lie.

use scale_info::TypeDefPrimitive;
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::{Report, Site};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::declaration::Tree;

use crate::columns;
use crate::support::schema;

const CALLS: u32 = 64;

type Reported = fn(&Tree) -> bool;

pub(crate) fn run() {
    for width in [1, 16, 256] {
        let (registry, id) = columns::integers(width);
        let declared = schema::from_registry(registry, id);
        for (selection, paths) in [
            ("everything", vec![Vec::new()]),
            ("nothing", Vec::new()),
            ("the first", vec![vec![0]]),
            ("the last", vec![vec![width - 1]]),
            ("every other", (0..width).step_by(2).map(|index| vec![index]).collect()),
        ] {
            let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
            let compile = || declared.selected(&paths);
            assert_eq!(
                compile().field(),
                &shukuzo_core::decode::select(&declared.field, &paths).unwrap()
            );
            shukuzo_test_utils::bench::bench(
                &format!("compile decoding {selection} of {width} integer fields"),
                CALLS,
                compile,
            );
        }
        let reports: [(&str, Reported); 3] = [
            ("nothing", |_| false),
            ("the integers", |tree| matches!(tree, Tree::Primitive(TypeDefPrimitive::U32))),
            ("every type", |_| true),
        ];
        for (selection, reported) in reports {
            shukuzo_test_utils::bench::bench(
                &format!("compile reporting {selection} of {width} integer fields"),
                CALLS,
                || {
                    Program::reporting(
                        &declared.binding(),
                        &schema::scan_selection(),
                        Report::Members(&mut |site| {
                            Ok(match site {
                                Site::Local(site) => reported(site.tree).then_some(0),
                                Site::Stored(_) => None,
                            })
                        }),
                        &mut Charge::default(),
                    )
                    .unwrap()
                },
            );
        }
    }
}
