//! Preparing an extrinsic decoder for the selected fields, by number and versions of extensions.

use shukuzo_core::decode;

use crate::support::extrinsic::Body;
use crate::{columns, envelope};

const CALLS: u32 = 64;

pub(crate) fn run() {
    for count in [0, 1, 16, 64] {
        for versions in [1, 4] {
            let body = Body::try_new(&envelope::metadata(count, versions).1).unwrap();
            let mut selections = vec![
                ("everything", vec![Vec::new()]),
                ("the preamble", vec![vec![0]]),
                ("the address tag", vec![vec![1, 0]]),
                ("the signature", vec![vec![2]]),
                ("the call pallet", vec![vec![3, 0]]),
                ("the extensions", vec![vec![4]]),
            ];
            if count > 0 {
                let versions = usize::from(versions);
                selections.push(("the last version's first extension", vec![vec![4, versions, 0]]));
                selections.push((
                    "every other extension",
                    (1..=versions)
                        .flat_map(|version| {
                            (0..count).step_by(2).map(move |index| vec![4, version, index])
                        })
                        .collect(),
                ));
            }
            for (selection, paths) in selections {
                let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
                let field = decode::select(&body.field(), &paths).unwrap();
                shukuzo_test_utils::bench::bench(
                    &format!(
                        "select {selection} of an extrinsic with {count} extensions in {versions} versions"
                    ),
                    CALLS,
                    || body.compile_selected(columns::fields(&field).clone()),
                );
            }
        }
    }
}
