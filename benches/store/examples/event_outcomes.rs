//! Checks event discovery on a read-only version-10 store before the upgrade.

use std::path::Path;
use std::process::ExitCode;

fn main() -> Result<ExitCode, shukuzo_store::StoreError> {
    #[expect(clippy::disallowed_methods, reason = "the argument names the store to compare")]
    let mut paths = std::env::args_os().skip(1);
    let Some(path) = paths.next().filter(|_| paths.next().is_none()) else {
        eprintln!("usage: event_outcomes STORE");
        return Ok(ExitCode::FAILURE);
    };
    let mut differing = 0;
    let compared = shukuzo_store::testing::compare_events(Path::new(&path), |report| {
        differing += 1;
        println!("{report}");
    })?;
    println!("rows compared {compared}, rows differing {differing}");
    Ok(if differing == 0 { ExitCode::SUCCESS } else { ExitCode::FAILURE })
}
