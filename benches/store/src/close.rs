//! Closes one file range of a generated store: 32 blocks, each rewriting 64 of 4,096 keys,
//! written into the range's history files on the calling thread. Each call closes another store
//! built alike, whose range awaits closing.

use crate::{generated, persisted};

use shukuzo_test_utils::bench::bench;

const STORES: u32 = 10;

pub(crate) fn run() {
    // The warm-up call closes one store more.
    let stores: Vec<_> = (0..=STORES).map(|_| generated::store(63)).collect();
    let before = persisted::names(stores[1].0.path());
    let mut awaiting = stores.iter().map(|(_, store, _)| store);
    bench("close a file range", STORES, || awaiting.next().unwrap().close().unwrap().unwrap());
    let files = persisted::produced(stores[1].0.path(), &before);
    assert_ne!(files, []);
    for (name, bytes) in &files {
        println!("head output {} {} bytes", name.display(), bytes.len());
    }
    for (directory, _, _) in &stores {
        assert_eq!(persisted::produced(directory.path(), &before), files);
    }
}
