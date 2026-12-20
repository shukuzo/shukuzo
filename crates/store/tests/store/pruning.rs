use core::num::NonZeroU32;

use shukuzo_store::pruning::Pruning;
use shukuzo_store::{ErrorKind, StoreError};

#[test]
fn pruning_is_a_store_fact() {
    let open = |path: &std::path::Path, pruning: Option<Pruning>| {
        crate::support::open(
            path,
            crate::support::chain::chain(&[shukuzo_test_support::spec::small_genesis()]),
            pruning,
            64 << 20,
        )
    };
    // reason: redb rewrites its own header on every writable open; store data is the table contents.
    let files = |path: &std::path::Path| {
        let mut files =
            std::fs::read_dir(path).unwrap().map(|entry| entry.unwrap().path()).collect::<Vec<_>>();
        files.sort();
        files
    };
    for blocks in [None, Some(NonZeroU32::new(100).unwrap())] {
        let directory = shukuzo_test_utils::directory::scratch();
        let pruning = Pruning { states: blocks, blocks };
        drop(open(directory.path(), Some(pruning.clone())).unwrap());
        let store = open(directory.path(), None).unwrap();
        assert_eq!(store.pruning(), &pruning);
        drop(store);
        drop(open(directory.path(), Some(pruning.clone())).unwrap());
        let before = files(directory.path());
        let other = Pruning {
            states: blocks.xor(NonZeroU32::new(100)),
            blocks: blocks.xor(NonZeroU32::new(100)),
        };
        let Err(error) = open(directory.path(), Some(other)) else {
            panic!("an archive and a window became each other")
        };
        assert!(
            matches!(&error, StoreError::PruningMismatch { stored } if *stored == blocks)
                && error.kind() == ErrorKind::Request,
            "{error}"
        );
        let message = if blocks.is_some() {
            "store keeps the states of the last 100 blocks; omit --state-pruning or give it a number of blocks"
        } else {
            "store keeps every state; omit --state-pruning or give --state-pruning archive-canonical"
        };
        assert_eq!(error.to_string(), message);
        assert_eq!(files(directory.path()), before);
        assert_eq!(open(directory.path(), None).unwrap().pruning(), &pruning);
        assert_eq!(open(directory.path(), Some(pruning.clone())).unwrap().pruning(), &pruning);
    }
}
