use crate::archive::Db;
use crate::archive::tests::{key, open, put};
use crate::import;
use crate::import::ImportError;
use crate::import::tests::{source, store};
use sc_consensus_grandpa::AuthoritySetHardFork;
use sp_core::ed25519;
use sp_storage::{StateVersion, Storage};

#[test]
fn fork_refuses_without_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, blocks, _, _) = source(directory.path(), &[StateVersion::V0]);
    {
        let db = open(directory.path());
        put(&db, "col0", b"final", &key(blocks[1].header()));
    }
    let chain = crate::tests::chain(&[AuthoritySetHardFork {
        set_id: 0,
        block: (blocks[1].hash(), 1),
        authorities: vec![(ed25519::Public::from_raw([1; 32]).into(), 1)],
        last_finalized: None,
    }]);
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    let destination = shukuzo_test_utils::directory::scratch();
    let store = store(destination.path(), chain);
    let (running, _stopped) = tokio::sync::oneshot::channel();
    assert!(matches!(
        import::import(&store, &source, Storage::default(), &running),
        Err(ImportError::UnfinalizedFork)
    ));
    assert_eq!(store.head(), None);
}
