use std::path::Path;

use redb::ReadableDatabase as _;
use sc_client_api::backend::NewBlockState;

use crate::store::backend::tests::{Signed, finalize, import};
use crate::store::{COMMITTED, FINALIZED, METADATA, RESUME, view};

/// A store of `chain` at `path` with three finalized blocks, closed.
fn written(chain: &mut Signed, path: &Path) {
    let store = chain.open(path, None);
    for index in 1..=3_u8 {
        let parent = chain.headers[chain.headers.len() - 1].clone();
        let (header, changes) = chain.child(&store, &parent, (b"a", vec![index; 8]), &[]);
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        chain.headers.push(header);
    }
}

/// A head as the chain database records it: its number and hash.
type Head = Option<(u32, [u8; 32])>;

/// The chain database's version and its two heads.
fn recorded(path: &Path) -> (Option<u32>, Head, Head) {
    let db = redb::Database::open(path.join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let version = read.open_table(METADATA).unwrap().get(0).unwrap().map(|row| row.value());
    let resume = read.open_table(RESUME).unwrap();
    let head = |key| resume.get(key).unwrap().map(|row| row.value());
    (version, head(COMMITTED), head(FINALIZED))
}

/// Rewrites the closed chain database at `path` as version 3 records the same store: one head.
fn downgrade(path: &Path) {
    let db = redb::Database::open(path.join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write.open_table(RESUME).unwrap().remove(FINALIZED).unwrap();
    let _ = write.open_table(METADATA).unwrap().insert(0, crate::format::STORE_UPGRADED).unwrap();
    write.commit().unwrap();
}

/// Leaves the chain database at `path` as a process killed during its upgrade leaves it: the
/// file as the open database and the upgrade's uncommitted transaction have written it.
fn killed(path: &Path) {
    let file = path.join("store.redb");
    let image = path.join("killed");
    {
        let db = redb::Builder::new().set_cache_size(1 << 16).open(&file).unwrap();
        let upgrade = crate::store::upgraded(&db).unwrap();
        let _ = std::fs::copy(&file, &image).unwrap();
        drop(upgrade);
    }
    std::fs::rename(&image, &file).unwrap();
}

/// A version 3 chain database opens as version 4, its finalized head the head it committed, with
/// one logged line; the upgrade is one transaction of the chain database, committed before the
/// open opens the state database, and leaves that file as it is.
#[test]
fn a_version_3_store_opens_with_its_finalized_head_at_its_committed_head() {
    let mut chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    written(&mut chain, directory.path());
    let (_, committed, finalized) = recorded(directory.path());
    assert!(committed.is_some());
    assert_eq!(finalized, committed);
    downgrade(directory.path());
    assert_eq!(recorded(directory.path()), (Some(crate::format::STORE_UPGRADED), committed, None));
    let state = std::fs::read(directory.path().join(view::FILE)).unwrap();
    {
        let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
        crate::store::upgraded(&db).unwrap().commit().unwrap();
    }
    assert!(
        std::fs::read(directory.path().join(view::FILE)).unwrap() == state,
        "the chain database's upgrade changed the state database"
    );
    assert_eq!(recorded(directory.path()), (Some(crate::format::STORE), committed, committed));
    downgrade(directory.path());
    let (store, lines) = crate::store::tests::logged(|| {
        chain.reopen_pruned(directory.path(), crate::pruning::Pruning::default())
    });
    assert_eq!(lines, ["INFO Upgrading chain database version from 3 to 4"]);
    let head = store.head();
    assert_eq!(store.finalized_head(), head);
    drop(store);
    assert_eq!(recorded(directory.path()), (Some(crate::format::STORE), committed, committed));
}

/// An upgrade killed before its commit leaves version 3 whole, and the next open upgrades it.
#[test]
fn an_upgrade_killed_before_its_commit_is_finished_by_the_next_open() {
    let mut chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    written(&mut chain, directory.path());
    let (_, committed, _) = recorded(directory.path());
    downgrade(directory.path());
    killed(directory.path());
    assert_eq!(recorded(directory.path()), (Some(crate::format::STORE_UPGRADED), committed, None));
    drop(chain.reopen_pruned(directory.path(), crate::pruning::Pruning::default()));
    assert_eq!(recorded(directory.path()), (Some(crate::format::STORE), committed, committed));
}
