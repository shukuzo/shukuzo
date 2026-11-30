//! Reads blocks' changes from an SDK archive database, as the archive import reads them: the
//! committed slice of recorded Finney blocks over a deeper state, with keys generated under each
//! storage prefix the blocks write (`Slice::deep`), written into a `ParityDB` database by the SDK's
//! own backend. Each call diffs the next block's state against its parent's, descending both tries
//! together and reusing the nodes the previous diff verified of the parent, and takes the rows and
//! the parent nodes it read.

use core::num::NonZeroU32;
use shukuzo_node::archive::Db;
use shukuzo_node::archive::trie::Diff;
use shukuzo_store::chain::Request;
use shukuzo_store::runtime::HostFunctions;
use shukuzo_test_utils::bench::bench;
use sp_storage::well_known_keys::CODE;
use std::fs;

pub(crate) fn run() {
    let slice = shukuzo_test_support::slice::slice();
    let executor = shukuzo_test_support::runtime::executor::<HostFunctions>(
        sc_executor::DEFAULT_HEAP_ALLOC_PAGES,
    );
    let code = shukuzo_store::runtime::Code::new(&slice.state[&None][CODE], &executor).unwrap();
    let version = code.version().state_version();
    let deep = slice.deep(version);
    let document =
        deep.document(&shukuzo_test_utils::vectors::protected("chain/finney/source.json"));
    let (chain, _) = Request::new(&document, &executor, NonZeroU32::new(64)).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let (archive, secondary) =
        (directory.path().join("archive"), directory.path().join("secondary"));
    shukuzo_test_support::archive::write(&archive, &deep, chain.genesis(), version);
    fs::create_dir(&secondary).unwrap();
    let source = Db::open(&archive, &secondary, &chain).unwrap();
    let first = deep.first.0.state_root;
    let mut roots = deep.blocks.iter().map(|block| block.header.state_root);
    let mut diff =
        Some(Diff::new(&source, &first, &first, shukuzo_store::SeedableRandomState::fixed()));
    bench("read a block's changes from an archive", 32, || {
        let mut next = diff.take().unwrap().then(&roots.next().unwrap());
        let rows = next.by_ref().collect::<Result<Vec<_>, _>>().unwrap();
        let parents = next.parents();
        diff = Some(next);
        (rows, parents)
    });
}
