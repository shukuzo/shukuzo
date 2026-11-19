use crate::archive::Db;
use crate::archive::tests::{header, key, nodes, open, put, sample_archive};
use crate::import;
use crate::import::tests::{code, store};
use parity_scale_codec::Encode;
use sc_consensus_grandpa::AuthoritySetHardFork;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::EMPTY_TRIE_ROOT;
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::Pair as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{Justifications, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use sp_storage::{StateVersion, Storage};
use sp_trie::{LayoutV0, PrefixedMemoryDB};
use std::path::Path;

/// The body an archive holds for its first block.
enum Body {
    Own,
    Altered,
    Absent,
}

/// An archive whose finalized block 1 is the chain's first hard fork, its own body under its
/// header's extrinsics root and that block's justification by the fork's authority.
fn archive(
    path: &Path,
    body: &Body,
    justified: bool,
) -> (shukuzo_store::chain::Request, Header, Vec<OpaqueExtrinsic>, Vec<u8>) {
    let mut memory = PrefixedMemoryDB::<BlakeTwo256>::default();
    let state = [(CODE.to_vec(), code(1, 1)), (b"same".to_vec(), vec![7; 80])];
    let state_root = sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        EMPTY_TRIE_ROOT,
        state.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
        None,
        None,
    )
    .unwrap();
    let extrinsics = vec![
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![1; 80])).unwrap(),
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![2; 3])).unwrap(),
    ];
    let block = Header {
        number: 1,
        parent_hash: sp_core::H256::zero(),
        state_root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(
            extrinsics.iter().map(Encode::encode).collect(),
            StateVersion::V0,
        ),
        digest: Default::default(),
    };
    let authority = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let forks = [AuthoritySetHardFork::<shukuzo_core::block::Block> {
        set_id: 0,
        block: (block.hash(), 1),
        authorities: vec![(authority.public(), 1)],
        last_finalized: None,
    }];
    let justification = shukuzo_test_support::justification::justification(
        &block,
        core::slice::from_ref(&authority),
        1,
        0,
    )
    .encode();
    let chain = crate::tests::chain(&forks);
    let _ = sample_archive(path, &chain);
    let db = open(path);
    header(&db, &block);
    nodes(&db, memory);
    put(&db, "col0", b"final", &key(&block));
    match body {
        Body::Own => put(&db, "col5", &key(&block), &extrinsics.encode()),
        Body::Altered => put(&db, "col5", &key(&block), &extrinsics[..1].encode()),
        Body::Absent => {}
    }
    if justified {
        let justifications = vec![(GRANDPA_ENGINE_ID, justification.clone())];
        put(&db, "col6", &key(&block), &justifications.encode());
    }
    (chain, block, extrinsics, justification)
}

/// Imports the archive into a new store and returns the import's result with the store.
fn imported(
    path: &Path,
    chain: shukuzo_store::chain::Request,
) -> (
    Result<(), import::ImportError>,
    std::sync::Arc<shukuzo_store::Store>,
    shukuzo_test_utils::directory::Scratch,
) {
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(path, secondary.path(), &chain).unwrap();
    let destination = shukuzo_test_utils::directory::scratch();
    let store = store(destination.path(), chain);
    let (running, _stopped) = tokio::sync::oneshot::channel();
    let result = import::import(&store, &source, Storage::default(), &running);
    (result, store, destination)
}

/// The first block keeps the body and justification the archive holds, as an SDK node that
/// warp-synced to it holds them, so a peer warp-syncing to it can download it.
#[test]
fn first_block_keeps_its_body_and_justification() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, block, extrinsics, justification) = archive(directory.path(), &Body::Own, true);
    let (result, store, _destination) = imported(directory.path(), chain);
    result.unwrap();
    assert_eq!(store.head(), Some((1, block.hash())));
    assert_eq!(sp_blockchain::Backend::body(&*store, block.hash()).unwrap(), Some(extrinsics));
    assert_eq!(
        sp_blockchain::Backend::justifications(&*store, block.hash()).unwrap(),
        Some(Justifications::from((GRANDPA_ENGINE_ID, justification)))
    );
}

/// An archive holding only its first block's header and state imports it without a body or
/// justification.
#[test]
fn first_block_without_body_imports_its_header_and_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, block, _, _) = archive(directory.path(), &Body::Absent, false);
    let (result, store, _destination) = imported(directory.path(), chain);
    result.unwrap();
    assert_eq!(store.head(), Some((1, block.hash())));
    assert_eq!(*store.state().unwrap().root(), block.state_root);
    assert_eq!(sp_blockchain::Backend::body(&*store, block.hash()).unwrap(), None);
    assert_eq!(sp_blockchain::Backend::justifications(&*store, block.hash()).unwrap(), None);
}

/// A first block's body its header's extrinsics root does not authenticate is refused, and the
/// store keeps nothing.
#[test]
fn first_block_body_other_than_its_header_is_refused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, _, _, _) = archive(directory.path(), &Body::Altered, true);
    let (result, store, _destination) = imported(directory.path(), chain);
    assert!(matches!(result, Err(import::ImportError::Store(_))), "{result:?}");
    assert_eq!(store.head(), None);
}
