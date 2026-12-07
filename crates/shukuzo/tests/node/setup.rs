use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use scale_info::meta_type;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{EMPTY_TRIE_ROOT, StorageBytes};
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_test_support::{history, runtime, spec};
use sp_core::{H256, Pair as _};
use sp_runtime::traits::BlakeTwo256;
use sp_storage::well_known_keys::CODE;
use sp_trie::{LayoutV0, PrefixedMemoryDB};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) fn chain(document: &[u8], blocks_per_file: u32) -> Request {
    Request::new(
        document,
        &crate::support::executor(),
        Some(core::num::NonZeroU32::new(blocks_per_file).unwrap()),
    )
    .unwrap()
    .0
}

pub(crate) fn store(path: &Path, document: &[u8], blocks_per_file: u32) -> Arc<Store> {
    store_chain(path, chain(document, blocks_per_file))
}

pub(crate) fn store_chain(path: &Path, chain: Request) -> Arc<Store> {
    fs::create_dir_all(Path::new(path).parent().unwrap()).unwrap();
    Store::open(
        path,
        chain,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::support::pools(),
            budgets: shukuzo_store::Budgets { cache_bytes: shukuzo_node::service::CACHE_BYTES },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap()
}

/// `base`'s store directory, sc-cli's configuration directory of `document`'s chain id under it.
pub(crate) fn store_directory(base: &Path, document: &[u8]) -> PathBuf {
    let document: serde_json::Value = serde_json::from_slice(document).unwrap();
    base.join("chains").join(document["id"].as_str().unwrap()).join("store")
}

pub(crate) fn store_files(root: &Path, directory: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    for entry in fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            files.extend(store_files(root, &entry.path()));
        } else {
            files.push((
                entry.path().strip_prefix(root).unwrap().to_owned(),
                fs::read(entry.path()).unwrap(),
            ));
        }
    }
    files.sort_by(|left, right| left.0.cmp(&right.0));
    files
}

pub(crate) fn copy_store(path: &Path, files: &[(PathBuf, Vec<u8>)]) {
    for (name, bytes) in files {
        let file = path.join(name);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, bytes).unwrap();
    }
}

/// A generated chain's specification and authenticated headers.
pub(crate) struct Generated {
    pub document: Vec<u8>,
    pub headers: Vec<Header>,
}

pub(crate) fn value(first: u32, number: u32) -> Vec<u8> {
    ((number - (first - 1)) * 10).encode()
}

/// Generated headers and chain input, each block a hard fork.
pub(crate) fn blocks(first: u32, last: u32) -> Generated {
    let metadata = runtime::storage_metadata(
        ("Public", 0),
        "Physical",
        "Item",
        v14::StorageEntryType::Plain(meta_type::<u32>()),
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Item");
    let top = [
        (CODE.to_vec(), runtime::metadata_code(1, 0, metadata)),
        (prefix.to_vec(), value(first, first)),
    ];
    let mut document = spec::document("generated", top, &[spec::fork(0, (H256::zero(), first))]);
    let (initial, storage) = Request::new(
        &serde_json::to_vec(&document).unwrap(),
        &crate::support::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let mut memory = PrefixedMemoryDB::<BlakeTwo256>::default();
    let root = sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        EMPTY_TRIE_ROOT,
        storage.top.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
        None,
        None,
    )
    .unwrap();
    assert_eq!(root, initial.genesis().state_root);
    // reason: the bootstrap reads `:code` at its parent post-state.
    let parent = history::header(first - 1, initial.genesis().hash(), root);
    let mut roots = vec![root];
    for number in first + 1..=last {
        let value = value(first, number);
        let previous = *roots.last().unwrap();
        let root = sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
            &mut memory,
            previous,
            [(prefix.as_slice(), Some(value.as_slice()))],
            None,
            None,
        )
        .unwrap();
        roots.push(root);
    }
    let headers = history::chain(first, parent.hash(), roots);
    let forks: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(index, header)| {
            // reason: the authority from `SEED` signs each fork's justification in a warp proof.
            let mut fork = spec::fork(index as u64, (header.hash(), header.number));
            fork.authorities = vec![(
                sp_consensus_grandpa::AuthorityPair::from_seed(
                    &shukuzo_test_support::generated::SEED,
                )
                .public(),
                1,
            )];
            fork
        })
        .collect();
    spec::extension(&mut document, &forks);
    Generated { document: serde_json::to_vec(&document).unwrap(), headers }
}

/// Generated history built at `path` through verified commits with `open`'s pruning, reopened.
pub(crate) fn native(
    path: &Path,
    first: u32,
    last: u32,
    open: impl Fn(&Path, &[u8]) -> Arc<Store>,
) -> (Arc<Store>, Generated) {
    let generated = blocks(first, last);
    {
        let store = open(path, &generated.document);
        let (_, storage) = Request::new(
            &generated.document,
            store.chain().executor(),
            Some(core::num::NonZeroU32::new(store.chain().blocks_per_file()).unwrap()),
        )
        .unwrap();
        assert!(storage.children_default.is_empty());
        let mut authorities = store.authority_set();
        let finalized = authorities.advance(&generated.headers[..1], None).unwrap().unwrap();
        {
            let _import = store.import_lock().write();
            let _ = store
                .bootstrap(
                    storage.top.into_iter().map(|(key, value)| {
                        Ok(shukuzo_store::Row {
                            child: None,
                            key,
                            value: StorageBytes::inline(value),
                        })
                    }),
                    &finalized,
                    None,
                )
                .unwrap();
        }
        store.close_all().unwrap();
        let (state_version, body_version) = {
            let state = store.state().unwrap();
            let selected = state.code(sp_core::traits::CallContext::Onchain).unwrap();
            let version = selected.code().version();
            (version.state_version(), version.extrinsics_root_state_version())
        };
        let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Item");
        let mut state =
            BTreeMap::from([(prefix.to_vec(), value(first, generated.headers[0].number))]);
        for header in &generated.headers[1..] {
            let mut next = state.clone();
            let _ = next.insert(prefix.to_vec(), value(generated.headers[0].number, header.number));
            let changes = history::changes(&state, &next);
            let finalized =
                authorities.advance(core::slice::from_ref(header), None).unwrap().unwrap();
            {
                let _import = store.import_lock().write();
                let _ = store
                    .commit(
                        shukuzo_store::Candidate {
                            changes: shukuzo_store::Unfinalized::new(
                                header.clone(),
                                changes,
                                Vec::new(),
                                state_version,
                                shukuzo_store::Parents::seeded(
                                    shukuzo_store::SeedableRandomState::fixed(),
                                ),
                            ),
                            body: history::empty_body(),
                            version: body_version,
                        },
                        &finalized,
                    )
                    .unwrap();
            }
            store.close_all().unwrap();
            state = next;
        }
        let last = generated.headers.last().unwrap();
        assert_eq!(store.head(), Some((last.number, last.hash())));
        assert!(store.boundary().unwrap().is_none());
    }
    (open(path, &generated.document), generated)
}
