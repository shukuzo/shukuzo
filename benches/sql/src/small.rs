use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::Requested;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::runtime::Metadata;
use shukuzo_test_support::spec;
use shukuzo_test_utils::directory::Scratch;
use sp_core::traits::CallContext;

pub(crate) fn store() -> (Scratch, Arc<Store>) {
    let executor = shukuzo_test_support::runtime::executor();
    let files = NonZeroU32::new(32).unwrap();
    let (genesis, storage) =
        Request::new(&spec::small(&[spec::small_genesis()]), &executor, Some(files), None).unwrap();
    let header = Header {
        number: 100,
        parent_hash: Default::default(),
        state_root: genesis.genesis().state_root,
        extrinsics_root: genesis.genesis().extrinsics_root,
        digest: Default::default(),
    };
    let forks = [spec::fork(0, (header.hash(), header.number))];
    let (chain, _) = Request::new(&spec::small(&forks), &executor, Some(files), None).unwrap();
    let (directory, store) = open(chain);
    let finalized = store.authority_set().advance(&[header], None).unwrap().unwrap();
    {
        let _import = store.import_lock().write();
        let rows = storage.top.into_iter().map(|(key, value)| {
            Ok(shukuzo_store::Row {
                child: None,
                key,
                value: StorageBytes { hashed: value.len() >= 33, bytes: value },
            })
        });
        let _ = store.bootstrap(rows, finalized.header(), finalized.justification(), None).unwrap();
    }
    (directory, store)
}

pub(crate) fn open(chain: Request) -> (Scratch, Arc<Store>) {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::issue,
            budgets: shukuzo_store::Budgets { cache_bytes: 8 << 20 },
        },
        None,
        &shukuzo_store::testing::RANDOMNESS,
    )
    .unwrap();
    (directory, store)
}

pub(crate) fn metadata(store: &Arc<Store>, head: &Finalized, context: CallContext) -> Metadata {
    let header = head.header();
    let (number, hash) = match context {
        CallContext::Onchain if header.number > 0 => (header.number - 1, header.parent_hash),
        CallContext::Onchain | CallContext::Offchain => (header.number, header.hash()),
    };
    let captured = store.code_history(head, number..=number, context, None).unwrap();
    let (_, source) = captured.sources().next().unwrap();
    let selected = source.unwrap().prepare(context).unwrap().unwrap();
    assert_eq!(selected.at(), (number, hash));
    selected.code().metadata().unwrap()
}

pub(crate) fn places<F: Fn(&str)>(store: &Arc<Store>, range: RangeInclusive<u32>, run: F) {
    let head = store.finalized(None).unwrap().unwrap();
    let blocks = store.first_complete_block().unwrap()..=*range.end();
    let sources = || {
        let entries: BTreeSet<Entry> = store
            .availability(blocks.clone(), head.header().number)
            .unwrap()
            .iter()
            .flat_map(|row| row.available.iter())
            .filter(|entry| matches!(entry, Entry::Main(_) | Entry::Child(_)))
            .cloned()
            .collect();
        let requested = [Requested { entries: entries.clone(), blocks: blocks.clone() }];
        let history = store.history(&head, &requested, None).unwrap();
        let mut files = 0;
        for entry in &entries {
            history
                .scan_sources(entry, blocks.clone(), |_, _| {
                    files += 1;
                    Ok(())
                })
                .unwrap();
        }
        files
    };
    let files = sources();
    assert!(files > 0);
    run("open");
    assert_eq!(store.close().unwrap(), Some(range));
    store.close_all().unwrap();
    assert_eq!(store.unclosed().unwrap(), None);
    assert!(sources() > files);
    run("closed");
}
