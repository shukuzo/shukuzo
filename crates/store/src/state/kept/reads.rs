//! Observations of the point path, separate from its returned values and caches, which the
//! tests read from the probe table.

#[cfg(test)]
pub(crate) mod tests {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub(crate) struct Counts {
        pub held_probes: usize,
        pub held_answers: usize,
        pub held_seeks: usize,
        pub held_steps: usize,
        /// Direct segment positions used, also included in `changes_answers`.
        pub positioned: usize,
        pub changes_answers: usize,
        pub snapshot_answers: usize,
        pub flat_probes: usize,
        pub flat_answers: usize,
        pub absent_answers: usize,
        pub range_probes: usize,
        /// Changes-file candidates examined, excluding the directly selected snapshot.
        pub file_candidates: usize,
        pub fence_exclusions: usize,
        pub selections: usize,
        pub reader_opens: usize,
        pub requested_bytes: u64,
        pub unit_decodes: u64,
        pub cache_hits: u64,
        pub dictionary_prepares: usize,
    }

    use crate::{BlockTrie, Store};
    use sc_client_api::backend::{Backend as _, TrieCacheContext};
    use shukuzo_core::block::Header;
    use shukuzo_test_support::spec;
    use sp_core::H256;
    use sp_runtime::traits::{BlakeTwo256, Hash as _};
    use sp_state_machine::{Backend as _, InMemoryBackend};
    use sp_storage::{StateVersion, well_known_keys::CODE};
    use std::sync::Arc;

    /// Runs `read` and returns what its point path did on this thread.
    pub(crate) fn measure<T>(read: impl FnOnce() -> T) -> (T, Counts) {
        use crate::import::history::point::Answering;
        use crate::probe::{Seen, Site};
        let watch =
            crate::probe::tests::Watch::new(|counts: &mut Counts, site, amount| match site {
                Site::HeldProbe => counts.held_probes += amount,
                Site::HeldAnswer => counts.held_answers += amount,
                Site::HeldSeek => counts.held_seeks += amount,
                Site::HeldStep => counts.held_steps += amount,
                Site::FlatProbe => counts.flat_probes += amount,
                Site::FlatAnswer => counts.flat_answers += amount,
                Site::AbsentAnswer => counts.absent_answers += amount,
                Site::RangeProbe => counts.range_probes += amount,
                Site::FileCandidate => counts.file_candidates += amount,
                Site::PositionedCandidate => {
                    counts.file_candidates += amount;
                    counts.positioned += amount;
                }
                Site::FenceExclusion => counts.fence_exclusions += amount,
                Site::Selection => counts.selections += amount,
                Site::ReaderOpen => counts.reader_opens += amount,
                Site::Answered(Answering::Snapshot) => counts.snapshot_answers += amount,
                Site::Answered(Answering::Changes) => counts.changes_answers += amount,
                Site::FileRead(Seen(reads)) => {
                    counts.requested_bytes += reads.requested_bytes;
                    counts.unit_decodes += reads.unit_decodes;
                    counts.cache_hits += reads.cache_hits;
                }
                Site::DictionaryPrepared => counts.dictionary_prepares += amount,
                _ => {}
            });
        let result = read();
        let counts = watch.get();
        (result, counts)
    }

    fn key(index: u8) -> Vec<u8> {
        [[0x43; 32].as_slice(), &[index]].concat()
    }

    fn generated() -> (
        shukuzo_test_utils::directory::Scratch,
        Arc<Store>,
        Vec<Header>,
        Vec<InMemoryBackend<BlakeTwo256>>,
    ) {
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        let initial = (0..32)
            .map(|index| (key(index), Some(vec![index; 8])))
            .chain(core::iter::once((CODE.to_vec(), Some(crate::store::tests::runtime_code()))))
            .collect();
        sdk.insert([(None, initial)], StateVersion::V1);
        let mut states = vec![sdk.clone()];
        let mut headers = vec![Header {
            number: 28,
            parent_hash: H256::zero(),
            state_root: *sdk.root(),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
            digest: Default::default(),
        }];
        let mut deltas = Vec::new();
        for number in 29..=33 {
            let delta: Vec<_> =
                (0..8).map(|index| (key(index), Some(vec![number as u8; 8]))).collect();
            sdk.insert([(None, delta.clone())], StateVersion::V1);
            headers.push(Header {
                number,
                parent_hash: headers.last().unwrap().hash(),
                state_root: *sdk.root(),
                extrinsics_root: headers[0].extrinsics_root,
                digest: Default::default(),
            });
            states.push(sdk.clone());
            deltas.push(delta);
        }
        let forks = headers
            .iter()
            .enumerate()
            .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
            .collect::<Vec<_>>();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            crate::chain::tests::chain(&forks),
            Vec::new(),
            None,
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets { cache_bytes: 256 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let mut authority = store.authority_set();
        let first = authority.advance(&headers[..1], None).unwrap().unwrap();
        {
            let _import = store.import_lock().write();
            let rows = shukuzo_test_support::rows!(crate, &states[0], &[], StateVersion::V1);
            let _ = store.bootstrap(rows.into_iter(), &first, None).unwrap();
        }
        for (header, delta) in headers[1..].iter().zip(deltas) {
            store.close_all().unwrap();
            let finalized =
                authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    crate::Candidate {
                        changes: crate::Unfinalized::new(
                            header.clone(),
                            delta,
                            Vec::new(),
                            StateVersion::V1,
                            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                        ),
                        body: shukuzo_test_support::history::empty_body(),
                        version: StateVersion::V1,
                    },
                    &finalized,
                )
                .unwrap();
        }
        store.close_all().unwrap();
        assert!(store.core().published.load().published.drained() > headers[2].number);
        (directory, store, headers, states)
    }

    fn read(state: &BlockTrie<crate::state::FlatStorage>, key: &[u8]) -> Option<Vec<u8>> {
        let flat = state.flat();
        super::super::value(
            &flat.publication,
            &flat.chain.genesis_hash(),
            flat.position().unwrap().number,
            None,
            &super::super::Target { child: None, key },
            &mut shukuzo_core::memory::Charge::default(),
            &mut |found| Ok(found.map(|value| value.bytes.into_owned())),
        )
        .unwrap()
    }

    #[test]
    fn first_kept_source_breakdown_matches_sdk() {
        let (_directory, store, headers, states) = generated();
        let state = store.state_at(headers[0].hash(), TrieCacheContext::Untrusted).unwrap();
        let (_, counts) = measure(|| {
            for index in 0..32 {
                let key = key(index);
                assert_eq!(read(&state, &key), states[0].storage(&key).unwrap());
            }
        });
        assert_eq!(counts.snapshot_answers, 32);
        assert_eq!(counts.held_probes, 0);
        assert_eq!(counts.flat_probes, 0);
        assert_eq!(counts.range_probes, 0);
        assert_eq!(counts.file_candidates, 0);
    }

    #[test]
    fn retained_closed_reads_reuse_sources() {
        let (_directory, store, headers, states) = generated();
        let keys: Vec<_> = (0..=32).map(key).collect();
        for (header, sdk) in headers[..3].iter().zip(&states) {
            let state = store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
            let expected: Vec<_> = keys.iter().map(|key| sdk.storage(key).unwrap()).collect();
            for (key, expected) in keys.iter().zip(&expected) {
                assert_eq!(&read(&state, key), expected);
            }
            for (key, expected) in keys.iter().zip(&expected) {
                let ((actual, bytes), counts) =
                    measure(|| crate::tests::allocated_bytes(|| read(&state, key)));
                let allocations = crate::tests::calls();
                assert_eq!(&actual, expected);
                assert_eq!(counts.selections, 0, "warm read rebuilds no selection");
                assert_eq!(counts.reader_opens, 0, "warm read opens no reader");
                assert_eq!(counts.unit_decodes, 0, "warm read decompresses no page");
                assert_eq!(allocations, usize::from(actual.is_some()));
                let capacity = match actual {
                    Some(value) => value.capacity(),
                    None => 0,
                };
                assert_eq!(bytes, capacity, "only the returned value allocates");
            }
        }
    }
}
