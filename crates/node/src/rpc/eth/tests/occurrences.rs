use crate::rpc::tests::runtime_client_at_fork;
use core::ops::RangeInclusive;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::Finalizer as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::{Direction, History};
use shukuzo_test_support::history;
use sp_core::H256;
use sp_runtime::DigestItem;
use std::collections::BTreeSet;

mod index;

type Occurrence = (H256, H256, u32);
type Scanned = (Vec<Occurrence>, u32, u32);

fn scan(
    captured: &History,
    range: RangeInclusive<u32>,
    target: H256,
    limit: u32,
) -> Result<Scanned, u32> {
    let budget = std::sync::Arc::new(Budget::new(8 << 20).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let blocks = captured.blocks();
    let headers = blocks.headers(range.clone(), Direction::Forward, &mut charge, None);
    let mut occurrences = Vec::new();
    let mut header_count = 0;
    let mut hash_count = 0;
    for row in headers.take(limit as usize) {
        let header = row.unwrap().header;
        assert_eq!(header.number, range.start() + header_count);
        header_count += 1;
        let [DigestItem::Consensus(engine, encoded)] = header.digest.logs.as_slice() else {
            panic!("expected one Ethereum consensus digest");
        };
        assert_eq!(*engine, *b"fron");
        let (kind, block, transactions) =
            <(u8, H256, Vec<H256>)>::decode_all(&mut &encoded[..]).unwrap();
        assert_eq!(kind, 1);
        for (position, hash) in transactions.into_iter().enumerate() {
            hash_count += 1;
            if hash == target {
                occurrences.push((header.hash(), block, u32::try_from(position).unwrap()));
            }
        }
    }
    if header_count != range.end() - range.start() + 1 {
        return Err(header_count);
    }
    Ok((occurrences, header_count, hash_count))
}

#[tokio::test]
async fn retained_digest_scan_counts_headers_hashes_and_duplicate() {
    for count in [1, 16, 256] {
        let (_directory, store, client, finalized) = runtime_client_at_fork();
        shukuzo_store::testing::commit_empty(&store, &finalized).unwrap();
        let repeated = H256::repeat_byte(0x99);
        let first = finalized.header().number + 1;
        let mut parent = finalized.header().clone();
        let mut headers = Vec::<Header>::new();
        for _ in 0..count {
            let mut header = history::child(&parent, parent.state_root);
            let block_hash = H256::from_low_u64_be(u64::from(header.number) << 32);
            let transactions = vec![H256::from_low_u64_be(u64::from(header.number)), repeated];
            header
                .digest
                .push(DigestItem::Consensus(*b"fron", (1_u8, block_hash, transactions).encode()));
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, parent.hash()).unwrap();
            operation.update_storage(Vec::new(), Vec::new()).unwrap();
            operation
                .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
                .unwrap();
            store.commit_operation(operation).unwrap();
            parent = header.clone();
            headers.push(header);
        }
        client.finalize_block(parent.hash(), None, true).unwrap();
        let finalized = store.finalized(None).unwrap().unwrap();
        let range = first..=parent.number;
        let captured = store
            .history(
                &finalized,
                &[shukuzo_store::import::Requested {
                    entries: Some(BTreeSet::from([Entry::Extrinsics])),
                    blocks: range.clone(),
                }],
                None,
            )
            .unwrap();
        let last = H256::from_low_u64_be(u64::from(parent.number));
        let expected =
            vec![(parent.hash(), H256::from_low_u64_be(u64::from(parent.number) << 32), 0)];
        assert_eq!(scan(&captured, range.clone(), last, count), Ok((expected, count, 2 * count)));
        assert_eq!(
            scan(&captured, range.clone(), H256::zero(), count),
            Ok((Vec::new(), count, 2 * count))
        );
        let expected = headers
            .iter()
            .map(|header| (header.hash(), H256::from_low_u64_be(u64::from(header.number) << 32), 1))
            .collect();
        assert_eq!(
            scan(&captured, range.clone(), repeated, count),
            Ok((expected, count, 2 * count))
        );
        assert_eq!(scan(&captured, range, repeated, count - 1), Err(count - 1));
    }
}
