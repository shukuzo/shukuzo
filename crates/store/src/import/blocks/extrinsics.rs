use core::ops::RangeInclusive;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::import::Direction;
use crate::import::blocks::BodyWalk;
use crate::{StoreError, file, finality};

/// Reads complete bodies into `output` through the first body reaching either target and returns
/// the blocks it read. The following body's payload remains unread; an accepted body can exceed
/// the byte target. The caller holds the reader's workspace.
pub(crate) fn read_batch(
    input: &mut file::raw::paged::rows::BlockRows<'_>,
    walk: &BodyWalk<'_>,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    active: Option<&dyn Fn() -> bool>,
    admit: &mut shukuzo_core::memory::Charge,
    output: &mut BTreeMap<u32, Vec<Vec<u8>>>,
) -> Result<RangeInclusive<u32>, StoreError> {
    let BodyWalk { blocks, direction, max_blocks, max_bytes } = *walk;
    if blocks.is_empty() {
        return Ok(blocks.clone());
    }
    let reverse = direction == Direction::Reverse;
    let pass = input.pass_bytes()?;
    let mut working = crate::import::charge(budget, pass)?;
    let mut expected = Some(if reverse { *blocks.end() } else { *blocks.start() });
    let mut count: usize = 0;
    let mut bytes: usize = 0;
    // Bound: each body steps one block toward the far end of the range or meets a target.
    while let Some(block) = expected {
        crate::import::require_active(active)?;
        if input.block()? != Some(block) {
            return Err(StoreError::MalformedBody);
        }
        let mut read = false;
        // Bound: each read consumes a page until the block changes or the input ends.
        while input.block()? == Some(block) {
            let Some(next) = input.next_bytes(&|| active.is_some_and(|active| !active()))? else {
                return Err(StoreError::QueryClosed);
            };
            let required = pass.checked_add(next).ok_or(StoreError::SizeOverflow)?;
            if required > working.bytes() {
                working.grow(required - working.bytes())?;
            }
            let page = input.read_block::<file::Row>(next)?;
            take_page(&page, block, admit, &mut bytes, &mut read, output)?;
        }
        count += 1;
        if count >= max_blocks || bytes >= max_bytes {
            return Ok(if reverse { block..=*blocks.end() } else { *blocks.start()..=block });
        }
        expected = if reverse {
            block.checked_sub(1).filter(|next| *next >= *blocks.start())
        } else {
            block.checked_add(1).filter(|next| *next <= *blocks.end())
        };
    }
    Ok(blocks.clone())
}

/// Reads the rows of one page of `block` into `output`, `read` telling whether an earlier page
/// already held the block's body row; a second row of the block is refused.
fn take_page(
    page: &[file::Row],
    block: u32,
    admit: &mut shukuzo_core::memory::Charge,
    bytes: &mut usize,
    read: &mut bool,
    output: &mut BTreeMap<u32, Vec<Vec<u8>>>,
) -> Result<(), StoreError> {
    for row in page {
        if *read {
            return Err(StoreError::MalformedBody);
        }
        take_row(row, block, admit, bytes, output)?;
        *read = true;
    }
    Ok(())
}

/// Reads the one body row of `block` into `output`; a second row of the block is refused.
fn take_row(
    row: &file::Row,
    block: u32,
    admit: &mut shukuzo_core::memory::Charge,
    bytes: &mut usize,
    output: &mut BTreeMap<u32, Vec<Vec<u8>>>,
) -> Result<(), StoreError> {
    let extrinsics = file::extrinsics(row.key(), row.payload())?;
    let left = usize::try_from(extrinsics.left()).expect("an extrinsic count fits usize");
    let mut extrinsics = extrinsics.peekable();
    // reason: an empty body's one item stands for it and holds no extrinsic.
    let empty = extrinsics
        .next_if(|item| {
            matches!(item, Ok(file::Extrinsic { ordinal: None, hashed: _, encoded: _ }))
        })
        .is_some();
    let extrinsics = extrinsics
        .map(|item| item.map(|file::Extrinsic { encoded, ordinal: _, hashed: _ }| encoded));
    let _ = output.insert(block, body(left - usize::from(empty), extrinsics, admit, bytes)?);
    Ok(())
}

/// One body of `count` extrinsics, its slots admitted with its map entry and each extrinsic
/// before it is copied; `bytes` gains each extrinsic's bytes and slot.
pub(crate) fn body<'input, Extrinsics: Iterator<Item = Result<&'input [u8], StoreError>>>(
    count: usize,
    extrinsics: Extrinsics,
    admit: &mut shukuzo_core::memory::Charge,
    bytes: &mut usize,
) -> Result<Vec<Vec<u8>>, StoreError> {
    finality::admission(
        admit,
        count * size_of::<Vec<u8>>() + crate::availability::tree_bytes::<(u32, Vec<Vec<u8>>)>(1)?,
    )?;
    let mut body = Vec::with_capacity(count);
    for extrinsic in extrinsics {
        let extrinsic = extrinsic?;
        finality::admission(admit, extrinsic.len())?;
        let total = bytes
            .checked_add(extrinsic.len() + size_of::<Vec<u8>>())
            .ok_or(StoreError::SizeOverflow)?;
        *bytes = total;
        body.push(Vec::from(extrinsic));
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use shukuzo_core::memory::Budget;

    use crate::file;
    use crate::import::Direction;

    const COUNT: u32 = 8192;
    const BYTES: usize = 8 << 20;
    #[test]
    fn body_output_does_not_retain_decode_workspace() {
        let payload = |index: u32| {
            let mut bytes = vec![7; 32];
            bytes[..4].copy_from_slice(&index.to_le_bytes());
            parity_scale_codec::Encode::encode(&bytes)
        };
        let body = [
            parity_scale_codec::Encode::encode(&parity_scale_codec::Compact(COUNT)),
            (0..COUNT).flat_map(payload).collect(),
        ]
        .concat();
        let rows: Vec<_> = (1..=2)
            .map(|block| {
                file::raw::body(block, sp_storage::StateVersion::V0, &[&body], BYTES).unwrap()
            })
            .collect();
        let kind =
            file::Kind::Storage(file::Storage::Changes(shukuzo_core::merkle::Entry::Extrinsics));
        let range = file::Range::Changes(1..=2);
        let binding = file::tests::binding(sp_core::H256::zero(), &kind, &range).unwrap();
        let mut output = tempfile::tempfile().unwrap();
        let (_, region) = crate::tests::write_rows(
            &mut output,
            &binding,
            file::packed::RegionKey::of(&kind, &range),
            file::Domain { first: 1, last: 2 },
            &rows,
            BYTES,
        )
        .unwrap();
        let budget = std::sync::Arc::new(Budget::try_new(BYTES).unwrap());
        let mut charge = budget.charge(8 * size_of::<Vec<Vec<u8>>>()).unwrap();

        let mut outputs = Vec::with_capacity(8);
        for iteration in 0..8 {
            let direction =
                if iteration % 2 != 0 { Direction::Reverse } else { Direction::Forward };
            let block = if direction == Direction::Reverse { 2 } else { 1 };
            let _reader = budget.charge(file::READ_BYTES).unwrap();
            let reader = file::raw::Pages::open(
                file::Input::Shared(std::sync::Arc::new(output.try_clone().unwrap())),
                region.base(),
                region.descriptor().unwrap().clone(),
                None,
                file::READ_BYTES,
                None,
            )
            .unwrap();
            let mut input = file::raw::paged::rows::BlockRows::new(reader, 1..=2, None, direction);
            let (max_blocks, max_bytes) =
                if iteration % 4 < 2 { (1, usize::MAX) } else { (usize::MAX, 1) };
            let mut decoded = BTreeMap::new();
            let walk = crate::import::blocks::BodyWalk {
                blocks: &(1..=2),
                direction,
                max_blocks,
                max_bytes,
            };
            let covered = crate::import::blocks::extrinsics::read_batch(
                &mut input,
                &walk,
                Some(&budget),
                None,
                &mut charge,
                &mut decoded,
            )
            .unwrap();
            assert_eq!(covered, block..=block);
            let (number, body) = decoded.pop_first().unwrap();
            assert!(decoded.is_empty());
            assert_eq!(number, block);
            assert_eq!(body.capacity(), COUNT as usize);
            for (index, bytes) in body.iter().enumerate() {
                assert_eq!(*bytes, payload(index as u32));
            }
            outputs.push(body);
        }
        assert_eq!(outputs.len(), 8);
        let retained = outputs.capacity() * size_of::<Vec<Vec<u8>>>()
            + outputs
                .iter()
                .map(|body| {
                    body.capacity() * size_of::<Vec<u8>>()
                        + body.iter().map(Vec::capacity).sum::<usize>()
                })
                .sum::<usize>();
        assert!(charge.bytes() >= retained);
        drop(outputs);
        drop(charge);
        assert_eq!(budget.remaining(), budget.limit());
    }

    /// The caller charges the file reader's workspace, and the read charges its pass and the one
    /// row it copies beside it.
    #[test]
    fn a_body_read_charges_its_pass_beside_the_reader() {
        let extrinsic = parity_scale_codec::Encode::encode(&vec![7_u8; 64]);
        let body =
            [parity_scale_codec::Encode::encode(&parity_scale_codec::Compact(1_u32)), extrinsic]
                .concat();
        let rows = [1, 2].map(|block| {
            file::raw::body(block, sp_storage::StateVersion::V0, &[&body], BYTES).unwrap()
        });
        let kind =
            file::Kind::Storage(file::Storage::Changes(shukuzo_core::merkle::Entry::Extrinsics));
        let range = file::Range::Changes(1..=2);
        let binding = file::tests::binding(sp_core::H256::zero(), &kind, &range).unwrap();
        let mut output = tempfile::tempfile().unwrap();
        let (_, region) = crate::tests::write_rows(
            &mut output,
            &binding,
            file::packed::RegionKey::of(&kind, &range),
            file::Domain { first: 1, last: 2 },
            &rows,
            BYTES,
        )
        .unwrap();
        let reader = file::raw::Pages::open(
            file::Input::Shared(std::sync::Arc::new(output)),
            region.base(),
            region.descriptor().unwrap().clone(),
            None,
            file::READ_BYTES,
            None,
        )
        .unwrap();
        let workspace = reader.row_required().unwrap();
        let mut input =
            file::raw::paged::rows::BlockRows::new(reader, 1..=2, None, Direction::Forward);
        let pass = input.block_scan_bytes().unwrap() - workspace;
        let largest = std::sync::Arc::new(parking_lot::Mutex::new(0_usize));
        let seen = std::sync::Arc::clone(&largest);
        let budget = Budget::with_reservation(BYTES, move |bytes| {
            let mut most = seen.lock();
            *most = bytes.max(*most);
            Ok(())
        });
        let budget = std::sync::Arc::new(budget.unwrap());
        let mut decoded = BTreeMap::new();
        let walk = crate::import::blocks::BodyWalk {
            blocks: &(1..=2),
            direction: Direction::Forward,
            max_blocks: usize::MAX,
            max_bytes: usize::MAX,
        };
        let mut admit = shukuzo_core::memory::Charge::default();
        let read = crate::import::blocks::extrinsics::read_batch(
            &mut input,
            &walk,
            Some(&budget),
            None,
            &mut admit,
            &mut decoded,
        )
        .unwrap();
        assert_eq!((read, decoded.len()), (1..=2, 2));
        let row = rows[0].capacity() + size_of::<file::Row>();
        assert!(*largest.lock() <= pass + row, "{} beside {workspace}", *largest.lock());
    }

    /// A body file refuses a block of its range it holds no row for.
    #[test]
    fn body_rows_refuse_a_missing_block() {
        let extrinsic = parity_scale_codec::Encode::encode(&vec![1_u8, 2, 3]);
        let body =
            [parity_scale_codec::Encode::encode(&parity_scale_codec::Compact(1_u32)), extrinsic]
                .concat();
        let row = |block: u32| {
            file::raw::body(block, sp_storage::StateVersion::V0, &[&body], BYTES).unwrap()
        };
        let budget = std::sync::Arc::new(Budget::try_new(BYTES).unwrap());
        for (rows, blocks) in [(vec![row(1), row(2)], 1..=2), (vec![row(1), row(3)], 1..=3)] {
            let kind = file::Kind::Storage(file::Storage::Changes(
                shukuzo_core::merkle::Entry::Extrinsics,
            ));
            let range = file::Range::Changes(1..=3);
            let binding = file::tests::binding(sp_core::H256::zero(), &kind, &range).unwrap();
            let mut output = tempfile::tempfile().unwrap();
            let (_, region) = crate::tests::write_rows(
                &mut output,
                &binding,
                file::packed::RegionKey::of(&kind, &range),
                file::Domain { first: 1, last: 3 },
                &rows,
                BYTES,
            )
            .unwrap();
            let _reader = budget.charge(file::READ_BYTES).unwrap();
            let reader = file::raw::Pages::open(
                file::Input::Shared(std::sync::Arc::new(output)),
                region.base(),
                region.descriptor().unwrap().clone(),
                None,
                file::READ_BYTES,
                None,
            )
            .unwrap();
            let mut input = file::raw::paged::rows::BlockRows::new(
                reader,
                blocks.clone(),
                None,
                Direction::Forward,
            );
            let mut decoded = BTreeMap::new();
            let walk = crate::import::blocks::BodyWalk {
                blocks: &blocks,
                direction: Direction::Forward,
                max_blocks: usize::MAX,
                max_bytes: usize::MAX,
            };
            let read = crate::import::blocks::extrinsics::read_batch(
                &mut input,
                &walk,
                Some(&budget),
                None,
                &mut shukuzo_core::memory::Charge::default(),
                &mut decoded,
            );
            if *blocks.end() == 2 {
                assert_eq!(read.unwrap(), blocks, "a complete file reads");
                assert_eq!(decoded.len(), 2);
                continue;
            }
            let error = read.unwrap_err();
            assert!(matches!(error, crate::StoreError::MalformedBody), "{error}");
        }
        assert_eq!(budget.remaining(), budget.limit());
    }
}
