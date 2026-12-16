use core::ops::RangeInclusive;
use std::path::Path;

use crate::close::{self, Encoded, Replacement, Writing, Written};
use crate::file::packed::{self, RegionRole};
use crate::file::{Kind, Range, Storage, raw};
use crate::import::index::identity::Floor;
use crate::import::index::{self, Batch};
use crate::state::Lineage;
use crate::{Store, StoreError};

pub(crate) fn write(
    store: &Store,
    published: &std::sync::Arc<crate::store::Committed>,
    sources: &[std::sync::Arc<Lineage>],
    written: &mut Vec<Written>,
) -> Result<(), StoreError> {
    let writing = Writing::try_new(store)?;
    let blocks: Vec<_> = sources
        .iter()
        .flat_map(|source| source.overlays())
        .map(|block| (block.number(), block.occurrences()))
        .collect();
    for floor in [Floor::State, Floor::Bodies] {
        join(
            store,
            &published.published,
            &writing,
            floor,
            &blocks,
            |number, entry| {
                let changes = sources
                    .iter()
                    .flat_map(|source| source.changes())
                    .find(|changes| changes.number() == number)
                    .expect("each boundary belongs to a block in the batch");
                index::boundary_rows(store, published, changes, entry)
            },
            written,
        )?;
    }
    Ok(())
}

pub(crate) fn bodies<'body, I: Iterator<Item = (u32, index::Body<'body>)>>(
    store: &Store,
    directory: &Path,
    range: RangeInclusive<u32>,
    bodies: I,
    written: &mut Vec<Replacement>,
) -> Result<(), StoreError> {
    let blocks = index::bodies(&store.core().published.load().read, &range, bodies)?;
    replace(
        store,
        directory,
        blocks.iter().map(|(number, block)| (*number, block)),
        Floor::Bodies,
        written,
    )
}

pub(crate) fn imported(
    store: &Store,
    write: &redb::WriteTransaction,
    next: &mut crate::store::Published,
    number: u32,
    block: &index::Block,
) -> Result<(), StoreError> {
    let mut written = Vec::new();
    let directory = &store.core().directory;
    for floor in [Floor::State, Floor::Bodies] {
        replace(store, directory, core::iter::once((number, block)), floor, &mut written)?;
    }
    if !written.is_empty() {
        close::synced(directory, &store.core().writes);
    }
    close::gap::install(
        store,
        &mut written,
        next,
        &mut write.open_table(crate::store::FILES)?,
        &mut write.open_table(crate::store::CATALOGUE_REVISION)?,
    )
}

fn replace<'block, I: Iterator<Item = (u32, &'block index::Block)>>(
    store: &Store,
    directory: &Path,
    input: I,
    floor: Floor,
    written: &mut Vec<Replacement>,
) -> Result<(), StoreError> {
    let published = store.core().published.load_full();
    let blocks: Vec<_> = input.collect();
    let mut writing = Writing::try_new(store)?;
    writing.directory = directory;
    let mut output = Vec::new();
    join(
        store,
        &published.published,
        &writing,
        floor,
        &blocks,
        |_, _| Err(StoreError::InvalidSource),
        &mut output,
    )?;
    for Written { kind, record, blocks: _, points: _ } in output {
        let earlier = written.iter().map(|file| (&file.removed, &file.record));
        let removed =
            close::removed_after(store.core(), &published, &kind, record.range.blocks(), earlier)?;
        written.push(Replacement { kind, record, removed });
    }
    Ok(())
}

/// The largest aligned span held at this floor around each incoming block.
/// Only the two ends of a run can occupy less than a segment.
fn join<
    F: FnMut(
        u32,
        &shukuzo_core::merkle::Entry,
    ) -> Result<Option<(index::items::Members, index::items::Members)>, StoreError>,
>(
    store: &Store,
    published: &crate::store::Published,
    writing: &Writing<'_>,
    floor: Floor,
    blocks: &[(u32, &index::Block)],
    mut boundary: F,
    written: &mut Vec<Written>,
) -> Result<(), StoreError> {
    let mut held = Vec::new();
    let first = match floor {
        Floor::State => {
            held.extend(published.writes(published.drained()));
            crate::prune::leased_floor(store, published.window(store).start)
        }
        Floor::Bodies => {
            if let (Some((from, _)), Some((to, _))) = (blocks.first(), blocks.last()) {
                let mask = packed::TOP - 1;
                let limits = from & !mask..=to | mask;
                let files = &published.catalogue;
                held.extend(crate::availability::filed_bodies(files, &limits));
                // A drain publishes occurrences before closing writes the bodies.
                for kind in files
                    .kinds()
                    .filter(|kind| kind.is_derived() && crate::prune::holds_bodies(kind))
                {
                    held.extend(
                        files
                            .overlapping(kind, &limits)
                            .map(|(_, kept)| kept.record().range.blocks()),
                    );
                }
            }
            crate::prune::first_body(store, published)
        }
    };
    let skip = blocks.partition_point(|(number, _)| *number < first);
    let mut pending = blocks.get(skip..).expect("the partition lies in the batch");
    for group in pending.chunk_by(|left, right| left.0.checked_add(1) == Some(right.0)) {
        let start = group.first().expect("a run is nonempty").0;
        let end = group.last().expect("a run is nonempty").0;
        held.push(start..=end);
    }
    held.sort_unstable_by_key(|range| *range.start());
    held.dedup_by(|next, prior| crate::availability::merge_adjacent(next, prior));
    for range in held {
        let start = first.max(*range.start());
        let end = *range.end();
        // Bound: consume all incoming blocks of one disjoint span at each step.
        while let Some(&(number, _)) = pending.first().filter(|(number, _)| *number <= end) {
            let span = span(number, start, end);
            let count = pending.partition_point(|(at, _)| at <= span.end());
            let (input, rest) =
                pending.split_at_checked(count).expect("the partition lies in the batch");
            pending = rest;
            let batch = Batch::try_new(input.iter().copied(), floor, &mut boundary)?;
            emit(writing, &published.catalogue, floor, &Range::Changes(span), &batch, written)?;
        }
    }
    Ok(())
}

fn span(number: u32, start: u32, end: u32) -> RangeInclusive<u32> {
    let mut width = packed::TOP;
    // Bound: halve to one segment, clipping a partial segment to held blocks.
    loop {
        let mask = width - 1;
        let low = number & !mask;
        let high = number | mask;
        if width == crate::limits::SEGMENT_BLOCKS || low >= start && high <= end {
            return low.max(start)..=high.min(end);
        }
        width /= 2;
    }
}

enum Input<'input> {
    File(&'input crate::pin::Kept),
    Batch(&'input [crate::file::Row]),
}

struct Piece<'input> {
    key: packed::RegionKey,
    domain: crate::file::Domain,
    input: Input<'input>,
}

impl Piece<'_> {
    fn joins(&self, next: &Self) -> bool {
        let changes = self.key.role == RegionRole::IndexChanges && next.key.role == self.key.role;
        changes
            && next.key.entry == self.key.entry
            && self.domain.last.checked_add(1) == Some(next.domain.first)
    }
}

fn inputs<'input>(
    catalogue: &'input crate::store::Catalogue,
    floor: Floor,
    span: &Range,
    incoming: &'input Batch,
) -> Result<Vec<Piece<'input>>, StoreError> {
    let mut pieces = Vec::new();
    for kind in catalogue.kinds().filter(|kind| kind.is_derived()) {
        let Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry)) = kind else {
            unreachable!("a derived kind names an Index entry")
        };
        if index::identity::decode(entry)?.0.floor() != floor {
            continue;
        }
        for (_, kept) in catalogue.range(kind, span.blocks()) {
            let source = &kept.record().range;
            if source.blocks().end() > span.blocks().end() {
                continue;
            }
            // Only a declaration boundary packs a snapshot with its changes.
            if let Range::Snapshot(at) = source
                && catalogue
                    .range(
                        &Kind::Storage(Storage::Changes(entry.clone())),
                        *span.blocks().start()..=*at,
                    )
                    .next_back()
                    .is_none_or(|(_, input)| input.record().file != kept.record().file)
            {
                continue;
            }
            pieces.push(Piece {
                key: packed::RegionKey::of(kind, source),
                domain: crate::file::domain(kind, source),
                input: Input::File(kept),
            });
        }
    }
    pieces.extend(incoming.regions().map(|(key, domain, rows)| Piece {
        key: key.clone(),
        domain,
        input: Input::Batch(rows),
    }));
    pieces.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    Ok(pieces)
}

fn emit(
    writing: &Writing<'_>,
    catalogue: &crate::store::Catalogue,
    floor: Floor,
    span: &Range,
    incoming: &Batch,
    written: &mut Vec<Written>,
) -> Result<(), StoreError> {
    let binding =
        packed::Binding { chain: writing.chain, kind: packed::Kind::Index, range: span.clone() };
    let pieces = inputs(catalogue, floor, span, incoming)?;
    if pieces.is_empty() {
        return Ok(());
    }
    let mut encoded = Vec::new();
    let output = close::write_kind(writing, &binding, |mut packed| {
        for interval in pieces.chunk_by(Piece::joins) {
            let first = interval.first().expect("an interval is not empty");
            let last = interval.last().expect("an interval is not empty");
            let domain = crate::file::Domain { first: first.domain.first, last: last.domain.last };
            let key = &first.key;
            let entry = key.entry.as_ref().expect("an Index region names its entry");
            let (kind, range) = if key.role == RegionRole::IndexSnapshot {
                (Storage::Snapshot(entry.clone()), Range::Snapshot(key.from))
            } else {
                (Storage::Changes(entry.clone()), Range::Changes(domain.blocks()))
            };
            let kind = Kind::Storage(kind);
            let mut pins = Vec::new();
            let mut batches = Vec::new();
            for piece in interval {
                match piece.input {
                    Input::File(kept) => pins.push(kept.held(&writing.chain, &kind)),
                    Input::Batch(rows) => batches.push((piece.domain, rows)),
                }
            }
            let (next, facts) = packed.append(
                key.clone(),
                domain,
                packed::Arrays::Absent,
                raw::paged::Source::Index(close::merge::Occurrences {
                    pins: &pins,
                    batches: &batches,
                }),
            )?;
            packed = next;
            encoded.push(Encoded {
                kind,
                range,
                region: facts.region,
                counts: close::snapshot::Counts::new(),
            });
        }
        Ok(packed)
    })?;
    written.extend(close::finished(output, encoded)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use core::ops::RangeInclusive;

    use parity_scale_codec::Encode as _;
    use shukuzo_core::merkle::Entry;

    use crate::close::occurrences::{emit, join};
    use crate::file::Range;
    use crate::import::index::identity::{Floor, Occurrence};
    use crate::import::index::{Batch, Block, Rows};
    use crate::store::Catalogue;

    fn fill<I: Iterator<Item = RangeInclusive<u32>>>(ranges: I) -> Vec<(Range, crate::File)> {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open_with_blocks_per_file(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
            96,
        );
        let entries = [
            (
                Occurrence::Signers.entry(&crate::close::tests::kept_account_index()).unwrap(),
                vec![1_u8; 32].encode(),
            ),
            (
                Occurrence::Hashes.entry(&Entry::Extrinsics).unwrap(),
                Occurrence::hash_prefix(&[2; 32]).as_slice().encode(),
            ),
            (Occurrence::Calls.entry(&Entry::Extrinsics).unwrap(), vec![3_u8, 4].encode()),
        ];
        let root = &store.core().directory;
        let body = shukuzo_test_support::history::empty_body();
        for blocks in ranges {
            let mut written = Vec::new();
            let mut incoming = Vec::new();
            for number in blocks.clone() {
                let rows = entries.each_ref().map(|(entry, member)| {
                    let items = vec![u8::try_from(number % 32).unwrap(), 0];
                    (entry.clone(), Rows::Ready([(member.clone(), items)].into()))
                });
                incoming.push((number, Block(rows.into())));
                written.push(
                    crate::close::gap::prepare_body(
                        &store,
                        root,
                        number,
                        sp_storage::StateVersion::V1,
                        &body,
                    )
                    .unwrap(),
                );
            }
            crate::close::occurrences::replace(
                &store,
                root,
                incoming.iter().map(|(number, block)| (*number, block)),
                Floor::Bodies,
                &mut written,
            )
            .unwrap();
            assert!(
                crate::close::gap::record(&store, written, None, |_, _, _, _, _| Ok(())).unwrap()
            );
        }
        let facts = store.core().facts();
        let [signers, hashes, calls] = entries.map(|(entry, _)| {
            let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(entry));
            facts
                .catalogue
                .range(&kind, ..)
                .map(|(_, kept)| (kept.record().range.clone(), kept.record().file))
                .collect::<Vec<_>>()
        });
        assert_eq!(hashes, signers);
        assert_eq!(calls, signers);
        signers
    }

    #[test]
    fn descending_bodies_write_the_same_occurrence_files() {
        let blocks = 128..=191;
        let direct = fill(core::iter::once(blocks.clone()));
        assert_eq!(direct.len(), 1);
        assert_eq!(direct.first().unwrap().0, Range::Changes(blocks.clone()));
        let one = |block| block..=block;
        assert_eq!(fill(blocks.clone().rev().map(one)), direct);
        assert_eq!(fill(blocks.map(one)), direct);
    }

    #[test]
    fn occurrence_spans_split_inside_a_unit() {
        let top = crate::file::packed::TOP;
        let first = top / 96 * 96;
        let last = first + 95;
        let files = fill(core::iter::once(first..=last));
        let spans: Vec<_> = files.into_iter().map(|(range, _)| range.blocks()).collect();
        assert_eq!(spans, [first..=top - 1, top..=last]);
    }

    #[test]
    fn unaligned_occurrences_match_a_direct_write() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open_pruned(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
            4096,
            crate::pruning::Pruning { states: None, blocks: core::num::NonZeroU32::new(150) },
        );
        let writing = crate::close::Writing::try_new(&store).unwrap();
        let entry = Occurrence::Signers.entry(&crate::close::tests::kept_account_index()).unwrap();
        let incoming = |blocks: RangeInclusive<u32>| {
            blocks
                .map(|block| {
                    let members = [0, block % 3 + 1].map(|id| {
                        (
                            vec![u8::try_from(id).unwrap(); 32].encode(),
                            vec![u8::try_from(block % 32).unwrap(), 0],
                        )
                    });
                    (block, Block([(entry.clone(), Rows::Ready(members.into()))].into()))
                })
                .collect::<Vec<_>>()
        };
        let write = |blocks, files: &Catalogue, rows| {
            let blocks_in = incoming(rows);
            let batch = Batch::try_new(
                blocks_in.iter().map(|(number, block)| (*number, block)),
                Floor::Bodies,
                |_, _| unreachable!(),
            )
            .unwrap();
            let mut written = Vec::new();
            emit(&writing, files, Floor::Bodies, &Range::Changes(blocks), &batch, &mut written)
                .unwrap();
            written.pop().unwrap()
        };
        let install = |files: &mut Catalogue, input: crate::close::Written| {
            let key = (input.kind, *input.record.range.blocks().start());
            let _files = store.core().files.read();
            let kept = crate::pin::Kept::try_new(store.core(), &key, input.record).unwrap();
            files.insert(key, kept);
        };
        let direct = write(5..=119, &Catalogue::default(), 5..=119);
        let pieces = [5..=43, 44..=77, 78..=119];
        for incoming in &pieces {
            let mut files = Catalogue::default();
            for blocks in pieces.iter().filter(|piece| *piece != incoming) {
                let input = write(blocks.clone(), &files, blocks.clone());
                install(&mut files, input);
            }
            let joined = write(5..=119, &files, incoming.clone());
            assert_eq!(joined.record.file, direct.record.file);
        }

        // The state archive spans the hole. The body floor rises between two repairs.
        let mut published = store.core().facts();
        published.complete = Some(0);
        for range in [401..=415, 416..=447, 448..=479, 480..=500] {
            install(&mut published.catalogue, write(range.clone(), &Catalogue::default(), range));
        }
        for (head, range) in [(500, 390..=400), (535, 386..=389)] {
            published.committed =
                Some(crate::store::CommittedHead::new(head, &sp_core::H256::zero()));
            published.held = crate::state::held::tests::over(head);
            let next = range.end() + 1;
            let blocks = incoming(range);
            let rows: Vec<_> = blocks.iter().map(|(at, block)| (*at, block)).collect();
            let mut written = Vec::new();
            join(
                &store,
                &published,
                &writing,
                Floor::Bodies,
                &rows,
                |_, _| unreachable!(),
                &mut written,
            )
            .unwrap();
            let merged = written.pop().unwrap();
            assert!(published.catalogue.remove_mut(&(merged.kind.clone(), next)));
            install(&mut published.catalogue, merged);
        }
        let direct = write(386..=415, &Catalogue::default(), 386..=415);
        let kept = published.catalogue.get(&(direct.kind, 386)).unwrap();
        assert_eq!(kept.record().file, direct.record.file);

        let mut files = Catalogue::default();
        install(&mut files, write(6000..=6500, &Catalogue::default(), 6000..=6500));
        let incoming = write(5120..=6143, &files, 5120..=5999);
        assert_eq!(incoming.record.range, Range::Changes(5120..=5999));
    }
}
