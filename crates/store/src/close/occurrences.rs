use core::ops::RangeInclusive;

use crate::close::{self, Encoded, Replacement, Writing, Written};
use crate::file::packed::{self, RegionRole};
use crate::file::{Kind, Range, Storage, raw};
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
    join(
        store,
        &published.published,
        &writing,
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
    )
}

pub(crate) fn imported(
    store: &Store,
    write: &redb::WriteTransaction,
    next: &mut crate::store::Published,
    number: u32,
    block: &index::Block,
) -> Result<(), StoreError> {
    let published = store.core().published.load_full();
    let writing = Writing::try_new(store)?;
    let mut output = Vec::new();
    join(
        store,
        &published.published,
        &writing,
        &[(number, block)],
        |_, _| Err(StoreError::InvalidSource),
        &mut output,
    )?;
    let mut written = Vec::with_capacity(output.len());
    for Written { kind, record, blocks: _, points: _ } in output {
        let removed = close::removed_after(
            store.core(),
            &published,
            &kind,
            record.range.blocks(),
            core::iter::empty(),
        )?;
        written.push(Replacement { kind, record, removed });
    }
    if !written.is_empty() {
        close::synced(writing.directory, &store.core().writes);
    }
    close::gap::install(
        store,
        &mut written,
        next,
        &mut write.open_table(crate::store::FILES)?,
        &mut write.open_table(crate::store::CATALOGUE_REVISION)?,
    )
}

/// The largest aligned span of kept writes around each incoming block.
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
    blocks: &[(u32, &index::Block)],
    mut boundary: F,
    written: &mut Vec<Written>,
) -> Result<(), StoreError> {
    let Some(&(end, _)) = blocks.last() else { return Ok(()) };
    let first = crate::prune::leased_floor(store, published.window(store).start);
    let start = first.max(published.first_write());
    let skip = blocks.partition_point(|(number, _)| *number < start);
    let mut pending = blocks.get(skip..).expect("the partition lies in the batch");
    // Bound: each step consumes all incoming blocks of one disjoint span.
    while let Some(&(number, _)) = pending.first() {
        let span = span(number, start, end);
        let count = pending.partition_point(|(at, _)| at <= span.end());
        let (input, rest) =
            pending.split_at_checked(count).expect("the partition lies in the batch");
        pending = rest;
        let batch = Batch::try_new(input.iter().copied(), &mut boundary)?;
        emit(writing, &published.catalogue, &Range::Changes(span), &batch, written)?;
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
    span: &Range,
    incoming: &'input Batch,
) -> Vec<Piece<'input>> {
    let mut pieces = Vec::new();
    for kind in catalogue.kinds().filter(|kind| kind.is_derived()) {
        let Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry)) = kind else {
            unreachable!("a derived kind names an Index entry")
        };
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
    pieces
}

fn emit(
    writing: &Writing<'_>,
    catalogue: &crate::store::Catalogue,
    span: &Range,
    incoming: &Batch,
    written: &mut Vec<Written>,
) -> Result<(), StoreError> {
    let binding =
        packed::Binding { chain: writing.chain, kind: packed::Kind::Index, range: span.clone() };
    let pieces = inputs(catalogue, span, incoming);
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

    use crate::close::occurrences::{emit, join};
    use crate::file::Range;
    use crate::import::index::identity::Occurrence;
    use crate::import::index::{Batch, Block, Rows};
    use crate::store::Catalogue;

    #[test]
    fn occurrence_spans_split_inside_a_unit() {
        let top = crate::file::packed::TOP;
        let first = top / 96 * 96;
        let last = first + 95;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open_with_blocks_per_file(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
            96,
        );
        let writing = crate::close::Writing::try_new(&store).unwrap();
        let entry = Occurrence::Signers.entry(&crate::close::tests::kept_account_index()).unwrap();
        let block = Block([(entry, Rows::Ready(Default::default()))].into());
        let blocks: Vec<_> = (first..=last).map(|number| (number, &block)).collect();
        let mut written = Vec::new();
        join(&store, &store.core().facts(), &writing, &blocks, |_, _| unreachable!(), &mut written)
            .unwrap();
        let spans: Vec<_> = written.iter().map(|file| file.record.range.blocks()).collect();
        assert_eq!(spans, [first..=top - 1, top..=last]);
    }

    #[test]
    fn unaligned_occurrences_match_a_direct_write() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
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
                |_, _| unreachable!(),
            )
            .unwrap();
            let mut written = Vec::new();
            emit(&writing, files, &Range::Changes(blocks), &batch, &mut written).unwrap();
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

        let mut files = Catalogue::default();
        install(&mut files, write(6000..=6500, &Catalogue::default(), 6000..=6500));
        let incoming = write(5120..=6143, &files, 5120..=5999);
        assert_eq!(incoming.record.range, Range::Changes(5120..=5999));
    }
}
