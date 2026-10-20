//! Small closes: the kept segments of one drained generation or one execution interval.

use crate::changes::Changes;
use crate::close::{Encoded, Flush, Written, snapshot};
use crate::file::{self, Chain, Kind, Range, Storage, raw};
use crate::generation::{self, KeyRef};
use crate::{Store, StoreError};
use shukuzo_core::merkle::{Element, Entry, Key, StorageBytes};
use std::path::Path;
use std::sync::Arc;

pub(crate) mod merkle;

/// One storage row of a segment: its key within its entry, its block and its value.
pub(crate) struct Row<'changes> {
    pub key: &'changes [u8],
    pub block: u32,
    pub value: Option<StorageBytes<&'changes [u8]>>,
}

/// An entry a segment's blocks write, named by their own bytes.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Named<'bytes> {
    Main(Key<&'bytes [u8]>),
    Child(&'bytes [u8]),
}

impl Named<'_> {
    pub(crate) fn entry(&self) -> Entry {
        match self {
            Self::Main(key) => Entry::Main(key.clone().into_owned()),
            Self::Child(child) => Entry::Child(Box::from(*child)),
        }
    }
}

/// Where a run's rows are.
#[derive(Clone, Copy)]
enum Source<'changes> {
    /// A block's main rows, or those of its child namespace at this position.
    Storage { changes: &'changes Changes, child: Option<usize> },
    /// A block's Merkle changes.
    Merkle(&'changes Changes),
}

/// Rows of one block in key order, each key once.
#[derive(Clone)]
pub(crate) struct Run<'changes> {
    source: Source<'changes>,
    rows: core::ops::Range<usize>,
}

impl<'changes> Run<'changes> {
    fn block(&self) -> u32 {
        match self.source {
            Source::Storage { changes, child: _ } | Source::Merkle(changes) => changes.number(),
        }
    }

    fn row(&self, at: usize) -> Row<'changes> {
        match self.source {
            Source::Storage { changes, child } => {
                let index = match child {
                    None => changes.main().item(at),
                    Some(child) => changes.child(child).1.item(at),
                };
                let KeyRef::Storage { child: _, key } = generation::key(changes, index) else {
                    unreachable!("a storage index names a storage row")
                };
                Row { key, block: changes.number(), value: generation::value(changes, index) }
            }
            Source::Merkle(changes) => {
                let crate::changes::MerkleRow { key, value } = changes.merkle(at);

                Row { key, block: changes.number(), value }
            }
        }
    }
}

/// The main rows of `changes` by entry, in key order: each entry's keys are adjacent.
fn main_runs(changes: &Changes) -> impl Iterator<Item = (Key<&[u8]>, Run<'_>)> {
    let main = changes.main();
    let mut at = 0;
    core::iter::from_fn(move || {
        let (key, _) = main.get(at)?;
        let entry = Entry::of(key);
        let end = match entry {
            Key::Short(_) => at + 1,
            Key::Prefix(_) | Key::ChildRoots => {
                main.partition_point(|next| next < entry.bytes() || next.starts_with(entry.bytes()))
            }
        };
        let run = Run { source: Source::Storage { changes, child: None }, rows: at..end };
        at = end;
        Some((entry, run))
    })
}

/// Which main entries of a block a selection takes.
#[derive(Clone, Copy)]
enum Shape {
    Prefix,
    Short,
}

/// The main entries of one block that are, or are not, prefixes, apart from the child roots.
fn prefix_runs(changes: &Changes, shape: Shape) -> impl Iterator<Item = (Key<&[u8]>, Run<'_>)> {
    main_runs(changes)
        .filter(move |(entry, _)| matches!(entry, Key::Prefix(_)) == matches!(shape, Shape::Prefix))
        .filter(|(entry, _)| !matches!(entry, Key::ChildRoots))
}

/// The entries of one block in entry order, with their rows.
fn block_runs(changes: &Changes) -> impl Iterator<Item = (Named<'_>, Run<'_>)> {
    prefix_runs(changes, Shape::Prefix)
        .chain(prefix_runs(changes, Shape::Short))
        .chain(main_runs(changes).filter(|(entry, _)| matches!(entry, Key::ChildRoots)))
        .map(|(entry, run)| (Named::Main(entry), run))
        .chain(changes.children().enumerate().filter(|(_, (_, rows))| !rows.is_empty()).map(
            move |(at, (child, rows))| {
                (
                    Named::Child(child),
                    Run {
                        source: Source::Storage { changes, child: Some(at) },
                        rows: 0..rows.len(),
                    },
                )
            },
        ))
}

/// Folds `each` over every entry `blocks` write, in entry order, with that entry's runs in block
/// order. It holds one cursor per block, so its memory does not grow with the rows.
pub(crate) fn entries<'blocks, T>(
    blocks: &'blocks [Arc<Changes>],
    mut folded: T,
    mut each: impl FnMut(T, &Named<'blocks>, &[Run<'blocks>]) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    let mut cursors: Vec<_> = blocks.iter().map(|changes| block_runs(changes).peekable()).collect();
    let mut runs = Vec::with_capacity(blocks.len());
    while let Some(next) =
        cursors.iter_mut().filter_map(|cursor| cursor.peek().map(|(entry, _)| entry.clone())).min()
    {
        runs.clear();
        runs.extend(
            cursors
                .iter_mut()
                .filter_map(|cursor| cursor.next_if(|(entry, _)| *entry == next))
                .map(|(_, run)| run),
        );
        folded = each(folded, &next, &runs)?;
    }
    Ok(folded)
}

/// The rows of `runs` in key and block order.
pub(crate) fn rows<'changes>(
    runs: &[Run<'changes>],
) -> impl Iterator<Item = Row<'changes>> + use<'changes> {
    use core::cmp::Reverse;
    let mut heap = std::collections::BinaryHeap::with_capacity(runs.len());
    let runs = Vec::from(runs);
    for (at, run) in runs.iter().enumerate() {
        if !run.rows.is_empty() {
            heap.push(Reverse(Next {
                key: run.row(run.rows.start).key,
                block: run.block(),
                run: at,
                row: run.rows.start,
            }));
        }
    }
    core::iter::from_fn(move || {
        let Reverse(Next { key: _, block: _, run: at, row }) = heap.pop()?;
        let run = runs.get(at).expect("a heap entry names one of the runs");
        if row + 1 < run.rows.end {
            heap.push(Reverse(Next {
                key: run.row(row + 1).key,
                block: run.block(),
                run: at,
                row: row + 1,
            }));
        }
        Some(run.row(row))
    })
}

/// The next row of one run, ordered by key, block and run.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Next<'changes> {
    key: &'changes [u8],
    block: u32,
    run: usize,
    row: usize,
}

/// The segment's Merkle changes in key and block order, with one cursor per block.
pub(crate) fn merkle_rows(blocks: &[Arc<Changes>]) -> impl Iterator<Item = Row<'_>> {
    let runs: Vec<_> = merkle_runs(blocks).collect();
    rows(&runs)
}

fn merkle_runs(blocks: &[Arc<Changes>]) -> impl Iterator<Item = Run<'_>> {
    blocks
        .iter()
        .map(|changes| Run { source: Source::Merkle(changes), rows: 0..changes.merkle_len() })
}

/// Writes one row to the native sink.
fn emit(sink: &mut raw::paged::Sink<'_>, row: &Row<'_>) -> Result<(), StoreError> {
    let Row { key, block, value } = *row;
    sink(raw::storage(key, block, value, raw::storage_bytes(key, value.as_ref())?)?)
}

/// The rows of a Merkle region: each parent element at `before`, placed among the blocks' Merkle
/// changes by key.
fn merkle_region(
    sink: &mut raw::paged::Sink<'_>,
    blocks: &[Arc<Changes>],
    parents: impl Iterator<Item = Result<Element, StoreError>>,
    before: u32,
) -> Result<(), StoreError> {
    let mut changes = merkle_rows(blocks).peekable();
    for parent in merkle::positions(parents) {
        let parent = parent?;
        while let Some(row) = changes.next_if(|row| row.key < parent.element().key()) {
            emit(sink, &row)?;
        }
        let element = Row {
            key: parent.element().key(),
            block: before,
            value: Some(parent.element().value()),
        };
        emit(sink, &element)?;
    }
    for row in changes {
        emit(sink, &row)?;
    }
    Ok(())
}

/// One paged region of `runs` for `kind` and `range`, over `domain`.
fn region<'packed>(
    packed: file::packed::Packed<'packed>,
    kind: &Kind,
    range: &Range,
    domain: file::Domain,
    runs: &[Run<'_>],
) -> Result<(file::packed::Packed<'packed>, u64), StoreError> {
    let count = runs
        .iter()
        .map(|run| u64::try_from(run.rows.len()).expect("a row count fits in 64 bits"))
        .sum();
    let key = file::packed::RegionKey::of(kind, range);
    // A trie's region within one segment forms arrays and uses no Keys dictionary: the range
    // merges it away. A segment region spanning several segments keeps every version inline, as
    // a Merkle segment does, whose range merges its rows.
    let arrays = if file::trie(kind)
        && domain.first / crate::store::SEGMENT_BLOCKS == domain.last / crate::store::SEGMENT_BLOCKS
    {
        file::packed::Arrays::Formed
    } else {
        file::packed::Arrays::Absent
    };
    let (packed, _) = packed.append(
        key,
        domain,
        arrays,
        raw::paged::Source::Rows(&mut |sink| {
            for row in rows(runs) {
                emit(sink, &row)?;
            }
            Ok(())
        }),
    )?;
    Ok((packed, count))
}

/// Writes the segments of `blocks` into `directory`: one packed Changes file holding a region of
/// each entry they write, and one Merkle file whose rows at the block before `blocks` are
/// `parent`, the full inventory, then each block's Merkle changes. Both stream their rows from
/// the parent cursor and blocks. Each call of `parent` supplies a fresh ordered stream of the
/// preceding block's canonical positioned elements. Each file reaches stable storage as
/// `flush` says; none of them is recorded.
pub(crate) fn write<I: Iterator<Item = Result<Element, StoreError>>>(
    store: &Store,
    directory: &Path,
    flush: Flush,
    blocks: &[Arc<Changes>],
    mut parent: impl FnMut() -> Result<I, StoreError>,
) -> Result<Vec<Written>, StoreError> {
    let (Some(first), Some(last)) = (blocks.first(), blocks.last()) else {
        unreachable!("a segment is written for at least one block");
    };
    let (first, last) = (first.number(), last.number());
    let before = first
        .checked_sub(1)
        .expect("genesis is never in a segment, so its first block has a parent");
    let range = Range::Changes(first..=last);
    let chain = store.chain().genesis_hash();
    let writing = super::Writing::new(store)?;
    let mut encoded = Vec::new();
    let mut logical = Vec::new();
    let changes_output = super::write_kind_in(
        &writing,
        directory,
        flush,
        &file::packed::Binding { chain, kind: file::packed::Kind::Changes, range: range.clone() },
        |packed| {
            entries(blocks, packed, |packed, entry, runs| {
                let entry = entry.entry();
                let kind = Kind::Storage(Storage::Changes(entry.clone()));
                let segment = Range::Segment(first..=last);
                let domain = file::Domain { first, last };
                let (packed, count) = region(packed, &kind, &range, domain, runs)?;
                encoded.push(Encoded { kind, range: segment, counts: snapshot::Counts::new() });
                logical.push((entry, count));
                Ok(packed)
            })
        },
    )?;
    let mut written = super::finished(changes_output, encoded)?;
    let kind = Kind::Chain(Chain::Merkle);
    let segment = Range::Segment(first..=last);
    let merkle_output = super::write_kind_in(
        &writing,
        directory,
        flush,
        &file::packed::Binding { chain, kind: file::packed::Kind::Merkle, range: range.clone() },
        |packed| {
            let key = file::packed::RegionKey::of(&kind, &range);
            let (packed, _) = packed.append(
                key,
                file::Domain { first: before, last },
                file::packed::Arrays::Absent,
                raw::paged::Source::Rows(&mut |sink| {
                    merkle_region(sink, blocks, parent()?, before)
                }),
            )?;
            Ok(packed)
        },
    )?;
    let mut segment = super::finished(
        merkle_output,
        vec![Encoded { kind, range: segment, counts: snapshot::Counts::new() }],
    )?;
    // reason: the range merge finds the entries its segments hold through their Merkle records.
    let logical = file::LogicalWrites::new(logical)?;
    for merkle in &mut segment {
        merkle.record.writes = logical.clone();
    }
    written.extend(segment);
    Ok(written)
}
