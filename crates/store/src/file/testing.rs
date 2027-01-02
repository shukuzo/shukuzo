//! Writing and reading whole files for tests, through the same packed writer and reader that
//! closing and kept reads use.

use std::sync::Arc;
use std::{fs, io};

use shukuzo_core::merkle::Entry;
use sp_core::H256;

use crate::StoreError;
use crate::file::packed::{self, RegionKey, RegionRole};
use crate::file::{Chain, File, Input, Kind, Range, Row, Storage, domain, raw};

/// Writes rows for cross-crate test construction.
pub fn write_test(
    output: &mut fs::File,
    pending: &std::path::Path,
    chain: &crate::chain::Chain,
    kind: &Kind,
    range: &Range,
    rows: &[Row],
    allowance: usize,
) -> Result<File, StoreError> {
    let declared = Declared {
        chain: chain.genesis_hash(),
        kind,
        range,
        blocks_per_file: chain.blocks_per_file(),
    };
    Ok(write_test_claim(output, pending, &declared, rows, allowance)?.file)
}

/// What a test file declares in its binding.
#[derive(Clone, Copy)]
pub(crate) struct Declared<'declared> {
    /// The genesis hash of the file's chain.
    pub chain: H256,
    /// The file's kind.
    pub kind: &'declared Kind,
    /// The file's range.
    pub range: &'declared Range,
    /// The blocks of one file of the chain.
    pub blocks_per_file: u32,
}

pub(crate) fn write_test_claim(
    output: &mut fs::File,
    pending: &std::path::Path,
    declared: &Declared<'_>,
    rows: &[Row],
    allowance: usize,
) -> Result<raw::Claim, StoreError> {
    let Declared { chain, kind, range, blocks_per_file } = *declared;
    let binding = packed::Binding { chain, kind: packed::Kind::of(kind), range: range.clone() };
    let bytes = binding.bytes(blocks_per_file);
    let domain = domain(kind, range);
    let writer = packed::Packed::try_new(pending, &bytes, binding.domain(), allowance, output)?;
    let key = RegionKey::of(kind, range);
    let selected = rows.iter().filter(|row| domain.blocks().contains(&row.block));
    let writer = if crate::file::trie(kind) {
        writer.train_keys(|sampling| {
            sampling.region(
                crate::file::payload_kind(kind),
                domain,
                raw::paged::Source::Rows(&mut |sink| feed(selected.clone(), sink)),
            )
        })?
    } else {
        writer
    };
    let (writer, _) = writer.append(
        key,
        domain,
        packed::Arrays::Absent,
        raw::paged::Source::Rows(&mut |sink| feed(selected.clone(), sink)),
    )?;
    Ok(writer.finish()?.0)
}

/// Hands each of `rows` to `sink`, in order.
fn feed<'rows>(
    rows: impl Iterator<Item = &'rows Row>,
    sink: &mut raw::paged::Sink<'_>,
) -> Result<(), StoreError> {
    for row in rows.cloned() {
        sink(row)?;
    }
    Ok(())
}

/// A file read whole for a test: what it holds, its rows, and the charge for them.
#[derive(Debug)]
pub struct ReadFile {
    /// The kind the file's header names.
    pub kind: Kind,
    /// The range the file's header names.
    pub range: Range,
    /// Every row of the file, in block order.
    pub rows: Vec<Row>,
    /// The charge for the rows.
    pub charge: shukuzo_core::memory::Charge,
}

/// Reads rows for cross-crate test assertions using the same native boundary.
/// A kept `pin::Reader` exposes no raw descriptor, so the bytes are read from a private copy.
pub fn read_test<Seekable: io::Read + io::Seek>(
    input: &mut Seekable,
    chain: &crate::chain::Chain,
    budget: &Arc<shukuzo_core::memory::Budget>,
) -> Result<ReadFile, StoreError> {
    read_rows_test(input, chain, budget, None)
}

/// Reads the catalogue-selected region of a packed test file.
pub fn read_selected_test<Seekable: io::Read + io::Seek>(
    input: &mut Seekable,
    chain: &crate::chain::Chain,
    budget: &Arc<shukuzo_core::memory::Budget>,
    source: (&Kind, u32),
) -> Result<ReadFile, StoreError> {
    read_rows_test(input, chain, budget, Some(source))
}

fn read_rows_test<Seekable: io::Read + io::Seek>(
    input: &mut Seekable,
    chain: &crate::chain::Chain,
    budget: &Arc<shukuzo_core::memory::Budget>,
    source: Option<(&Kind, u32)>,
) -> Result<ReadFile, StoreError> {
    io::Seek::rewind(input).map_err(StoreError::Read)?;
    let mut copy =
        tempfile::tempfile().map_err(crate::error::access(std::path::Path::new("copy")))?;
    let _ = io::copy(input, &mut copy).map_err(StoreError::Write)?;
    io::Seek::rewind(&mut copy).map_err(StoreError::Read)?;
    let file = File::import(&mut copy).map_err(StoreError::Read)?;
    let mut charge = budget.charge(0)?;
    let (reader, (kind, range, _)) = native_at(
        copy,
        &file,
        &chain.genesis_hash(),
        &mut charge,
        chain.blocks_per_file(),
        source,
    )?;
    let mut rows = raw::paged::rows::BlockRows::new(
        reader,
        domain(&kind, &range).blocks(),
        None,
        crate::generation::Direction::Forward,
    );
    let workspace = rows.block_scan_bytes()?;
    charge.grow(workspace)?;
    let mut output = Vec::new();
    loop {
        let Some(page_bytes) = rows.next_bytes(&|| false)? else { break };
        charge.grow(page_bytes)?;
        let Some(page) = rows.read(workspace + page_bytes)? else { break };
        charge.grow(
            3 * page.len() * size_of::<Row>() + page.iter().map(Row::capacity).sum::<usize>(),
        )?;
        output.extend(page);
        charge.shrink(page_bytes);
    }
    charge.shrink(workspace);
    Ok(ReadFile { kind, range, rows: output, charge })
}

/// Parses the native declaration only after the caller authenticated the complete file bytes.
pub(crate) fn native(
    input: fs::File,
    identity: &File,
    chain: &H256,
    charge: &mut shukuzo_core::memory::Charge,
    blocks_per_file: u32,
) -> Result<(raw::Pages<'static>, (Kind, Range, u32)), StoreError> {
    native_at(input, identity, chain, charge, blocks_per_file, None)
}

pub(crate) fn native_at(
    input: fs::File,
    identity: &File,
    chain: &H256,
    charge: &mut shukuzo_core::memory::Charge,
    blocks_per_file: u32,
    source: Option<(&Kind, u32)>,
) -> Result<(raw::Pages<'static>, (Kind, Range, u32)), StoreError> {
    let allowance = match charge.budget() {
        Some(budget) => budget.remaining(),
        None => usize::MAX,
    };
    let (mut directory, declared, crc) =
        crate::replay::declared(&input, identity.bytes(), chain, blocks_per_file, allowance)?;
    let mut selected = None;
    let mut dictionary = None;
    let mut catalogued: u32 = 0;
    directory.visit(&input, |region| {
        let key = region.key();
        let Some(kind) = catalogue_kind(key, &declared.range) else {
            dictionary = region.dictionary().map(raw::paged::Keys::At);
            return Ok(());
        };
        catalogued += 1;
        if source.is_some_and(|(wanted, from)| *wanted != kind || from != key.from) {
            return Ok(());
        }
        if packed::Kind::of(&kind) != declared.kind {
            return Err(StoreError::BindingMismatch);
        }
        let range = if matches!(key.role, RegionRole::Snapshot | RegionRole::IndexSnapshot)
            || matches!(key.role, RegionRole::Merkle | RegionRole::Bodies)
                && matches!(declared.range, Range::Snapshot(_))
        {
            Range::Snapshot(key.from)
        } else {
            Range::Changes(key.from..=region.domain().last)
        };
        selected = Some((region.clone(), kind, range));
        Ok(())
    })?;
    assert!(
        source.is_some() || catalogued == 1,
        "a test reads a shared file with its catalogue key"
    );
    let Some((region, kind, range)) = selected else { return Err(StoreError::MissingRegion) };
    charge.grow(crate::file::READ_BYTES.max(region.read_bytes()?))?;
    let mut reader = raw::Pages::open(
        Input::Shared(Arc::new(input)),
        region.base(),
        region.descriptor()?.clone(),
        dictionary,
        allowance,
        None,
    )?;
    reader.add_reads(&directory.reads);
    Ok((reader, (kind, range, crc)))
}

/// The catalogue kind that names this region, or none for the dictionary.
fn catalogue_kind(key: &RegionKey, range: &Range) -> Option<Kind> {
    // reason: directory validation checks the entry for each role that needs one.
    let entry = || key.entry.clone().expect("a validated key holds its role's entry");
    Some(match key.role {
        RegionRole::Changes | RegionRole::IndexChanges => Kind::Storage(Storage::Changes(entry())),
        RegionRole::Snapshot | RegionRole::IndexSnapshot => {
            Kind::Storage(Storage::Snapshot(entry()))
        }
        RegionRole::Merkle => Kind::Chain(Chain::Merkle),
        RegionRole::Block => Kind::Chain(Chain::Block),
        RegionRole::Bodies => Kind::Storage(match range {
            Range::Snapshot(_) => Storage::Snapshot(Entry::Extrinsics),
            Range::Changes(_) | Range::Segment(_) => Storage::Changes(Entry::Extrinsics),
        }),
        RegionRole::Dictionary => return None,
    })
}
