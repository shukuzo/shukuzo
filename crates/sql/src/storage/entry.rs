//! Scalar storage reads over the statement's captured publication.
use std::sync::Arc;

use arrow::array::{ArrayRef, UInt32Array};
use datafusion::common::{DataFusionError, Result, TableReference};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::logical_expr::ColumnarValue;
use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::availability::Provenance;
use shukuzo_store::{StoreError, code, file, schema};

use crate::session::control::StatementControl;
use crate::storage::declared::selection;
use crate::storage::{Aligned, Declaration, Declared, KeyPart, KeyUse};
use crate::{boundary, error, errors, lookup, table};

/// One entry, typed at the session block, with the history that encodes its keys and values.
pub(crate) struct Reader<'query> {
    pub name: &'query TableReference,
    pub control: &'query StatementControl,
    pub history: &'query Declared,
    pub columns: &'query Aligned,
}

struct Request {
    index: usize,
    block: u32,
    declared: Arc<Declaration>,
}

struct Slot {
    run: usize,
    block: u32,
    stored: Option<file::Row>,
}

impl Slot {
    fn bytes<'row>(&'row self, default: Option<&'row [u8]>) -> Result<Option<&'row [u8]>> {
        let Some(row) = &self.stored else { return Ok(default) };
        match file::storage(row.payload()).map_err(error::external("entry value"))? {
            Some(data) => Ok(Some(data.bytes)),
            None => Ok(default),
        }
    }
}

fn empty_values(
    data_type: &arrow::datatypes::DataType,
    len: usize,
    mut charge: Charge,
) -> Result<ArrayRef> {
    let empty = shukuzo_core::decode::null_column(data_type, len, &mut charge).map_err(invalid)?;
    schema::output::array(&empty, charge).map_err(error::external("entry value"))
}

impl Reader<'_> {
    /// Reads each group of keys once, restoring argument order before decoding their values.
    pub(crate) fn values(&self, keys: &[ColumnarValue], blocks: &UInt32Array) -> Result<ArrayRef> {
        let memory = MemoryConsumer::new("entry call").register(self.control.pool());
        let mut charge = table::charge(Arc::new(memory))?;
        let mut work = charge.split(0);
        let requests = self.requests(blocks, &mut work)?;
        let client = self.history.client();
        let format = crate::tables::format(client);
        let domain = self.columns.domain("value").expect("an entry returns its value");
        let layout = domain.selection().with_ss58(format);
        let mut runs = Vec::new();
        let mut values = Vec::new();
        work.reserve(&mut values, blocks.len()).map_err(lookup::memory)?;
        values.resize_with(blocks.len(), || None);
        let mut pending = requests.as_slice();
        // Bound: each group includes the first outstanding request.
        while let Some(first) = pending.first() {
            let declared = &first.declared;
            let span = selection(client, &declared.name, first.block, &mut work.split(0))?;
            let count = pending.partition_point(|request| {
                request.declared.first == declared.first && request.block <= *span.end()
            });
            let (group, rest) =
                pending.split_at_checked(count).expect("the group is a prefix of the requests");
            pending = rest;
            let program = self.compile_value(declared, first.block, &layout, &mut work)?;
            self.read(keys, group, declared, runs.len(), &mut values, &mut work)?;
            work.reserve(&mut runs, 1).map_err(lookup::memory)?;
            runs.push((program, declared.storage().default_value()));
        }
        let Some((first, _)) = runs.first() else {
            return empty_values(domain.field().data_type(), blocks.len(), charge);
        };
        let mut errors = if domain.uses_errors() {
            Some(errors::Errors::new(client, errors::ResolutionPoint::Execution, work.split(0)))
        } else {
            None
        };
        let mut decoder = first.decoder(blocks.len(), &mut charge).map_err(invalid)?;
        let mut active = 0;
        for value in &values {
            let Some(value) = value else {
                decoder.append_null(&mut charge).map_err(invalid)?;
                continue;
            };
            let (program, default) = runs.get(value.run).expect("a value belongs to one run");
            let Some(bytes) = value.bytes(*default)? else {
                decoder.append_null(&mut charge).map_err(invalid)?;
                continue;
            };
            if value.run != active {
                decoder =
                    decoder.bind(program, &mut charge).map_err(error::external("entry value"))?;
                active = value.run;
            }
            let resolver = errors.as_mut().map(|errors| (value.block, errors.as_resolver()));
            let (next, rest) =
                decoder.append_with(bytes, resolver, &mut charge).map_err(invalid).map_err(
                    |error| error.context(format!("{} at block {}", self.name, value.block)),
                )?;
            if !rest.is_empty() {
                return Err(DataFusionError::Execution(format!(
                    "{} at block {} leaves {} undecoded bytes",
                    self.name,
                    value.block,
                    rest.len()
                )));
            }
            decoder = next;
        }
        let column = decoder.finish(&mut charge).map_err(invalid)?;
        schema::output::array(column.value(), charge).map_err(error::external("entry value"))
    }

    fn requests(&self, blocks: &UInt32Array, work: &mut Charge) -> Result<Vec<Request>> {
        let mut requests = Vec::new();
        work.reserve(&mut requests, blocks.len()).map_err(lookup::memory)?;
        let head = self.history.client().open().head.number;
        for (index, point) in blocks.iter().enumerate() {
            let Some(block) = point else { continue };
            if block > head {
                return Err(DataFusionError::External(Box::new(
                    error::SqlError::VersionTooLarge {
                        relation: format!("{}", self.name),
                        block,
                        head,
                    },
                )));
            }
            let Some(declared) = self.history.at(self.name, block, work)? else { continue };
            self.columns.require(self.history.client(), block, None, work)?;
            requests.push(Request { index, block, declared });
        }
        requests.sort_unstable_by_key(|row| row.block);
        Ok(requests)
    }

    fn read(
        &self,
        keys: &[ColumnarValue],
        requests: &[Request],
        declared: &Declaration,
        run: usize,
        values: &mut [Option<Slot>],
        charge: &mut Charge,
    ) -> Result<()> {
        let mut work = charge.split(0);
        let Entry::Main(prefix) = &declared.entry else {
            unreachable!("pallet storage is in the main trie")
        };
        let format = crate::tables::format(self.history.client());
        let mut parts = Vec::new();
        work.reserve(&mut parts, keys.len()).map_err(lookup::memory)?;
        // reason: the signature has one input for every declared hasher.
        for (root, (hasher, key)) in declared.storage().hashers().zip(keys).enumerate() {
            parts.push(KeyPart::bind(declared, root, hasher, key, KeyUse::Argument, &mut work)?);
        }
        let scalar = keys.iter().all(|key| matches!(key, ColumnarValue::Scalar(_)));
        // The frame length and request tag precede the entry, SCALE vector and provenance.
        let limit = boundary::MAX_REQUEST_BYTES
            - size_of::<u32>()
            - size_of::<u8>()
            - declared.entry.encoded_size()
            - Provenance::Applied.encoded_size();
        let mut pending = requests;
        let mut pairs: Vec<(Option<Vec<u8>>, u32)> = Vec::new();
        let mut held = work.split(0);
        let mut bytes = 0;
        for request in requests {
            let mut owner = work.split(0);
            let key = if scalar && let Some((key, _)) = pairs.first() {
                if let Some(encoded) = key {
                    owner.grow(encoded.len()).map_err(lookup::memory)?;
                }
                key.clone()
            } else {
                encoded_key(prefix.bytes(), &parts, request.index, format, &mut owner)?
            };
            let size = key.encoded_size() + size_of::<u32>();
            let count =
                u32::try_from(pairs.len() + 1).expect("a frame holds fewer than u32::MAX pairs");
            if size + Compact::<u32>(1).encoded_size() > limit {
                return Err(error::remote("point")(boundary::Failure::Oversized));
            }
            if bytes + size + Compact(count).encoded_size() > limit {
                let (group, rest) =
                    pending.split_at_checked(pairs.len()).expect("each pair has a request");
                self.fetch(&declared.entry, group, pairs, values, charge)?;
                pending = rest;
                pairs = Vec::new();
                held = work.split(0);
                bytes = 0;
            }
            if pairs.is_empty() {
                held.reserve(&mut pairs, pending.len().min(limit / size))
                    .map_err(lookup::memory)?;
            } else if pairs.len() == pairs.capacity() {
                let growth = pairs.len().min(pending.len() - pairs.len());
                held.reserve(&mut pairs, growth).map_err(lookup::memory)?;
            }
            bytes += size;
            held.absorb(owner);
            if key.is_some() {
                let slot = values.get_mut(request.index).expect("one slot per input row");
                *slot = Some(Slot { run, block: request.block, stored: None });
            }
            pairs.push((key, request.block));
        }
        self.fetch(&declared.entry, pending, pairs, values, charge)
    }

    fn fetch(
        &self,
        entry: &Entry,
        requests: &[Request],
        pairs: Vec<(Option<Vec<u8>>, u32)>,
        values: &mut [Option<Slot>],
        charge: &mut Charge,
    ) -> Result<()> {
        let (rows, reads) = self
            .history
            .client()
            .point_pairs(entry.clone(), pairs, Provenance::Applied)
            .map_err(error::remote("point"))?;
        let mut bytes: u64 = 0;
        for read in reads {
            bytes = bytes.saturating_add(read.bytes);
        }
        self.control.add_bytes_fetched(bytes);
        self.control.record_blocks(rows.iter().flatten().map(|row| row.block));
        // reason: each request has one pair and the store returns one slot per pair in order.
        for (request, stored) in requests.iter().zip(rows) {
            if let Some(row) = &stored {
                charge.grow(row.capacity()).map_err(lookup::memory)?;
            }
            if let Some(slot) = values.get_mut(request.index).expect("one slot per input row") {
                slot.stored = stored;
            }
        }
        Ok(())
    }

    fn compile_value(
        &self,
        declared: &Declaration,
        block: u32,
        selection: &shukuzo_core::decode::program::declared::Selection,
        charge: &mut Charge,
    ) -> Result<Program> {
        let storage = declared.wire();
        let mut scratch = charge.split(0);
        let (_, loaded) = crate::storage::load_outers(
            self.history.client(),
            code::state(block).0,
            &[&storage.root.value],
            &storage.definitions,
            "declarations",
            &mut scratch,
        )?;
        let binding = shukuzo_core::decode::program::declared::Binding {
            tree: &storage.root.value,
            definitions: &storage.definitions,
            outer: loaded.each_ref().map(Option::as_ref),
        };
        Program::declared(&binding, selection, charge).map_err(error::external("entry value"))
    }
}

fn encoded_key(
    prefix: &[u8],
    parts: &[KeyPart],
    row: usize,
    format: Option<shukuzo_core::ss58::Format>,
    work: &mut Charge,
) -> Result<Option<Vec<u8>>> {
    let mut key = Vec::new();
    let mut temporary = work.split(0);
    temporary.reserve(&mut key, prefix.len()).map_err(lookup::memory)?;
    key.extend_from_slice(prefix);
    for part in parts {
        if !part.append(row, format, &mut key, &mut temporary)? {
            return Ok(None);
        }
    }
    work.absorb(temporary);
    Ok(Some(key))
}

fn invalid(error: shukuzo_core::decode::DecodeError) -> DataFusionError {
    error::external("entry value")(StoreError::from(error))
}
