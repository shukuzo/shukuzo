//! The execution declarations and last event value advance with the committed head.

use core::ops::RangeInclusive;
use std::collections::BTreeMap;
use std::sync::Arc;

use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::extrinsic::table::Signer;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use sp_state_machine::Backend as _;

use crate::code::declared::reader::{self, Point};
use crate::code::declared::{self, Runtime};
use crate::file::raw::Presence;
use crate::import::index::domain::TypeDomain;
use crate::import::index::identity::Occurrence;
use crate::import::index::membership::{KeyDeclaration, KeyPresence, Transition};
use crate::import::index::{Block, IndexRun, Rows, Source, extract, items};
use crate::state::BlockTrie;
use crate::unfinalized::Materialized;
use crate::{StoreError, block, file, generation};

#[derive(Clone, Default)]
pub(crate) struct Head {
    schema: Option<Arc<Schema>>,
    events: Option<Arc<[u8]>>,
    changed: bool,
}

#[derive(Default)]
struct Schema {
    indices: BTreeMap<Entry, IndexRun>,
    signer: Option<Envelope>,
    events: Option<EventSource>,
}

struct Envelope {
    signer: Arc<Signer>,
    domain: Arc<TypeDomain>,
}

impl Envelope {
    fn read(point: &mut Point<'_>, charge: &mut Charge) -> Result<Option<Self>, StoreError> {
        let Some(Some(signer)) = supported(point.signer(charge))? else { return Ok(None) };
        Ok(Some(Self { signer, domain: TypeDomain::account(charge)? }))
    }
}

struct EventSource {
    entry: Entry,
    scan: extract::Events,
    takers: Vec<usize>,
    default: Option<Arc<[u8]>>,
}

fn supported<T>(result: Result<T, StoreError>) -> Result<Option<T>, StoreError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if crate::import::index::refuses(error.kind()) => Ok(None),
        Err(error) => Err(error),
    }
}

impl Schema {
    fn at(write: &redb::WriteTransaction, state: u32) -> Result<(u32, Self), StoreError> {
        let declarations = write.open_table(declared::DECLARATIONS)?;
        let selected = declared::selections(&declarations, 0..=state)?.next_back().transpose()?;
        let Some((from, Runtime::Read(hash))) = selected else {
            return Ok((state, Self::default()));
        };
        let Some(Ok((resolution, version))) =
            crate::runtime::current(write, &hash)?.and_then(|row| row.selected)
        else {
            return Err(StoreError::MissingRecord);
        };
        let responses = write.open_table(crate::runtime::RESPONSES)?;
        let metadata =
            crate::runtime::recorded_metadata(&responses, &hash, version, Some(resolution), None)?;
        Ok((from, Self::try_new(&mut Point::fresh(&metadata)?)?))
    }

    fn try_new(point: &mut Point<'_>) -> Result<Self, StoreError> {
        let mut charge = Charge::default();
        let signer = Envelope::read(point, &mut charge)?;
        let mut indices = supported(crate::import::index::schemas(point, None, &mut charge))?
            .unwrap_or(BTreeMap::new());
        indices.retain(|_, run| run.domain.is_ok());
        let mut events = None;
        if let Some((_, first)) = indices.first_key_value()
            && let Some((entry, Source::Events { storage })) = first
                .sources
                .iter()
                .find(|(_, source)| matches!(source, Source::Events { storage: _ }))
        {
            let mut domains = Vec::with_capacity(indices.len());
            for (at, run) in indices.values().enumerate() {
                domains.push((at, run.index.domain(), run.domain()?));
            }
            let compiled = supported(extract::Events::try_new(storage, &domains, &mut charge))?;
            if let Some(scan) = compiled {
                events = Some(EventSource {
                    entry: entry.clone(),
                    scan,
                    takers: (0..indices.len()).collect(),
                    default: storage.storage().root.default_value().map(Arc::from),
                });
            }
        }
        Ok(Self { indices, signer, events })
    }

    fn signers(&self, body: &Body<'_>, number: u32, output: &mut Block) -> Result<(), StoreError> {
        let Some(Envelope { signer, domain }) = &self.signer else { return Ok(()) };
        let extrinsics = match body {
            Body::Encoded(bytes) => either::Either::Left(
                block::extrinsics(bytes, block::damaged)?
                    .map(|item| item.map(|(encoded, _)| encoded)),
            ),
            Body::Items(items) => {
                either::Either::Right(items.iter().map(|item| Ok(item.as_slice())))
            }
        };
        let mut rows = Vec::new();
        let mut charge = Charge::default();
        for (at, item) in extrinsics.enumerate() {
            let encoded = item?;
            let position = u32::try_from(at).ok().ok_or(StoreError::CountOverflow)?;
            let Some(row) = supported(signer_row(
                Some(signer),
                domain,
                encoded,
                number,
                position,
                &mut charge,
            ))?
            else {
                return Ok(());
            };
            rows.extend(row);
        }
        let physical = Occurrence::Signers.entry(&signer_entry())?;
        let _ = output
            .0
            .insert(physical, Rows::Ready(items::pack(Occurrence::Signers, rows, &[], &[])?));
        Ok(())
    }

    fn event_rows(
        &self,
        number: u32,
        value: Option<&[u8]>,
        output: &mut Block,
    ) -> Result<(), StoreError> {
        let Some(EventSource { entry, scan: scanner, takers, default }) = &self.events else {
            return Ok(());
        };
        let mut rows = vec![Some(Vec::new()); self.indices.len()];
        let ((Some(value), _) | (None, Some(value))) = (value, default.as_deref()) else {
            return Ok(());
        };
        {
            let mut charge = Charge::default();
            let walked = scanner.values(entry, number, value, takers, &mut charge, |at, row| {
                let target = rows.get_mut(at).expect("each event target has one output");
                if let Some(current) = target {
                    match supported(row)? {
                        Some(row) => current.push(row),
                        None => *target = None,
                    }
                }
                Ok(true)
            });
            if supported(walked)?.is_none() {
                return Ok(());
            }
        }
        // reason: each selected index has one output in declaration order.
        for (logical, selected) in self.indices.keys().zip(rows) {
            if let Some(selected) = selected {
                let physical = Occurrence::Events.entry(logical)?;
                let _ = output.0.insert(
                    physical,
                    Rows::Ready(items::pack(Occurrence::Events, selected, &[], &[])?),
                );
            }
        }
        Ok(())
    }
}

pub(crate) fn signer_entry() -> Entry {
    Entry::Index(shukuzo_core::schema::declaration::account_path())
}

pub(crate) fn signer_row(
    signer: Option<&Signer>,
    domain: &TypeDomain,
    encoded: &[u8],
    number: u32,
    position: u32,
    charge: &mut Charge,
) -> Result<Option<file::Row>, StoreError> {
    let Some(account) = extract::signer(signer, encoded, number, position, charge)? else {
        return Ok(None);
    };
    let member = domain.encoded(0, account, charge).map_err(extract::alignment_error)?;
    Ok(Some(crate::import::index::indexed(
        &(member.as_ref(), Entry::Extrinsics, Compact(position).encode()),
        number,
        Presence::Present,
    )))
}

fn keys(
    block: &Materialized,
    prior: Option<&IndexRun>,
    run: &IndexRun,
) -> Result<items::Members, StoreError> {
    let mut charge = Charge::default();
    let mut rows: Vec<file::Row> = Vec::new();
    let mut inserted = block.inserted.iter().copied().peekable();
    let mut ordinal = 0;
    for (key, value) in block.changes.main().iter() {
        let present = value.is_some();
        if present {
            let new = inserted.next_if_eq(&ordinal).is_some();
            ordinal += 1;
            if !new {
                continue;
            }
        }
        let entry = Entry::Main(Entry::of(key).into_owned());
        let Some(Source::Keys { storage, keys, positions }) = run.sources.get(&entry) else {
            continue;
        };
        let declaration = Some(KeyDeclaration { storage, keys, positions, domain: run.domain()? });
        Transition {
            entry: &entry,
            key,
            block: block.header.number,
            before: KeyPresence { declaration, present: !present },
            after: KeyPresence { declaration, present },
            boundary: None,
            written: true,
        }
        .rows(&mut charge, None, &mut rows)?;
    }
    let slots = items::sources(run);
    let before = prior.map(items::sources);
    items::pack(Occurrence::Keys, rows, before.as_deref().unwrap_or(&slots), &slots)
}

pub(crate) enum Body<'body> {
    Encoded(&'body [u8]),
    Items(&'body [Vec<u8>]),
}

/// Only the incoming bodies are new. Adjoining bodies in a replacement already have their rows.
pub(crate) fn bodies<'body, I: Iterator<Item = (u32, Body<'body>)>>(
    read: &redb::ReadTransaction,
    range: &RangeInclusive<u32>,
    bodies: I,
) -> Result<Vec<(u32, Block)>, StoreError> {
    let table = read.open_table(declared::DECLARATIONS)?;
    let prepared = read.open_table(crate::runtime::PREPARED)?;
    let mut bodies = bodies.peekable();
    let mut rows = Vec::new();
    reader::visit(read, range, *range.end(), |interval, runtime| {
        let mut schema = Schema::default();
        if let Runtime::Read(hash) = runtime {
            let parent = crate::code::state(*interval.start()).0;
            let mut point = Point::recorded(&table, &prepared, parent, &hash, Charge::default())?;
            schema.signer = Envelope::read(&mut point, &mut Charge::default())?;
        }
        // Bound: consume the incoming bodies through the last block of this runtime.
        while let Some((number, body)) = bodies.next_if(|(at, _)| interval.contains(at)) {
            rows.push((number, derive(&schema, number, &body, |_| Ok(()))?));
        }
        Ok(true)
    })?;
    Ok(rows)
}

fn derive<F: FnOnce(&mut Block) -> Result<(), StoreError>>(
    schema: &Schema,
    number: u32,
    body: &Body<'_>,
    state: F,
) -> Result<Block, StoreError> {
    let mut output = Block::default();
    schema.signers(body, number, &mut output)?;
    state(&mut output)?;
    Ok(output)
}

pub(crate) fn genesis<F: FnOnce(&[u8]) -> Result<Option<Vec<u8>>, StoreError>>(
    write: &redb::WriteTransaction,
    value: F,
) -> Result<Block, StoreError> {
    let (_, schema) = Schema::at(write, 0)?;
    derive(&schema, 0, &Body::Items(&[]), |output| {
        if let Some(Entry::Main(key)) = schema.events.as_ref().map(|source| &source.entry) {
            schema.event_rows(0, value(key.bytes())?.as_deref(), output)?;
        }
        Ok(())
    })
}

pub(crate) fn finalized<F: FnOnce() -> Result<BlockTrie, StoreError>>(
    write: &redb::WriteTransaction,
    head: &mut Head,
    block: &Materialized,
    body: &[u8],
    first: u32,
    chain: &crate::chain::Chain,
    parent: F,
) -> Result<Block, StoreError> {
    let number = block.header.number;
    let substitute = chain.substitutes().values().any(|(from, _)| *from == number - 1);
    let fresh = head.schema.is_none();
    let schema =
        if let Some(current) = head.schema.as_ref().filter(|_| !head.changed && !substitute) {
            Arc::clone(current)
        } else {
            let (from, schema) = Schema::at(write, number - 1)?;
            if fresh && number > first.max(1) && from == number - 1 {
                head.schema = Some(Arc::new(Schema::at(write, number - 2)?.1));
            }
            Arc::new(schema)
        };
    let previous = head.schema.as_ref();
    let mut state = None;
    let mut parent = Some(parent);
    let output = derive(&schema, number, &Body::Encoded(body), |output| {
        if let Some(Entry::Main(key)) = schema.events.as_ref().map(|item| &item.entry) {
            let entry = key.bytes();
            if let Some(at) = generation::written(&block.changes, None, entry) {
                head.events = block.changes.storage_value(at).map(Arc::from);
            } else if fresh
                || previous.is_none_or(|prior| {
                    prior.events.as_ref().map(|item| &item.entry)
                        != schema.events.as_ref().map(|item| &item.entry)
                })
            {
                let trie = parent.take().expect("the event read takes the parent first")()?;
                head.events = trie.flat().get(None, entry)?.map(|value| Arc::from(value.bytes));
                state = Some(trie);
            }
            schema.event_rows(number, head.events.as_deref(), output)?;
        } else {
            head.events = None;
        }
        let replaced = previous.filter(|prior| !Arc::ptr_eq(prior, &schema));
        for (logical, run) in &schema.indices {
            if number == first {
                break;
            }
            let prior = replaced.and_then(|old| old.indices.get(logical));
            if replaced.is_some() && changed(prior, run, &mut state, &mut parent)? {
                let _ = output.0.insert(Occurrence::Keys.entry(logical)?, Rows::Pending);
                continue;
            }
            if let Some(rows) = supported(keys(block, prior, run))? {
                let _ = output.0.insert(Occurrence::Keys.entry(logical)?, Rows::Ready(rows));
            }
        }
        Ok(())
    })?;
    head.changed =
        generation::written(&block.changes, None, sp_storage::well_known_keys::CODE).is_some();
    head.schema = Some(schema);
    Ok(output)
}

fn changed<F: FnOnce() -> Result<BlockTrie, StoreError>>(
    prior: Option<&IndexRun>,
    run: &IndexRun,
    state: &mut Option<BlockTrie>,
    parent: &mut Option<F>,
) -> Result<bool, StoreError> {
    if crate::import::index::same(prior, Some(run)) {
        return Ok(false);
    }
    let Some(prior) = prior else { return Ok(true) };
    if !prior.domain()?.same_encoding(run.domain()?) {
        return Ok(true);
    }
    for (entry, source) in &prior.sources {
        let Source::Keys { storage, positions, keys: _ } = source else { continue };
        let Some(Source::Keys { storage: next, positions: current, keys: _ }) =
            run.sources.get(entry)
        else {
            return Ok(true);
        };
        if positions != current || !crate::import::index::same_keys(storage, next) {
            return Ok(true);
        }
    }
    for entry in items::sources(run) {
        if matches!(
            prior.sources.get(entry),
            Some(Source::Keys { storage: _, positions: _, keys: _ })
        ) {
            continue;
        }
        let Entry::Main(prefix) = entry else { return Err(StoreError::InvalidSource) };
        if state.is_none() {
            *state = Some(parent.take().expect("the parent is captured only once")()?);
        }
        let trie = state.as_ref().expect("the parent has been captured");
        if trie.exists_storage(prefix.bytes())?
            || trie
                .next_storage_key(prefix.bytes())?
                .is_some_and(|key| key.starts_with(prefix.bytes()))
        {
            return Ok(true);
        }
    }
    Ok(false)
}
