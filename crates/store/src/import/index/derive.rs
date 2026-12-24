//! The execution declarations and last event value advance with the committed head.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use shukuzo_core::extrinsic::table::{Calls, Payload, Signer};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};
use sp_state_machine::Backend as _;

use crate::code::declared::reader::Point;
use crate::code::declared::{self, Runtime};
use crate::import::index::domain::TypeDomain;
use crate::import::index::identity::Occurrence;
use crate::import::index::membership::{KeyDeclaration, KeyPresence, Transition};
use crate::import::index::{Block, IndexRun, KeySource, Rows, extract, items};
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
    envelope: Envelope,
    events: Option<EventSource>,
}

#[derive(Default)]
struct Envelope {
    signer: Option<(Arc<Signer>, Arc<TypeDomain>)>,
    calls: Option<Calls>,
}

impl Envelope {
    fn read(point: &mut Point<'_>, charge: &mut Charge) -> Result<Self, StoreError> {
        let Some(Some(resolved)) = supported(point.body(charge))? else {
            return Ok(Self::default());
        };
        let selected = supported(point.address(&resolved, charge))?;
        let signer = match selected {
            Some(Some(signer)) => Some((signer, TypeDomain::account(charge)?)),
            Some(None) | None => None,
        };
        let address = signer.as_ref().map(|(signer, _)| signer.as_ref());
        let outer = resolved
            .outers()
            .each_ref()
            .map(|wire| wire.as_ref().and_then(|item| item.as_ref().ok()));
        let calls = supported(
            Calls::try_new(resolved.envelope(), outer, address, charge)
                .map_err(extract::alignment_error),
        )?;
        Ok(Self { signer, calls })
    }

    fn body(&self, body: &[u8], number: u32, output: &mut Block) -> Result<(), StoreError> {
        let mut hashes = items::Ordinals::default();
        let mut signers = self.signer.as_ref().map(|_| items::Ordinals::default());
        let mut calls = self.calls.as_ref().map(|_| items::Ordinals::default());
        let mut charge = Charge::default();
        let extrinsics = block::extrinsics(body, block::damaged)?;
        for (at, item) in extrinsics.enumerate() {
            let (encoded, bytes) = item?;
            let position = u32::try_from(at).ok().ok_or(StoreError::CountOverflow)?;
            let digest = sp_core::hashing::blake2_256(encoded);
            let prefix = Occurrence::hash_prefix(&digest);
            hashes.push(Occurrence::Hashes, *prefix, number, position, &[]);
            if signers.is_none() && calls.is_none() {
                continue;
            }
            let read = Payload::read(bytes);
            let Some(mut payload) = supported(read.map_err(StoreError::from))? else {
                signers = None;
                calls = None;
                continue;
            };
            if let (Some((table, domain)), Some(rows)) = (&self.signer, &mut signers) {
                let row = signer(table, domain, &mut payload, number, position, &mut charge);
                match supported(row)? {
                    Some(Some(member)) => {
                        rows.push(Occurrence::Signers, member, number, position, &[])
                    }
                    Some(None) => {}
                    None if table.unique() => {
                        signers = None;
                        calls = None;
                    }
                    None => signers = None,
                }
            }
            if let (Some(scan), Some(rows)) = (&self.calls, &mut calls) {
                let walked = scan.visit(payload, &mut charge, |tags| {
                    rows.push(Occurrence::Calls, tags, number, position, &[]);
                });
                if supported(walked.map_err(|error| StoreError::from(error).reservation()))?
                    .is_none()
                {
                    calls = None;
                }
            }
        }
        insert(Occurrence::Hashes, &Entry::Extrinsics, hashes.finish(), output)?;
        if let Some(rows) = signers {
            insert(Occurrence::Signers, &signer_entry(), rows.finish(), output)?;
        }
        if let Some(rows) = calls {
            insert(Occurrence::Calls, &Entry::Extrinsics, rows.finish(), output)?;
        }
        Ok(())
    }
}

struct EventSource {
    entry: Entry,
    scan: extract::Events,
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
        let Some(Ok((resolution, _))) =
            crate::runtime::current(write, &hash)?.and_then(|row| row.selected)
        else {
            return Err(StoreError::MissingRecord);
        };
        let outcomes = resolution
            .as_ref()
            .as_ref()
            .map_err(|reason| StoreError::UnreadDeclaration(Box::new(reason.clone())))?
            .clone();
        Ok((from, Self::try_new(&mut Point::written(declarations, state, outcomes))?))
    }

    fn try_new(point: &mut Point<'_>) -> Result<Self, StoreError> {
        let mut charge = Charge::default();
        let envelope = Envelope::read(point, &mut charge)?;
        let indices = supported(crate::import::index::schemas(point, None, &mut charge))?
            .unwrap_or(BTreeMap::new());
        let mut events = None;
        let event = supported(point.event_storage(&mut charge))?;
        if let Some(Some((name, storage))) = event {
            let mut paths = Vec::with_capacity(indices.len());
            for item in indices.keys() {
                let Entry::Index(path) = item else { unreachable!("indices are named by a path") };
                paths.push(path.segments.join("::"));
            }
            let mut domains = Vec::with_capacity(indices.len());
            // reason: `paths` was built with one entry per key of `indices`.
            for (path, run) in paths.iter().zip(indices.values()) {
                domains.push((path.as_str(), &run.domain));
            }
            let compiled = supported(extract::Events::try_new(&storage, &domains, &mut charge))?;
            if let Some(scan) = compiled {
                events = Some(EventSource {
                    entry: Entry::Main(Key::Prefix(name.prefix)),
                    scan,
                    default: storage.storage().root.default_value().map(Arc::from),
                });
            }
        }
        Ok(Self { indices, envelope, events })
    }

    fn event_rows(
        &self,
        number: u32,
        value: Option<&[u8]>,
        output: &mut Block,
    ) -> Result<(), StoreError> {
        let Some(EventSource { entry, scan: scanner, default }) = &self.events else {
            return Ok(());
        };
        let mut rows: Vec<_> =
            self.indices.keys().map(|_| Some(items::Ordinals::default())).collect();
        let mut names = items::Ordinals::default();
        if let (Some(value), _) | (None, Some(value)) = (value, default.as_deref()) {
            let mut charge = Charge::default();
            let walked = scanner.values(number, value, &mut names, &mut charge, |at, row| {
                let target = rows.get_mut(at).expect("each event target has one output");
                if let Some(current) = target {
                    match supported(row)? {
                        Some(event) => current.event(number, event),
                        None => *target = None,
                    }
                }
                Ok(true)
            });
            if supported(walked)?.is_none() {
                return Ok(());
            }
        }
        insert(Occurrence::EventNames, entry, names.finish(), output)?;
        // reason: each selected index has one output in declaration order.
        for (logical, selected) in self.indices.keys().zip(rows) {
            if let Some(selected) = selected {
                insert(Occurrence::Events, logical, selected.finish(), output)?;
            }
        }
        Ok(())
    }
}

fn insert(
    family: Occurrence,
    source: &Entry,
    members: items::Members,
    output: &mut Block,
) -> Result<(), StoreError> {
    let physical = family.entry(source)?;
    let _ = output.0.insert(physical, Rows::Ready(members));
    Ok(())
}

fn signer_entry() -> Entry {
    Entry::Index(shukuzo_core::schema::declaration::account_path())
}

fn signer<'body>(
    table: &Signer,
    domain: &TypeDomain,
    payload: &mut Payload<'body>,
    number: u32,
    position: u32,
    charge: &mut Charge,
) -> Result<Option<Cow<'body, [u8]>>, StoreError> {
    let Some(account) = extract::signer(table, payload, number, position, charge)? else {
        return Ok(None);
    };
    Ok(Some(domain.encoded(0, account, charge).map_err(extract::alignment_error)?))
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
        let Some(source) = KeyDeclaration::get(run, &entry) else { continue };
        let declaration = Some(source);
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
    items::pack(rows, before.as_deref().unwrap_or(&slots), &slots)
}

pub(crate) fn imported<F: FnOnce(&[u8]) -> Result<Option<Vec<u8>>, StoreError>>(
    write: &redb::WriteTransaction,
    number: u32,
    body: Option<&[u8]>,
    value: F,
) -> Result<Option<Block>, StoreError> {
    // Only genesis supplies the code that executed the imported block.
    let (schema, body) = match (number, body) {
        (0, _) => (Schema::at(write, 0)?.1, [0].as_slice()),
        (_, Some(bytes)) => (Schema::default(), bytes),
        (_, None) => return Ok(None),
    };
    let mut output = Block::default();
    schema.envelope.body(body, number, &mut output)?;
    if let Some(Entry::Main(key)) = schema.events.as_ref().map(|source| &source.entry) {
        schema.event_rows(number, value(key.bytes())?.as_deref(), &mut output)?;
    }
    Ok(Some(output))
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
    let mut output = Block::default();
    schema.envelope.body(body, number, &mut output)?;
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
        schema.event_rows(number, head.events.as_deref(), &mut output)?;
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
    head.changed =
        generation::written(&block.changes, None, sp_storage::well_known_keys::CODE).is_some();
    head.schema = Some(schema);
    Ok(output)
}

pub(crate) fn changed<F: FnOnce() -> Result<BlockTrie, StoreError>>(
    prior: Option<&IndexRun>,
    run: &IndexRun,
    state: &mut Option<BlockTrie>,
    parent: &mut Option<F>,
) -> Result<bool, StoreError> {
    let Some(prior) = prior else { return Ok(true) };
    if !prior.domain.same_encoding(&run.domain) {
        return Ok(true);
    }
    for (entry, KeySource { storage, positions, keys: _ }) in &prior.sources {
        let Some(KeySource { storage: next, positions: current, keys: _ }) = run.sources.get(entry)
        else {
            return Ok(true);
        };
        if positions != current || !crate::import::index::same_keys(storage, next) {
            return Ok(true);
        }
    }
    for entry in run.sources.keys() {
        if prior.sources.contains_key(entry) {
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

#[cfg(test)]
pub(crate) mod tests {
    use frame_metadata::{RuntimeMetadata, v15};
    use parity_scale_codec::{Compact, Encode as _};
    use scale_info::TypeInfo as _;
    use shukuzo_core::extrinsic::table::{Payload, Signer};
    use shukuzo_core::merkle::Entry;
    use sp_core::crypto::AccountId32;

    use crate::import::index::domain::TypeDomain;
    use crate::import::index::identity::Occurrence;
    use crate::import::index::{derive, extract, items, tests};
    use crate::{IndexInput, StoreError};

    pub(crate) fn body_row(
        index: &Entry,
        table: &Signer,
        encoded: &[u8],
        block: u32,
        position: u32,
    ) -> Result<Option<tests::Posting>, StoreError> {
        if *index != derive::signer_entry() {
            return Ok(None);
        }
        let domain = TypeDomain::account(&mut tests::admission())?;
        let mut rows = items::Ordinals::default();
        if let Some(member) = derive::signer(
            table,
            &domain,
            &mut Payload::encoded(encoded).map_err(|error| {
                extract::at_input(block, IndexInput::Signer(position), StoreError::from(error))
            })?,
            block,
            position,
            &mut tests::admission(),
        )? {
            rows.push(Occurrence::Signers, member, block, position, &[]);
        }
        Ok(rows.finish().pop_first())
    }

    #[test]
    fn event_indexing_survives_key_source_sharing_event_prefix() {
        let mut raw = tests::prefixed::<
            tests::RuntimeEvent,
            sp_runtime::MultiAddress<AccountId32, u32>,
        >(false, true, false);
        let RuntimeMetadata::V15(ref mut v15) = raw.1 else { unreachable!() };
        let map_ty = v15.pallets[0].storage.as_ref().unwrap().entries[0].ty.clone();
        v15.pallets.push(v15::PalletMetadata {
            name: String::from("Colliding"),
            storage: Some(v15::PalletStorageMetadata {
                prefix: String::from("Keys"),
                entries: vec![v15::StorageEntryMetadata {
                    name: String::from("Events"),
                    modifier: v15::StorageEntryModifier::Default,
                    ty: map_ty,
                    default: 0_u32.encode(),
                    docs: Vec::new(),
                }],
            }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 1,
            docs: Vec::new(),
        });
        let metadata = crate::tests::prepared::decoded(raw);
        let mut point = crate::code::declared::reader::Point::fresh(&metadata).unwrap();
        let schema = derive::Schema::try_new(&mut point).unwrap();
        assert!(schema.events.is_some());
        let alice = [3_u8; 32];
        let value = [Compact(1_u32).encode(), vec![1, 0, 0], alice.to_vec(), vec![0]].concat();
        let mut output = derive::Block::default();
        schema.event_rows(10, Some(&value), &mut output).unwrap();
        let account = Entry::Index(tests::path(AccountId32::type_info()));
        assert!(output.0.contains_key(&Occurrence::Events.entry(&account).unwrap()));
        assert!(output.0.contains_key(
            &Occurrence::EventNames.entry(&schema.events.as_ref().unwrap().entry).unwrap()
        ));
    }
}
