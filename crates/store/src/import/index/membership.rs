use std::borrow::Cow;
use std::collections::BTreeSet;

use parity_scale_codec::Encode as _;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::import::index::boundary::{Boundary, Member, prefix};
use crate::import::index::domain::TypeDomain;
use crate::import::index::extract::{alignment_error, storage_members};
use crate::schema::Storage;

use crate::file::raw::Presence;

#[derive(Clone, Copy)]
pub(crate) struct KeyDeclaration<'source> {
    pub storage: &'source Storage,
    pub positions: &'source [usize],
    pub domain: &'source TypeDomain,
}

#[derive(Clone, Copy)]
pub(crate) struct KeyPresence<'source> {
    pub declaration: Option<KeyDeclaration<'source>>,
    pub present: bool,
}

pub(crate) struct Transition<'source> {
    pub entry: &'source Entry,
    pub key: &'source [u8],
    pub block: u32,
    pub before: KeyPresence<'source>,
    pub after: KeyPresence<'source>,
    pub boundary: Option<&'source Boundary>,
    pub written: bool,
}

#[derive(Clone, Copy)]
enum WriteCheck {
    Present,
    Written,
}

impl Transition<'_> {
    fn inputs<'key>(
        &self,
        state: &KeyPresence<'_>,
        key: &'key [u8],
        validate_write: WriteCheck,
        admit: &mut Charge,
    ) -> Result<Vec<Member<'key>>, StoreError> {
        let Some(declared) = state.declaration else { return Ok(Vec::new()) };
        if !state.present && matches!(validate_write, WriteCheck::Present) {
            return Ok(Vec::new());
        }
        let mut members = storage_members(
            declared.storage,
            declared.positions,
            self.entry,
            key,
            self.block,
            declared.domain,
            admit,
        )?;
        if !state.present {
            members.clear();
        }
        Ok(members)
    }

    pub(crate) fn rows(
        &self,
        admit: &mut Charge,
        output: &mut Vec<crate::file::Row>,
    ) -> Result<(), StoreError> {
        let Entry::Main(prefix) = self.entry else { return Err(StoreError::UnsupportedEntry) };
        let Some(suffix) = self.key.strip_prefix(prefix.bytes()) else {
            return Err(StoreError::UnexpectedKey);
        };
        let mut scratch = admit.split(0);
        let before = self.inputs(&self.before, self.key, WriteCheck::Present, &mut scratch)?;
        let verify = if self.written && !self.before.present {
            WriteCheck::Written
        } else {
            WriteCheck::Present
        };
        let after = self.inputs(&self.after, self.key, verify, &mut scratch)?;
        let changes = match self.boundary {
            Some(boundary) => {
                boundary.changes(&before, &after, &mut scratch).map_err(alignment_error)?
            }
            None => unframed(&self.before, &self.after, &before, &after, &mut scratch)?,
        };
        for (mut term, present) in changes {
            let extra = self
                .entry
                .encoded_size()
                .checked_add(suffix.encoded_size())
                .and_then(|bytes| bytes.checked_add(crate::file::raw::PRESENCE_BYTES))
                .ok_or(StoreError::SizeOverflow)?;
            scratch.reserve(&mut term, extra)?;
            self.entry.encode_to(&mut term);
            suffix.encode_to(&mut term);
            if output.len() == output.capacity() {
                let additional = output.len().max(1);
                admit.reserve(output, additional)?;
            }
            admit.absorb(scratch.split(term.capacity()));
            let presence = if present { Presence::Present } else { Presence::Absent };
            output.push(crate::file::raw::presence(term, self.block, presence));
        }
        Ok(())
    }
}

fn unframed(
    older: &KeyPresence<'_>,
    newer: &KeyPresence<'_>,
    before: &[Member<'_>],
    after: &[Member<'_>],
    admit: &mut Charge,
) -> Result<Vec<(Vec<u8>, bool)>, StoreError> {
    let before = values(older, before, admit)?;
    let after = values(newer, after, admit)?;
    let mut changes = Vec::new();
    for (present, diff) in [(false, before.difference(&after)), (true, after.difference(&before))] {
        for member in diff {
            if changes.len() == changes.capacity() {
                let additional = changes.len().max(1);
                admit.reserve(&mut changes, additional)?;
            }
            changes.push((prefix(member.as_ref(), None, admit).map_err(alignment_error)?, present));
        }
    }
    Ok(changes)
}

fn values<'key>(
    state: &KeyPresence<'_>,
    members: &[Member<'key>],
    admit: &mut Charge,
) -> Result<BTreeSet<Cow<'key, [u8]>>, StoreError> {
    let Some(declared) = state.declaration else { return Ok(BTreeSet::new()) };
    let mut values = BTreeSet::new();
    admit.grow(crate::availability::tree_bytes::<Cow<'_, [u8]>>(members.len() * 2)?)?;
    for member in members {
        let encoded = declared
            .domain
            .encoded(member.declaration, member.bytes, admit)
            .map_err(alignment_error)?;
        let _ = values.insert(encoded);
    }
    Ok(values)
}

/// The aligned inputs to one key membership fold.
pub(crate) struct Domains {
    runs: Vec<Option<TypeDomain>>,
    boundaries: Vec<Option<Boundary>>,
    _charge: Charge,
}

impl Domains {
    pub(crate) fn new(
        entry: &Entry,
        extension: &crate::chain::extension::Extension,
        runs: &[crate::import::index::Declaration<'_>],
        admit: &mut Charge,
    ) -> Result<Self, StoreError> {
        let Entry::Index(index) = entry else { return Err(StoreError::UnsupportedEntry) };
        let mut charge = admit.split(0);
        let mut current = Vec::new();
        let mut boundaries = Vec::new();
        charge.reserve(&mut current, runs.len())?;
        charge.reserve(&mut boundaries, runs.len())?;
        let mut previous = None;
        for run in runs {
            let schema = super::domain::key_schema(run.sources);
            let local = schema
                .map(|schema| TypeDomain::new(schema, extension, index, &mut charge))
                .transpose()
                .map_err(alignment_error)?;
            let boundary = Self::changed_boundary(
                previous,
                schema,
                current.last(),
                local.as_ref(),
                index,
                extension,
                &mut charge,
            )?;
            current.push(local);
            boundaries.push(boundary);
            previous = schema;
        }
        Ok(Self { runs: current, boundaries, _charge: charge })
    }

    fn changed_boundary(
        older_schema: Option<&shukuzo_core::schema::Schema>,
        newer_schema: Option<&shukuzo_core::schema::Schema>,
        older: Option<&Option<TypeDomain>>,
        newer: Option<&TypeDomain>,
        index: &scale_info::Path<scale_info::form::PortableForm>,
        extension: &crate::chain::extension::Extension,
        charge: &mut Charge,
    ) -> Result<Option<Boundary>, StoreError> {
        let (Some(older_schema), Some(newer_schema)) = (older_schema, newer_schema) else {
            return Ok(None);
        };
        let (Some(Some(older)), Some(newer)) = (older, newer) else { return Ok(None) };
        if older.same_encoding(newer) {
            return Ok(None);
        }
        let (before, _older_guard) = TypeDomain::new(older_schema, extension, index, charge)
            .map_err(alignment_error)?
            .into_declarations();
        let (after, _newer_guard) = TypeDomain::new(newer_schema, extension, index, charge)
            .map_err(alignment_error)?
            .into_declarations();
        Boundary::new(before, after, charge).map(Some).map_err(alignment_error)
    }

    pub(crate) fn state<'source>(
        &'source self,
        run: usize,
        source: Option<&'source (std::sync::Arc<Storage>, Vec<usize>)>,
        presence: Presence,
    ) -> KeyPresence<'source> {
        // reason: this source belongs to the run at the same ordinal.
        let declaration = source
            .zip(self.runs.get(run).and_then(Option::as_ref))
            .map(|((storage, positions), domain)| KeyDeclaration { storage, positions, domain });
        KeyPresence { declaration, present: matches!(presence, Presence::Present) }
    }

    pub(crate) fn boundary(&self, run: usize) -> Option<&Boundary> {
        self.boundaries.get(run).and_then(Option::as_ref)
    }
}
