use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::code::declared::Resolved;
use crate::file::raw::Presence;
use crate::import::index::boundary::{self, Boundary, Member};
use crate::import::index::domain::TypeDomain;
use crate::import::index::{Source, extract};

#[derive(Clone, Copy)]
pub(crate) struct KeyDeclaration<'source> {
    pub storage: &'source Resolved,
    pub keys: &'source [Program],
    pub positions: &'source [(usize, usize)],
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
    pub(crate) fn rows(
        &self,
        admit: &mut Charge,
        snapshot: Option<&mut Vec<crate::file::Row>>,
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
        if let Some(snapshot) = snapshot {
            for member in values(&self.after, &after, &mut scratch)? {
                snapshot.push(crate::import::index::indexed(
                    &(member.as_ref(), self.entry, suffix),
                    self.block,
                    Presence::Present,
                ));
            }
        }
        let changes = match self.boundary {
            Some(boundary) => {
                boundary.changes(&before, &after, &mut scratch).map_err(extract::alignment_error)?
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
        let mut members = extract::storage_members(
            declared.storage,
            declared.keys,
            declared.positions,
            self.entry,
            key,
            self.block,
            admit,
        )?;
        if !state.present {
            members.clear();
        }
        Ok(members)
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
            changes.push((
                boundary::prefix(member.as_ref(), None, admit).map_err(extract::alignment_error)?,
                present,
            ));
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
            .map_err(extract::alignment_error)?;
        let _ = values.insert(encoded);
    }
    Ok(values)
}

/// The aligned inputs to one key membership fold.
pub(crate) struct Domains {
    runs: Vec<Option<Arc<TypeDomain>>>,
    boundaries: Vec<Option<Boundary>>,
    #[expect(
        dead_code,
        reason = "keeps the run domains and boundary tables charged while the fold holds them"
    )]
    charge: Charge,
}

impl Domains {
    pub(crate) fn try_new(
        runs: &[crate::import::index::Declaration<'_>],
        admit: &mut Charge,
    ) -> Result<Self, StoreError> {
        let mut charge = admit.split(0);
        let mut current: Vec<Option<Arc<TypeDomain>>> = Vec::new();
        let mut boundaries = Vec::new();
        charge.reserve(&mut current, runs.len())?;
        charge.reserve(&mut boundaries, runs.len())?;
        for run in runs {
            let local = run.sources.map(|run| run.domain().map(Arc::clone)).transpose()?;
            let boundary = match (current.last().and_then(Option::as_ref), local.as_ref()) {
                (Some(older), Some(newer)) if !older.same_encoding(newer) => Some(
                    Boundary::try_new(older, newer, &mut charge)
                        .map_err(extract::alignment_error)?,
                ),
                _ => None,
            };
            current.push(local);
            boundaries.push(boundary);
        }
        Ok(Self { runs: current, boundaries, charge })
    }

    pub(crate) fn state<'source>(
        &'source self,
        run: usize,
        source: Option<&'source Source>,
        presence: Presence,
    ) -> KeyPresence<'source> {
        // reason: this source belongs to the run at the same ordinal.
        let declaration = match (source, self.runs.get(run).and_then(Option::as_ref)) {
            (Some(Source::Keys { storage, positions, keys }), Some(domain)) => {
                Some(KeyDeclaration { storage, keys, positions, domain })
            }
            _ => None,
        };
        KeyPresence { declaration, present: matches!(presence, Presence::Present) }
    }

    pub(crate) fn boundary(&self, run: usize) -> Option<&Boundary> {
        self.boundaries.get(run).and_then(Option::as_ref)
    }
}
