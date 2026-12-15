use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::Array;
use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::schema::alignment::{AlignmentError, Domain};

use crate::file::raw::Presence;
use crate::import::index::domain::TypeDomain;

pub(crate) struct Member<'bytes> {
    pub declaration: usize,
    pub bytes: &'bytes [u8],
}

struct Aligned<'bytes> {
    logical: Cow<'bytes, [u8]>,
    local: Option<Cow<'bytes, [u8]>>,
}

/// Both encoders and their common comparison domain for one declaration boundary.
pub(crate) struct Boundary {
    older: Arc<TypeDomain>,
    newer: Arc<TypeDomain>,
    common: Domain,
    newer_at: usize,
    side_framed: bool,
    older_matches_common: bool,
    newer_matches_common: bool,
}

impl Boundary {
    pub(crate) fn new(
        older: &Arc<TypeDomain>,
        newer: &Arc<TypeDomain>,
        admit: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let newer_at = older.declarations.len();
        let common = Domain::across(&older.declarations, &newer.declarations, admit)?;
        let side_framed = !older.same_encoding(newer);
        let older_matches_common = common.same_encoding(&older.domain);
        let newer_matches_common = common.same_encoding(&newer.domain);
        Ok(Self {
            older: Arc::clone(older),
            newer: Arc::clone(newer),
            common,
            newer_at,
            side_framed,
            older_matches_common,
            newer_matches_common,
        })
    }

    /// Writes exactly the storage membership difference, using the local encoder on each side.
    pub(crate) fn changes(
        &self,
        before: &[Member<'_>],
        after: &[Member<'_>],
        admit: &mut Charge,
    ) -> Result<Vec<(Vec<u8>, bool)>, AlignmentError> {
        let mut scratch = admit.split(0);
        let before = self.members(Presence::Absent, before, &mut scratch)?;
        let after = self.members(Presence::Present, after, &mut scratch)?;
        let mut changes = Vec::new();
        for (present, from, other) in [(false, &before, &after), (true, &after, &before)] {
            for member in from {
                if other.binary_search_by(|value| value.logical.cmp(&member.logical)).is_ok() {
                    continue;
                }
                if changes.len() == changes.capacity() {
                    let additional = changes.len().max(1);
                    admit.reserve(&mut changes, additional)?;
                }
                let value = match &member.local {
                    Some(local) => local.as_ref(),
                    None => member.logical.as_ref(),
                };
                changes.push((
                    prefix(value, if self.side_framed { Some(present) } else { None }, admit)?,
                    present,
                ));
            }
        }
        Ok(changes)
    }

    pub(crate) fn is_account(&self) -> bool {
        self.newer.is_account()
    }

    pub(crate) fn current_field(&self) -> &arrow::datatypes::FieldRef {
        self.newer.field()
    }

    /// The member prefixes of the removals and additions the literal can represent.
    pub(crate) fn seeks(
        &self,
        literal: &dyn Array,
        row: usize,
        format: Option<shukuzo_core::ss58::Format>,
        admit: &mut Charge,
    ) -> Result<[Option<Vec<u8>>; 2], AlignmentError> {
        let mut scratch = admit.split(0);
        if !self.side_framed {
            let value = self.newer.domain.literal(literal, row, format, &mut scratch)?;
            let seek = value.as_deref().map(|bytes| prefix(bytes, None, admit)).transpose()?;
            return Ok([None, seek]);
        }
        let older = self.older.domain.literal(literal, row, format, &mut scratch)?;
        let newer = self.newer.domain.literal(literal, row, format, &mut scratch)?;
        let mut prefixes = admit.split(0);
        let seeks = [
            older.as_deref().map(|bytes| prefix(bytes, Some(false), &mut prefixes)).transpose()?,
            newer.as_deref().map(|bytes| prefix(bytes, Some(true), &mut prefixes)).transpose()?,
        ];
        admit.absorb(prefixes);
        Ok(seeks)
    }

    fn members<'bytes>(
        &self,
        side: Presence,
        members: &[Member<'bytes>],
        admit: &mut Charge,
    ) -> Result<Vec<Aligned<'bytes>>, AlignmentError> {
        let (domain, offset, identical) = if matches!(side, Presence::Present) {
            (&self.newer.domain, self.newer_at, self.newer_matches_common)
        } else {
            (&self.older.domain, 0, self.older_matches_common)
        };
        let mut aligned = Vec::new();
        admit.reserve(&mut aligned, members.len())?;
        for member in members {
            let logical =
                self.common.occurrence(offset + member.declaration, member.bytes, admit)?;
            let local = if identical {
                None
            } else {
                Some(domain.occurrence(member.declaration, member.bytes, admit)?)
            };
            aligned.push(Aligned { logical, local });
        }
        aligned.sort_unstable_by(|left, right| left.logical.cmp(&right.logical));
        aligned.dedup_by(|left, right| left.logical == right.logical);
        Ok(aligned)
    }
}

pub(crate) fn prefix(
    value: &[u8],
    side: Option<bool>,
    admit: &mut Charge,
) -> Result<Vec<u8>, AlignmentError> {
    let bytes =
        value.len().checked_add(usize::from(side.is_some())).ok_or(MemoryError::Overflow)?;
    let Ok(length) = u32::try_from(bytes) else {
        return Err(AlignmentError::from(MemoryError::Overflow));
    };
    let length = Compact(length);
    let mut output = Vec::new();
    admit.reserve(
        &mut output,
        bytes.checked_add(length.encoded_size()).ok_or(MemoryError::Overflow)?,
    )?;
    length.encode_to(&mut output);
    if let Some(present) = side {
        output.push(u8::from(present));
    }
    output.extend_from_slice(value);
    Ok(output)
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::FieldRef;

    use crate::import::index::boundary::Boundary;

    impl Boundary {
        pub(crate) fn field(&self) -> &FieldRef {
            self.common.field()
        }
    }
}
