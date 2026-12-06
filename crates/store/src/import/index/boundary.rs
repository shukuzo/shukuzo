use arrow::array::Array;
use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use std::borrow::Cow;

use crate::file::raw::Presence;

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
    older: Domain,
    newer: Domain,
    common: Domain,
    newer_at: usize,
    side_framed: bool,
    older_matches_common: bool,
    newer_matches_common: bool,
}

impl Boundary {
    pub(crate) fn new(
        mut older: Vec<Declaration>,
        newer: Vec<Declaration>,
        admit: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let old_domain = Domain::new_charged(&older, admit)?;
        let new_domain = Domain::new_charged(&newer, admit)?;
        let newer_at = older.len();
        let mut scratch = admit.split(0);
        scratch.reserve(&mut older, newer.len())?;
        older.extend(newer);
        let common = Domain::new_charged(&older, admit)?;
        let side_framed = !old_domain.same_encoding(&new_domain);
        let older_matches_common = common.same_encoding(&old_domain);
        let newer_matches_common = common.same_encoding(&new_domain);
        Ok(Self {
            older: old_domain,
            newer: new_domain,
            common,
            newer_at,
            side_framed,
            older_matches_common,
            newer_matches_common,
        })
    }

    fn members<'bytes>(
        &self,
        side: Presence,
        members: &[Member<'bytes>],
        admit: &mut Charge,
    ) -> Result<Vec<Aligned<'bytes>>, AlignmentError> {
        let (domain, offset, identical) = if matches!(side, Presence::Present) {
            (&self.newer, self.newer_at, self.newer_matches_common)
        } else {
            (&self.older, 0, self.older_matches_common)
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

    pub(crate) fn current_field(&self) -> &arrow::datatypes::FieldRef {
        self.newer.field()
    }

    /// The member prefixes of the removals and additions the literal can represent.
    pub(crate) fn seeks(
        &self,
        literal: &dyn Array,
        row: usize,
        admit: &mut Charge,
    ) -> Result<[Option<Vec<u8>>; 2], AlignmentError> {
        let mut scratch = admit.split(0);
        if !self.side_framed {
            let value = self.newer.literal(literal, row, &mut scratch)?;
            let seek = value.as_deref().map(|bytes| prefix(bytes, None, admit)).transpose()?;
            return Ok([None, seek]);
        }
        let older = self.older.literal(literal, row, &mut scratch)?;
        let newer = self.newer.literal(literal, row, &mut scratch)?;
        let mut prefixes = admit.split(0);
        let seeks = [
            older.as_deref().map(|bytes| prefix(bytes, Some(false), &mut prefixes)).transpose()?,
            newer.as_deref().map(|bytes| prefix(bytes, Some(true), &mut prefixes)).transpose()?,
        ];
        admit.absorb(prefixes);
        Ok(seeks)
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
    use super::Boundary;
    use arrow::datatypes::FieldRef;

    impl Boundary {
        pub(crate) fn field(&self) -> &FieldRef {
            self.common.field()
        }
    }
}
