use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::Array;
use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::memory::MemoryError;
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
    older_matches_common: bool,
    newer_matches_common: bool,
}

impl Boundary {
    pub(crate) fn try_new(
        older: &Arc<TypeDomain>,
        newer: &Arc<TypeDomain>,
    ) -> Result<Self, AlignmentError> {
        let newer_at = older.declarations().len();
        let common = Domain::across(older.declarations(), newer.declarations())?;
        let older_matches_common = common.same_encoding(older.domain());
        let newer_matches_common = common.same_encoding(newer.domain());
        Ok(Self {
            older: Arc::clone(older),
            newer: Arc::clone(newer),
            common,
            newer_at,
            older_matches_common,
            newer_matches_common,
        })
    }

    /// Writes exactly the storage membership difference, using the local encoder on each side.
    pub(crate) fn changes(
        &self,
        before: &[Member<'_>],
        after: &[Member<'_>],
    ) -> Result<Vec<(Vec<u8>, bool)>, AlignmentError> {
        let before = self.members(Presence::Absent, before)?;
        let after = self.members(Presence::Present, after)?;
        let mut changes = Vec::new();
        for (present, from, other) in [(false, &before, &after), (true, &after, &before)] {
            for member in from {
                if other.binary_search_by(|value| value.logical.cmp(&member.logical)).is_ok() {
                    continue;
                }
                let value = match &member.local {
                    Some(local) => local.as_ref(),
                    None => member.logical.as_ref(),
                };
                changes.push((prefix(value, Some(present))?, present));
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
        format: Option<shukuzo_core::ss58::Format>,
    ) -> Result<[Option<Vec<u8>>; 2], AlignmentError> {
        let older = self.older.domain().literal(literal, row, format)?;
        let newer = self.newer.domain().literal(literal, row, format)?;
        Ok([
            older.as_deref().map(|bytes| prefix(bytes, Some(false))).transpose()?,
            newer.as_deref().map(|bytes| prefix(bytes, Some(true))).transpose()?,
        ])
    }

    fn members<'bytes>(
        &self,
        side: Presence,
        members: &[Member<'bytes>],
    ) -> Result<Vec<Aligned<'bytes>>, AlignmentError> {
        let (domain, offset, identical) = if matches!(side, Presence::Present) {
            (self.newer.domain(), self.newer_at, self.newer_matches_common)
        } else {
            (self.older.domain(), 0, self.older_matches_common)
        };
        let mut aligned = Vec::with_capacity(members.len());
        for member in members {
            let logical = self.common.occurrence(offset + member.declaration, member.bytes)?;
            let local = if identical {
                None
            } else {
                Some(domain.occurrence(member.declaration, member.bytes)?)
            };
            aligned.push(Aligned { logical, local });
        }
        aligned.sort_unstable_by(|left, right| left.logical.cmp(&right.logical));
        aligned.dedup_by(|left, right| left.logical == right.logical);
        Ok(aligned)
    }
}

pub(crate) fn prefix(value: &[u8], side: Option<bool>) -> Result<Vec<u8>, AlignmentError> {
    let bytes = value.len() + usize::from(side.is_some());
    let Ok(length) = u32::try_from(bytes) else {
        return Err(AlignmentError::from(MemoryError::Overflow));
    };
    let length = Compact(length);
    let mut output = Vec::with_capacity(bytes + length.encoded_size());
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
