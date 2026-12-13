use std::borrow::Cow;
use std::collections::BTreeMap;

use arrow::array::Array;

use scale_info::Path;
use scale_info::form::PortableForm;
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::schema::Schema;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};

use crate::import::index::Sources;
use crate::{ErrorKind, StoreError};

/// The declarations of one index type in one executing runtime.
pub(crate) struct TypeDomain {
    positions: BTreeMap<u32, usize>,
    declarations: Vec<Declaration>,
    domain: Domain,
    charge: Charge,
}

impl TypeDomain {
    pub(crate) fn new(
        schema: &Schema,
        index: &Path<PortableForm>,
        admit: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let mut scratch = admit.split(0);
        let mut candidates = Vec::new();
        for ty in schema.registry().types.iter().filter(|ty| ty.ty.path == *index) {
            if candidates.len() == candidates.capacity() {
                let additional = candidates.len().max(1);
                scratch.reserve(&mut candidates, additional)?;
            }
            candidates.push(ty);
        }
        let mut charge = admit.split(0);
        let mut declarations = Vec::new();
        let mut positions = BTreeMap::new();
        charge.reserve(&mut declarations, candidates.len())?;
        let Ok(position_bytes) = crate::availability::tree_bytes::<(u32, usize)>(candidates.len())
        else {
            return Err(AlignmentError::from(MemoryError::Overflow));
        };
        charge.grow(position_bytes)?;
        for candidate in candidates {
            let _ = positions.insert(candidate.id, declarations.len());
            declarations.push(Declaration::try_from_type_charged(
                schema,
                "member",
                candidate.id,
                &mut charge,
            )?);
        }
        let domain = Domain::new_charged(&declarations, &mut charge)?;
        Ok(Self { positions, declarations, domain, charge })
    }

    pub(crate) fn field(&self) -> &arrow::datatypes::FieldRef {
        self.domain.field()
    }

    pub(crate) fn seek(
        &self,
        value: &dyn Array,
        row: usize,
        admit: &mut Charge,
    ) -> Result<Option<Vec<u8>>, AlignmentError> {
        let mut scratch = admit.split(0);
        let encoded = self.domain.literal(value, row, &mut scratch)?;
        encoded.as_deref().map(|bytes| super::boundary::prefix(bytes, None, admit)).transpose()
    }

    pub(crate) fn same_encoding(&self, other: &Self) -> bool {
        self.domain.same_encoding(&other.domain)
    }

    pub(crate) fn len(&self) -> usize {
        self.positions.len()
    }

    pub(crate) fn ids(&self) -> impl Iterator<Item = u32> {
        self.positions.keys().copied()
    }

    pub(crate) fn encoded<'value>(
        &self,
        position: usize,
        bytes: &'value [u8],
        admit: &mut Charge,
    ) -> Result<Cow<'value, [u8]>, AlignmentError> {
        self.domain.occurrence(position, bytes, admit)
    }

    pub(crate) fn position(&self, id: u32) -> Option<usize> {
        self.positions.get(&id).copied()
    }

    pub(crate) fn occurrence<'value>(
        &self,
        id: u32,
        bytes: &'value [u8],
        admit: &mut Charge,
    ) -> Result<Cow<'value, [u8]>, AlignmentError> {
        let position = self.position(id).ok_or(AlignmentError::UnknownDeclaration)?;
        self.domain.occurrence(position, bytes, admit)
    }

    pub(crate) fn into_declarations(self) -> (Vec<Declaration>, Charge) {
        (self.declarations, self.charge)
    }
}

pub(crate) fn key_schema(sources: Option<&Sources>) -> Option<&Schema> {
    let (_, (storage, _)) = sources?.iter().find(|(_, (_, positions))| !positions.is_empty())?;
    Some(storage.types())
}

/// Whether the boundary changes the key encoding on both sides of a declaration.
pub(crate) fn cuts(
    logical: &shukuzo_core::merkle::Entry,
    older: Option<&Sources>,
    newer: Option<&Sources>,
    admit: &mut Charge,
) -> Result<bool, StoreError> {
    use shukuzo_core::merkle::Entry;

    let Entry::Index(path) = logical else { return Err(StoreError::UnsupportedEntry) };
    let (Some(older), Some(newer)) = (key_schema(older), key_schema(newer)) else {
        return Ok(false);
    };
    if older.identity() == newer.identity() {
        return Ok(false);
    }
    let domains = paired(older, newer, path, admit);
    match domains {
        Ok((before, after)) => Ok(!before.same_encoding(&after)),
        // A producer will refuse that declaration. There is no encoding under which to cut it.
        Err(error) if error.kind() == ErrorKind::Source => Ok(false),
        Err(error) => Err(error),
    }
}

fn paired(
    older: &Schema,
    newer: &Schema,
    path: &Path<PortableForm>,
    admit: &mut Charge,
) -> Result<(TypeDomain, TypeDomain), StoreError> {
    let older = TypeDomain::new(older, path, admit).map_err(super::extract::alignment_error)?;
    let newer = TypeDomain::new(newer, path, admit).map_err(super::extract::alignment_error)?;
    Ok((older, newer))
}
