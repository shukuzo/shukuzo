use arrow::array::Array;
use arrow::datatypes::FieldRef;
use scale_info::Path;
use scale_info::form::PortableForm;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;
use std::fmt;

use super::boundary::Boundary;
use super::domain::TypeDomain;
use super::extract::alignment_error;
use crate::StoreError;
use crate::chain::extension::Extension;

/// The logical value domain and encoding in force at one block.
pub struct LookupEncoding {
    encoding: Encoding,
    _allocation: Charge,
}

enum Encoding {
    Run(Box<TypeDomain>),
    Boundary(Box<Boundary>),
}

impl fmt::Debug for LookupEncoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LookupEncoding")
            .field("field", self.field())
            .field("side_framed", &self.is_boundary())
            .finish_non_exhaustive()
    }
}

impl LookupEncoding {
    pub(crate) fn new(
        schema: &Schema,
        predecessor: Option<&Schema>,
        extension: &Extension,
        path: &Path<PortableForm>,
        charge: &mut Charge,
    ) -> Result<Self, StoreError> {
        let current = TypeDomain::new(schema, extension, path, charge).map_err(alignment_error)?;
        if let Some(predecessor) =
            predecessor.filter(|previous| previous.identity() != schema.identity())
        {
            let older =
                TypeDomain::new(predecessor, extension, path, charge).map_err(alignment_error)?;
            if !current.same_encoding(&older) {
                let (older, _older_guard) = older.into_declarations();
                let (current, _current_guard) = current.into_declarations();
                let mut owner = charge.split(0);
                owner.grow(size_of::<Boundary>())?;
                let boundary =
                    Boundary::new(older, current, &mut owner).map_err(alignment_error)?;
                return Ok(Self {
                    encoding: Encoding::Boundary(Box::new(boundary)),
                    _allocation: owner,
                });
            }
        }
        let mut owner = charge.split(0);
        owner.grow(size_of::<TypeDomain>())?;
        Ok(Self { encoding: Encoding::Run(Box::new(current)), _allocation: owner })
    }

    /// The field used to bind the current run's value. Its owner is this encoding.
    pub fn field(&self) -> &FieldRef {
        match &self.encoding {
            Encoding::Run(domain) => domain.field(),
            Encoding::Boundary(boundary) => boundary.current_field(),
        }
    }

    /// Prefixes for the same literal on the two sides. The second slot is the ordinary prefix
    /// outside a representation boundary. An unrepresentable side has no prefix.
    pub fn prefixes(
        &self,
        value: &dyn Array,
        row: usize,
        charge: &mut Charge,
    ) -> Result<[Option<Vec<u8>>; 2], StoreError> {
        match &self.encoding {
            Encoding::Run(domain) => {
                Ok([None, domain.seek(value, row, charge).map_err(alignment_error)?])
            }
            Encoding::Boundary(boundary) => {
                boundary.seeks(value, row, charge).map_err(alignment_error)
            }
        }
    }

    /// Whether the two prefix slots are side-framed at this block.
    pub const fn is_boundary(&self) -> bool {
        matches!(&self.encoding, Encoding::Boundary(_))
    }
}
