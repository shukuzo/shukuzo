use std::fmt;
use std::sync::Arc;

use arrow::array::Array;
use arrow::datatypes::FieldRef;

use crate::StoreError;
use crate::import::index::boundary::Boundary;
use crate::import::index::domain::TypeDomain;
use crate::import::index::extract;

/// The logical value domain and encoding in force at one block.
pub struct LookupEncoding(Encoding);

enum Encoding {
    Run(Arc<TypeDomain>),
    Boundary(Box<Boundary>),
}

impl fmt::Debug for LookupEncoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LookupEncoding")
            .field("field", self.field())
            .field("side_framed", &matches!(&self.0, Encoding::Boundary(_)))
            .finish_non_exhaustive()
    }
}

impl LookupEncoding {
    pub(crate) fn try_new(
        current: &Arc<TypeDomain>,
        predecessor: Option<&Arc<TypeDomain>>,
    ) -> Result<Self, StoreError> {
        if let Some(older) = predecessor
            && !Arc::ptr_eq(older, current)
            && !current.same_encoding(older)
        {
            let boundary = Boundary::try_new(older, current).map_err(extract::alignment_error)?;
            return Ok(Self(Encoding::Boundary(Box::new(boundary))));
        }
        Ok(Self(Encoding::Run(Arc::clone(current))))
    }

    /// The field used to bind the current run's value.
    pub fn field(&self) -> &FieldRef {
        match &self.0 {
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
        format: Option<shukuzo_core::ss58::Format>,
    ) -> Result<[Option<Vec<u8>>; 2], StoreError> {
        match &self.0 {
            Encoding::Run(domain) => {
                Ok([None, domain.seek(value, row, format).map_err(extract::alignment_error)?])
            }
            Encoding::Boundary(boundary) => {
                boundary.seeks(value, row, format).map_err(extract::alignment_error)
            }
        }
    }
}
