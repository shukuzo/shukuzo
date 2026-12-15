use std::fmt;
use std::sync::Arc;

use arrow::array::Array;
use arrow::datatypes::FieldRef;
use shukuzo_core::memory::Charge;

use crate::StoreError;
use crate::import::index::boundary::Boundary;
use crate::import::index::domain::TypeDomain;
use crate::import::index::extract;

/// The logical value domain and encoding in force at one block.
pub struct LookupEncoding {
    encoding: Encoding,
    #[expect(
        dead_code,
        reason = "keeps the boundary encoding allocation charged while this lookup encoding lives"
    )]
    allocation: Charge,
}

enum Encoding {
    Run(Arc<TypeDomain>),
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
        current: &Arc<TypeDomain>,
        predecessor: Option<&Arc<TypeDomain>>,
        charge: &mut Charge,
    ) -> Result<Self, StoreError> {
        if let Some(older) = predecessor
            && !Arc::ptr_eq(older, current)
            && !current.same_encoding(older)
        {
            let mut owner = charge.split(0);
            owner.grow(size_of::<Boundary>())?;
            let boundary =
                Boundary::new(older, current, &mut owner).map_err(extract::alignment_error)?;
            return Ok(Self {
                encoding: Encoding::Boundary(Box::new(boundary)),
                allocation: owner,
            });
        }
        Ok(Self { encoding: Encoding::Run(Arc::clone(current)), allocation: charge.split(0) })
    }

    /// The field used to bind the current run's value. Its owner is this encoding.
    pub fn field(&self) -> &FieldRef {
        match &self.encoding {
            Encoding::Run(domain) => domain.field(),
            Encoding::Boundary(boundary) => boundary.current_field(),
        }
    }

    /// Whether the current run's root value is an SDK account.
    pub fn is_account(&self) -> bool {
        match &self.encoding {
            Encoding::Run(domain) => domain.is_account(),
            Encoding::Boundary(boundary) => boundary.is_account(),
        }
    }

    /// Prefixes for the same literal on the two sides. The second slot is the ordinary prefix
    /// outside a representation boundary. An unrepresentable side has no prefix.
    pub fn prefixes(
        &self,
        value: &dyn Array,
        row: usize,
        format: Option<shukuzo_core::ss58::Format>,
        charge: &mut Charge,
    ) -> Result<[Option<Vec<u8>>; 2], StoreError> {
        match &self.encoding {
            Encoding::Run(domain) => Ok([
                None,
                domain.seek(value, row, format, charge).map_err(extract::alignment_error)?,
            ]),
            Encoding::Boundary(boundary) => {
                boundary.seeks(value, row, format, charge).map_err(extract::alignment_error)
            }
        }
    }

    /// Whether the two prefix slots are side-framed at this block.
    pub const fn is_boundary(&self) -> bool {
        matches!(&self.encoding, Encoding::Boundary(_))
    }
}
