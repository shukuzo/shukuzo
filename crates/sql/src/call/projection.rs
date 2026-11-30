use crate::error::external;
use arrow::array::{Array, ArrayRef, AsArray as _};
use arrow::datatypes::{DataType, Fields};
use datafusion::common::Result;
use shukuzo_core::decode::Depth;
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::schema::alignment::Domain;
use shukuzo_store::StoreError;

const BITS_PER_BYTE: usize = 8;

/// A projected enum replaces numeric indices with names. Absent record members can allocate
/// entire fixed-size arrays even when none of their bytes occurred in the runtime result.
pub(crate) fn array(domain: &Domain, input: &ArrayRef, charge: &mut Charge) -> Result<ArrayRef> {
    let plan =
        Shape { source: Some(input.as_ref()), rows: input.len(), tag: 0, depth: Depth::ROOT };
    plan.reserve(domain.field().data_type(), charge)
        .map_err(|error| external("runtime call result projection")(StoreError::from(error)))?;
    domain.project(input).map_err(external("runtime call result"))
}

#[derive(Clone, Copy)]
struct Shape<'source> {
    source: Option<&'source dyn Array>,
    rows: usize,
    tag: usize,
    depth: Depth,
}

impl Shape<'_> {
    fn reserve(self, target: &DataType, charge: &mut Charge) -> Result<(), MemoryError> {
        if self.source.is_some_and(|value| value.data_type() == target) {
            return Ok(());
        }
        let below = self.depth.descend().ok_or(MemoryError::Overflow)?;
        // Arrow may allocate one validity bitmap even when all values are absent.
        charge.grow(self.rows.div_ceil(BITS_PER_BYTE))?;
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match target {
            DataType::Struct(fields) => {
                let native = self.source.and_then(|array| array.as_struct_opt());
                let tag = variant_name_bytes(fields);
                for field in fields {
                    let source = native.and_then(|array| array.column_by_name(field.name()));
                    let shape = Shape {
                        source: source.map(AsRef::as_ref),
                        rows: self.rows,
                        tag,
                        depth: below,
                    };
                    shape.reserve(field.data_type(), charge)?;
                }
                Ok(())
            }
            DataType::List(item) => {
                let source = self.source.and_then(|array| array.as_list_opt::<i32>());
                let values = source.map(|array| array.values().as_ref());
                let rows = match values {
                    Some(array) => array.len(),
                    None => 0,
                };
                let shape = Shape { source: values, rows, tag: 0, depth: below };
                if source.is_none() {
                    self.offsets(charge)?;
                }
                shape.reserve(item.data_type(), charge)
            }
            DataType::FixedSizeList(item, length) => {
                let source = self.source.and_then(|array| array.as_fixed_size_list_opt());
                let values = source.map(|array| array.values().as_ref());
                let Ok(length) = usize::try_from(*length) else {
                    return Err(MemoryError::Overflow);
                };
                let rows = self.rows.checked_mul(length).ok_or(MemoryError::Overflow)?;
                let shape = Shape { source: values, rows, tag: 0, depth: below };
                shape.reserve(item.data_type(), charge)
            }
            DataType::Utf8 | DataType::Utf8View => {
                self.offsets(charge)?;
                self.grow_rows(self.tag, charge)
            }
            DataType::Binary => self.offsets(charge),
            DataType::FixedSizeBinary(width) => {
                let Ok(width) = usize::try_from(*width) else { return Err(MemoryError::Overflow) };
                self.grow_rows(width, charge)
            }
            DataType::Boolean => charge.grow(self.rows.div_ceil(BITS_PER_BYTE)),
            DataType::Null => Ok(()),
            primitive => {
                self.grow_rows(primitive.primitive_width().ok_or(MemoryError::Overflow)?, charge)
            }
        }
    }

    fn offsets(self, charge: &mut Charge) -> Result<(), MemoryError> {
        let count = self.rows.checked_add(1).ok_or(MemoryError::Overflow)?;
        let bytes = count.checked_mul(size_of::<i32>()).ok_or(MemoryError::Overflow)?;
        charge.grow(bytes)
    }

    fn grow_rows(self, width: usize, charge: &mut Charge) -> Result<(), MemoryError> {
        charge.grow(self.rows.checked_mul(width).ok_or(MemoryError::Overflow)?)
    }
}

fn variant_name_bytes(fields: &Fields) -> usize {
    let Some((_, variants)) = fields.find("variants") else { return 0 };
    let DataType::Struct(arms) = variants.data_type() else { return 0 };
    let mut longest = 0;
    for field in arms {
        longest = longest.max(field.name().len());
    }
    longest
}
