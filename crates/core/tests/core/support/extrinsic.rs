//! A decoded extrinsic row encoded back to its canonical length-prefixed bytes, so a test proves
//! the row keeps every byte of the extrinsic it was decoded from.

use core::ops::Range;
use std::collections::BTreeMap;

use arrow::array::{Array, AsArray as _};
use arrow::datatypes::{DataType, UInt8Type};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use shukuzo_core::encode::{self, EncodeError};
use shukuzo_core::extrinsic::table::Table;
use sp_runtime::generic::Preamble;

/// The encoder of `value`'s rows, each a complete extrinsic of `table`'s Arrow value.
pub fn encode<'a>(
    table: &'a Table,
    value: &'a dyn Array,
) -> Result<impl Fn(usize) -> Result<Vec<u8>, EncodeError>, EncodeError> {
    let value = value.as_struct();
    let preamble = value.column(0).as_primitive::<UInt8Type>();
    // The table's roots are the address, signature and call, then each declared extension
    // version's members in version order, as the extensions' variants list them.
    let mut roots: Vec<&dyn Array> = value.columns()[1..4].iter().map(AsRef::as_ref).collect();
    let mut versions = BTreeMap::<u8, Range<usize>>::new();
    let extension = if matches!(value.column(4).data_type(), DataType::Null) {
        None
    } else {
        let extension = value.column(4).as_struct();
        let variants = extension.column(1).as_struct();
        for (field, member) in variants.fields().iter().zip(variants.columns()) {
            let start = roots.len();
            if let DataType::Struct(_) = member.data_type() {
                roots.extend(member.as_struct().columns().iter().map(AsRef::as_ref));
            }
            let _ = versions.insert(field.name().parse().unwrap(), start..roots.len());
        }
        Some((extension, extension.column(0).as_primitive::<UInt8Type>()))
    };
    let encoders = roots
        .iter()
        .enumerate()
        .map(|(root, value)| encode::rows(table.types(), root, *value))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(move |row| {
        let mut header = vec![preamble.value(row)];
        if let Some((extension, tags)) = extension
            && !extension.is_null(row)
        {
            header.push(tags.value(row));
        }
        let preamble = Preamble::<(), (), ()>::decode(&mut header.as_slice()).unwrap();
        let (signed, version) = match preamble {
            Preamble::Bare(_) => (false, None),
            Preamble::Signed(..) => (true, Some(0)),
            Preamble::General(version, ()) => (false, Some(version)),
        };
        let mut payload = preamble.encode();
        let members = version.into_iter().flat_map(|version| versions[&version].clone());
        let order = [0, 1].into_iter().filter(|_| signed).chain(members).chain([2]);
        for root in order {
            payload.extend(encoders[root].row(row)?);
        }
        let mut bytes = Compact(u32::try_from(payload.len()).unwrap()).encode();
        bytes.extend(payload);
        Ok(bytes)
    })
}
