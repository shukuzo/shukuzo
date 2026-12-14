//! Fixed non-byte arrays, unit values and the fixed SCALE representation of wide integers,
//! beside the codec and direct Arrow construction.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, ListArray, UInt32Array,
};
use arrow::buffer::{BooleanBuffer, OffsetBuffer};
use arrow::datatypes::DataType;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeDefPrimitive};

use crate::columns;

const COUNT: usize = 256;

pub(crate) fn run() {
    fixed::<0>();
    fixed::<4>();
    fixed::<64>();
    columns::measure(&columns::schema::<()>(), "unit values", &[(); COUNT], |values, _| {
        Arc::new(BooleanArray::new(BooleanBuffer::new_set(values.len()), None))
    });
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<[u8; 32]>()).id;
    let registry: PortableRegistry = registry.into();
    let values: Vec<_> = (0..COUNT).map(|row| [row as u8; 32]).collect();
    for (name, primitive) in [
        ("unsigned 256 bit integers", TypeDefPrimitive::U256),
        ("signed 256 bit integers", TypeDefPrimitive::I256),
    ] {
        let mut registry = registry.clone();
        registry.types[id as usize].ty.type_def = TypeDef::Primitive(primitive);
        columns::measure(&columns::portable(registry, id), name, &values, |values, _| {
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(values.iter().map(<[u8; 32]>::as_slice))
                    .unwrap(),
            )
        });
    }
}

fn fixed<const N: usize>() {
    let values: Vec<[u32; N]> =
        (0..COUNT).map(|row| core::array::from_fn(|item| (row * N + item) as u32)).collect();
    columns::measure(
        &columns::schema::<[u32; N]>(),
        &format!("arrays of {N} u32 values"),
        &values,
        |values, field| {
            let items: ArrayRef =
                Arc::new(UInt32Array::from_iter_values(values.iter().flatten().copied()));
            if N == 0 {
                let DataType::List(item) = field.data_type() else {
                    panic!("empty arrays use list offsets")
                };
                Arc::new(ListArray::new(
                    Arc::clone(item),
                    OffsetBuffer::from_lengths(values.iter().map(|_| 0)),
                    items,
                    None,
                ))
            } else {
                let DataType::FixedSizeList(item, width) = field.data_type() else {
                    panic!("nonempty arrays have a fixed width")
                };
                Arc::new(FixedSizeListArray::new(Arc::clone(item), *width, items, None))
            }
        },
    );
}
