//! Extrinsic selection preparation beside its public field-projection and Arrow components.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, AsArray as _, StructArray};
use arrow::datatypes::{DataType, FieldRef};
use parity_scale_codec::Encode as _;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use sp_core::crypto::AccountId32;
use sp_runtime::MultiAddress;
use sp_runtime::generic::Preamble;

use crate::{agreements, envelope};

type Envelope = Preamble<MultiAddress<AccountId32, u32>, [u8; 64], ()>;

const CALLS: u32 = 64;

pub(crate) fn run() {
    for count in [0, 1, 16, 64] {
        for versions in [1, 4] {
            let table = Table::try_new(agreements::metadata(count, versions), &[0xA5; 32])
                .unwrap()
                .unwrap();
            let call = envelope::call(32);
            let mut bodies = Vec::new();
            let mut bare = Envelope::Bare(4).encode();
            bare.extend_from_slice(&call);
            bodies.push(bare.encode());
            for version in 0..versions {
                let mut general = Envelope::General(version, ()).encode();
                for index in 0..count {
                    general.extend_from_slice(&(17 + index as u16).encode());
                }
                general.extend_from_slice(&call);
                bodies.push(general.encode());
            }
            let mut signed =
                Envelope::Signed(MultiAddress::Id(AccountId32::new([0x13; 32])), [0x17; 64], ())
                    .encode();
            for index in 0..count {
                signed.extend_from_slice(&(17 + index as u16).encode());
            }
            signed.extend_from_slice(&call);
            bodies.push(signed.encode());
            let inputs: Vec<_> =
                bodies.iter().map(|body| Some(body.as_slice())).chain([None]).collect();
            let full = table.rows(&inputs, &mut Charge::default()).unwrap();
            assert_eq!(full.len(), versions as usize + 3);
            let mut selections = vec![
                ("whole", vec![Vec::new()]),
                ("none", Vec::new()),
                ("preamble", vec![vec![0]]),
                ("address tag", vec![vec![1, 0]]),
                ("signature", vec![vec![2]]),
                ("call pallet", vec![vec![3, 0]]),
                ("signed account", vec![vec![5]]),
                ("all extensions", vec![vec![4]]),
            ];
            if count > 0 {
                selections.push((
                    "first extension in the last version",
                    vec![vec![4, 1, versions as usize - 1, 0]],
                ));
                let alternating: Vec<_> = (0..versions as usize)
                    .flat_map(|version| {
                        (0..count as usize).step_by(2).map(move |index| vec![4, 1, version, index])
                    })
                    .collect();
                if alternating.len() > 1 {
                    selections.push((
                        "reversed alternating extensions",
                        alternating.iter().rev().cloned().collect(),
                    ));
                }
                selections.push(("alternating extensions", alternating));
            }
            for (name, paths) in selections {
                let borrowed: Vec<_> = paths.iter().map(Vec::as_slice).collect();
                let field = project(table.field(), &borrowed);
                assert_eq!(shukuzo_core::decode::select(table.field(), &borrowed).unwrap(), field);
                let expected = values(&full, &field);
                let prepare = || table.selection(&paths).unwrap();
                let selected = prepare();
                assert!(selected.retained_bytes() > 0);
                let actual =
                    table.rows_selection(&inputs, &selected, &mut Charge::default()).unwrap();
                assert_eq!(actual.as_ref(), expected.as_ref(), "{name}");
                assert_eq!(
                    table
                        .selection(&paths)
                        .and_then(|selection| table.rows_selection(
                            &inputs,
                            &selection,
                            &mut Charge::default()
                        ))
                        .unwrap()
                        .as_ref(),
                    expected.as_ref()
                );
                let name = format!(
                    "{name} from {count} extensions in {versions} versions through {} paths",
                    paths.len()
                );
                shukuzo_test_utils::bench::bench(
                    &format!("prepare an extrinsic selection of {name}"),
                    CALLS,
                    prepare,
                );
                shukuzo_test_utils::bench::bench(
                    &format!("select the fields of {name} with decode::select"),
                    CALLS,
                    || shukuzo_core::decode::select(table.field(), &borrowed).unwrap(),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("select the fields of {name} with Arrow"),
                    CALLS,
                    || project(table.field(), &borrowed),
                );
            }
        }
    }
}

fn project(field: &FieldRef, paths: &[&[usize]]) -> FieldRef {
    if paths.iter().any(|path| path.is_empty()) {
        return Arc::clone(field);
    }
    if paths.is_empty() {
        return Arc::new(field.as_ref().clone().with_data_type(DataType::Null).with_nullable(true));
    }
    let DataType::Struct(children) = field.data_type() else {
        panic!("extrinsic paths descend through struct fields")
    };
    let mut selected = BTreeMap::<usize, Vec<&[usize]>>::new();
    for path in paths {
        selected.entry(path[0]).or_default().push(&path[1..]);
    }
    let children =
        selected.into_iter().map(|(index, paths)| project(&children[index], &paths)).collect();
    Arc::new(field.as_ref().clone().with_data_type(DataType::Struct(children)))
}

fn values(array: &ArrayRef, field: &FieldRef) -> ArrayRef {
    if field.data_type() == &DataType::Null {
        return arrow::array::new_null_array(&DataType::Null, array.len());
    }
    if array.data_type() == field.data_type() {
        return Arc::clone(array);
    }
    let DataType::Struct(fields) = field.data_type() else {
        panic!("selected containers are structs")
    };
    let source = array.as_struct();
    let children = fields
        .iter()
        .map(|field| values(source.column_by_name(field.name()).unwrap(), field))
        .collect();
    Arc::new(StructArray::new(fields.clone(), children, source.nulls().cloned()))
}
