//! One set of selected columns over successive SCALE declarations.

use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::{DataType, Field, FieldRef, Int64Type, UInt16Type, UInt64Type, i256};
use parity_scale_codec::{Compact, Encode as _};
use scale_bits::scale::format::{Format, OrderFormat, StoreFormat};
use scale_info::TypeDefPrimitive;
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::{Binding, Report, Selection, Site};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::alignment::AlignmentError;
use shukuzo_core::schema::declaration::{Arm, Bits, Tree, Wire};

use crate::support::decode;

fn field(name: &str, data: DataType) -> FieldRef {
    Arc::new(Field::new(name, data, true))
}

fn record(name: &str, children: Vec<FieldRef>) -> FieldRef {
    field(name, DataType::Struct(children.into()))
}

fn option(name: &str) -> FieldRef {
    record(name, vec![field("tag", DataType::Utf8), field("Some", DataType::UInt16)])
}

fn program(tree: &Tree, output: &FieldRef) -> Program {
    Program::declared(&tree.into(), &Selection::new(Arc::clone(output)), &mut Charge::default())
        .unwrap()
}

#[test]
fn one_batch_widens_reorders_and_pads_selected_members_across_declarations() {
    let count = field("count", DataType::UInt64);
    let value = record(
        "value",
        vec![
            Arc::clone(&count),
            field("skip", DataType::Binary),
            field("change", DataType::Int64),
            option("maybe"),
        ],
    );
    let mut selection = Selection::new(value);
    selection.reserve(&["maybe"]);
    let selection = selection.project(&[&[3], &[0], &[2]]).unwrap();
    let early = Tree::Record(vec![
        (Some("skip".into()), Tree::Bytes(None)),
        (Some("change".into()), Tree::Primitive(TypeDefPrimitive::I8)),
        (Some("count".into()), Tree::Compact(Box::new(Tree::Primitive(TypeDefPrimitive::U16)))),
    ]);
    let late = Tree::Record(vec![
        (Some("maybe".into()), Tree::Option(Box::new(Tree::Primitive(TypeDefPrimitive::U8)))),
        (Some("count".into()), Tree::Primitive(TypeDefPrimitive::U64)),
    ]);
    let mut charge = decode::limited(1 << 20);
    let before = Program::declared(&(&early).into(), &selection, &mut charge).unwrap();
    let after = Program::declared(&(&late).into(), &selection, &mut charge).unwrap();
    let first = (b"payload".to_vec(), i8::MIN, Compact(u16::MAX)).encode();
    let second = (None::<u8>, u64::MAX).encode();
    let third = (Some(12_u8), 0_u64).encode();
    let mut rows = before.decoder(1, &mut charge).unwrap();
    (rows, _) = rows.append(&first, &mut charge).unwrap();
    rows = rows.bind(&after, &mut charge).unwrap();
    let mut inputs = [second.as_slice(), third.as_slice()];
    rows = rows.extend(&mut inputs, &mut charge).unwrap();
    assert!(inputs.iter().all(|rest| rest.is_empty()));
    rows = rows.bind(&before, &mut charge).unwrap();
    (rows, _) = rows.append(&first, &mut charge).unwrap();
    let result = rows.finish(&mut charge).unwrap();
    assert!(Arc::ptr_eq(result.field(), selection.field()));
    let values = result.value().as_struct();
    assert_eq!(values.num_columns(), 3);
    assert!(Arc::ptr_eq(&values.fields()[0], &count));
    assert!(values.fields().iter().all(|field| field.metadata().is_empty()));
    assert_eq!(
        values.column(0).as_primitive::<UInt64Type>().values(),
        &[65535, u64::MAX, 0, 65535]
    );
    assert_eq!(
        values.column(1).as_primitive::<Int64Type>().iter().collect::<Vec<_>>(),
        [Some(-128), None, None, Some(-128)]
    );
    let maybe = values.column(2).as_struct();
    assert!(maybe.is_null(0) && maybe.is_null(3));
    assert_eq!(maybe.column(0).as_string::<i32>().value(1), "None");
    assert_eq!(maybe.column(0).as_string::<i32>().value(2), "Some");
    assert_eq!(maybe.column(1).as_primitive::<UInt16Type>().value(2), 12);
}

#[test]
fn stored_and_nested_options_keep_all_states() {
    let inner = Tree::Option(Box::new(Tree::Primitive(TypeDefPrimitive::U16)));
    let field = option("value");
    let mut charge = Charge::default();
    let mut selection = Selection::new(Arc::clone(&field));
    selection.reserve(&[]);
    let stored = Program::declared(&(&inner).into(), &selection, &mut charge).unwrap();
    let mut rows = stored.decoder(3, &mut charge).unwrap();
    rows.append_null(&mut charge).unwrap();
    rows = rows.extend(&mut [&[0], &[1, 9, 0]], &mut charge).unwrap();
    let stored = rows.finish(&mut charge).unwrap();
    let nested = program(&Tree::Option(Box::new(inner)), &field);
    let results = decode::rows(&nested, &[&[0], &[1, 0], &[1, 1, 9, 0]]).unwrap();
    assert_eq!(stored.value(), results.value());
    let values = results.value().as_struct();
    assert!(values.is_null(0));
    assert!(values.is_valid(1) && values.is_valid(2));
    assert_eq!(
        values.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [None, Some("None"), Some("Some")]
    );
    assert_eq!(
        values.column(1).as_primitive::<UInt16Type>().iter().collect::<Vec<_>>(),
        [None, None, Some(9)]
    );
}

#[test]
fn declared_arms_write_flat_tags_and_reserve_null_for_inactive_payloads() {
    let wide = "A_long_arm_name";
    let tree = Tree::Enum(vec![
        Arm { index: 3, name: "Idle".into(), fields: vec![] },
        Arm {
            index: 129,
            name: "Active".into(),
            fields: vec![(None, Tree::Option(Box::new(Tree::Primitive(TypeDefPrimitive::U8))))],
        },
        Arm {
            index: 255,
            name: wide.into(),
            fields: vec![
                (Some("word".into()), Tree::Primitive(TypeDefPrimitive::Str)),
                (Some("raw".into()), Tree::Bytes(None)),
            ],
        },
    ]);
    let value = record(
        "value",
        vec![
            field("tag", DataType::Utf8),
            option("Active"),
            record(wide, vec![field("raw", DataType::Binary), field("word", DataType::Utf8)]),
        ],
    );
    let word = "a string longer than a view";
    let bytes = vec![0xD5_u8; 20];
    let last = (255_u8, word, &bytes).encode();
    let rows =
        decode::rows(&program(&tree, &value), &[&[3], &[129, 0], &[129, 1, 42], &last, &last])
            .unwrap();
    let results = rows.value().as_struct();
    assert_eq!(results.num_columns(), 3);
    let tags = results.column(0).as_string::<i32>();
    assert_eq!(
        tags.iter().collect::<Vec<_>>(),
        [Some("Idle"), Some("Active"), Some("Active"), Some(wide), Some(wide)]
    );
    assert_eq!(tags.value_data().len(), "IdleActiveActive".len() + 2 * wide.len());
    let active = results.column(1).as_struct();
    assert!(active.is_null(0) && active.is_null(3));
    assert!(active.is_valid(1));
    assert_eq!(active.column(0).as_string::<i32>().value(1), "None");
    assert_eq!(active.column(1).as_primitive::<UInt16Type>().value(2), 42);
    let pair = results.column(2).as_struct();
    assert_eq!(pair.column(0).as_binary::<i32>().value(3), bytes);
    assert_eq!(pair.column(1).as_string::<i32>().value(4), word);
}

#[test]
fn a_refused_text_growth_leaves_the_offsets_and_payload_intact() {
    let mut values = arrow::array::StringBuilder::with_capacity(2, 3);
    values.append_value("one");
    let mut charge = decode::limited(1);
    let error =
        shukuzo_core::decode::program::bytes::append(&mut values, "two", &mut charge).unwrap_err();
    assert!(matches!(error, DecodeError::InsufficientMemory { requested: _ }));
    assert_eq!(charge.bytes(), 0);
    assert_eq!(values.finish().iter().collect::<Vec<_>>(), [Some("one")]);
}

#[test]
fn long_tags_outlive_their_declarations() {
    let first = "First_long_name";
    let second = "Second_long_name";
    let mut charge = decode::limited(1 << 20);
    let value = record("value", vec![field("tag", DataType::Utf8)]);
    let make = |name: &str, charge: &mut Charge| {
        let tree = Tree::Enum(vec![
            Arm { index: 6, name: name.into(), fields: vec![] },
            Arm { index: 4, name: "Idle".into(), fields: vec![] },
        ]);
        Program::declared(&(&tree).into(), &Selection::new(Arc::clone(&value)), charge).unwrap()
    };
    let rows = {
        let early = make(first, &mut charge);
        let late = make(second, &mut charge);
        let mut rows = early.decoder(4, &mut charge).unwrap();
        rows = rows.extend(&mut [&[6]], &mut charge).unwrap();
        rows = rows.bind(&late, &mut charge).unwrap();
        rows = rows.extend(&mut [&[6], &[4]], &mut charge).unwrap();
        rows = rows.bind(&early, &mut charge).unwrap();
        rows = rows.extend(&mut [&[6]], &mut charge).unwrap();
        Arc::clone(rows.finish(&mut charge).unwrap().value())
    };
    let tags = rows.as_struct().column(0).as_string::<i32>();
    assert_eq!(
        tags.iter().collect::<Vec<_>>(),
        [Some(first), Some(second), Some("Idle"), Some(first)]
    );
}

#[test]
fn incompatible_fields_unbound_layouts_and_ambiguous_tags_are_refused() {
    let mut charge = Charge::default();
    let value = field("value", DataType::UInt16);
    for tree in [
        Tree::Primitive(TypeDefPrimitive::I8),
        Tree::Primitive(TypeDefPrimitive::U32),
        Tree::Bytes(Some(2)),
    ] {
        assert!(matches!(
            Program::declared(&(&tree).into(), &Selection::new(Arc::clone(&value)), &mut charge),
            Err(AlignmentError::Incompatible)
        ));
    }
    let tree = Tree::Enum(vec![Arm { name: "tag".into(), index: 1, fields: vec![] }]);
    assert!(
        matches!(Program::declared(&(&tree).into(), &Selection::new(option("value")), &mut charge), Err(AlignmentError::IncompatibleMember(name)) if name == "tag")
    );
    let target = record("value", vec![field("_1", DataType::UInt16)]);
    for missing in [Tree::Recursive(0), Tree::OuterCall, Tree::OuterEvent] {
        let tree =
            Tree::Record(vec![(None, missing), (None, Tree::Primitive(TypeDefPrimitive::U16))]);
        assert!(matches!(
            Program::declared(&(&tree).into(), &Selection::new(Arc::clone(&target)), &mut charge),
            Err(AlignmentError::Decode(DecodeError::MissingDeclaration { path })) if path == "_0"
        ));
    }
}

fn calls(second: Tree) -> [Option<Stored>; 2] {
    let arm =
        |index, name: &str, value| Arm { index, name: name.into(), fields: vec![(None, value)] };
    let outer = Wire {
        root: Tree::Enum(vec![
            arm(1, "First", Tree::Recursive(0)),
            arm(2, "Second", second),
            arm(3, "Byte", Tree::Primitive(TypeDefPrimitive::U8)),
        ]),
        definitions: vec![Tree::Enum(vec![
            arm(1, "Value", Tree::Primitive(TypeDefPrimitive::U8)),
            arm(2, "Recurse", Tree::OuterCall),
        ])],
    };
    [Some(crate::support::schema::store_outer(OuterEnum::Call, &outer, |_| Ok(Vec::new()))), None]
}

#[test]
fn both_indices_are_tested_before_reading_a_payload() {
    let mut charge = Charge::default();
    let outer = calls(Tree::Enum(vec![Arm {
        index: 1,
        name: "Value".into(),
        fields: vec![(None, Tree::Primitive(TypeDefPrimitive::U8))],
    }]));
    let source = Binding {
        tree: &Tree::OuterCall,
        definitions: &[],
        outer: outer.each_ref().map(Option::as_ref),
    };
    let fields = Selection::new(record(
        "call",
        vec![
            field("pallet", DataType::Utf8),
            field("name", DataType::Utf8),
            field("encoded", DataType::Binary),
        ],
    ));
    let calls = Program::declared(&source, &fields, &mut charge).unwrap();
    let rows = decode::rows(&calls, &[&[1, 2, 1, 1, 77], &[3, 9], &[2, 1, 55]]).unwrap();
    let record = rows.value().as_struct();
    assert_eq!(
        record.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("First"), Some("Byte"), Some("Second")]
    );
    assert_eq!(
        record.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Recurse"), None, Some("Value")]
    );
    assert_eq!(record.column(2).as_binary::<i32>().value(0), &[1, 2, 1, 1, 77]);
    assert_eq!(record.column(2).as_binary::<i32>().value(1), &[3, 9]);
    assert!(
        matches!(decode::rows(&calls, &[&[2, 9]]), Err(DecodeError::Column { source, field: _, position: 0 }) if matches!(*source, DecodeError::UnknownVariant { index: 9 }))
    );
    let unit = crate::support::schema::store_outer(
        OuterEnum::Call,
        &Wire { root: Tree::Record(Vec::new()), definitions: Vec::new() },
        |_| Ok(Vec::new()),
    );
    let call = Binding { outer: [Some(&unit), None], ..source };
    let unit_program = Program::declared(&call, &fields, &mut charge).unwrap();
    let unit_row = decode::rows(&unit_program, &[&[]]).unwrap();
    let no_labels = unit_row.value().as_struct();
    assert!(no_labels.column(0).is_null(0));
    assert!(no_labels.column(1).is_null(0));
    assert_eq!(no_labels.column(2).as_binary::<i32>().iter().collect::<Vec<_>>(), [Some(&[][..])]);
    let stored = outer[0].as_ref().unwrap();
    assert_eq!(stored.indices("First", "Value"), Some([1, 1]));
    assert_eq!(stored.indices("Byte", "Value"), None);
    let selection = Selection::new(field("n", DataType::UInt16));
    let program = Program::declared(
        &(&Tree::Primitive(TypeDefPrimitive::U8)).into(),
        &selection,
        &mut charge,
    )
    .unwrap();
    let mut rows = program.decoder(3, &mut charge).unwrap();
    for row in [&[2, 1][..], &[1, 2], &[1, 1, 77]] {
        let _ = stored.header(row);
        if let Some(rest) = row.strip_prefix(&[1, 1]) {
            let (next, tail) = rows.append(rest, &mut charge).unwrap();
            assert_eq!(tail, b"");
            rows = next;
        } else {
            rows.append_null(&mut charge).unwrap();
        }
    }
    let values = rows.finish(&mut charge).unwrap();
    assert_eq!(
        values.value().as_primitive::<UInt16Type>().iter().collect::<Vec<_>>(),
        [None, None, Some(77)]
    );
    assert!(matches!(stored.header(&[1]), Err(DecodeError::UnexpectedEnd)));
    for row in [&[1, 9], &[9, 1], &[2, 9]] {
        assert!(matches!(stored.header(row), Err(DecodeError::UnknownVariant { index: 9 })));
    }
    assert!(matches!(
        decode::cause(
            &program.decoder(1, &mut charge).unwrap().append(&[], &mut charge).unwrap_err()
        ),
        DecodeError::Decode(_)
    ));
    let (_, tail) = program.decoder(1, &mut charge).unwrap().append(&[2, 3], &mut charge).unwrap();
    assert_eq!(tail, &[3]);
}

#[test]
fn an_option_wrapped_by_an_outer_declares_two_arms() {
    let mut charge = Charge::default();
    let outer = calls(Tree::Option(Box::new(Tree::Primitive(TypeDefPrimitive::U8))));
    let stored = outer[0].as_ref().unwrap();
    assert!(matches!(stored.header(&[2]), Err(DecodeError::UnexpectedEnd)));
    assert!(matches!(stored.header(&[2, 9]), Err(DecodeError::UnknownVariant { index: 9 })));
    assert_eq!(stored.indices("Second", "Some"), Some([2, 1]));
    assert_eq!(stored.indices("Second", "None"), Some([2, 0]));
    let selection = Selection::new(field("n", DataType::UInt16));
    let some = Program::declared(
        &(&Tree::Primitive(TypeDefPrimitive::U8)).into(),
        &selection,
        &mut charge,
    )
    .unwrap();
    let none = Program::declared(
        &(&Tree::Record(Vec::new())).into(),
        &Selection::new(field("unit", DataType::Boolean)),
        &mut charge,
    )
    .unwrap();
    let inputs: [&[u8]; 2] = [&[2, 0], &[2, 1, 7]];
    let mut one = some.decoder(2, &mut charge).unwrap();
    let mut empty = none.decoder(2, &mut charge).unwrap();
    for input in inputs {
        let _ = stored.header(input).unwrap();
        if let Some(rest) = input.strip_prefix(&[2, 1]) {
            let (next, tail) = one.append(rest, &mut charge).unwrap();
            assert_eq!(tail, b"");
            one = next;
        } else {
            one.append_null(&mut charge).unwrap();
        }
        if let Some(rest) = input.strip_prefix(&[2, 0]) {
            let (next, tail) = empty.append(rest, &mut charge).unwrap();
            assert_eq!(tail, b"");
            empty = next;
        } else {
            empty.append_null(&mut charge).unwrap();
        }
    }
    assert_eq!(
        one.finish(&mut charge)
            .unwrap()
            .value()
            .as_primitive::<UInt16Type>()
            .iter()
            .collect::<Vec<_>>(),
        [None, Some(7)]
    );
    assert_eq!(
        empty.finish(&mut charge).unwrap().value().as_boolean().iter().collect::<Vec<_>>(),
        [Some(true), None]
    );
    let source = Binding {
        tree: &Tree::OuterCall,
        definitions: &[],
        outer: outer.each_ref().map(Option::as_ref),
    };
    let fields = Selection::new(record("call", vec![field("name", DataType::Utf8)]));
    let calls = Program::declared(&source, &fields, &mut charge).unwrap();
    let rows = decode::rows(&calls, &inputs).unwrap();
    assert_eq!(
        rows.value().as_struct().column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("None"), Some("Some")]
    );
}

#[test]
fn list_items_widen_and_empty_arrays_consume_no_bytes() {
    let tree = Tree::Record(vec![
        (
            None,
            Tree::List { length: None, element: Box::new(Tree::Primitive(TypeDefPrimitive::I32)) },
        ),
        (
            None,
            Tree::List {
                length: Some(0),
                element: Box::new(Tree::Primitive(TypeDefPrimitive::U8)),
            },
        ),
        (None, Tree::Bytes(Some(0))),
        (None, Tree::Record(Vec::new())),
    ]);
    let value = record(
        "value",
        vec![
            field("_0", DataType::List(field("item", DataType::Decimal256(39, 0)))),
            field("_1", DataType::List(field("item", DataType::UInt16))),
            field("_2", DataType::Binary),
            field("_3", DataType::Boolean),
        ],
    );
    let rows = decode::rows(&program(&tree, &value), &[&vec![i32::MIN, 5].encode(), &[0]]).unwrap();
    let values = rows.value().as_struct();
    let first = values.column(0).as_list::<i32>();
    assert_eq!(first.value_offsets(), [0, 2, 2]);
    assert_eq!(
        first.values().as_primitive::<arrow::datatypes::Decimal256Type>().values(),
        &[i256::from(i32::MIN), i256::from(5)]
    );
    assert_eq!(values.column(1).as_list::<i32>().value_offsets(), [0, 0, 0]);
    assert_eq!(values.column(2).as_binary::<i32>().value(1), b"");
    assert!(values.column(3).as_boolean().value(1));
}

#[test]
fn empty_enums_have_no_discriminant_even_inside_a_record() {
    let tree = Tree::Record(vec![(None, Tree::Option(Box::new(Tree::Enum(vec![]))))]);
    let member = field("_0", DataType::Null);
    let output = record("value", vec![Arc::clone(&member)]);
    let program = program(&tree, &output);
    let absent = decode::rows(&program, &[&[0]]).unwrap();
    let value = absent.value().as_struct();
    assert!(value.is_valid(0));
    assert_eq!(value.column(0).logical_null_count(), 1);
    assert!(matches!(
        decode::rows(&program, &[&[1, 0]]),
        Err(DecodeError::Column { field, position: 0, source })
            if Arc::ptr_eq(&field, &member) && matches!(*source, DecodeError::UnknownVariant { index: 0 })
    ));
}

#[test]
fn checked_skip_and_budget_refusals_do_not_publish_a_batch() {
    let tree = Tree::Record(vec![
        (None, Tree::Primitive(TypeDefPrimitive::Str)),
        (None, Tree::Bytes(None)),
    ]);
    let field = record("row", vec![field("_1", DataType::Binary)]);
    let mut charge = decode::limited(1);
    assert!(matches!(
        Program::declared(&(&tree).into(), &Selection::new(Arc::clone(&field)), &mut charge),
        Err(AlignmentError::Decode(DecodeError::InsufficientMemory { requested: _ }))
    ));
    assert_eq!(charge.budget().unwrap().remaining(), 1);
    let program = program(&tree, &field);
    let input = &[4, 0xFF, 0][..];
    for result in [
        program.pass(&mut &input[..], &mut Charge::default()),
        scan_refusal(&program, input),
        decode::rows(&program, &[input]).map(|_| ()),
    ] {
        assert!(matches!(result, Err(DecodeError::Column { field: column, position: 0, source })
            if Arc::ptr_eq(&column, &field) && matches!(*source, DecodeError::MalformedText(_))));
    }
    assert!(
        matches!(decode::rows(&program, &[&[4]]), Err(DecodeError::Column { position: 0, source, field: _ }) if matches!(*source, DecodeError::UnexpectedEnd))
    );
    assert!(matches!(
        program.decoder(1, &mut charge),
        Err(DecodeError::InsufficientMemory { requested: _ })
    ));
}

#[test]
fn projecting_a_stored_option_to_its_tag_keeps_absence_distinct() {
    let tree = Tree::Option(Box::new(Tree::Enum(vec![Arm {
        name: "Busy".into(),
        index: 7,
        fields: vec![],
    }])));
    let tag = field("tag", DataType::Utf8);
    let mut selection =
        Selection::new(record("f", vec![Arc::clone(&tag), record("Some", vec![tag])]));
    selection.reserve(&[]);
    let selection = selection.project(&[&[0]]).unwrap();
    let mut charge = Charge::default();
    let program = Program::declared(&(&tree).into(), &selection, &mut charge).unwrap();
    let mut batch = program.decoder(3, &mut charge).unwrap();
    batch.append_null(&mut charge).unwrap();
    let rows =
        batch.extend(&mut [&[0], &[1, 7]], &mut charge).unwrap().finish(&mut charge).unwrap();
    assert!(Arc::ptr_eq(rows.field(), selection.field()));
    assert_eq!(
        rows.value().as_struct().column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [None, Some("None"), Some("Some")]
    );
}

#[test]
fn multi_field_arms_spend_the_record_level_before_execution() {
    let mut tree = Tree::Primitive(TypeDefPrimitive::U8);
    let mut output = field("next", DataType::UInt8);
    for levels in 1..=23 {
        tree = Tree::Option(Box::new(Tree::Enum(vec![Arm {
            name: "A".into(),
            index: 0,
            fields: vec![
                (Some("next".into()), tree),
                (Some("pad".into()), Tree::Primitive(TypeDefPrimitive::U8)),
            ],
        }])));
        output = record(
            "next",
            vec![
                field("tag", DataType::Utf8),
                record("A", vec![output, field("pad", DataType::UInt8)]),
            ],
        );
        if levels == 22 {
            let mut input = [1, 0].repeat(levels);
            input.resize(3 * levels + 1, 0);
            let result = decode::rows(&program(&tree, &output), &[&input]).unwrap();
            assert_eq!(result.value().as_struct().column(0).as_string::<i32>().value(0), "A");
        }
    }
    assert!(matches!(
        Program::declared(&(&tree).into(), &Selection::new(output), &mut Charge::default()),
        Err(AlignmentError::Nesting)
    ));
}

#[test]
fn nested_lists_keep_empty_items_and_require_their_length() {
    let tree = Tree::List {
        length: None,
        element: Box::new(Tree::List {
            length: None,
            element: Box::new(Tree::Primitive(TypeDefPrimitive::U16)),
        }),
    };
    let output = field(
        "values",
        DataType::List(field("item", DataType::List(field("item", DataType::UInt16)))),
    );
    let program = program(&tree, &output);
    let bytes = [8, 8, 1, 0, 2, 0, 0];
    let rows = decode::rows(&program, &[&bytes]).unwrap();
    let outer = rows.value().as_list::<i32>();
    assert_eq!(outer.value_offsets(), [0, 2]);
    let inner = outer.values().as_list::<i32>();
    assert_eq!(inner.value_offsets(), [0, 2, 2]);
    assert_eq!(inner.values().as_primitive::<UInt16Type>().values(), &[1, 2]);
    assert!(matches!(decode::rows(&program, &[&bytes[..6]]),
        Err(DecodeError::Column { position: 0, source, field: _ }) if matches!(*source, DecodeError::Decode(_))));
}

#[test]
fn refusals_keep_the_input_position_through_gathers_and_lists() {
    let inner = Tree::Enum(vec![Arm { index: 7, name: "Busy".into(), fields: vec![] }]);
    let output = record("state", vec![field("tag", DataType::Utf8)]);
    let direct = program(&inner, &output);
    let mut charge = Charge::default();
    for (mut inputs, expected) in [([&[7][..], &[9]], 1), ([&[9][..], &[7]], 0)] {
        let error =
            direct.decoder(2, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
        assert!(matches!(error, DecodeError::Column { field, position, source }
            if position == expected && Arc::ptr_eq(&field, &output)
            && matches!(*source, DecodeError::UnknownVariant { index: 9 })));
    }

    let gathered = program(&Tree::Option(Box::new(inner)), &output);
    let mut inputs: [&[u8]; 4] = [&[0], &[1, 7], &[0], &[1, 9]];
    let error =
        gathered.decoder(4, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
    assert!(matches!(error, DecodeError::Column { field, position: 3, source }
        if Arc::ptr_eq(&field, &output) && matches!(*source, DecodeError::UnknownVariant { index: 9 })));

    let words = field("word", DataType::Utf8);
    let list = program(
        &Tree::Option(Box::new(Tree::List {
            length: None,
            element: Box::new(Tree::Primitive(TypeDefPrimitive::Str)),
        })),
        &field("words", DataType::List(Arc::clone(&words))),
    );
    let mut inputs: [&[u8]; 4] = [&[1, 8, 0, 0], &[0], &[0], &[1, 4, 4]];
    let error = list.decoder(4, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
    assert!(matches!(error, DecodeError::Column { field, position: 3, source }
        if Arc::ptr_eq(&field, &words) && matches!(*source, DecodeError::UnexpectedEnd)));

    let mut inputs: [&[u8]; 4] = [&[1, 8, 0, 0], &[0], &[0], &[1, 4, 4, 255]];
    let error = list.decoder(4, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
    assert!(matches!(error, DecodeError::Column { field, position: 3, source }
        if Arc::ptr_eq(&field, &words) && matches!(*source, DecodeError::MalformedText(_))));

    let item = record("item", vec![Arc::clone(&words)]);
    let records = program(
        &Tree::Option(Box::new(Tree::List {
            length: None,
            element: Box::new(Tree::Record(vec![(
                Some(String::from("word")),
                Tree::Primitive(TypeDefPrimitive::Str),
            )])),
        })),
        &field("words", DataType::List(item)),
    );
    let mut inputs: [&[u8]; 4] = [&[1, 8, 0, 0], &[0], &[0], &[1, 4, 4]];
    let error =
        records.decoder(4, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
    assert!(matches!(error, DecodeError::Column { field, position: 3, source }
        if Arc::ptr_eq(&field, &words) && matches!(*source, DecodeError::UnexpectedEnd)));
    let mut inputs: [&[u8]; 4] = [&[1, 8, 0, 0], &[0], &[0], &[1, 4, 4, 255]];
    let error =
        records.decoder(4, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
    assert!(matches!(error, DecodeError::Column { field, position: 3, source }
        if Arc::ptr_eq(&field, &words) && matches!(*source, DecodeError::MalformedText(_))));

    let bytes = (1_u8, Compact(u64::MAX)).encode();
    let mut inputs: [&[u8]; 2] = [&[0], &bytes];
    let error = list.decoder(2, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
    assert_eq!(error.kind(), shukuzo_core::error::ErrorKind::Exhausted);
    assert!(matches!(error, DecodeError::Column { field, position: 1, source }
        if field.name() == "words" && matches!(*source, DecodeError::Extent { items: u64::MAX })));
}

#[test]
fn reordered_and_widened_array_items_write_the_selected_destinations() {
    let source = Tree::List {
        length: Some(2),
        element: Box::new(Tree::Record(vec![
            (Some("a".into()), Tree::Primitive(TypeDefPrimitive::U8)),
            (Some("b".into()), Tree::Primitive(TypeDefPrimitive::U16)),
        ])),
    };
    let item = record("item", vec![field("b", DataType::UInt16), field("a", DataType::UInt64)]);
    let array = field("array", DataType::FixedSizeList(item, 2));
    let rows = decode::rows(&program(&source, &array), &[&[1, 2, 0, 3, 4, 0]]).unwrap();
    let values = rows.value().as_fixed_size_list().values().as_struct();
    assert_eq!(values.column(0).as_primitive::<UInt16Type>().values(), &[2, 4]);
    assert_eq!(values.column(1).as_primitive::<UInt64Type>().values(), &[1, 3]);
}

#[test]
fn skipped_bits_and_nested_options_report_the_declared_column() {
    let source = Tree::Record(vec![
        (None, Tree::Bits(Bits(Format::new(StoreFormat::U8, OrderFormat::Lsb0)))),
        (None, Tree::Option(Box::new(Tree::Primitive(TypeDefPrimitive::U16)))),
    ]);
    let member = field("_1", DataType::UInt16);
    let output = record("row", vec![Arc::clone(&member)]);
    let program = program(&source, &output);
    let mut charge = Charge::default();
    let malformed = &[4, 3][..];
    for result in
        [program.pass(&mut &malformed[..], &mut charge), scan_refusal(&program, malformed)]
    {
        assert!(matches!(result, Err(DecodeError::Column { field, position: 0, source })
            if Arc::ptr_eq(&field, &output) && matches!(*source, DecodeError::NonzeroPadding)));
    }
    let mut inputs: [&[u8]; 2] = [&[4, 1, 0], &[4, 3, 0]];
    let error =
        program.decoder(2, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
    assert!(matches!(error, DecodeError::Column { field, position: 1, source }
        if Arc::ptr_eq(&field, &output) && matches!(*source, DecodeError::NonzeroPadding)));
    let mut inputs: [&[u8]; 2] = [&[4, 1, 0], &[4, 1, 9]];
    let error =
        program.decoder(2, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
    assert!(matches!(error, DecodeError::Column { field, position: 1, source }
        if Arc::ptr_eq(&field, &member) && matches!(*source, DecodeError::UnknownVariant { index: 9 })));
}

fn scan_refusal(program: &Program, mut input: &[u8]) -> Result<(), DecodeError> {
    program
        .scan_members::<(), _>(&mut input, 1, &mut Charge::default(), |_, _, _| {
            panic!("a failed scan must not publish the value")
        })
        .map(|_| ())
}

#[test]
fn list_admission_keeps_the_originating_count() {
    let source = Tree::List { length: None, element: Box::new(Tree::Record(Vec::new())) };
    let output = field("units", DataType::List(field("item", DataType::Boolean)));
    let program = program(&source, &output);
    let large = &[2, 0, 64, 0][..];
    for mut inputs in [[&[0][..], large], [large, &[0]]] {
        let mut charge = decode::limited(64 * 1024);
        let error =
            program.decoder(2, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
        assert!(matches!(error, DecodeError::InsufficientMemory { requested: 1_048_576 }));
    }
}

#[test]
fn a_skipped_enum_with_every_index_fits_its_charge() {
    let arms = (0..=u8::MAX)
        .map(|index| Arm { index, name: format!("V{index}"), fields: Vec::new() })
        .collect();
    let source =
        Tree::Record(vec![(None, Tree::Enum(arms)), (None, Tree::Primitive(TypeDefPrimitive::U8))]);
    let output = record("value", vec![field("_1", DataType::UInt8)]);
    let mut charge = decode::limited(1024 * 1024);
    let program =
        Program::declared(&(&source).into(), &Selection::new(output), &mut charge).unwrap();
    let result = decode::rows(&program, &[&[255, 42]]).unwrap();
    assert_eq!(
        result.value().as_struct().column(0).as_primitive::<arrow::datatypes::UInt8Type>().value(0),
        42
    );
}

#[test]
fn recursive_members_end_before_the_next_selected_field() {
    let source = Wire {
        root: Tree::Record(vec![
            (None, Tree::Recursive(0)),
            (None, Tree::Primitive(TypeDefPrimitive::U8)),
        ]),
        definitions: vec![Tree::Option(Box::new(Tree::Recursive(0)))],
    };
    let mut charge = Charge::default();
    let tail = field("_1", DataType::UInt16);
    let output = record("value", vec![field("_0", DataType::Binary), Arc::clone(&tail)]);
    let all = Program::declared(&(&source).into(), &Selection::new(output), &mut charge).unwrap();
    let rows = decode::rows(&all, &[&[1, 1, 0, 9], &[0, 8]]).unwrap();
    let record_values = rows.value().as_struct();
    assert_eq!(record_values.column(0).as_binary::<i32>().value(0), &[1, 1, 0]);
    assert_eq!(record_values.column(0).as_binary::<i32>().value(1), &[0]);
    let selection = Selection::new(record("value", vec![tail]));
    let projected = Program::declared(&(&source).into(), &selection, &mut charge).unwrap();
    let rows = decode::rows(&projected, &[&[1, 1, 0, 9], &[0, 8]]).unwrap();
    let result = rows.value().as_struct().column(0);
    assert_eq!(result, record_values.column(1));
    assert_eq!(result.as_primitive::<UInt16Type>().values(), &[9, 8]);
    let _ = decode::rows(&projected, &[&[1, 2, 9]]).unwrap_err();
    let _ = decode::rows(&projected, &[&[1; 600]]).unwrap_err();
}

#[test]
fn a_symbolic_outer_uses_its_own_recursive_directory() {
    let outer = crate::support::schema::store_outer(
        OuterEnum::Event,
        &Wire {
            root: Tree::Enum(vec![Arm {
                index: 5,
                name: "One".into(),
                fields: vec![(None, Tree::Recursive(0))],
            }]),
            definitions: vec![Tree::Option(Box::new(Tree::OuterEvent))],
        },
        |_| Ok(Vec::new()),
    );
    let root = Tree::Record(vec![
        (None, Tree::Recursive(0)),
        (None, Tree::OuterEvent),
        (None, Tree::Primitive(TypeDefPrimitive::U8)),
    ]);
    let source =
        Binding { tree: &root, definitions: &[Tree::Bytes(Some(2))], outer: [None, Some(&outer)] };
    let selection = Selection::new(record("value", vec![field("_2", DataType::UInt16)]));
    let program = Program::declared(&source, &selection, &mut Charge::default()).unwrap();
    let rows = decode::rows(&program, &[&[6, 7, 5, 1, 5, 0, 42]]).unwrap();
    assert_eq!(rows.value().as_struct().column(0).as_primitive::<UInt16Type>().value(0), 42);
    let _ = decode::rows(&program, &[&[6, 7, 5, 1, 4, 0, 42]]).unwrap_err();
}

#[test]
fn a_shared_recursive_body_reports_the_member_that_entered_it() {
    let source = Wire {
        root: Tree::Record(vec![(None, Tree::Recursive(0)), (None, Tree::Recursive(0))]),
        definitions: vec![Tree::Option(Box::new(Tree::Recursive(0)))],
    };
    let second = field("_1", DataType::Binary);
    for children in
        [vec![field("_0", DataType::Binary), Arc::clone(&second)], vec![Arc::clone(&second)]]
    {
        let selection = Selection::new(record("pair", children));
        let program =
            Program::declared(&(&source).into(), &selection, &mut Charge::default()).unwrap();
        let mut inputs: [&[u8]; 2] = [&[0, 0], &[0, 1, 2]];
        let mut charge = Charge::default();
        let error =
            program.decoder(2, &mut charge).unwrap().extend(&mut inputs, &mut charge).unwrap_err();
        assert!(matches!(error, DecodeError::Column { field, position: 1, source }
            if Arc::ptr_eq(&field, &second)
            && matches!(*source, DecodeError::UnknownVariant { index: 2 })));
    }
}

#[test]
fn reports_distinguish_empty_descendants_from_an_empty_sibling() {
    let unit = Tree::Named {
        path: scale_info::Path { segments: vec!["Empty".into()] },
        inner: Box::new(Tree::Record(Vec::new())),
    };
    let key = Tree::Wrapper {
        path: scale_info::Path { segments: vec!["Key".into()] },
        inner: Box::new(Tree::Primitive(TypeDefPrimitive::U32)),
    };
    let event_wire = Wire {
        root: Tree::Enum(vec![Arm {
            index: 8,
            name: "Ledger".into(),
            fields: vec![(
                None,
                Tree::Enum(vec![Arm {
                    index: 2,
                    name: "Seen".into(),
                    fields: vec![(None, Tree::Compact(Box::new(key))), (None, unit.clone())],
                }]),
            )],
        }]),
        definitions: Vec::new(),
    };
    let event = crate::support::schema::store_outer(OuterEnum::Event, &event_wire, |site| {
        Ok(match site.tree {
            Tree::Wrapper { path, inner: _ } if path.segments == ["Key"] => {
                vec![(String::from("Key"), 0)]
            }
            Tree::Named { path, inner: _ } if path.segments == ["Empty"] => {
                vec![(String::from("Empty"), 0)]
            }
            _ => Vec::new(),
        })
    });
    let tree = Tree::Record(vec![
        (None, Tree::Option(Box::new(Tree::OuterEvent))),
        (None, Tree::Primitive(TypeDefPrimitive::U8)),
        (None, Tree::OuterEvent),
        (None, unit),
    ]);
    let Tree::Record(fields) = &tree else { unreachable!() };
    let direct = &fields[2].1;
    let source = Binding { tree: &tree, definitions: &[], outer: [None, Some(&event)] };
    let mut charge = decode::limited(1024 * 1024);
    let program = Program::reporting(
        &source,
        &Selection::new(field("record", DataType::Null)),
        Report::Members(&mut |site| match site {
            Site::Local(site) => Ok(match site.tree {
                Tree::OuterEvent if core::ptr::eq(site.tree, direct) => Some(0),
                Tree::Wrapper { path, inner: _ } if path.segments == ["Key"] => Some(1),
                Tree::Named { path, inner: _ } if path.segments == ["Empty"] => Some(2),
                _ => None,
            }),
            Site::Stored(aliases) => Ok(aliases.iter().find_map(|(path, _)| match path.as_str() {
                "Key" => Some(1),
                "Empty" => Some(2),
                _ => None,
            })),
        }),
        &mut charge,
    )
    .unwrap();
    let mut input = &[1, 8, 2, 12, 99, 8, 2, 28, 55][..];
    let stop = program
        .scan_members(&mut input, 1, &mut charge, |_, bytes, found| {
            assert_eq!(
                found.iter().map(|item| (item.ty(), item.range().clone())).collect::<Vec<_>>(),
                [(1, 3..4), (2, 4..4), (0, 5..8), (1, 7..8), (2, 8..8), (2, 8..8)]
            );
            assert_eq!(found[2].descendants(), 2);
            assert_eq!(found[3].plain(bytes, &mut [0; 16]).unwrap(), 7_u32.to_le_bytes());
            core::ops::ControlFlow::Break(())
        })
        .unwrap();
    assert!(stop.is_break());
    assert_eq!(input, [55]);
}

#[test]
fn non_enum_outer_does_not_take_nested_outer_labels() {
    let call = crate::support::schema::store_outer(
        OuterEnum::Call,
        &Wire {
            root: Tree::Enum(vec![Arm {
                index: 0,
                name: "Ledger".into(),
                fields: vec![(
                    None,
                    Tree::Enum(vec![Arm { index: 0, name: "Empty".into(), fields: Vec::new() }]),
                )],
            }]),
            definitions: Vec::new(),
        },
        |_| Ok(Vec::new()),
    );
    let event = crate::support::schema::store_outer(
        OuterEnum::Event,
        &Wire { root: Tree::Record(vec![(None, Tree::OuterCall)]), definitions: Vec::new() },
        |_| Ok(Vec::new()),
    );
    let source =
        Binding { tree: &Tree::OuterEvent, definitions: &[], outer: [Some(&call), Some(&event)] };
    let fields = vec![
        Field::new("pallet", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("encoded", DataType::Binary, true),
    ];
    let field = Arc::new(Field::new("event", DataType::Struct(fields.into()), false));
    let mut charge = Charge::default();
    let program = Program::declared(&source, &Selection::new(field), &mut charge).unwrap();
    let rows = program.decoder(1, &mut charge).unwrap();
    let (rows, rest) = rows.append(&[0, 0], &mut charge).unwrap();
    assert_eq!(rest, b"");
    let column = rows.finish(&mut charge).unwrap();
    let values = column.value().as_struct();
    assert_eq!(values.column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [None]);
    assert_eq!(values.column(1).as_string::<i32>().iter().collect::<Vec<_>>(), [None]);
    assert_eq!(
        values.column(2).as_binary::<i32>().iter().collect::<Vec<_>>(),
        [Some(&[0_u8, 0][..])]
    );
}
