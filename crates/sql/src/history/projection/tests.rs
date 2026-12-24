use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::empty::EmptyTable;
use datafusion::logical_expr::{self, Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude;

fn fields() -> SchemaRef {
    let structure =
        |name, fields: Vec<Field>| Field::new(name, DataType::Struct(fields.into()), true);
    Arc::new(Schema::new(vec![
        Field::new("block", DataType::UInt32, false),
        structure(
            "value",
            vec![
                Field::new("address", DataType::FixedSizeBinary(32), true),
                structure(
                    "call",
                    vec![
                        structure("A", vec![Field::new("x", DataType::UInt32, false)]),
                        Field::new("B", DataType::Binary, true),
                    ],
                ),
                Field::new("extensions", DataType::Binary, true),
            ],
        ),
    ]))
}

#[test]
fn selected_value_paths_preserve_siblings_and_ancestors() {
    let plan = LogicalPlanBuilder::scan(
        "history",
        datafusion::datasource::provider_as_source(Arc::new(EmptyTable::new(fields()))),
        None,
    )
    .unwrap()
    .build()
    .unwrap();
    let subquery = logical_expr::scalar_subquery(Arc::new(plan.clone()));
    let LogicalPlan::TableScan(scan) = plan else { panic!("a scan") };
    let paths = |expressions: &[Expr]| {
        crate::history::projection::selected(expressions, &scan, 1, fields().field(1).data_type())
            .unwrap()
    };
    let get = |expression: Expr, names: &[&str]| {
        names.iter().fold(expression, |expression, name| {
            datafusion::functions::core::expr_fn::get_field(expression, *name)
        })
    };
    assert_eq!(
        paths(&[
            get(prelude::col("value"), &["call", "A", "x"]),
            get(prelude::col("value"), &["address"]),
            get(prelude::col("value"), &["call", "A"]),
        ]),
        Some(vec![vec![0], vec![1, 0]])
    );
    assert_eq!(
        paths(&[get(prelude::col("value"), &["address"]), prelude::col("value").is_null()]),
        None
    );
    assert_eq!(paths(&[get(prelude::col("value"), &["address"]), subquery]), None);
    assert_eq!(paths(&[prelude::col("block")]), Some(Vec::new()));
    let described = crate::history::projection::ValuePaths::describe(
        get(prelude::col("value"), &["call", "A"]).is_null(),
    )
    .unwrap();
    assert_eq!(described.to_string(), r#"value.call."A" IS NULL"#);
}
