use std::sync::Arc;

use arrow::datatypes::DataType;
use shukuzo_core::schema::Schema;

use crate::catalog_cases;
use crate::support::schema::metadata;

#[test]
fn schema_roots_preserve_the_portable_graph_declarations() {
    catalog_cases::cases(|count, shape, registry| {
        let metadata = metadata::metadata(Arc::new(registry));
        let source = Schema::try_new(Arc::clone(&metadata), &catalog_cases::IDENTITY, &[]).unwrap();
        let recursive = catalog_cases::graph(source.registry());
        assert_eq!(recursive.len(), count, "{count} {shape}");
        for (index, &recursive) in recursive.iter().enumerate() {
            assert_eq!(recursive, shape == "recursive records" && index != 0, "{shape}/{index}");
        }
        catalog_cases::roots(count, |roots| {
            let case = format!("{count} types and {} roots of {shape}", roots.len());
            let expected = source.select(roots).unwrap();
            assert_eq!(expected.columns().len(), roots.len(), "{case}");
            for ((name, id), (actual_id, field)) in roots.iter().zip(expected.columns()) {
                assert_eq!(id, actual_id, "{case}/{name}");
                assert_eq!(*name, field.name(), "{case}");
                assert_eq!(field.metadata()["scale_type"], id.to_string());
                assert_eq!(
                    field.metadata()["scale_path"],
                    source.registry().resolve(*id).unwrap().path.segments.join("::")
                );
                assert!(!field.is_nullable());
                if *id == 0 || shape == "integers" {
                    assert_eq!(field.data_type(), &DataType::UInt32);
                } else {
                    let DataType::Struct(fields) = field.data_type() else {
                        panic!("record roots have struct fields")
                    };
                    if shape == "recursive records" {
                        assert_eq!(fields.len(), 2);
                        assert_eq!(fields[0].name(), "encoded");
                        assert_eq!(fields[0].data_type(), &DataType::Binary);
                        assert_eq!(fields[0].metadata()["scale_type"], id.to_string());
                        assert_eq!(fields[1].name(), "metadata_identity");
                        assert_eq!(fields[1].data_type(), &DataType::FixedSizeBinary(32));
                    } else {
                        assert_eq!(fields.len(), 1);
                        assert_eq!(fields[0].name(), "value");
                        assert_eq!(fields[0].data_type(), &DataType::UInt32);
                        assert_eq!(fields[0].metadata()["scale_type"], "0");
                    }
                }
            }
            let actual =
                Schema::try_new(Arc::clone(&metadata), &catalog_cases::IDENTITY, roots).unwrap();
            assert_eq!(actual.columns(), catalog_cases::fields(&expected), "{case}");
            assert_eq!(actual.identity(), catalog_cases::IDENTITY, "{case}");
            assert!(core::ptr::eq(actual.registry(), source.registry()), "{case}");
        });
    });
}
