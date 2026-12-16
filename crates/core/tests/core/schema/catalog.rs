use std::sync::Arc;

use arrow::datatypes::DataType;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::{Runtime, Tree};

use crate::catalog_cases;
use crate::support::schema::metadata;

#[test]
fn schema_roots_preserve_the_portable_graph_declarations() {
    catalog_cases::cases(|count, shape, registry| {
        let metadata = metadata::metadata(Arc::new(registry));
        let runtime = Runtime::read(&metadata.1).unwrap();
        let recursive = catalog_cases::graph(runtime.registry());
        assert_eq!(recursive.len(), count, "{count} {shape}");
        for (index, &recursive) in recursive.iter().enumerate() {
            assert_eq!(recursive, shape == "recursive records" && index != 0, "{shape}/{index}");
        }
        catalog_cases::roots(count, |roots| {
            let case = format!("{count} types and {} roots of {shape}", roots.len());
            for (name, id) in roots {
                let wire = Arc::new(runtime.tree(*id).unwrap());
                let mut charge = Charge::default();
                let declaration =
                    Declaration::bound(name, &wire.as_ref().into(), &mut charge).unwrap();
                let domain = Domain::new_charged(&[declaration], &mut charge).unwrap();
                let field = domain.field();
                assert_eq!(*name, field.name(), "{case}");
                assert!(field.metadata().is_empty(), "{case}/{name}");
                let path = &runtime.registry().resolve(*id).unwrap().path;
                assert!(field.is_nullable());
                if *id == 0 || shape == "integers" {
                    assert_eq!(field.data_type(), &DataType::UInt32);
                    assert_eq!(path.segments, Vec::<String>::new(), "{case}/{name}");
                } else {
                    let body = if shape == "recursive records" {
                        assert_eq!(wire.root, Tree::Recursive(0));
                        &wire.definitions[0]
                    } else {
                        &wire.root
                    };
                    let Tree::Named { path: actual, inner: _ } = body else {
                        panic!("named record")
                    };
                    assert_eq!(actual, &path.clone());
                    if shape == "recursive records" {
                        assert_eq!(field.data_type(), &DataType::BinaryView);
                    } else {
                        let DataType::Struct(fields) = field.data_type() else {
                            panic!("record roots have struct fields")
                        };
                        assert_eq!(fields.len(), 1);
                        assert_eq!(fields[0].name(), "value");
                        assert_eq!(fields[0].data_type(), &DataType::UInt32);
                        assert!(fields[0].metadata().is_empty());
                        let scale_info::TypeDef::Composite(record) =
                            &runtime.registry().resolve(*id).unwrap().type_def
                        else {
                            panic!("record")
                        };
                        assert_eq!(record.fields[0].ty.id, 0);
                    }
                }
            }
        });
    });
}
