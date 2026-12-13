use std::sync::Arc;

use arrow::array::RecordBatch;

use crate::StoreError;

impl crate::schema::Storage {
    /// Maps only selected typed columns; unselected values are consumed without typed builders.
    pub(crate) fn decode_selected_batches(
        self: &Arc<Self>,
        batch: RecordBatch,
        columns: Option<&[usize]>,
        value: Option<&[Vec<usize>]>,
        admit: shukuzo_core::memory::Charge,
    ) -> Result<impl Iterator<Item = Result<RecordBatch, StoreError>> + Send + use<>, StoreError>
    {
        Self::validate(&batch)?;
        let value = value
            .map(|paths| crate::schema::Selected::storage(self, paths).map(Arc::new))
            .transpose()?;
        let batches = crate::close::changes::storage_batch(batch, self, columns, value, admit)?;
        Ok(batches)
    }
}

#[test]
fn schema_preparation_is_bounded() {
    use arrow::datatypes::DataType;
    use frame_decode::storage::StorageInfo;
    use scale_info::{PortableRegistry, PortableType, Registry, TypeDefTuple, meta_type};

    let mut registry = Registry::new();
    let scalar = registry.register_type(&meta_type::<u32>()).id;
    let mut registry: PortableRegistry = registry.into();
    let template = registry.types[scalar as usize].ty.clone();
    for id in 1..=64 {
        let mut ty = template.clone();
        ty.type_def = TypeDefTuple { fields: vec![(id - 1).into(), scalar.into()] }.into();
        registry.types.push(PortableType { id, ty });
    }
    let declaration =
        crate::tests::prepared::decoded(shukuzo_test_support::runtime::registry_metadata(registry));
    let (metadata, identity) = (declaration.original().clone(), declaration.identity());
    let owner = shukuzo_core::schema::Schema::try_new(metadata, &identity, &[]).unwrap();
    for root in [scalar, 63, 64] {
        let result = crate::schema::Storage::prepared(
            &owner,
            &StorageInfo {
                keys: Vec::new().into(),
                value_id: root,
                default_value: None,
                use_old_v9_storage_hashers: false,
            },
            None,
        );
        if root == 64 {
            let error = result.unwrap_err();
            assert_eq!(error.kind(), crate::ErrorKind::Exhausted);
            let StoreError::InvalidSchema(source) = error else {
                panic!("a schema refusal: {error}")
            };
            assert_eq!(
                source.to_string(),
                format!(
                    "Arrow field for portable type {scalar} exceeds the accepted nesting depth of 64"
                )
            );
        } else {
            let storage = result.unwrap();
            assert_eq!(storage.metadata(), identity);
            let fields = storage.fields();
            assert_eq!(fields.fields().len(), 3);
            let mut field = fields.field_with_name("value").unwrap();
            assert!(field.is_nullable());
            for _ in 0..root {
                let DataType::Struct(members) = field.data_type() else {
                    panic!("tuple field at root {root}");
                };
                assert_eq!(members.len(), 2);
                assert_eq!(members[1].data_type(), &DataType::UInt32);
                field = members[0].as_ref();
            }
            assert_eq!(field.data_type(), &DataType::UInt32);
        }
    }
}
