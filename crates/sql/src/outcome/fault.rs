use super::{ErrorFields, declaration};
use crate::error::external;
use arrow::array::ArrayRef;
use datafusion::common::{DataFusionError, Result};
use frame_metadata::RuntimeMetadata;
use scale_info::form::PortableForm;
use scale_info::{Field, PortableRegistry, TypeDef, TypeDefPrimitive};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;
use shukuzo_core::schema::alignment::Domain;
use shukuzo_store::runtime::Metadata;

pub(crate) struct Failure {
    arm: u8,
    module: Option<[u8; 2]>,
    bytes: Vec<u8>,
}

pub(crate) struct Native {
    id: u32,
    metadata: Metadata,
    prefix: Vec<Program>,
    module: Option<Module>,
    labels: bool,
    program: Option<Program>,
}

struct Module {
    arm: u8,
    pallet: usize,
    error: usize,
}

impl Native {
    pub(crate) fn new(
        types: &Schema,
        metadata: &Metadata,
        fields: &[Field<PortableForm>],
        request: &ErrorFields,
        charge: &mut Charge,
    ) -> Result<Self> {
        let registry = types.registry();
        let (at, id) = declaration::dispatch_error(registry, fields)?;
        let module = if request.labels {
            declaration::variants(registry, id)
                .expect("the dispatch error is an enum")
                .iter()
                .find(|arm| arm.name == "Module")
                .map(|arm| Module::declared(registry, arm.index, &arm.fields))
                .transpose()?
        } else {
            None
        };
        Ok(Self {
            id,
            metadata: metadata.clone(),
            prefix: declaration::prefix(
                types,
                fields.get(..at).expect("the named dispatch error is declared"),
                charge,
            )?,
            module,
            labels: request.labels,
            program: None,
        })
    }

    pub(crate) const fn id(&self) -> u32 {
        self.id
    }

    pub(crate) fn compile(&mut self, shape: &Schema) -> Result<()> {
        self.program = Some(Program::try_new(shape, 0).map_err(external("dispatch error"))?);
        Ok(())
    }

    pub(crate) fn read(&self, mut payload: &[u8], charge: &mut Charge) -> Result<Failure> {
        declaration::pass(&self.prefix, &mut payload, charge)?;
        let Some((&arm, members)) = payload.split_first() else {
            return Err(DataFusionError::Execution(String::from("the dispatch error has no tag")));
        };
        let module = if let Some(module) = self.module.as_ref().filter(|module| module.arm == arm) {
            Some(module.indices(members)?)
        } else {
            None
        };
        let mut bytes = Vec::new();
        if self.program.is_some() {
            charge.reserve(&mut bytes, payload.len()).map_err(external("dispatch error"))?;
            bytes.extend_from_slice(payload);
        }
        Ok(Failure { arm, module, bytes })
    }

    pub(crate) fn labels(&self, failure: &Failure) -> (Option<&str>, Option<&str>) {
        if !self.labels {
            return (None, None);
        }
        let metadata = &self.metadata.original().1;
        let registry = shukuzo_core::schema::registry(metadata)
            .expect("an extrinsic failure is prepared from portable metadata");
        if let Some([pallet, error]) = failure.module {
            return module_labels(metadata, registry, pallet, error);
        }
        let arm = declaration::variants(registry, self.id)
            .and_then(|arms| arms.iter().find(|arm| arm.index == failure.arm));
        (None, arm.map(|arm| arm.name.as_str()))
    }

    pub(crate) fn values<'value>(
        &self,
        domain: &Domain,
        field: &arrow::datatypes::Field,
        failures: impl ExactSizeIterator<Item = Option<&'value Failure>> + Clone,
        charge: &mut Charge,
    ) -> Result<ArrayRef> {
        let program = self.program.as_ref().expect("the typed error column prepares a program");
        let mut bytes = 0_usize;
        for failure in failures.clone().flatten() {
            let Some(total) = bytes.checked_add(failure.bytes.len()) else {
                return Err(exhausted());
            };
            bytes = total;
        }
        let mut decoder =
            program.decoder(failures.len(), bytes, charge).map_err(external("dispatch error"))?;
        for value in failures {
            decoder = match value {
                Some(value) => {
                    decoder.append(&value.bytes, charge).map_err(external("dispatch error"))?.0
                }
                None => {
                    decoder.append_null(charge).map_err(external("dispatch error"))?;
                    decoder
                }
            };
        }
        let decoded = decoder.finish(charge).map_err(external("dispatch error"))?;
        let value = decoded.value();
        let memory = shukuzo_store::schema::view_bytes(value.as_ref())
            .map_err(external("dispatch error"))?;
        charge.grow(memory).map_err(external("dispatch error"))?;
        domain.project_as(value, field).map_err(external("dispatch error"))
    }
}

fn exhausted() -> DataFusionError {
    DataFusionError::ResourcesExhausted(String::from("dispatch error bytes exceed usize"))
}

impl Module {
    fn declared(
        registry: &PortableRegistry,
        arm: u8,
        members: &[Field<PortableForm>],
    ) -> Result<Self> {
        let members = match members {
            [field] => match registry.resolve(field.ty.id).map(|ty| &ty.type_def) {
                Some(TypeDef::Composite(record)) => record.fields.as_slice(),
                _ => return Err(module_shape()),
            },
            fields => fields,
        };
        let [first, second] = members else { return Err(module_shape()) };
        let (index, error) = match (first.name.as_deref(), second.name.as_deref()) {
            (Some("index"), Some("error")) => (first, second),
            (Some("error"), Some("index")) => (second, first),
            _ => return Err(module_shape()),
        };
        if !byte(registry, index.ty.id) {
            return Err(module_shape());
        }
        let width = if byte(registry, error.ty.id) {
            1
        } else if let Some(TypeDef::Array(array)) =
            registry.resolve(error.ty.id).map(|ty| &ty.type_def)
            && array.len != 0
            && byte(registry, array.type_param.id)
        {
            usize::try_from(array.len).map_err(external("module error"))?
        } else {
            return Err(module_shape());
        };
        let (pallet, discriminant) = if core::ptr::eq(index, first) { (0, 1) } else { (width, 0) };
        Ok(Self { arm, pallet, error: discriminant })
    }

    fn indices(&self, bytes: &[u8]) -> Result<[u8; 2]> {
        let pallet = bytes.get(self.pallet).copied();
        let error = bytes.get(self.error).copied();
        let (Some(pallet), Some(error)) = (pallet, error) else {
            return Err(DataFusionError::Execution(String::from(
                "the module error has no indices",
            )));
        };
        Ok([pallet, error])
    }
}

fn byte(registry: &PortableRegistry, id: u32) -> bool {
    registry.resolve(id).is_some_and(|ty| ty.type_def == TypeDef::Primitive(TypeDefPrimitive::U8))
}

fn module_shape() -> DataFusionError {
    DataFusionError::Plan(String::from(
        "dispatch_error.Module requires an index byte and an error byte or byte array",
    ))
}

fn module_labels<'meta>(
    metadata: &'meta RuntimeMetadata,
    registry: &'meta PortableRegistry,
    pallet_index: u8,
    error_index: u8,
) -> (Option<&'meta str>, Option<&'meta str>) {
    macro_rules! lookup {
        ($version:ident) => {{
            let pallet = $version.pallets.iter().find(|pallet| pallet.index == pallet_index);
            match pallet {
                Some(pallet) => {
                    let error = pallet
                        .error
                        .as_ref()
                        .and_then(|error| declaration::variants(registry, error.ty.id))
                        .and_then(|arms| arms.iter().find(|arm| arm.index == error_index));
                    (Some(pallet.name.as_str()), error.map(|arm| arm.name.as_str()))
                }
                None => (None, None),
            }
        }};
    }
    #[expect(clippy::wildcard_enum_match_arm, reason = "the reader only uses portable metadata")]
    match metadata {
        RuntimeMetadata::V14(version) => lookup!(version),
        RuntimeMetadata::V15(version) => lookup!(version),
        RuntimeMetadata::V16(version) => lookup!(version),
        _ => (None, None),
    }
}
