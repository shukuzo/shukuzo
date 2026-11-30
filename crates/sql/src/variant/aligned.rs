use crate::error::external;
use crate::storage::Disagreement;
use crate::tables::FieldOwners;
use crate::variant::{Named, Run, Selection, refuse};
use arrow::array::{Array as _, ArrayRef, AsArray as _, StructArray, new_null_array};
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use shukuzo_core::schema::alignment::{Declaration, Domain};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) struct Payload {
    field: FieldRef,
    members: BTreeMap<String, Domain>,
}

impl Payload {
    pub(crate) fn new(
        pool: &Arc<dyn MemoryPool>,
        declarations: &[(&Run, Arc<Selection>)],
        named: &Named<'_>,
        owners: &FieldOwners,
        path: Option<&[String]>,
    ) -> Result<Self> {
        let Some((_, latest)) = declarations.last() else {
            return Err(refuse(&format!(
                "no runtime of the requested blocks declares {}.{}",
                named.pallet, named.name
            )));
        };
        if latest.members.is_empty() && declarations.iter().all(|(_, run)| run.members.is_empty()) {
            return Ok(Self { field: Arc::clone(&latest.field), members: BTreeMap::new() });
        }
        check_members(declarations, named)?;
        let admitted = MemoryConsumer::new("variant declarations").register(pool);
        let mut charge = crate::table::charge(Arc::new(admitted))?;
        let mut names: Vec<_> = latest.members.iter().map(|(name, _)| name.as_str()).collect();
        let mut seen: BTreeSet<_> = names.iter().copied().collect();
        for (_, declaration) in declarations {
            for (name, _) in &declaration.members {
                if seen.insert(name.as_str()) {
                    names.push(name);
                }
            }
        }
        let mut members = BTreeMap::new();
        let mut fields = Vec::with_capacity(names.len());
        for name in names {
            let selected = match path {
                None => Vec::new(),
                Some(path) => {
                    let Some(selected) = member_path(path, name) else { continue };
                    vec![selected]
                }
            };
            let mut types = Vec::new();
            let mut runs = Vec::new();
            for (run, declared) in declarations {
                let Some((_, id)) = declared.members.iter().find(|(found, _)| found == name) else {
                    continue;
                };
                let DataType::Struct(native) = declared.native.data_type() else {
                    unreachable!("a variant with members has a native payload struct")
                };
                let (_, field) = native.find(name).expect("a declared member has its native field");
                let ty =
                    Declaration::from_member_charged(&declared.schema, *id, field, &mut charge)
                        .map_err(external("variant declarations"))?;
                types.push(ty);
                runs.push(*run);
            }
            let domain = match Domain::new_projected_charged(&types, &selected, &mut charge) {
                Ok(domain) => domain,
                Err(error) if error.is_incompatible() => {
                    return Err(disagreement(named, name, &runs, &types, &selected, &mut charge)?);
                }
                Err(error) => return Err(external("variant alignment")(error)),
            };
            let (field, owner) = domain.field_with_owner();
            owners.lock().push(owner);
            fields.push(field.as_ref().clone().with_nullable(true));
            let _ = members.insert(String::from(name), domain);
        }
        let field = Field::new("value", DataType::Struct(Fields::from(fields)), true);
        Ok(Self { field: Arc::new(field), members })
    }

    pub(crate) const fn field(&self) -> &FieldRef {
        &self.field
    }

    pub(crate) fn project(&self, payload: &ArrayRef) -> Result<ArrayRef> {
        let DataType::Struct(fields) = self.field.data_type() else {
            return Ok(Arc::clone(payload));
        };
        let source = payload.as_struct();
        let mut arrays = Vec::with_capacity(fields.len());
        for field in fields {
            let next = match source.column_by_name(field.name()) {
                Some(value) => self
                    .members
                    .get(field.name())
                    .expect("an aligned payload owns every member projection")
                    .project(value)
                    .map_err(external("variant alignment"))?,
                None => new_null_array(field.data_type(), payload.len()),
            };
            arrays.push(next);
        }
        Ok(Arc::new(StructArray::try_new_with_length(
            fields.clone(),
            arrays,
            source.nulls().cloned(),
            payload.len(),
        )?))
    }
}

fn member_path(path: &[String], name: &str) -> Option<Vec<String>> {
    let (found, below) = path.split_first()?;
    if found == name { Some(Vec::from(below)) } else { None }
}

fn check_members(declarations: &[(&Run, Arc<Selection>)], named: &Named<'_>) -> Result<()> {
    // reason: each run is paired with its next declaration.
    for (old, new) in declarations.iter().zip(declarations.iter().skip(1)) {
        let positional_count_changes = !old.1.names && old.1.members.len() != new.1.members.len();
        if old.1.names != new.1.names
            || positional_count_changes
            || old.1.members.is_empty() != new.1.members.is_empty()
        {
            return Err(changed(
                named,
                "",
                old.0,
                new.0,
                old.1.field.data_type(),
                new.1.field.data_type(),
            ));
        }
    }
    Ok(())
}

fn disagreement(
    named: &Named<'_>,
    member: &str,
    runs: &[&Run],
    types: &[Declaration],
    paths: &[Vec<String>],
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<DataFusionError> {
    let Some(Disagreement { before, after, member: path }) =
        crate::storage::disagreement(types, paths, charge)?
    else {
        return Ok(refuse("incompatible variant members"));
    };
    let earlier = runs.get(before).expect("the index names a declared variant");
    let later = runs.get(after).expect("the index names a declared variant");
    let old = types.get(before).expect("the index names a declaration");
    let next = types.get(after).expect("the index names a declaration");
    let old_domain = Domain::new_charged(core::slice::from_ref(old), charge)
        .map_err(external("variant alignment"))?;
    let new_domain = Domain::new_charged(core::slice::from_ref(next), charge)
        .map_err(external("variant alignment"))?;
    let name =
        if path.is_empty() { String::from(member) } else { format!("{member}.{}", path.join(".")) };
    Ok(changed(
        named,
        &name,
        earlier,
        later,
        old_domain.field().data_type(),
        new_domain.field().data_type(),
    ))
}

fn changed(
    named: &Named<'_>,
    member: &str,
    old: &Run,
    new: &Run,
    before: &DataType,
    after: &DataType,
) -> DataFusionError {
    let name = if member.is_empty() {
        format!("{}.{}", named.pallet, named.name)
    } else {
        format!("{}.{}.{}", named.pallet, named.name, member)
    };
    let previous = new.start.saturating_sub(1);
    DataFusionError::Plan(format!(
        "cannot read {name}: at block {} the declaration changes from {before} (spec {}) to {after} (spec {}). This change is absent from blocks up to {previous} and from blocks {} on.",
        new.start, old.spec, new.spec, new.start
    ))
}
