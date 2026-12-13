use super::amount::Amount;
use crate::error::external;
use datafusion::common::{DataFusionError, Result};
use scale_info::form::PortableForm;
use scale_info::{Field, PortableRegistry, TypeDef, Variant};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;

/// The exact SCALE tags and members declared for a pallet event.
pub(crate) fn event<'types>(
    registry: &'types PortableRegistry,
    outer: u32,
    pallet: &str,
    name: &str,
) -> Option<([u8; 2], &'types [Field<PortableForm>])> {
    let pallet = variants(registry, outer)?.iter().find(|variant| variant.name == pallet)?;
    let [inner] = pallet.fields.as_slice() else { return None };
    let variant = variants(registry, inner.ty.id)?.iter().find(|variant| variant.name == name)?;
    Some(([pallet.index, variant.index], &variant.fields))
}

pub(crate) fn variants(registry: &PortableRegistry, id: u32) -> Option<&[Variant<PortableForm>]> {
    let TypeDef::Variant(variants) = &registry.resolve(id)?.type_def else { return None };
    Some(&variants.variants)
}

pub(crate) fn member(members: &[Field<PortableForm>], name: &str) -> Option<usize> {
    members.iter().position(|field| field.name.as_deref() == Some(name))
}

pub(crate) fn dispatch_error(
    registry: &PortableRegistry,
    fields: &[Field<PortableForm>],
) -> Result<(usize, u32)> {
    let Some(at) = member(fields, "dispatch_error") else {
        return Err(DataFusionError::Plan(String::from(
            "System.ExtrinsicFailed does not declare dispatch_error",
        )));
    };
    let id = fields.get(at).expect("the named dispatch error is declared").ty.id;
    if variants(registry, id).is_none() {
        return Err(DataFusionError::Plan(String::from("dispatch_error is not an enum")));
    }
    Ok((at, id))
}

/// Skips only fields before a member the consumer reads. The record reader has checked the
/// entire encoding, including fields following the last one the consumer needs.
pub(crate) fn prefix(
    types: &Schema,
    fields: &[Field<PortableForm>],
    charge: &mut Charge,
) -> Result<Vec<Program>> {
    let mut programs = Vec::new();
    charge.reserve(&mut programs, fields.len()).map_err(external("extrinsic payload"))?;
    for field in fields {
        programs.push(program(types, field.ty.id, charge)?);
    }
    Ok(programs)
}

pub(crate) fn program(types: &Schema, id: u32, charge: &mut Charge) -> Result<Program> {
    let selected =
        types.select_charged("value", id, charge).map_err(external("extrinsic payload"))?;
    Program::try_new(&selected, 0).map_err(external("extrinsic payload"))
}

pub(crate) fn pass(prefix: &[Program], input: &mut &[u8], charge: &mut Charge) -> Result<()> {
    let mut scratch = charge.split(0);
    for program in prefix {
        program.pass(input, &mut scratch).map_err(external("extrinsic payload"))?;
    }
    Ok(())
}

pub(crate) struct Fees {
    tag: [u8; 2],
    readings: Vec<Reading>,
}

struct Reading {
    prefix: Vec<Program>,
    amount: Amount,
    component: usize,
}

const _: () = assert!(size_of::<Reading>() <= 40);

impl Fees {
    pub(crate) fn new(
        types: &Schema,
        tag: [u8; 2],
        fields: &[Field<PortableForm>],
        used: [bool; 2],
        charge: &mut Charge,
    ) -> Result<Self> {
        let mut readings = Vec::new();
        let mut wanted = [("actual_fee", 0, 0), ("tip", 1, 0)];
        for (name, _, position) in &mut wanted {
            let Some(at) = member(fields, name) else {
                return Err(DataFusionError::Plan(format!(
                    "TransactionFeePaid does not declare {name}"
                )));
            };
            *position = at;
        }
        wanted.sort_unstable_by_key(|(_, _, position)| *position);
        charge.reserve(&mut readings, wanted.len()).map_err(external("fee declaration"))?;
        let mut next = 0;
        for (name, component, position) in wanted {
            if !*used.get(component).expect("each amount selects one of the two components") {
                continue;
            }
            let id = fields.get(position).expect("the member is present").ty.id;
            let Some(amount) = Amount::declared(types.registry(), id) else {
                let declared = types.registry().resolve(id);
                return Err(DataFusionError::Plan(format!(
                    "TransactionFeePaid.{name} must be an unsigned fee through u128, declared {declared:?}"
                )));
            };
            readings.push(Reading {
                prefix: prefix(
                    types,
                    fields.get(next..position).expect("members follow declaration order"),
                    charge,
                )?,
                amount,
                component,
            });
            next = position + 1;
        }
        Ok(Self { tag, readings })
    }

    pub(crate) fn matches(&self, bytes: &[u8]) -> bool {
        bytes.starts_with(&self.tag)
    }

    pub(crate) fn read(
        &self,
        mut payload: &[u8],
        charge: &mut Charge,
    ) -> Result<[Option<u128>; 2]> {
        let mut amounts = [None, None];
        for reading in &self.readings {
            pass(&reading.prefix, &mut payload, charge)?;
            let amount = amounts
                .get_mut(reading.component)
                .expect("each amount has one of the two components");
            *amount = Some(reading.amount.read(&mut payload)?);
        }
        Ok(amounts)
    }
}
