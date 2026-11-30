use crate::decode::program::Program;
use crate::schema::{Mapping, Schema};
use arrow::datatypes::{DataType, FieldRef};
use scale_info::form::PortableForm;
use scale_info::{Path, Type, TypeDef, TypeInfo as _};

/// An accepted account declaration.
#[derive(Debug)]
pub(crate) struct Account {
    /// The exact account type in the extrinsic declaration's portable registry.
    pub id: u32,
    /// The path of the `Id` field below the address root.
    pub fields: Vec<usize>,
    /// The account's type path.
    pub path: Path<PortableForm>,
    pub encoding: Encoding,
}

/// How an account's value is found in an address's bytes.
#[derive(Debug)]
pub(crate) enum Encoding {
    /// The account's fixed byte width.
    Fixed(usize),
    /// The program that passes over an account of no fixed width.
    Walked(Program),
}

/// The address root's account type, its `Id` field path, type path and fixed byte width, with
/// the account's Arrow field below the address field.
pub(crate) fn path(schema: &Schema, id: u32, root: &FieldRef) -> Option<(Account, FieldRef)> {
    let account = declared(schema, id)?;
    let mut field = root;
    for &index in &account.fields {
        let DataType::Struct(members) = field.data_type() else { return None };
        field = members.get(index)?;
    }
    Some((account, FieldRef::clone(field)))
}

/// The account a typed address declares. A recursive address is an opaque value of its bytes,
/// which has no SDK address form and so names no account; a recursive account under a typed
/// address is named by `Id` as its opaque value.
fn declared(schema: &Schema, id: u32) -> Option<Account> {
    if schema.recursive(id) {
        return None;
    }
    let ty = schema.registry().resolve(id)?;
    let account_id = sp_core::crypto::AccountId32::type_info();
    if ty.path.segments.iter().map(String::as_str).eq(account_id.path.segments) {
        return native(schema, id, ty);
    }
    multi_address(schema, ty)
}

fn native(schema: &Schema, id: u32, ty: &Type<PortableForm>) -> Option<Account> {
    let Mapping::Newtype(target) = schema.mapping(id) else { return None };
    let Mapping::Bytes { element: _, length: Some(32) } = schema.mapping(*target) else {
        return None;
    };
    if !ty.type_params.is_empty() {
        return None;
    }
    Some(Account { id, fields: Vec::new(), path: ty.path.clone(), encoding: Encoding::Fixed(32) })
}

fn multi_address(schema: &Schema, ty: &Type<PortableForm>) -> Option<Account> {
    let sdk = sp_runtime::MultiAddress::<(), ()>::type_info();
    // reason: the length check before it holds both sides at two parameters, MultiAddress's own.
    if !ty.path.segments.iter().map(String::as_str).eq(sdk.path.segments)
        || ty.type_params.len() != 2
        || !ty.type_params.iter().zip(&sdk.type_params).all(|(left, right)| left.name == right.name)
    {
        return None;
    }
    let (TypeDef::Variant(actual), TypeDef::Variant(sdk_variants)) = (&ty.type_def, sdk.type_def)
    else {
        return None;
    };
    if actual.variants.len() != sdk_variants.variants.len() {
        return None;
    }
    let [account, index] = ty.type_params.as_slice() else { return None };
    let account = account.ty?;
    let index = index.ty?;
    for expected in &sdk_variants.variants {
        let actual = actual.variants.iter().find(|variant| variant.index == expected.index)?;
        let [member] = actual.fields.as_slice() else { return None };
        if actual.name != expected.name || member.name.is_some() {
            return None;
        }
        let member_id = member.ty.id;
        let matches = match expected.index {
            0 => member_id == account.id,
            1 => {
                matches!(schema.mapping(member_id), Mapping::Compact { target, unit: _ } if *target == index.id)
            }
            2 => matches!(schema.mapping(member_id), Mapping::Bytes { element: _, length: None }),
            3 => {
                matches!(schema.mapping(member_id), Mapping::Bytes { element: _, length: Some(32) })
            }
            4 => {
                matches!(schema.mapping(member_id), Mapping::Bytes { element: _, length: Some(20) })
            }
            // reason: MultiAddress::type_info defines exactly these five SCALE indices.
            _ => unreachable!("SDK MultiAddress variant"),
        };
        if !matches {
            return None;
        }
    }
    let encoding = match fixed_width(schema, account.id) {
        Some(width) => Encoding::Fixed(width),
        None => Encoding::Walked(
            Program::new(&schema.select(&[("account", account.id)]).ok()?, 0).ok()?,
        ),
    };
    // reason: Schema orders variants by SCALE index, and SDK Id is index zero.
    Some(Account {
        id: account.id,
        fields: vec![1, 0, 0],
        path: schema.registry().resolve(account.id)?.path.clone(),
        encoding,
    })
}

/// The byte width of an account that is a newtype of a byte array.
fn fixed_width(schema: &Schema, id: u32) -> Option<usize> {
    let Mapping::Newtype(target) = schema.mapping(id) else { return None };
    let Mapping::Bytes { element: _, length: Some(width @ 1..) } = schema.mapping(*target) else {
        return None;
    };
    Some(usize::try_from(*width).expect("a byte width fits in usize"))
}
