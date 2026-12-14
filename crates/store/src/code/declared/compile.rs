//! Encodes the names of one runtime and collects the matches needed by its readers.

use std::collections::BTreeMap;
use std::sync::Arc;

use frame_metadata::v14::{StorageEntryModifier, StorageEntryType, StorageHasher};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Decode, Encode as _};
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::Schema;
use shukuzo_core::schema::declaration::{Address, Fields, Outer, Tree};

use crate::StoreError;
use crate::code::declared::{Declaration, Event, Kind, Name, Outcomes, Resolution, Unread};

pub(crate) type Names = BTreeMap<Name, Declaration>;

pub(crate) fn unread<E: core::error::Error + 'static>(error: E) -> Unread {
    Unread::Invalid(shukuzo_core::error::report(&error))
}

/// Only the trees can refer to the runtime that typed the block. Values and docs follow them.
pub(crate) fn references(kind: Kind, mut data: &[u8]) -> Result<bool, StoreError> {
    let mut pending = match kind {
        Kind::Storage => {
            let (_, mut keys, value): (
                (Vec<StorageHasher>, StorageEntryModifier, Vec<u8>),
                Vec<Tree>,
                Tree,
            ) = Decode::decode(&mut data)?;
            keys.push(value);
            keys
        }
        Kind::Call | Kind::Event | Kind::Error => {
            let (_, fields) = <([u8; 2], Fields)>::decode(&mut data)?;
            fields.into_iter().map(|(_, tree)| tree).collect()
        }
        Kind::Constant => vec![Tree::decode(&mut data)?],
        Kind::Api | Kind::View => {
            let (inputs, output) = <(Vec<(String, Tree)>, Tree)>::decode(&mut data)?;
            inputs.into_iter().map(|(_, tree)| tree).chain([output]).collect()
        }
        Kind::Extension => {
            let (_, components, versions) =
                <(bool, [Tree; 3], Vec<(u8, Vec<(String, Tree)>)>)>::decode(&mut data)?;
            let mut trees = Vec::from(components);
            for (_, members) in versions {
                trees.extend(members.into_iter().map(|(_, tree)| tree));
            }
            trees
        }
    };
    // Bound: every step consumes one node of the finite declaration.
    while let Some(node) = pending.pop() {
        match node {
            Tree::OuterCall | Tree::OuterEvent | Tree::Recursive(_) => return Ok(true),
            Tree::List { length: _, element: inner }
            | Tree::Option(inner)
            | Tree::Compact(inner)
            | Tree::Wrapper { path: _, inner } => pending.push(*inner),
            Tree::Record(fields) => pending.extend(fields.into_iter().map(|(_, field)| field)),
            Tree::Enum(arms) => {
                for arm in arms {
                    pending.extend(arm.fields.into_iter().map(|(_, field)| field));
                }
            }
            Tree::Primitive(_)
            | Tree::Account
            | Tree::ModuleError
            | Tree::Bytes(_)
            | Tree::Bits { store: _, order: _ } => {}
        }
    }
    Ok(false)
}

// The metadata versions have distinct pallet and method types with the same fields.
macro_rules! pallets {
    ($native:ident, $pallets:ident, $types:ident, $names:ident, $events:ident $(, $apis:ident $(, $views:ident)?)?) => {
        for (pallet, prepared) in $native.pallets.iter().zip($pallets) {
            if let Some(storage) = &pallet.storage {
                for (raw, (name, entry, info)) in storage.entries.iter().zip(prepared.entries()) {
                    let Entry::Main(Key::Prefix(prefix)) = entry else {
                        unreachable!("a pallet entry is a key prefix")
                    };
                    let owner = || format!("{}.{name}", pallet.name);
                    let candidate = match &raw.ty {
                        StorageEntryType::Plain(value) if matches!($events, Some(Ok(_))) => {
                            match $types.registry().resolve(value.id) {
                                Some(ty) => matches!(ty.type_def, scale_info::TypeDef::Sequence(_)),
                                None => {
                                    $events = Some(Err(Unread::UnknownType { entry: owner(), id: value.id }));
                                    false
                                }
                            }
                        }
                        StorageEntryType::Plain(_) | StorageEntryType::Map { .. } => false,
                    };
                    if !candidate && $names.is_none() {
                        continue;
                    }
                    let data = (|| -> Result<_, StoreError> {
                        let info = info.map_err(|error| StoreError::from(error.clone()))?;
                        let value = $types.tree(info.value_id)?;
                        if candidate && value.event_records() && let Some(Ok(found)) = &mut $events {
                            found.push(Event { pallet: pallet.name.clone(), name: name.to_owned(), prefix: *prefix });
                        }
                        if $names.is_none() {
                            return Ok(Vec::new());
                        }
                        let hashers = match &raw.ty {
                            StorageEntryType::Plain(_) => &[][..],
                            StorageEntryType::Map { hashers, key: _, value: _ } => hashers.as_slice(),
                        };
                        let keys = info.keys.iter().map(|key| $types.tree(key.key_id)).collect::<Result<Vec<_>, _>>()?;
                        Ok(((hashers, &raw.modifier, &raw.default), (keys, value, &raw.docs)).encode())
                    })();
                    if candidate && let Err(error) = &data {
                        $events = Some(Err(Unread::Invalid(format!("{}: {error}", owner()))));
                    }
                    if let Some(names) = $names.as_deref_mut() {
                        let name = Name::new(Kind::Storage, &pallet.name, name);
                        let _ = names.insert(name, Declaration { prefix: Some(*prefix), data: data.map_err(unread) });
                    }
                }
            }
            let Some(names) = $names.as_deref_mut() else { continue };
            for (kind, ty) in [
                (Kind::Call, pallet.calls.as_ref().map(|item| item.ty.id)),
                (Kind::Event, pallet.event.as_ref().map(|item| item.ty.id)),
                (Kind::Error, pallet.error.as_ref().map(|item| item.ty.id)),
            ] {
                if let Some(id) = ty {
                    arms(&$types, names, &pallet.name, pallet.index, kind, id);
                }
            }
            for constant in &pallet.constants {
                let name = Name::new(Kind::Constant, &pallet.name, &constant.name);
                let data = $types
                    .tree(constant.ty.id)
                    .map(|tree| (tree, &constant.value, &constant.docs).encode())
                    .map_err(unread);
                let _ = names.insert(name, Declaration { prefix: None, data });
            }
            $( $( methods!(pallet, $views, View, $types, names, id); )? )?
        }
        $( if let Some(names) = $names.as_deref_mut() {
            for api in &$native.$apis {
                methods!(api, methods, Api, $types, names);
            }
        } )?
    };
}

macro_rules! methods {
    ($owner:ident, $methods:ident, $kind:ident, $types:ident, $names:ident $(, $view:ident)?) => {
        for method in &$owner.$methods {
            let name = Name::new(Kind::$kind, &$owner.name, &method.name);
            let data = (|| -> Result<_, StoreError> {
                let mut inputs = Vec::with_capacity(method.inputs.len());
                for param in &method.inputs {
                    inputs.push((&param.name, $types.tree(param.ty.id)?));
                }
                let outputs = $types.tree(method.output.id)?;
                Ok((inputs, outputs, (&method.docs, ($(&method.$view)?))).encode())
            })()
            .map_err(unread);
            let _ = $names.insert(name, Declaration { prefix: None, data });
        }
    };
}

/// A freshly decoded code supplies its structural answers and, when selected, its names.
/// A refold with known answers compiles only the names.
pub(crate) fn resolve(
    original: &Arc<RuntimeMetadataPrefixed>,
    identity: &[u8; crate::runtime::DIGEST_BYTES],
    pallets: &crate::schema::Declarations,
    known: Option<Arc<Resolution>>,
    mut names: Option<&mut Names>,
) -> Result<Arc<Resolution>, StoreError> {
    let mut fresh = None;
    let outer = match &known {
        Some(held) => &held.as_ref().as_ref().expect("a readable runtime declares names").outer,
        None => fresh.insert(Outer::read(
            &original.1,
            shukuzo_core::schema::registry(&original.1).ok_or(StoreError::UnsupportedMetadata)?,
        )?),
    };
    let types = Schema::try_from_outer(Arc::clone(original), identity, outer)?;
    let mut events = known.is_none().then(|| Ok(Vec::new()));
    #[expect(clippy::wildcard_enum_match_arm, reason = "only V14 to V16 have a registry")]
    match &original.1 {
        RuntimeMetadata::V14(native) => {
            pallets!(native, pallets, types, names, events);
        }
        RuntimeMetadata::V15(native) => {
            pallets!(native, pallets, types, names, events, apis);
        }
        RuntimeMetadata::V16(native) => {
            pallets!(native, pallets, types, names, events, apis, view_functions);
        }
        _ => unreachable!("read metadata has a portable registry"),
    }
    let mut address = None;
    let data = envelope(&types, known.is_none(), names.is_some(), &mut address).map_err(unread);
    let resolved = match known {
        Some(held) => held,
        None => Arc::new(Ok(Outcomes {
            identity: *identity,
            outer: fresh.expect("a new code resolves its outer enums"),
            events: events.expect("a new code classifies storage"),
            accounts: types.accounts(),
            address: address.ok_or_else(|| {
                data.as_ref().expect_err("an unread address has no envelope").clone()
            }),
        })),
    };
    if let Some(names) = names {
        let _ =
            names.insert(Name::new(Kind::Extension, "", ""), Declaration { prefix: None, data });
    }
    Ok(resolved)
}

fn envelope(
    types: &Schema,
    fresh: bool,
    selected: bool,
    result: &mut Option<Address>,
) -> Result<Vec<u8>, StoreError> {
    let (general, [address, signature, call], versions) =
        shukuzo_core::extrinsic::table::envelope(types)?;
    let tree = if fresh {
        let (tree, found) = types.address(address)?;
        *result = Some(found);
        if !selected {
            return Ok(Vec::new());
        }
        tree
    } else {
        types.tree(address)?
    };
    let components = [tree, types.tree(signature)?, types.tree(call)?];
    let mut directory = Vec::with_capacity(versions.len());
    for (version, roots) in versions {
        let mut members = Vec::with_capacity(roots.len());
        for (name, id) in roots {
            members.push((name, types.tree(id)?));
        }
        directory.push((version, members));
    }
    Ok((general, components, directory).encode())
}

fn arms(types: &Schema, names: &mut Names, pallet: &str, index: u8, kind: Kind, id: u32) {
    let root = types.registry().resolve(id).map(|ty| &ty.type_def);
    let Some(scale_info::TypeDef::Variant(variants)) = root else {
        let reason = match root {
            None => StoreError::UnknownType { id }.to_string(),
            Some(_) => format!("metadata type {id} is not an enum"),
        };
        let data = Err(Unread::Invalid(format!("{pallet}: {reason}")));
        let _ = names.insert(Name::new(kind, pallet, ""), Declaration { prefix: None, data });
        return;
    };
    for arm in &variants.variants {
        let name = Name::new(kind, pallet, &arm.name);
        let data = types
            .payload_tree(&arm.fields)
            .map(|payload| ((index, arm.index), payload, &arm.docs).encode())
            .map_err(unread);
        let _ = names.insert(name, Declaration { prefix: None, data });
    }
}
