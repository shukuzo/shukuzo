//! Encodes the names of one runtime and collects the matches needed by its readers.

use std::collections::BTreeMap;
use std::sync::Arc;

use frame_metadata::v14::StorageEntryType;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::Encode;
use shukuzo_core::decode::program::walk;
use shukuzo_core::extrinsic::Envelope;
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::declaration::{Address, Compiler, Outer, Runtime, Tree, Wire};

use crate::StoreError;
use crate::code::declared::{
    Arm, Constant, Declaration, Domain, Kind, Method, Name, Outcomes, Resolution, Storage,
    StorageName, Unread,
};

pub(crate) type Names = BTreeMap<Name, Declaration>;

pub(crate) fn unread<E: core::error::Error + 'static>(error: E) -> Unread {
    Unread::Invalid(shukuzo_core::error::report(&error))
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
                    let candidate = if let StorageEntryType::Plain(value) = &raw.ty
                        && matches!($events, Some(Ok(_)))
                    {
                        match $types.registry().resolve(value.id) {
                            Some(ty) => matches!(ty.type_def, scale_info::TypeDef::Sequence(_)),
                            None => {
                                $events = Some(Err(Unread::UnknownType { entry: owner(), id: value.id }));
                                false
                            }
                        }
                    } else {
                        false
                    };
                    if !candidate && $names.is_none() {
                        continue;
                    }
                    let data = (|| -> Result<_, StoreError> {
                        let info = info.map_err(|error| StoreError::from(error.clone()))?;
                        let mut compiler = Compiler::new(&$types);
                        let value = compiler.tree(info.value_id)?;
                        let keys = info.keys.iter().map(|key| compiler.tree(key.key_id)).collect::<Result<Vec<_>, _>>()?;
                        compiler.finish((keys, value)).map_err(StoreError::from)
                    })();
                    if candidate && let Some(Ok(found)) = &mut $events {
                        match &data {
                            Ok(wire) => {
                                if let Some((_, mut direct)) = crate::schema::events::members(&wire.root.1)
                                    && direct.next().is_some()
                                {
                                    found.push(StorageName {
                                        pallet: pallet.name.clone(),
                                        name: name.to_owned(),
                                        prefix: *prefix,
                                    });
                                }
                            }
                            Err(error) => $events = Some(Err(Unread::Invalid(format!("{}: {error}", owner())))),
                        }
                    }
                    let Some(names) = $names.as_deref_mut() else { continue };
                    let hashers = match &raw.ty {
                        StorageEntryType::Plain(_) => &[][..],
                        StorageEntryType::Map { hashers, key: _, value: _ } => hashers.as_slice(),
                    };
                    let data = data.map(|Wire { root: (keys, value), definitions }| Wire {
                        root: Storage {
                            hashers: hashers.to_vec(),
                            modifier: raw.modifier.clone(),
                            default: raw.default.clone(),
                            keys,
                            value,
                            docs: raw.docs.clone(),
                        }, definitions
                    }.encode());
                    let name = Name::new(Kind::Storage, &pallet.name, name);
                    let _ = names.insert(name, Declaration { prefix: Some(*prefix), data: data.map_err(unread) });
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
                    .map(|wire| Wire {
                        root: Constant { ty: wire.root, value: constant.value.clone(), docs: constant.docs.clone() },
                        definitions: wire.definitions,
                    }.encode())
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
                let mut compiler = Compiler::new(&$types);
                let mut inputs = Vec::with_capacity(method.inputs.len());
                for param in &method.inputs {
                    inputs.push((param.name.clone(), compiler.tree(param.ty.id)?));
                }
                let output = compiler.tree(method.output.id)?;
                let inputs = Method { inputs, output, docs: method.docs.clone() };
                Ok(compiler.finish((inputs, $(method.$view,)?))?.encode())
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
    let types = Runtime::try_new(&original.1, outer)?;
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
    let mode = match (known.is_none(), names.is_some()) {
        (true, false) => EnvelopeMode::AddressOnly,
        (true, true) => EnvelopeMode::AddressAndTree,
        (false, _) => EnvelopeMode::TreeOnly,
    };
    let data = envelope(&types, mode, &mut address).map_err(unread);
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
        let outcomes = resolved.as_ref().as_ref().expect("a readable runtime declares names");
        let event = outcomes.event_source();
        let signer = match &outcomes.address {
            Ok(Address::One { path, id: _ }) => Some(path),
            Ok(Address::None | Address::Several(_)) | Err(_) => None,
        };

        let sources = Ok((event, signer).encode());
        let _ = names
            .insert(Name::new(Kind::Sources, "", ""), Declaration { prefix: None, data: sources });
        let candidates = domains(&types, pallets, names);
        // reason: both arrays hold two entries, outer call then outer event.
        for ((kind, outer_kind), id) in
            [(Kind::OuterCall, OuterEnum::Call), (Kind::OuterEvent, OuterEnum::Event)]
                .into_iter()
                .zip(types.outer())
        {
            if let Some(id) = id {
                let encoded = encode_outer(&types, outer_kind, id, &candidates);
                let _ = names
                    .insert(Name::new(kind, "", ""), Declaration { prefix: None, data: encoded });
            }
        }
    }
    Ok(resolved)
}

fn encode_outer(
    types: &Runtime<'_>,
    kind: OuterEnum,
    id: u32,
    candidates: &[(String, Vec<Wire<Tree>>)],
) -> Result<Vec<u8>, Unread> {
    let wire = types.outer_tree(id).map_err(unread)?;
    let mut scratch = shukuzo_core::memory::Charge::default();
    walk::encode(kind, &wire, |site| outer_aliases(&site, candidates, &mut scratch)).map_err(unread)
}

fn outer_aliases(
    site: &shukuzo_core::decode::program::declared::Binding<'_>,
    candidates: &[(String, Vec<Wire<Tree>>)],
    scratch: &mut shukuzo_core::memory::Charge,
) -> Result<Vec<(String, u32)>, shukuzo_core::schema::alignment::AlignmentError> {
    let mut aliases = Vec::new();
    for (path, group) in candidates {
        for (slot, candidate) in group.iter().enumerate() {
            if crate::import::index::domain::same_wire(candidate, site, scratch)? {
                aliases
                    .push((path.clone(), u32::try_from(slot).expect("candidate count fits u32")));
            }
        }
    }
    Ok(aliases)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EnvelopeMode {
    AddressOnly,
    AddressAndTree,
    TreeOnly,
}

fn envelope(
    types: &Runtime<'_>,
    mode: EnvelopeMode,
    result: &mut Option<Address>,
) -> Result<Vec<u8>, StoreError> {
    let Envelope { general, components: [address, signature, call], versions } =
        shukuzo_core::extrinsic::table::envelope(types)?;
    let mut compiler = Compiler::new(types);
    let tree = match mode {
        EnvelopeMode::AddressOnly | EnvelopeMode::AddressAndTree => {
            let (tree, found) = compiler.address(address)?;
            *result = Some(found);
            if mode == EnvelopeMode::AddressOnly {
                return Ok(Vec::new());
            }
            tree
        }
        EnvelopeMode::TreeOnly => compiler.tree(address)?,
    };
    let components = [tree, compiler.tree(signature)?, compiler.tree(call)?];
    let mut directory = Vec::with_capacity(versions.len());
    for (version, roots) in versions {
        let mut members = Vec::with_capacity(roots.len());
        for (name, id) in roots {
            members.push((name.clone(), compiler.tree(id)?));
        }
        directory.push((version, members));
    }
    Ok(compiler.finish(Envelope { general, components, versions: directory })?.encode())
}

fn arms(types: &Runtime<'_>, names: &mut Names, pallet: &str, index: u8, kind: Kind, id: u32) {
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
    let arms = match shukuzo_core::schema::declaration::variants(id, variants) {
        Ok(arms) => arms,
        Err(error) => {
            let data = Err(unread(error));
            let _ = names.insert(Name::new(kind, pallet, ""), Declaration { prefix: None, data });
            return;
        }
    };
    for arm in arms {
        let name = Name::new(kind, pallet, &arm.name);
        let data = types
            .payload_tree(id, &arm.fields)
            .map(|payload| {
                Wire {
                    root: Arm {
                        indices: [index, arm.index],
                        fields: payload.root,
                        docs: arm.docs.clone(),
                    },
                    definitions: payload.definitions,
                }
                .encode()
            })
            .map_err(unread);
        let _ = names.insert(name, Declaration { prefix: None, data });
    }
}

fn domains(
    types: &Runtime<'_>,
    pallets: &crate::schema::Declarations,
    names: &mut Names,
) -> Vec<(String, Vec<Wire<Tree>>)> {
    let registry = types.registry();
    let mut charge = shukuzo_core::memory::Charge::default();
    let indices = match crate::pruning::indices(registry, pallets, None, &mut charge) {
        Ok(indices) => indices,
        Err(error) => {
            let _ = names.insert(
                Name::new(Kind::Index, "", ""),
                Declaration { prefix: None, data: Err(unread(error)) },
            );
            return Vec::new();
        }
    };
    let owners: BTreeMap<_, _> = pallets
        .iter()
        .flat_map(|pallet| pallet.entries().map(|(name, entry, _)| (entry, (pallet.name(), name))))
        .collect();
    let mut active = Vec::new();
    for (index, entries) in indices {
        let Entry::Index(path) = index else { unreachable!("indices are named by a path") };
        let mut sources = Vec::new();
        for (entry, positions) in entries {
            let Entry::Main(Key::Prefix(prefix)) = entry else { continue };
            let positions = positions
                .into_iter()
                .map(|position| {
                    u32::try_from(position).expect("key positions fit the metadata length")
                })
                .collect();
            let &(pallet, name) = owners.get(&entry).expect("an index source is a pallet entry");
            sources.push((
                StorageName { pallet: String::from(pallet), name: String::from(name), prefix },
                positions,
            ));
        }
        let candidates: Result<Vec<_>, _> = registry
            .types
            .iter()
            .filter(|ty| ty.ty.path == path)
            .map(|ty| types.tree(ty.id))
            .collect();
        let member = path.to_string();
        let data = match candidates {
            Ok(mut candidates) => {
                candidates.sort_by_cached_key(Encode::encode);
                candidates.dedup();
                let encoded = Ok(Domain { sources, candidates: candidates.clone() }.encode());
                active.push((member.clone(), candidates));
                encoded
            }
            Err(error) => Err(unread(error)),
        };
        let _ =
            names.insert(Name::new(Kind::Index, "", &member), Declaration { prefix: None, data });
    }
    active
}
