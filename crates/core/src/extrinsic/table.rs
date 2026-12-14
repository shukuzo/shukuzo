//! The Arrow table of a block's extrinsics and the selection of its columns.

use core::ops::{ControlFlow, Range};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BooleanArray, FixedSizeBinaryBuilder, ListArray, NullArray,
    StructArray, UInt8Array,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use frame_decode::extrinsics::ExtrinsicTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::Decode as _;
use scale_info::Path;
use scale_info::form::PortableForm;
use sp_runtime::generic::Preamble;

use crate::decode::program::{Decoder, Program};
use crate::decode::{Column, Depth, admission};
use crate::extrinsic::ExtrinsicError;
use crate::memory::Charge;
use crate::schema::Schema;

/// The address, signature and call roots, which come before the extension roots.
const COMPONENT_ROOTS: usize = 3;
const ACCOUNT_BYTES: i32 = 32;

/// Each version with the name and type id of the extensions it declares.
type Declared<'metadata> = Vec<(u8, Vec<(&'metadata String, u32)>)>;

/// Prepared portable components and the single Arrow value of an extrinsic.
#[derive(Debug)]
pub struct Table {
    types: Schema,
    /// One whole program per root.
    programs: Vec<Program>,
    extensions: BTreeMap<u8, Range<usize>>,
    account: Option<u32>,
    field: FieldRef,
    fields: Fields,
    /// Each declared extension version's member fields, in version order.
    members: Vec<Fields>,
    /// The struct field per declared extension version.
    variants: Fields,
    general: bool,
}

/// A selection of a [`Table`]'s value paths with the programs that decode it, compiled once.
pub struct Selection {
    /// The selected root, the table's own field when every path selects it whole.
    field: FieldRef,
    selected: Fields,
    /// The program compiled for each selected root that the table's complete program does not
    /// decode, by the root's place in the decode order.
    compiled: Vec<Option<Program>>,
}

/// The root a [`Selection`] decodes.
struct Root {
    /// The selected root, the table's own field when every path selects it whole.
    field: FieldRef,
    /// The selected members of the root.
    selected: Fields,
}

impl Selection {
    /// The decoded root field, after selection.
    pub fn field(&self) -> &FieldRef {
        &self.field
    }

    /// About the bytes this selection holds: itself and its compiled programs. A holder of the
    /// selection charges them for as long as it keeps it.
    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.compiled.iter().flatten().map(Program::retained_bytes).sum::<usize>()
    }

    fn new(root: Root, compiled: Vec<Option<Program>>) -> Self {
        let Root { field, selected } = root;
        Self { field, selected, compiled }
    }
}

impl core::fmt::Debug for Selection {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Selection").field("field", &self.field).finish_non_exhaustive()
    }
}

impl Table {
    /// Metadata before V14 has no portable registry, and its bodies stay raw. `identity` names
    /// the metadata as [`Schema::try_new`] states.
    pub fn try_new(
        metadata: Arc<RuntimeMetadataPrefixed>,
        identity: &[u8; crate::schema::IDENTITY_BYTES],
    ) -> Result<Option<Self>, ExtrinsicError> {
        if crate::schema::registry(&metadata.1).is_none() {
            return Ok(None);
        }
        let runtime = Schema::try_new(metadata, identity, &[])?;
        let (_, [address, _, _], _) = envelope(&runtime)?;
        let account = runtime.address(address)?.1.signer();
        Self::try_from_schema(&runtime, account).map(Some)
    }

    /// The table of the extrinsic components that `runtime`'s metadata declares.
    pub fn try_from_schema(runtime: &Schema, account: Option<u32>) -> Result<Self, ExtrinsicError> {
        let (general, components, versions) = envelope(runtime)?;
        let roots = roots(components, &versions);
        let mut extensions = BTreeMap::new();
        let mut members = BTreeMap::new();
        let mut start = COMPONENT_ROOTS;
        for (version, declared) in versions {
            let end = start.saturating_add(declared.len());
            let _ = extensions.insert(version, start..end);
            let names: Vec<_> = declared.into_iter().map(|(name, _)| name.clone()).collect();
            let _ = members.insert(version, names);
            start = end;
        }
        let borrowed: Vec<_> = roots.iter().map(|(name, id)| (name.as_str(), *id)).collect();
        let types = runtime.select(&borrowed)?;
        // reason: select returns one column for each of the three component roots first.
        let [address_root, signature_root, call_root, ..] = types.columns() else {
            unreachable!("select keeps the three component roots")
        };
        let signed_account = match account {
            Some(id) => {
                let selected = runtime.select(&[("signed_account", id)])?;
                Some(selected.column(0)?.1.as_ref().clone().with_nullable(true))
            }
            None => None,
        };
        let (variants, variant_fields) = extension_variants(&types, &extensions, &members);
        let extension_fields = envelope_extensions(&variants);
        let fields = value_fields(
            &[address_root, signature_root, call_root],
            signed_account,
            &extension_fields,
        );
        let field = Arc::new(Field::new("value", DataType::Struct(fields.clone()), false));

        let mut programs = Vec::with_capacity(types.columns().len());
        let reported = BTreeSet::from_iter(account);
        let address = Program::build(&types, address_root, Arc::clone(&address_root.1), &reported)
            .map_err(crate::decode::program::CompileError::decode)?;
        programs.push(address);
        for root in 1..types.columns().len() {
            programs.push(Program::try_new(&types, root)?);
        }
        Ok(Self {
            types,
            programs,
            extensions,
            account,
            field,
            fields,
            members: variant_fields,
            variants,
            general,
        })
    }

    /// The struct field of one extrinsic's Arrow value.
    pub fn field(&self) -> &FieldRef {
        &self.field
    }

    /// The schema of the extrinsic's address, signature, call and extension roots.
    pub fn types(&self) -> &Schema {
        &self.types
    }

    /// The signed account's field and its type path, under an accepted account declaration.
    pub fn account(&self) -> Option<(&FieldRef, &Path<PortableForm>)> {
        let account = self.account.as_ref()?;
        let field = self.fields.get(5).expect("the value struct ends with the signed account");
        Some((field, &self.types.registry().resolve(*account)?.path))
    }

    /// The account's exact portable type, when the address declares one.
    pub fn account_type(&self) -> Option<u32> {
        self.account
    }

    /// Whether rows of both tables share one Arrow mapping and envelope.
    pub fn compatible(&self, other: &Self) -> bool {
        let same_account = self.account.is_some() == other.account.is_some();
        let same_envelope = self.general == other.general && same_account;
        same_envelope && self.extensions == other.extensions && self.types.compatible(&other.types)
    }

    /// Decode complete length-prefixed extrinsics into one batch; None is an empty-body marker.
    /// Keep the charge alive while the returned arrays are in use.
    pub fn rows(
        &self,
        encoded: &[Option<&[u8]>],
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        self.decoded(encoded, None, admit)
    }

    /// The selection of finite Arrow field paths relative to `value`, which follow
    /// [`crate::decode::select`], with the programs that decode it compiled once for every batch
    /// [`Table::rows_selection`] decodes with it.
    pub fn selection(&self, paths: &[Vec<usize>]) -> Result<Selection, ExtrinsicError> {
        let field = crate::decode::select(
            &self.field,
            &paths.iter().map(Vec::as_slice).collect::<Vec<_>>(),
        )?;
        if Arc::ptr_eq(&field, &self.field) {
            return Ok(Selection::new(Root { field, selected: Fields::empty() }, Vec::new()));
        }
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "Table's selected root is Struct or the empty-selection Null"
        )]
        let selected = match field.data_type() {
            DataType::Struct(fields) => fields.clone(),
            DataType::Null => Fields::empty(),
            _ => unreachable!("extrinsic selection root"),
        };
        let mut roots = vec![None; self.types.columns().len()];
        // reason: the three component fields bound the loop; roots holds a slot for each of them.
        for (slot, source) in roots.iter_mut().zip(self.fields.iter().skip(1).take(COMPONENT_ROOTS))
        {
            *slot = selected.iter().find(|member| member.name() == source.name()).cloned();
        }
        if let Some(extension) = selected.iter().find(|member| member.name() == "extensions")
            && let DataType::Struct(fields) = extension.data_type()
            && let Some(variants) = fields.iter().find(|member| member.name() == "variants")
            && let DataType::Struct(variants) = variants.data_type()
        {
            // reason: extensions, variants and members hold one entry for each declared version.
            for ((range, source), variant) in
                self.extensions.values().zip(&self.variants).zip(&self.members)
            {
                let Some(chosen) = variants.iter().find(|member| member.name() == source.name())
                else {
                    continue;
                };
                let DataType::Struct(chosen_fields) = chosen.data_type() else { continue };
                // reason: the range holds one root for each member name of this version.
                for (root, named) in range.clone().zip(variant) {
                    let slot = roots.get_mut(root).expect("every extension root has a slot");
                    *slot =
                        chosen_fields.iter().find(|member| member.name() == named.name()).cloned();
                }
            }
        }
        let mut compiled = Vec::with_capacity(roots.len());
        for root in decode_order(roots.len()) {
            let slot = roots.get_mut(root).expect("every root has a slot");
            compiled.push(match slot.take() {
                Some(chosen) => Some(Program::compile(&self.types, root, chosen)?),
                None => None,
            });
        }
        Ok(Selection::new(Root { field, selected }, compiled))
    }

    /// Decodes `encoded` into the Struct of `selection`, which [`Table::selection`] made from
    /// this table; the Struct omits unselected fields.
    pub fn rows_selection(
        &self,
        encoded: &[Option<&[u8]>],
        selection: &Selection,
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        let part = if Arc::ptr_eq(&selection.field, &self.field) { None } else { Some(selection) };
        self.decoded(encoded, part, admit)
    }

    /// The account carried by the active arm of the declared address, absent on a bare or
    /// general extrinsic and on a signed address whose active arm carries no account.
    pub fn signed_account<'encoded>(
        &self,
        encoded: &'encoded [u8],
        admit: &mut Charge,
    ) -> Result<Option<&'encoded [u8]>, ExtrinsicError> {
        let mut input = crate::extrinsic::payload(encoded)?;
        match Preamble::<(), (), ()>::decode(&mut input)? {
            Preamble::Bare(_) => Ok(None),
            Preamble::General(version, ()) => {
                if !self.general || !self.extensions.contains_key(&version) {
                    return Err(ExtrinsicError::UnknownVersion { version });
                }
                Ok(None)
            }
            Preamble::Signed(..) => {
                if !self.extensions.contains_key(&0) {
                    return Err(ExtrinsicError::UnknownVersion { version: 0 });
                }
                let Some(_) = self.account else {
                    return Err(ExtrinsicError::UnsupportedSignedAddress);
                };
                let program = self.programs.first().expect("the first root is the address");
                let result = program.scan_members(&mut input, 1, admit, |_, value, found| {
                    ControlFlow::Break(match found {
                        [] => Ok(None),
                        [member] => Ok(Some(
                            value
                                .get(member.range().clone())
                                .expect("a member is part of the scanned address"),
                        )),
                        [_, _, ..] => Err(ExtrinsicError::UnsupportedSignedAddress),
                    })
                })?;
                let ControlFlow::Break(account) = result else {
                    unreachable!("one address was scanned")
                };
                account
            }
        }
    }

    #[expect(
        clippy::type_complexity,
        reason = "one traversal returns roots and the two envelope columns"
    )]
    fn decode_rows<'program, 'input>(
        &self,
        encoded: &[Option<&'input [u8]>],
        mut builders: Vec<(usize, Option<Decoder<'program, 'input>>)>,
        admit: &mut Charge,
    ) -> Result<(Vec<Option<Column<'program>>>, Vec<Option<u8>>, Vec<Option<u8>>), ExtrinsicError>
    {
        let mut headers = Vec::with_capacity(encoded.len());
        let mut versions = Vec::with_capacity(encoded.len());
        for entry in encoded {
            let Some(extrinsic) = entry else {
                for builder in builders.iter_mut().filter_map(|(_, slot)| slot.as_mut()) {
                    builder.append_null(admit)?;
                }
                headers.push(None);
                versions.push(None);
                continue;
            };

            let mut input = crate::extrinsic::payload(extrinsic)?;
            let header = input;
            let preamble = Preamble::<(), (), ()>::decode(&mut input)?;
            let signed = matches!(preamble, Preamble::Signed(..));
            let version = match &preamble {
                Preamble::Bare(_) => None,
                Preamble::Signed((), (), ()) => Some(0),
                Preamble::General(declared, ()) => {
                    if !self.general {
                        return Err(ExtrinsicError::UnknownVersion { version: *declared });
                    }
                    Some(*declared)
                }
            };
            let extensions = version
                .map(|version| self.extensions.get(&version).ok_or(version))
                .transpose()
                .map_err(|version| ExtrinsicError::UnknownVersion { version })?;
            for (root, builder) in &mut builders {
                let in_extensions = extensions.is_some_and(|range| range.contains(root));
                let signer = *root < 2 && signed;
                let call = *root == 2;
                let present = call || signer || in_extensions;
                *builder = match builder.take() {
                    // The call is the body's last root and the rest of its bytes, which the
                    // body's length prefix delimits, so it needs no walk.
                    Some(builder) if call => Some(builder.append_outer(input, admit)?),
                    None if call => None,
                    Some(builder) if present => {
                        let (builder, rest) = builder.append(input, admit)?;
                        input = rest;
                        Some(builder)
                    }
                    None if present => {
                        let program = self.programs.get(*root).expect("every root has a program");
                        program.pass(&mut input, admit)?;
                        None
                    }
                    Some(mut decoder) => {
                        decoder.append_null(admit)?;
                        Some(decoder)
                    }
                    None => None,
                };
            }
            // reason: the SDK decoded at least the preamble byte from header.
            let first = header.first().expect("the preamble byte was decoded");
            headers.push(Some(*first));
            versions.push(version);
        }
        builders.sort_unstable_by_key(|(root, _)| *root);
        let rows: Result<Vec<_>, _> = builders
            .into_iter()
            .map(|(_, builder)| builder.map(|decoder| decoder.finish(admit)).transpose())
            .collect();
        let rows = rows?;
        Ok((rows, headers, versions))
    }

    /// Decodes `encoded` into the table's whole value, or into the Struct of `selection`, which
    /// omits unselected fields.
    fn decoded(
        &self,
        encoded: &[Option<&[u8]>],
        selection: Option<&Selection>,
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        let (field, selected) = match selection {
            Some(selection) => (&selection.field, &selection.selected),
            None => (&self.field, &self.fields),
        };
        admission::vector::<(usize, Option<Decoder<'_, '_>>)>(admit, self.types.columns().len())?;
        admission::vector::<(Option<u8>, Option<u8>, bool)>(admit, encoded.len())?;
        admission::vector::<ArrayRef>(admit, selected.len() + 8)?;
        admission::vector::<bool>(admit, encoded.len())?;
        admission::builder_header(admit)?;
        admission::rows(admit, field.data_type(), encoded.len())?;
        let bytes = encoded.iter().flatten().map(|bytes| bytes.len()).sum();
        let mut builders = Vec::with_capacity(self.types.columns().len());
        for (place, root) in decode_order(self.types.columns().len()).enumerate() {
            let program = match selection {
                Some(selection) => selection.compiled.get(place).and_then(Option::as_ref),
                None => self.programs.get(root),
            };
            builders.push((
                root,
                program.map(|program| program.decoder(encoded.len(), bytes, admit)).transpose()?,
            ));
        }
        let (rows, mut headers, versions) = self.decode_rows(encoded, builders, admit)?;
        if field.data_type() == &DataType::Null {
            return Ok(Arc::new(NullArray::new(encoded.len())));
        }
        let present = NullBuffer::from(headers.iter().map(Option::is_some).collect::<Vec<_>>());
        let mut values: Vec<ArrayRef> = Vec::with_capacity(selected.len());
        for member in selected {
            if member.name() == "preamble" {
                admission::builder(admit, &DataType::UInt8, Depth::ROOT)?;
                admission::rows(admit, &DataType::UInt8, encoded.len())?;
                values.push(Arc::new(UInt8Array::from(core::mem::take(&mut headers))));
            } else if member.name() == "extensions" {
                values.push(self.selected_extensions(&versions, &rows, member, admit)?);
            } else if member.name() == "signed_account" {
                values.push(self.signed_accounts(encoded, admit)?);
            } else {
                // reason: select accepted only fields in this Table's finite value tree.
                let root = self
                    .fields
                    .iter()
                    .skip(1)
                    .take(COMPONENT_ROOTS)
                    .position(|source| source.name() == member.name())
                    .expect("select accepted only declared components");
                let column =
                    rows.get(root).and_then(Option::as_ref).expect("a selected root has a builder");
                values.push(selected_column(column.value(), member, admit, Depth::ROOT)?);
            }
        }
        Ok(Arc::new(
            StructArray::try_new(selected.clone(), values, Some(present))
                .expect("a struct is built from columns of its fields"),
        ))
    }

    fn selected_extensions(
        &self,
        versions: &[Option<u8>],
        rows: &[Option<Column<'_>>],
        field: &Field,
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        let DataType::Struct(fields) = field.data_type() else {
            return Ok(Arc::new(NullArray::new(versions.len())));
        };
        admission::builder_header(admit)?;
        admission::vector::<ArrayRef>(admit, fields.len())?;
        admission::vector::<bool>(admit, versions.len())?;
        let present = NullBuffer::from(versions.iter().map(Option::is_some).collect::<Vec<_>>());
        let mut values: Vec<ArrayRef> = Vec::new();
        for member in fields {
            if member.name() == "tag" {
                admission::builder(admit, &DataType::UInt8, Depth::ROOT)?;
                admission::rows(admit, &DataType::UInt8, versions.len())?;
                values.push(Arc::new(UInt8Array::from(Vec::from(versions))));
            } else {
                let DataType::Struct(variants) = member.data_type() else {
                    unreachable!("selected extension variants")
                };
                values.push(self.selected_variants(variants, versions, rows, &present, admit)?);
            }
        }
        Ok(Arc::new(
            StructArray::try_new(fields.clone(), values, Some(present))
                .expect("a struct is built from columns of its fields"),
        ))
    }

    fn selected_variants(
        &self,
        variants: &Fields,
        versions: &[Option<u8>],
        rows: &[Option<Column<'_>>],
        present: &NullBuffer,
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        admission::builder_header(admit)?;
        admission::vector::<ArrayRef>(admit, variants.len())?;
        let mut payloads: Vec<ArrayRef> = Vec::new();
        for field in variants {
            // reason: select accepted a declared extension-version field.
            let position = self
                .variants
                .iter()
                .position(|source| source.name() == field.name())
                .expect("select accepted a declared version");
            let (&version, range) = self
                .extensions
                .iter()
                .nth(position)
                .expect("every declared variant has an extension version");
            admission::vector::<bool>(admit, versions.len())?;
            admission::builder_header(admit)?;
            let active = NullBuffer::from(
                versions.iter().map(|selected| *selected == Some(version)).collect::<Vec<_>>(),
            );
            let payload: ArrayRef = if let DataType::Struct(members) = field.data_type() {
                admission::vector::<ArrayRef>(admit, members.len())?;
                let mut values = Vec::with_capacity(members.len());
                for member in members {
                    // reason: selected member names came from this version's fields.
                    let member_position = self
                        .members
                        .get(position)
                        .expect("every declared version has members")
                        .iter()
                        .position(|source| source.name() == member.name())
                        .expect("selected member names come from this version");
                    let root = range.start + member_position;
                    let column = rows
                        .get(root)
                        .and_then(Option::as_ref)
                        .expect("a selected extension has a builder");
                    values.push(selected_column(column.value(), member, admit, Depth::ROOT)?);
                }
                Arc::new(
                    StructArray::try_new(members.clone(), values, Some(active))
                        .expect("a struct is built from columns of its fields"),
                )
            } else {
                admission::rows(admit, &DataType::Boolean, versions.len())?;
                Arc::new(BooleanArray::from_iter(
                    (0..versions.len())
                        .map(|row| if active.is_valid(row) { Some(true) } else { None }),
                ))
            };
            payloads.push(payload);
        }
        Ok(Arc::new(
            StructArray::try_new(variants.clone(), payloads, Some(present.clone()))
                .expect("a struct is built from columns of its fields"),
        ))
    }

    fn signed_accounts(
        &self,
        encoded: &[Option<&[u8]>],
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        let field = self.fields.get(5).expect("a selected account has its field");
        admission::rows(admit, field.data_type(), encoded.len())?;
        let mut accounts = FixedSizeBinaryBuilder::with_capacity(encoded.len(), ACCOUNT_BYTES);
        for bytes in encoded {
            match bytes.map(|bytes| self.signed_account(bytes, admit)).transpose()? {
                Some(Some(account)) => accounts
                    .append_value(account)
                    .expect("a signed account is as wide as its column"),
                Some(None) | None => accounts.append_null(),
            }
        }
        Ok(Arc::new(accounts.finish()))
    }
}

/// The roots in the order a body holds them: the address and signature, the extensions, and the
/// call, which runs to the body's end.
fn decode_order(roots: usize) -> impl Iterator<Item = usize> {
    [0, 1].into_iter().chain(COMPONENT_ROOTS..roots).chain([2])
}

/// The roots of an envelope: its three components, then each version's extensions.
fn roots(components: [u32; COMPONENT_ROOTS], versions: &Declared<'_>) -> Vec<(String, u32)> {
    // reason: `components` is an array of three roots, one for each of the three names.
    let mut roots: Vec<_> = ["address", "signature", "call"]
        .into_iter()
        .zip(components)
        .map(|(name, id)| (String::from(name), id))
        .collect();
    for (version, declared) in versions {
        for (name, id) in declared {
            roots.push((format!("{version}::{name}"), *id));
        }
    }
    roots
}

/// The general flag, address, signature and call, and each extension version with its members.
pub fn envelope(
    runtime: &Schema,
) -> Result<(bool, [u32; COMPONENT_ROOTS], Declared<'_>), ExtrinsicError> {
    let metadata = runtime.metadata();
    // The call is the runtime's call enum, which V14 declares as the extrinsic's `Call`
    // parameter and V15 and V16 as both `call_ty` and `call_enum_ty`.
    let [call, _] = runtime.outer();
    let Some(call) = call else { return Err(ExtrinsicError::MissingCall) };
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match &metadata.1 {
        RuntimeMetadata::V14(metadata) => {
            let extrinsic = &metadata.extrinsic;
            let signature = metadata
                .extrinsic_signature_info()
                .map_err(|source| ExtrinsicError::ReadSignature(Box::new(source.into_owned())))?;
            let extensions = extrinsic.signed_extensions.iter();
            let declared = extensions.map(|extension| (&extension.identifier, extension.ty.id));
            Ok((
                false,
                [signature.address_id, signature.signature_id, call],
                vec![(0, declared.collect::<Vec<_>>())],
            ))
        }
        RuntimeMetadata::V15(metadata) => {
            let extrinsic = &metadata.extrinsic;
            let extensions = extrinsic.signed_extensions.iter();
            let declared = extensions.map(|extension| (&extension.identifier, extension.ty.id));
            Ok((
                false,
                [extrinsic.address_ty.id, extrinsic.signature_ty.id, call],
                vec![(0, declared.collect::<Vec<_>>())],
            ))
        }
        RuntimeMetadata::V16(metadata) => {
            let extrinsic = &metadata.extrinsic;
            let mut versions = Vec::new();
            for (&version, indices) in &extrinsic.transaction_extensions_by_version {
                let mut declared = Vec::new();
                for index in indices {
                    let extension = usize::try_from(index.0)
                        .ok()
                        .and_then(|position| extrinsic.transaction_extensions.get(position))
                        .ok_or(index.0)
                        .map_err(|index| ExtrinsicError::UnknownExtension { version, index })?;
                    declared.push((&extension.identifier, extension.ty.id));
                }
                versions.push((version, declared));
            }
            Ok((true, [extrinsic.address_ty.id, extrinsic.signature_ty.id, call], versions))
        }
        // reason: the schema requires a portable registry, present in V14 to V16.
        _ => unreachable!("Schema metadata version"),
    }
}

fn extension_variants(
    types: &Schema,
    extensions: &BTreeMap<u8, Range<usize>>,
    members: &BTreeMap<u8, Vec<String>>,
) -> (Fields, Vec<Fields>) {
    let mut variants = Vec::new();
    let mut variant_fields = Vec::new();
    for (&version, range) in extensions {
        let mut fields = Vec::new();
        let names = members.get(&version).expect("every extension version has its members");
        // reason: the range holds one root for each name declared in this version.
        for (index, name) in range.clone().zip(names) {
            let column = types.columns().get(index).expect("every extension root is a column");
            let field = &column.1;

            fields.push(field.as_ref().clone().with_name(name).with_nullable(true));
        }
        let fields = Fields::from(fields);
        let data =
            if fields.is_empty() { DataType::Boolean } else { DataType::Struct(fields.clone()) };
        variant_fields.push(fields);
        let label = format!("{version}");
        let mut field = Field::new(label.clone(), data, true);
        let _ = field.metadata_mut().insert(String::from("scale_variant_index"), label);
        if range.is_empty() {
            let _ = field.metadata_mut().insert(String::from("scale_unit"), String::from("true"));
        }
        variants.push(field);
    }
    (Fields::from(variants), variant_fields)
}

fn envelope_extensions(variants: &Fields) -> Fields {
    if variants.is_empty() {
        Fields::empty()
    } else {
        Fields::from(vec![
            Field::new("tag", DataType::UInt8, true),
            Field::new("variants", DataType::Struct(variants.clone()), true),
        ])
    }
}

fn value_fields(
    components: &[&(u32, FieldRef); COMPONENT_ROOTS],
    signed_account: Option<Field>,
    extension_fields: &Fields,
) -> Fields {
    let [address_root, signature_root, call_root] = components;
    let extension_type = if extension_fields.is_empty() {
        DataType::Null
    } else {
        DataType::Struct(extension_fields.clone())
    };
    let mut fields = vec![
        Arc::new(Field::new("preamble", DataType::UInt8, true)),
        Arc::new(address_root.1.as_ref().clone().with_nullable(true)),
        Arc::new(signature_root.1.as_ref().clone().with_nullable(true)),
        Arc::new(call_root.1.as_ref().clone().with_nullable(true)),
        Arc::new(Field::new("extensions", extension_type, true)),
    ];
    if let Some(field) = signed_account {
        fields.push(Arc::new(field));
    }
    Fields::from(fields)
}

fn selected_column(
    value: &ArrayRef,
    field: &Field,
    admit: &mut Charge,
    depth: Depth,
) -> Result<ArrayRef, ExtrinsicError> {
    if value.data_type() == field.data_type() {
        return Ok(Arc::clone(value));
    }
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    admission::builder_header(admit)?;
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "selection follows the accepted Arrow field tree"
    )]
    match field.data_type() {
        DataType::Struct(fields) => {
            let source = value.as_struct();
            admission::vector::<ArrayRef>(admit, fields.len())?;
            let mut values = Vec::with_capacity(fields.len());
            for member in fields {
                // reason: select produced a subset of the original fields.
                let child = source
                    .column_by_name(member.name())
                    .expect("select kept a subset of the fields");
                values.push(selected_column(child, member, admit, below)?);
            }
            Ok(Arc::new(
                StructArray::try_new(fields.clone(), values, source.nulls().cloned())
                    .expect("a struct is built from columns of its fields"),
            ))
        }
        DataType::List(child) => {
            let source = value.as_list::<i32>();
            Ok(Arc::new(
                ListArray::try_new(
                    Arc::clone(child),
                    source.offsets().clone(),
                    selected_column(source.values(), child, admit, below)?,
                    source.nulls().cloned(),
                )
                .expect("a selected list keeps its offsets over its selected items"),
            ))
        }
        DataType::FixedSizeList(child, width) => {
            let source = value.as_fixed_size_list();
            Ok(Arc::new(
                arrow::array::FixedSizeListArray::try_new(
                    Arc::clone(child),
                    *width,
                    selected_column(source.values(), child, admit, below)?,
                    source.nulls().cloned(),
                )
                .expect("a selected fixed list keeps its width over its selected items"),
            ))
        }
        _ => unreachable!("selected component leaf has its original datatype"),
    }
}
