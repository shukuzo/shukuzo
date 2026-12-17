//! The Arrow table of a block's extrinsics and the selection of its columns.

use core::ops::ControlFlow;
use std::sync::Arc;

use arrow::array::{ArrayRef, NullArray, StringViewBuilder, StructArray, UInt8Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use frame_decode::extrinsics::ExtrinsicTypeInfo as _;
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::Decode as _;
use sp_runtime::generic::Preamble;

use crate::decode::program::declared::{Binding, Selection};
use crate::decode::program::{Decoder, Program, ScannedMember};
use crate::decode::{Column, DecodeError, admission};
use crate::extrinsic::{Envelope, ExtrinsicError};
use crate::memory::Charge;
use crate::schema::declaration::{Runtime, Tree};

/// The selected address and the versions under which its preamble is valid.
#[derive(Debug)]
pub struct Signer {
    address: Option<Program>,
    general: bool,
    versions: Vec<u8>,
}

impl Signer {
    /// Binds the unique SDK node of the address, if the declaration selects one.
    pub fn try_new(
        envelope: &Envelope<Tree>,
        selected: Option<&Binding<'_>>,
        charge: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        let mut versions = Vec::new();
        charge.reserve(&mut versions, envelope.versions.len())?;
        versions.extend(envelope.versions.iter().map(|(version, _)| *version));
        let address = selected.map(|source| Program::address(source, charge)).transpose()?;
        Ok(Self { address, general: envelope.general, versions })
    }

    /// Whether this address has a single account path.
    pub const fn unique(&self) -> bool {
        self.address.is_some()
    }

    /// Reads the signed address, leaving the rest of the envelope for the call reader.
    pub fn account<'input>(
        &self,
        payload: &mut Payload<'input>,
        admit: &mut Charge,
    ) -> Result<Option<&'input [u8]>, ExtrinsicError> {
        match payload.preamble {
            Preamble::Bare(_) => Ok(None),
            Preamble::General(version, ()) => {
                if !self.general || !self.versions.contains(&version) {
                    return Err(ExtrinsicError::UnknownVersion { version });
                }
                Ok(None)
            }
            Preamble::Signed(..) => {
                if !self.versions.contains(&0) {
                    return Err(ExtrinsicError::UnknownVersion { version: 0 });
                }
                let Some(program) = self.address.as_ref() else {
                    return Err(ExtrinsicError::UnsupportedSignedAddress);
                };
                let result =
                    program.scan_members(&mut payload.input, 1, admit, |_, value, found| {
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

    /// Retained bytes of this signer program.
    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.versions.capacity()
            + self.address.as_ref().map(Program::retained_bytes).unwrap_or(0)
    }
}

/// The decoded preamble and the remaining bytes after the body's length prefix.
#[derive(Debug)]
pub struct Payload<'input> {
    preamble: Preamble<(), (), ()>,
    input: &'input [u8],
}

impl<'input> Payload<'input> {
    /// Reads the preamble of a length-prefixed extrinsic.
    pub fn encoded(encoded: &'input [u8]) -> Result<Self, ExtrinsicError> {
        Self::read(crate::extrinsic::payload(encoded)?)
    }

    /// Starts at the first byte following the compact length.
    pub fn read(mut input: &'input [u8]) -> Result<Self, ExtrinsicError> {
        let preamble = Preamble::decode(&mut input)?;
        Ok(Self { preamble, input })
    }
}

/// The outer call type reports itself at the root and wherever the runtime nests it.
#[derive(Debug)]
pub struct CallWalk(Program);

impl CallWalk {
    /// Compiles the runtime's outer call declaration.
    pub fn try_new(
        source: &Binding<'_>,
        charge: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        let field = Arc::new(Field::new("call", DataType::Null, true));
        Program::reporting(
            source,
            &Selection::new(field),
            |site| Ok(if matches!(site.tree, Tree::OuterCall) { Some(0) } else { None }),
            charge,
        )
        .map(Self)
    }

    /// Reports the trailing byte count and each call in its original position.
    pub fn rows<T, F: FnMut(usize, &[ScannedMember]) -> T>(
        &self,
        bytes: &[u8],
        charge: &mut Charge,
        mut read: F,
    ) -> Result<T, DecodeError> {
        let mut input = bytes;
        let result = self.0.scan_members(&mut input, 1, charge, |_, value, members| {
            ControlFlow::Break(read(bytes.len() - value.len(), members))
        })?;
        let ControlFlow::Break(rows) = result else { unreachable!("one call was scanned") };
        Ok(rows)
    }
}

/// The envelope components between the signer and the outer call.
#[derive(Debug)]
pub struct Calls {
    address: Option<Program>,
    signature: Program,
    extensions: Vec<(u8, Program)>,
    general: bool,
    walk: CallWalk,
}

impl Calls {
    /// Compiles the components the signer does not consume.
    pub fn try_new(
        envelope: &crate::schema::declaration::Wire<Envelope<Tree>>,
        outer: [Option<&Arc<crate::schema::declaration::Wire<Tree>>>; 2],
        signer: Option<&Signer>,
        charge: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        let definitions = envelope.definitions.as_slice();
        let [address, signature, call] = &envelope.root.components;
        let address = if signer.is_some_and(Signer::unique) {
            None
        } else {
            Some(Program::skip_declared(&Binding { tree: address, definitions, outer }, charge)?)
        };
        let signature =
            Program::skip_declared(&Binding { tree: signature, definitions, outer }, charge)?;
        let mut extensions = Vec::with_capacity(envelope.root.versions.len());
        for (version, declared) in &envelope.root.versions {
            let tree = extension_record(declared);
            let program =
                Program::skip_declared(&Binding { tree: &tree, definitions, outer }, charge)?;
            extensions.push((*version, program));
        }
        let walk = CallWalk::try_new(&Binding { tree: call, definitions, outer }, charge)?;
        Ok(Self { address, signature, extensions, general: envelope.root.general, walk })
    }

    /// Visits the two index bytes of every call in the remaining envelope.
    pub fn visit<F: FnMut([u8; 2])>(
        &self,
        payload: Payload<'_>,
        charge: &mut Charge,
        mut emit: F,
    ) -> Result<(), ExtrinsicError> {
        let Payload { preamble, mut input } = payload;
        let version = match preamble {
            Preamble::Bare(_) => None,
            Preamble::General(version, ()) => {
                if !self.general {
                    return Err(ExtrinsicError::UnknownVersion { version });
                }
                Some(version)
            }
            Preamble::Signed(..) => {
                if let Some(address) = &self.address {
                    address.pass(&mut input, charge)?;
                }
                self.signature.pass(&mut input, charge)?;
                Some(0)
            }
        };
        if let Some(version) = version {
            let (_, program) = self
                .extensions
                .iter()
                .find(|(tag, _)| *tag == version)
                .ok_or(ExtrinsicError::UnknownVersion { version })?;
            program.pass(&mut input, charge)?;
        }
        self.walk.rows(input, charge, |trailing, members| {
            if trailing != 0 {
                return Err(ExtrinsicError::InvalidComponent(DecodeError::UnexpectedTrailingBytes));
            }
            for member in members {
                let bytes =
                    input.get(member.range().clone()).expect("a report is part of its call");
                let Some(tags) = bytes.first_chunk() else {
                    return Err(ExtrinsicError::MissingCall);
                };
                emit(*tags);
            }
            Ok(())
        })?
    }
}

fn extension_record(declared: &[(String, Tree)]) -> Tree {
    Tree::Record(declared.iter().map(|(name, ty)| (Some(name.clone()), ty.clone())).collect())
}

/// A compiled decoder of extrinsic bodies from a captured `Envelope` declaration directly into
/// the aligned target `Struct` fields.
#[derive(Debug)]
pub struct DeclaredBody {
    general: bool,
    field: FieldRef,
    selected: Fields,
    address: Option<RootProgram>,
    signature: Option<RootProgram>,
    extensions: Vec<(u8, Option<RootProgram>)>,
    call: Option<Program>,
}

#[derive(Debug)]
struct RootProgram {
    program: Program,
    emit: bool,
}

impl RootProgram {
    fn compile(
        source: &Binding<'_>,
        target: &FieldRef,
        ss58: Option<crate::ss58::Format>,
        admit: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        let selection = Selection::new(Arc::clone(target)).with_ss58(ss58);
        Ok(Self { program: Program::declared(source, &selection, admit)?, emit: true })
    }

    fn skip(
        source: &Binding<'_>,
        admit: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        Ok(Self { program: Program::skip_declared(source, admit)?, emit: false })
    }
}

impl DeclaredBody {
    /// Compiles only the programs required to produce `selected`, stopping each row after the
    /// last active selected wire root.
    pub fn compile(
        envelope: &crate::schema::declaration::Wire<Envelope<Tree>>,
        outer: [Option<&Arc<crate::schema::declaration::Wire<Tree>>>; 2],
        selected: Fields,
        ss58: Option<crate::ss58::Format>,
        admit: &mut Charge,
    ) -> Result<Self, crate::schema::alignment::AlignmentError> {
        let definitions = envelope.definitions.as_slice();
        if selected_field(&selected, "call")
            .is_some_and(|field| !matches!(field.data_type(), DataType::Struct(_)))
        {
            return Err(crate::schema::alignment::AlignmentError::Incompatible);
        }
        let (call_target, targets, need_extensions) = Self::root_needs(&envelope.root, &selected);
        let call = match call_target {
            Some(field) => Some(Program::declared(
                &Binding { tree: &envelope.root.components[2], definitions, outer },
                &Selection::new(Arc::clone(field)).with_ss58(ss58),
                admit,
            )?),
            None => None,
        };
        let mut extensions = Vec::with_capacity(envelope.root.versions.len());
        // reason: targets has one entry per envelope version.
        for ((version, declared), target) in envelope.root.versions.iter().zip(targets) {
            let record = extension_record(declared);
            let source = Binding { tree: &record, definitions, outer };
            let root = match target {
                Some(field) => Some(RootProgram::compile(&source, field, ss58, admit)?),
                None if call.is_some() => Some(RootProgram::skip(&source, admit)?),
                None => None,
            };
            extensions.push((*version, root));
        }
        let signature_source = Binding { tree: &envelope.root.components[1], definitions, outer };
        let signature = match selected_field(&selected, "signature") {
            Some(field) => Some(RootProgram::compile(&signature_source, field, ss58, admit)?),
            None if need_extensions => Some(RootProgram::skip(&signature_source, admit)?),
            None => None,
        };
        let address_source = Binding { tree: &envelope.root.components[0], definitions, outer };
        let address = match selected_field(&selected, "address") {
            Some(field) => Some(RootProgram::compile(&address_source, field, ss58, admit)?),
            None if signature.is_some() => Some(RootProgram::skip(&address_source, admit)?),
            None => None,
        };
        let field = Arc::new(Field::new("value", DataType::Struct(selected.clone()), true));
        let general = envelope.root.general;
        Ok(Self { general, field, selected, address, signature, extensions, call })
    }

    /// Appends the wire roots of `envelope` that compiling `selected` reads.
    pub fn needed<'tree>(
        envelope: &'tree Envelope<Tree>,
        selected: &Fields,
        trees: &mut Vec<&'tree Tree>,
    ) {
        let (call, targets, need_extensions) = Self::root_needs(envelope, selected);
        if call.is_some() {
            trees.push(&envelope.components[2]);
        }
        // reason: targets has one entry per envelope version.
        for ((_, declared), target) in envelope.versions.iter().zip(targets) {
            if call.is_some() || target.is_some() {
                trees.extend(declared.iter().map(|(_, ty)| ty));
            }
        }
        let need_signature = selected_field(selected, "signature").is_some() || need_extensions;
        if need_signature {
            trees.push(&envelope.components[1]);
        }
        if selected_field(selected, "address").is_some() || need_signature {
            trees.push(&envelope.components[0]);
        }
    }

    /// The decoded `value` struct field.
    pub fn field(&self) -> &FieldRef {
        &self.field
    }

    /// Decodes `encoded` directly into the aligned target `Struct` array.
    pub fn decode(
        &self,
        encoded: &[Option<&[u8]>],
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        self.decode_with(encoded, None, admit)
    }

    /// Like [`Self::decode`], supplying a block-bound resolver for any selected `ModuleError`.
    pub fn decode_with(
        &self,
        encoded: &[Option<&[u8]>],
        mut errors: Option<(&[u32], &mut dyn crate::decode::program::ErrorResolver)>,
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        admission::vector::<(Option<u8>, Option<u8>, bool)>(admit, encoded.len())?;
        admission::vector::<ArrayRef>(admit, self.selected.len() + 8)?;
        admission::builder_header(admit)?;
        admission::rows(admit, self.field.data_type(), encoded.len())?;

        let mut decoders = self.open_decoders(encoded.len(), admit)?;
        let mut headers = Vec::with_capacity(encoded.len());
        let mut versions = Vec::with_capacity(encoded.len());

        for (row_index, entry) in encoded.iter().enumerate() {
            let Some(extrinsic) = entry else {
                decoders.append_null(admit)?;
                headers.push(None);
                versions.push(None);
                continue;
            };
            let resolver = match &mut errors {
                Some((blocks, resolver)) => {
                    let block = *blocks
                        .get(row_index)
                        .expect("each decoded extrinsic row has a block number");
                    Some((block, &mut **resolver))
                }
                None => None,
            };
            let (first, version) = self.decode_row(extrinsic, &mut decoders, resolver, admit)?;
            headers.push(Some(first));
            versions.push(version);
        }

        self.finish_batch(decoders, &headers, &versions, encoded.len(), admit)
    }

    fn root_needs<'selected>(
        envelope: &Envelope<Tree>,
        selected: &'selected Fields,
    ) -> (Option<&'selected FieldRef>, Vec<Option<&'selected FieldRef>>, bool) {
        let call = selected_field(selected, "call").filter(
            |field| matches!(field.data_type(), DataType::Struct(members) if !members.is_empty()),
        );
        let extensions = if let Some(field) = selected_field(selected, "extensions")
            && let DataType::Struct(fields) = field.data_type()
        {
            Some(fields)
        } else {
            None
        };
        let mut targets = Vec::with_capacity(envelope.versions.len());
        let mut need_extensions = call.is_some();
        for (version, _) in &envelope.versions {
            let target = extensions
                .and_then(|fields| fields.find(&format!("{version}")).map(|(_, member)| member));
            need_extensions |= target.is_some();
            targets.push(target);
        }
        (call, targets, need_extensions)
    }

    fn open_decoders<'input>(
        &self,
        rows: usize,
        admit: &mut Charge,
    ) -> Result<BodyDecoders<'_, 'input>, ExtrinsicError> {
        let address = self
            .address
            .as_ref()
            .filter(|root| root.emit)
            .map(|root| root.program.decoder(rows, admit))
            .transpose()?;
        let signature = self
            .signature
            .as_ref()
            .filter(|root| root.emit)
            .map(|root| root.program.decoder(rows, admit))
            .transpose()?;
        let mut extensions = Vec::with_capacity(self.extensions.len());
        for (version, root) in &self.extensions {
            let dec = root
                .as_ref()
                .filter(|root| root.emit)
                .map(|root| root.program.decoder(rows, admit))
                .transpose()?;
            extensions.push((*version, dec));
        }
        let call = self.call.as_ref().map(|program| program.decoder(rows, admit)).transpose()?;
        Ok(BodyDecoders { address, signature, extensions, call })
    }

    fn decode_row<'input>(
        &self,
        extrinsic: &'input [u8],
        decoders: &mut BodyDecoders<'_, 'input>,
        mut resolver: Option<(u32, &mut dyn crate::decode::program::ErrorResolver)>,
        admit: &mut Charge,
    ) -> Result<(u8, Option<u8>), ExtrinsicError> {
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
        let extension_position = version
            .map(|version| {
                self.extensions
                    .iter()
                    .position(|(declared, _)| *declared == version)
                    .ok_or(ExtrinsicError::UnknownVersion { version })
            })
            .transpose()?;

        let want_extension = extension_position.is_some_and(|position| {
            decoders.extensions.get(position).is_some_and(|(_, decoder)| decoder.is_some())
        });
        let want_call = decoders.call.is_some();
        let after_address = if decoders.signature.is_some() || want_extension || want_call {
            AdvanceMode::Pass
        } else {
            AdvanceMode::Stop
        };
        let after_signature =
            if want_extension || want_call { AdvanceMode::Pass } else { AdvanceMode::Stop };
        let after_extension = if want_call { AdvanceMode::Pass } else { AdvanceMode::Stop };

        if signed {
            advance_root(
                &mut decoders.address,
                self.address.as_ref(),
                after_address,
                &mut input,
                resolver.as_mut().map(|(block, target)| (*block, &mut **target)),
                admit,
            )?;
            advance_root(
                &mut decoders.signature,
                self.signature.as_ref(),
                after_signature,
                &mut input,
                resolver.as_mut().map(|(block, target)| (*block, &mut **target)),
                admit,
            )?;
        } else {
            decoders.append_unsigned_nulls(admit)?;
        }

        self.decode_extensions(
            extension_position,
            after_extension,
            &mut decoders.extensions,
            &mut input,
            resolver,
            admit,
        )?;

        if let Some(decoder) = decoders.call.take() {
            decoders.call = Some(decoder.append_outer(input, admit)?);
        }

        let first = header.first().expect("the preamble byte was decoded");
        Ok((*first, version))
    }

    fn decode_extensions<'input>(
        &self,
        extension_position: Option<usize>,
        after_extension: AdvanceMode,
        decoders: &mut [(u8, Option<Decoder<'_, 'input>>)],
        input: &mut &'input [u8],
        mut resolver: Option<(u32, &mut dyn crate::decode::program::ErrorResolver)>,
        admit: &mut Charge,
    ) -> Result<(), ExtrinsicError> {
        // reason: `decoders` is created one-to-one with `self.extensions`.
        for (position, ((_, decoder), (_, root))) in
            decoders.iter_mut().zip(&self.extensions).enumerate()
        {
            if extension_position == Some(position) {
                advance_root(
                    decoder,
                    root.as_ref(),
                    after_extension,
                    input,
                    resolver.as_mut().map(|(block, target)| (*block, &mut **target)),
                    admit,
                )?;
            } else if let Some(inactive) = decoder {
                inactive.append_null(admit)?;
            }
        }
        Ok(())
    }

    fn finish_batch(
        &self,
        decoders: BodyDecoders<'_, '_>,
        headers: &[Option<u8>],
        versions: &[Option<u8>],
        rows: usize,
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        let address_col = decoders.address.map(|dec| dec.finish(admit)).transpose()?;
        let signature_col = decoders.signature.map(|dec| dec.finish(admit)).transpose()?;
        let mut ext_cols: Vec<(u8, Option<Column<'_>>)> =
            Vec::with_capacity(decoders.extensions.len());
        for (version, dec) in decoders.extensions {
            ext_cols.push((version, dec.map(|dec| dec.finish(admit)).transpose()?));
        }
        let call_col = decoders.call.map(|dec| dec.finish(admit)).transpose()?;

        let present = NullBuffer::from(headers.iter().map(Option::is_some).collect::<Vec<_>>());
        let mut values: Vec<ArrayRef> = Vec::with_capacity(self.selected.len());
        for member in &self.selected {
            if member.data_type() == &DataType::Null {
                values.push(Arc::new(NullArray::new(rows)));
                continue;
            }
            match member.name().as_str() {
                "preamble" => {
                    admission::builder(admit, &DataType::UInt8, crate::decode::ARROW)?;
                    admission::rows(admit, &DataType::UInt8, rows)?;
                    values.push(Arc::new(UInt8Array::from_iter(headers.iter().copied())));
                }
                "address" => {
                    values.push(Arc::clone(
                        address_col.as_ref().expect("the address column was selected").value(),
                    ));
                }
                "signature" => {
                    values.push(Arc::clone(
                        signature_col.as_ref().expect("the signature column was selected").value(),
                    ));
                }
                "call" => {
                    values.push(Arc::clone(
                        call_col.as_ref().expect("selected wire call column").value(),
                    ));
                }
                "extensions" => {
                    values.push(Self::assemble_extensions(member, versions, &ext_cols, admit)?);
                }
                _ => unreachable!("declared extrinsic component"),
            }
        }
        Ok(Arc::new(
            StructArray::try_new_with_length(self.selected.clone(), values, Some(present), rows)
                .expect("a struct is built from columns of its fields"),
        ))
    }

    fn assemble_extensions(
        member: &Field,
        versions: &[Option<u8>],
        decoded: &[(u8, Option<Column<'_>>)],
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        let DataType::Struct(fields) = member.data_type() else {
            return Ok(Arc::new(NullArray::new(versions.len())));
        };
        admission::builder_header(admit)?;
        admission::vector::<ArrayRef>(admit, fields.len())?;
        let present = NullBuffer::from(versions.iter().map(Option::is_some).collect::<Vec<_>>());
        let mut parts: Vec<ArrayRef> = Vec::with_capacity(fields.len());
        for field in fields {
            if field.name() == "tag" {
                admission::builder(admit, &DataType::Utf8View, crate::decode::ARROW)?;
                admission::rows(admit, &DataType::Utf8View, versions.len())?;
                let mut builder = StringViewBuilder::with_capacity(versions.len());
                for version in versions {
                    match version {
                        Some(version) => builder.append_value(format!("{version}")),
                        None => builder.append_null(),
                    }
                }
                parts.push(Arc::new(builder.finish()));
            } else {
                let version = field.name().parse::<u8>().ok();
                let found = version.and_then(|version| {
                    decoded
                        .iter()
                        .find(|(declared, _)| *declared == version)
                        .and_then(|(_, col)| col.as_ref())
                });
                match found {
                    Some(col) => parts.push(Arc::clone(col.value())),
                    None => {
                        parts.push(crate::decode::null_column(
                            field.data_type(),
                            versions.len(),
                            admit,
                        )?);
                    }
                }
            }
        }
        Ok(Arc::new(
            StructArray::try_new_with_length(fields.clone(), parts, Some(present), versions.len())
                .expect("a struct is built from columns of its fields"),
        ))
    }
}

fn selected_field<'fields>(fields: &'fields Fields, name: &str) -> Option<&'fields FieldRef> {
    fields.iter().find(|field| field.name() == name && field.data_type() != &DataType::Null)
}

/// The general flag, address, signature and call, and each extension version with its members.
pub fn envelope(runtime: &Runtime<'_>) -> Result<Envelope<u32>, ExtrinsicError> {
    let metadata = runtime.metadata();
    // The call is the runtime's call enum, which V14 declares as the extrinsic's `Call`
    // parameter and V15 and V16 as both `call_ty` and `call_enum_ty`.
    let [call, _] = runtime.outer();
    let Some(call) = call else { return Err(ExtrinsicError::MissingCall) };
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match metadata {
        RuntimeMetadata::V14(metadata) => {
            let extrinsic = &metadata.extrinsic;
            let signature = metadata
                .extrinsic_signature_info()
                .map_err(|source| ExtrinsicError::ReadSignature(Box::new(source.into_owned())))?;
            let extensions = extrinsic.signed_extensions.iter();
            let declared =
                extensions.map(|extension| (extension.identifier.clone(), extension.ty.id));
            Ok(Envelope {
                general: false,
                components: [signature.address_id, signature.signature_id, call],
                versions: vec![(0, declared.collect::<Vec<_>>())],
            })
        }
        RuntimeMetadata::V15(metadata) => {
            let extrinsic = &metadata.extrinsic;
            let extensions = extrinsic.signed_extensions.iter();
            let declared =
                extensions.map(|extension| (extension.identifier.clone(), extension.ty.id));
            Ok(Envelope {
                general: false,
                components: [extrinsic.address_ty.id, extrinsic.signature_ty.id, call],
                versions: vec![(0, declared.collect::<Vec<_>>())],
            })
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
                    declared.push((extension.identifier.clone(), extension.ty.id));
                }
                versions.push((version, declared));
            }
            Ok(Envelope {
                general: true,
                components: [extrinsic.address_ty.id, extrinsic.signature_ty.id, call],
                versions,
            })
        }
        // reason: the schema requires a portable registry, present in V14 to V16.
        _ => unreachable!("Schema metadata version"),
    }
}

struct BodyDecoders<'program, 'input> {
    address: Option<Decoder<'program, 'input>>,
    signature: Option<Decoder<'program, 'input>>,
    extensions: Vec<(u8, Option<Decoder<'program, 'input>>)>,
    call: Option<Decoder<'program, 'input>>,
}

impl BodyDecoders<'_, '_> {
    fn append_null(&mut self, admit: &mut Charge) -> Result<(), ExtrinsicError> {
        if let Some(dec) = &mut self.address {
            dec.append_null(admit)?;
        }
        if let Some(dec) = &mut self.signature {
            dec.append_null(admit)?;
        }
        for (_, dec) in &mut self.extensions {
            if let Some(dec) = dec {
                dec.append_null(admit)?;
            }
        }
        if let Some(dec) = &mut self.call {
            dec.append_null(admit)?;
        }
        Ok(())
    }

    fn append_unsigned_nulls(&mut self, admit: &mut Charge) -> Result<(), ExtrinsicError> {
        if let Some(decoder) = &mut self.address {
            decoder.append_null(admit)?;
        }
        if let Some(decoder) = &mut self.signature {
            decoder.append_null(admit)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AdvanceMode {
    Stop,
    Pass,
}

fn advance_root<'input>(
    decoder: &mut Option<Decoder<'_, 'input>>,
    root: Option<&RootProgram>,
    mode: AdvanceMode,
    input: &mut &'input [u8],
    resolver: Option<(u32, &mut dyn crate::decode::program::ErrorResolver)>,
    admit: &mut Charge,
) -> Result<(), ExtrinsicError> {
    if let Some(dec) = decoder.take() {
        let (next, rest) = dec.append_with(input, resolver, admit)?;
        *input = rest;
        *decoder = Some(next);
    } else if mode == AdvanceMode::Pass
        && let Some(root) = root
    {
        root.program.pass(input, admit)?;
    }
    Ok(())
}
