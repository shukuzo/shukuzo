//! Compiling and round-tripping declared extrinsic bodies in tests.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray as _, UInt8Array};
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::extrinsic::table::{self, DeclaredBody, Signer};
use shukuzo_core::extrinsic::{Envelope, ExtrinsicError};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use shukuzo_core::schema::declaration::{Address, Compiler, Runtime, Tree, Wire};
use shukuzo_core::ss58;
use sp_runtime::generic::Preamble;

/// Compiled declared extrinsic decoder, signer extractor, and encoder declarations for one runtime.
pub struct Body {
    pub wire: Wire<Envelope<Tree>>,
    pub outer: [Option<Arc<Wire<Tree>>>; 2],
    pub address_info: Address,
    pub body: DeclaredBody,
    pub signer: Signer,
    pub selected: Fields,
    address_decl: Declaration,
    signature_decl: Declaration,
    call_decl: Declaration,
    extension_decls: BTreeMap<u8, Declaration>,
}

impl Body {
    pub fn try_new(metadata: &RuntimeMetadata) -> Result<Option<Self>, ExtrinsicError> {
        if shukuzo_core::schema::registry(metadata).is_none() {
            return Ok(None);
        }
        let runtime = Runtime::read(metadata)?;
        let raw = table::envelope(&runtime)?;
        let mut compiler = Compiler::new(&runtime);
        let (address_tree, address_info) = compiler.address(raw.components[0])?;
        let sig_tree = compiler.tree(raw.components[1])?;
        let call_tree = compiler.tree(raw.components[2])?;
        let mut versions = Vec::with_capacity(raw.versions.len());
        for (version, members) in &raw.versions {
            let mut trees = Vec::with_capacity(members.len());
            for (name, id) in members {
                trees.push((name.clone(), compiler.tree(*id)?));
            }
            versions.push((*version, trees));
        }
        let wire = compiler.finish(Envelope {
            general: raw.general,
            components: [address_tree, sig_tree, call_tree],
            versions,
        })?;
        let outer = [
            runtime.outer()[0].map(|id| runtime.outer_tree(id).map(Arc::new)).transpose()?,
            runtime.outer()[1].map(|id| runtime.outer_tree(id).map(Arc::new)).transpose()?,
        ];
        let outer_refs = [outer[0].as_ref(), outer[1].as_ref()];
        let mut charge = Charge::default();
        let bind = |tree| Binding { tree, definitions: &wire.definitions, outer: outer_refs };
        let address_decl =
            Declaration::bound("address", &bind(&wire.root.components[0]), &mut charge)
                .expect("valid address");
        let signature_decl =
            Declaration::bound("signature", &bind(&wire.root.components[1]), &mut charge)
                .expect("valid signature");
        let call_decl = Declaration::bound("call", &bind(&wire.root.components[2]), &mut charge)
            .expect("valid call");
        let address_field = Domain::new_charged(core::slice::from_ref(&address_decl), &mut charge)
            .unwrap()
            .field()
            .as_ref()
            .clone()
            .with_nullable(true);
        let signature_field =
            Domain::new_charged(core::slice::from_ref(&signature_decl), &mut charge)
                .unwrap()
                .field()
                .as_ref()
                .clone()
                .with_nullable(true);
        let call_field = Domain::new_charged(core::slice::from_ref(&call_decl), &mut charge)
            .unwrap()
            .field()
            .as_ref()
            .clone();
        let mut extension_decls = BTreeMap::new();
        let extensions_field = if wire.root.versions.is_empty() {
            Field::new("extensions", DataType::Null, true)
        } else {
            let mut fields = vec![Field::new("tag", DataType::Utf8View, false)];
            for (version, declared) in &wire.root.versions {
                let record = Tree::Record(
                    declared.iter().map(|(name, ty)| (Some(name.clone()), ty.clone())).collect(),
                );
                let decl = Declaration::bound(
                    &version.to_string(),
                    &Binding { tree: &record, definitions: &wire.definitions, outer: outer_refs },
                    &mut charge,
                )
                .expect("valid extension version");
                let field = Domain::new_charged(core::slice::from_ref(&decl), &mut charge)
                    .unwrap()
                    .field()
                    .as_ref()
                    .clone()
                    .with_nullable(true);
                fields.push(field);
                let _ = extension_decls.insert(*version, decl);
            }
            Field::new("extensions", DataType::Struct(Fields::from(fields)), true)
        };
        let selected = Fields::from(vec![
            Field::new("preamble", DataType::UInt8, false),
            address_field,
            signature_field,
            call_field,
            extensions_field,
        ]);
        let ss58 = ss58::Format::bind(42);
        let body =
            DeclaredBody::compile(&wire, outer_refs, selected.clone(), ss58, &mut charge).unwrap();
        let address_binding = bind(&wire.root.components[0]);
        let signer = Signer::try_new(
            &wire.root,
            address_info.signer().map(|_| &address_binding),
            &mut charge,
        )
        .unwrap();
        Ok(Some(Self {
            wire,
            outer,
            address_info,
            body,
            signer,
            selected,
            address_decl,
            signature_decl,
            call_decl,
            extension_decls,
        }))
    }

    pub fn field(&self) -> &FieldRef {
        self.body.field()
    }

    pub fn has_signer(&self) -> bool {
        self.signer.unique()
    }

    pub fn compile_selected(&self, selected: Fields) -> DeclaredBody {
        let outer_refs = [self.outer[0].as_ref(), self.outer[1].as_ref()];
        DeclaredBody::compile(
            &self.wire,
            outer_refs,
            selected,
            ss58::Format::bind(42),
            &mut Charge::default(),
        )
        .unwrap()
    }

    pub fn decode(
        &self,
        encoded: &[Option<&[u8]>],
        admit: &mut Charge,
    ) -> Result<ArrayRef, ExtrinsicError> {
        self.body.decode(encoded, admit)
    }

    pub fn signed_account<'a>(
        &self,
        encoded: &'a [u8],
        admit: &mut Charge,
    ) -> Result<Option<&'a [u8]>, ExtrinsicError> {
        self.signer.account(&mut table::Payload::encoded(encoded)?, admit)
    }

    /// Re-encodes one decoded row back to canonical length-prefixed SCALE bytes.
    pub fn encode(&self, value: &dyn Array, row: usize) -> Result<Vec<u8>, AlignmentError> {
        let value = value.as_struct();
        let preamble_col = value
            .column_by_name("preamble")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        let mut header = vec![preamble_col.value(row)];
        let ext_col = value.column_by_name("extensions").unwrap();
        let version = if ext_col.data_type() != &DataType::Null && ext_col.is_valid(row) {
            let ext = ext_col.as_struct();
            let tag = ext.column_by_name("tag").unwrap().as_string_view();
            if tag.is_valid(row) {
                let parsed: u8 = tag.value(row).parse().unwrap();
                header.push(parsed);
                Some(parsed)
            } else {
                None
            }
        } else {
            None
        };
        let preamble = Preamble::<(), (), ()>::decode(&mut header.as_slice()).unwrap();
        let signed = matches!(preamble, Preamble::Signed(..));
        let ss58 = ss58::Format::bind(42);
        let mut charge = Charge::default();
        let mut payload = preamble.encode();
        if signed {
            let addr = value.column_by_name("address").unwrap();
            let sig = value.column_by_name("signature").unwrap();
            payload.extend(
                self.address_decl
                    .native()
                    .native_literal(addr.as_ref(), row, ss58, &mut charge)?
                    .expect("signed address encodes"),
            );
            payload.extend(
                self.signature_decl
                    .native()
                    .native_literal(sig.as_ref(), row, ss58, &mut charge)?
                    .expect("signed signature encodes"),
            );
        }
        if let Some(version) = version {
            let ext = ext_col.as_struct();
            let member = ext.column_by_name(&version.to_string()).unwrap();
            let decl = &self.extension_decls[&version];
            payload.extend(
                decl.native()
                    .native_literal(member.as_ref(), row, ss58, &mut charge)?
                    .expect("extension encodes"),
            );
        }
        let call = value.column_by_name("call").unwrap();
        payload.extend(
            self.call_decl
                .native()
                .native_literal(call.as_ref(), row, ss58, &mut charge)?
                .expect("call encodes"),
        );
        let mut bytes = Compact(u32::try_from(payload.len()).unwrap()).encode();
        bytes.extend(payload);
        Ok(bytes)
    }
}
