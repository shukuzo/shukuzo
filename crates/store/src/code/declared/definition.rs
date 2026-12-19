//! The payload of a name row. Its key supplies the kind and the declared names.

use core::slice;

use frame_decode::storage;
use frame_metadata::v14::{StorageEntryModifier, StorageHasher};
use parity_scale_codec::{Decode, Encode};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::extrinsic::Envelope;
use shukuzo_core::memory::Charge;
use shukuzo_core::scale;
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::declaration::{Fields, Tree, Wire};
use shukuzo_kernel::limits::Depth;

use crate::code::declared::{Kind, StorageName};
use crate::{StoreError, code};

/// A storage declaration in hashing order.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Storage {
    /// One hasher for each key, empty for plain entries.
    pub hashers: Vec<StorageHasher>,
    /// How an absent key is read.
    pub modifier: StorageEntryModifier,
    /// The exact default bytes in the runtime.
    pub default: Vec<u8>,
    /// The individual key components.
    pub keys: Vec<Tree>,
    /// The value at a present key.
    pub value: Tree,
    /// Documentation in declaration order.
    pub docs: Vec<String>,
}

impl Storage {
    /// The value of a missing key, when the runtime supplies one.
    pub fn default_value(&self) -> Option<&[u8]> {
        match self.modifier {
            StorageEntryModifier::Optional => None,
            StorageEntryModifier::Default => Some(&self.default),
        }
    }

    /// The key codec's hashers in the declaration's order.
    pub fn hashers(&self) -> Hashers<'_> {
        Hashers { hashers: self.hashers.iter() }
    }
}

/// The key codec's hashers returned by [`Storage::hashers`].
#[derive(Debug)]
pub struct Hashers<'storage> {
    /// The remaining metadata hashers in key order.
    hashers: slice::Iter<'storage, StorageHasher>,
}

impl Iterator for Hashers<'_> {
    type Item = storage::StorageHasher;

    fn next(&mut self) -> Option<Self::Item> {
        Some(match self.hashers.next()? {
            StorageHasher::Identity => storage::StorageHasher::Identity,
            StorageHasher::Twox64Concat => storage::StorageHasher::Twox64Concat,
            StorageHasher::Blake2_128Concat => storage::StorageHasher::Blake2_128Concat,
            StorageHasher::Blake2_128 => storage::StorageHasher::Blake2_128,
            StorageHasher::Blake2_256 => storage::StorageHasher::Blake2_256,
            StorageHasher::Twox128 => storage::StorageHasher::Twox128,
            StorageHasher::Twox256 => storage::StorageHasher::Twox256,
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.hashers.size_hint()
    }
}

impl ExactSizeIterator for Hashers<'_> {}

/// A pallet call, event or error. The names come from the row key.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Arm {
    /// Pallet and arm indices at this declaration.
    pub indices: [u8; 2],
    /// The payload after the indices.
    pub fields: Fields,
    /// Documentation in declaration order.
    pub docs: Vec<String>,
}

/// A pallet constant.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Constant {
    /// The type of the constant.
    pub ty: Tree,
    /// Its encoded value.
    pub value: Vec<u8>,
    /// Documentation in declaration order.
    pub docs: Vec<String>,
}

/// A runtime API method or pallet view.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Method {
    /// Named arguments in wire order.
    pub inputs: Vec<(String, Tree)>,
    /// The return type.
    pub output: Tree,
    /// Documentation in declaration order.
    pub docs: Vec<String>,
}

/// A reversible key path, in the selected runtime.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Domain {
    /// The owner of each distinct key prefix and the reversible key positions at this path.
    pub sources: Vec<(StorageName, Vec<u32>)>,
    /// All declarations at this path, including those outside the key sources.
    pub candidates: Vec<Wire<Tree>>,
}

/// The width of a view function identifier in runtime metadata.
const VIEW_ID_BYTES: usize = 32;

/// A successful declaration in the captured name history.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum Definition {
    /// A storage entry, including its physical prefix.
    Storage {
        /// The pallet and entry key prefix.
        prefix: [u8; code::HASH_BYTES],
        /// Its declaration.
        entry: Wire<Storage>,
    },
    /// A pallet call.
    Call(Wire<Arm>),
    /// A pallet event.
    Event(Wire<Arm>),
    /// The extrinsic components.
    Extension(Wire<Envelope<Tree>>),
    /// A module error.
    Error(Wire<Arm>),
    /// A pallet constant.
    Constant(Wire<Constant>),
    /// A runtime API method.
    Api(Wire<Method>),
    /// A view and its entry point identifier.
    View(Wire<(Method, [u8; VIEW_ID_BYTES])>),
    /// The selected runtime's designated outer walk, including non-wrapping variants.
    Outer(Stored),
    /// The declared sources and members of an index.
    Index(Domain),
    /// The unique event record source and signer path, without registry positions.
    Sources {
        /// The event record entry.
        event: Option<StorageName>,
        /// The path of the signer's account within the address.
        signer: Option<String>,
    },
}

impl Definition {
    pub(crate) fn read(
        kind: Kind,
        prefix: Option<&[u8; code::HASH_BYTES]>,
        bytes: &[u8],
        charge: &mut Charge,
    ) -> Result<Self, StoreError> {
        if let Some(&prefix) = prefix {
            let entry = decode::<Wire<Storage>>(bytes, charge)?;
            if kind != Kind::Storage || entry.root.hashers.len() != entry.root.keys.len() {
                return Err(StoreError::RecordMismatch);
            }
            return Ok(Self::Storage { prefix, entry });
        }
        Ok(match kind {
            Kind::Storage => return Err(StoreError::RecordMismatch),
            Kind::Call => Self::Call(decode(bytes, charge)?),
            Kind::Event => Self::Event(decode(bytes, charge)?),
            Kind::Error => Self::Error(decode(bytes, charge)?),
            Kind::Constant => Self::Constant(decode(bytes, charge)?),
            Kind::Api => Self::Api(decode(bytes, charge)?),
            Kind::View => Self::View(decode(bytes, charge)?),
            Kind::OuterCall | Kind::OuterEvent => Self::Outer(Stored::read(bytes, charge)?),
            Kind::Index => Self::Index(decode(bytes, charge)?),
            Kind::Sources => {
                let (event, signer) = decode(bytes, charge)?;
                Self::Sources { event, signer }
            }
            Kind::Extension => {
                let wire = decode::<Wire<Envelope<Tree>>>(bytes, charge)?;
                if !wire
                    .root
                    .versions
                    .windows(2)
                    .all(|pair| matches!(pair, [(earlier, _), (later, _)] if earlier < later))
                {
                    return Err(StoreError::RecordMismatch);
                }
                Self::Extension(wire)
            }
        })
    }

    pub(crate) fn references(&self) -> References {
        let mut references = References::default();
        match self {
            Self::Storage { entry, prefix: _ } => {
                references.extend(&entry.root.keys);
                references.add(&entry.root.value);
                references.extend(&entry.definitions);
            }
            Self::Call(wire) | Self::Event(wire) | Self::Error(wire) => {
                references.extend(wire.root.fields.iter().map(|(_, field)| field));
                references.extend(&wire.definitions);
            }
            Self::Constant(wire) => {
                references.add(&wire.root.ty);
                references.extend(&wire.definitions);
            }
            Self::Api(wire) => references.method(&wire.root, &wire.definitions),
            Self::View(wire) => references.method(&wire.root.0, &wire.definitions),
            Self::Outer(stored) => match stored.peer() {
                Some(OuterEnum::Call) => references.calls = true,
                Some(OuterEnum::Event) => references.events = true,
                None => {}
            },
            Self::Sources { event: _, signer: _ } => {}
            Self::Index(domain) => {
                for candidate in &domain.candidates {
                    references.wire(candidate);
                }
            }
            Self::Extension(wire) => {
                references.extend(&wire.root.components);
                for (_, members) in &wire.root.versions {
                    references.extend(members.iter().map(|(_, field)| field));
                }
                references.extend(&wire.definitions);
            }
        }
        references
    }
}

/// Maximum SCALE nesting of a stored declaration: named enums nest a box, arms and fields, inside
/// the domain and definition directory.
const DEPTH: u16 = 3 * scale::MAX_DEPTH + 2;

/// The levels one body of a stored declaration may nest, root included.
pub(crate) const WALK: Depth = Depth(DEPTH + 1);

/// Symbolic children reachable from a set of local type trees.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Decode, Encode)]
pub struct References {
    /// References an outer call.
    pub calls: bool,
    /// References an outer event.
    pub events: bool,
    /// References a dispatch error.
    pub errors: bool,
}

impl References {
    /// The outer declarations a reader needs to bind these trees.
    pub fn required(trees: &[&Tree], definitions: &[Tree]) -> Self {
        let mut needed = Self::default();
        for tree in trees {
            let each = Self::reachable(tree, definitions);
            needed.calls |= each.calls;
            needed.events |= each.events;
            needed.errors |= each.errors;
        }
        needed
    }

    pub(crate) fn reachable(tree: &Tree, definitions: &[Tree]) -> Self {
        let mut references = Self::default();
        let mut visited = vec![false; definitions.len()];
        let mut pending = Vec::with_capacity(definitions.len());
        references.visit(tree, Some((&mut visited, &mut pending)), WALK);
        // Bound: each definition slot enters `pending` at most once.
        while let Some(index) = pending.pop() {
            if let Some(body) = definitions.get(index) {
                references.visit(body, Some((&mut visited, &mut pending)), WALK);
            }
        }
        references
    }

    fn visit(
        &mut self,
        tree: &Tree,
        mut local: Option<(&mut [bool], &mut Vec<usize>)>,
        depth: Depth,
    ) {
        let below = depth.descend().expect("a declaration tree nests within WALK");
        match tree {
            Tree::OuterCall => self.calls = true,
            Tree::OuterEvent => self.events = true,
            Tree::ModuleError => self.errors = true,
            Tree::Recursive(slot) => {
                if let Some((visited, pending)) = &mut local
                    && let Ok(index) = usize::try_from(*slot)
                    && let Some(seen) = visited.get_mut(index)
                    && !*seen
                {
                    *seen = true;
                    pending.push(index);
                }
            }
            Tree::List { element: inner, length: _ }
            | Tree::Option(inner)
            | Tree::Compact(inner)
            | Tree::Wrapper { inner, path: _ }
            | Tree::Named { inner, path: _ } => self.visit(inner, local, below),
            Tree::Record(fields) => {
                for (_, field) in fields {
                    let next = local.as_mut().map(|(seen, pending)| (&mut **seen, &mut **pending));
                    self.visit(field, next, below);
                }
            }
            Tree::Enum(arms) => {
                for (_, field) in arms.iter().flat_map(|arm| &arm.fields) {
                    let next = local.as_mut().map(|(seen, pending)| (&mut **seen, &mut **pending));
                    self.visit(field, next, below);
                }
            }
            Tree::Primitive(_) | Tree::Account | Tree::Bytes(_) | Tree::Bits(_) => {}
        }
    }

    fn method(&mut self, method: &Method, definitions: &[Tree]) {
        self.extend(method.inputs.iter().map(|(_, field)| field));
        self.add(&method.output);
        self.extend(definitions);
    }

    fn wire(&mut self, wire: &Wire<Tree>) {
        self.add(&wire.root);
        self.extend(&wire.definitions);
    }

    fn add(&mut self, tree: &Tree) {
        self.visit(tree, None, WALK);
    }
}

impl<'tree> Extend<&'tree Tree> for References {
    fn extend<T: IntoIterator<Item = &'tree Tree>>(&mut self, iter: T) {
        for tree in iter {
            self.add(tree);
        }
    }
}

fn decode<T: Decode>(bytes: &[u8], charge: &mut Charge) -> Result<T, StoreError> {
    scale::decode_all_with_depth(
        bytes,
        u32::from(DEPTH),
        |bytes| Ok(charge.grow(bytes)?),
        StoreError::from,
    )
}
