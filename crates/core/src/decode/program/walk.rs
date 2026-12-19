//! Lowered outer-enum walks stored in the stock codec with their pallet/arm label tables.

use std::sync::Arc;

use parity_scale_codec::{Decode, Encode};

use crate::decode::program::declared::{self, Binding, Site};
use crate::decode::program::{self, Branch, Skip, Span, Walk};
use crate::decode::{DecodeError, admission};
use crate::memory::Charge;
use crate::schema::OuterEnum;
use crate::schema::alignment::AlignmentError;
use crate::schema::declaration::{Tree, Wire};

const TAGS: usize = 256;
type Aliases = Vec<(String, u32)>;
type PalletSlot = Option<(u32, Option<Span>)>;

#[derive(Debug, PartialEq, Eq, Decode, Encode)]
pub(crate) struct Class {
    pub aliases: Aliases,
    pub account: bool,
}

#[derive(Decode, Encode)]
struct Header {
    peer: Option<bool>,
    text: String,
    pallets: Vec<(u8, Span, Option<Span>)>,
    arms: Vec<(u8, Span)>,
}

#[derive(Debug, PartialEq, Eq, Decode, Encode)]
pub(crate) struct Graph {
    pub walks: Vec<Walk>,
    pub fields: Vec<Skip>,
    pub arm_tags: Vec<u8>,
    pub arm_branches: Vec<Branch>,
    pub root: Skip,
    pub bodies: Vec<Skip>,
    pub outers: Vec<(u32, bool)>,
    pub classes: Vec<Class>,
}

#[derive(Debug, PartialEq, Eq)]
struct StoredWalks {
    peer: Option<OuterEnum>,
    wire: Box<[u8]>,
    graph_start: usize,
    text: String,
    labels: Box<[Span]>,
    arm_tags: Box<[u8]>,
    pallets: Box<[PalletSlot; TAGS]>,
    has_pallets: bool,
}

const _: () = assert!(size_of::<Class>() <= 32 && size_of::<PalletSlot>() <= 24, "entries small");

fn invalid() -> DecodeError {
    DecodeError::Decode(parity_scale_codec::Error::from("invalid outer declaration"))
}

pub(crate) fn bad() -> AlignmentError {
    AlignmentError::Decode(invalid())
}

fn push_text(text: &mut String, name: &str) -> Span {
    let start = program::to_id(text.len());
    text.push_str(name);
    Span { start, len: program::to_id(name.len()) }
}

fn label_id(text: &str, span: Span, labels: &mut Vec<Span>) -> Result<u32, DecodeError> {
    let Some(_) = span.range().and_then(|range| text.get(range)) else { return Err(invalid()) };
    let id = u32::try_from(labels.len()).map_err(|_overflow| invalid())?;
    labels.push(span);
    Ok(id)
}

fn encode_header(wire: &Wire<Tree>, peer: Option<OuterEnum>) -> Header {
    let peer = peer.map(|other| other == OuterEnum::Event);
    let (mut text, mut pallets, mut arms) = (String::new(), Vec::new(), Vec::new());
    let Some(outer) = wire.pallets() else { return Header { peer, text, pallets, arms } };
    let mut sorted: Vec<_> = outer.choices().collect();
    sorted.sort_unstable_by_key(crate::schema::declaration::Choice::index);
    for pallet in sorted {
        let name = push_text(&mut text, pallet.name());
        let wrapped = if let Some(variants) = wire.wrapped(&pallet) {
            let start = program::to_id(arms.len());
            let mut choices: Vec<_> = variants.choices().collect();
            choices.sort_unstable_by_key(crate::schema::declaration::Choice::index);
            arms.extend(choices.iter().map(|arm| (arm.index(), push_text(&mut text, arm.name()))));
            Some(Span { start, len: program::to_id(arms.len()) - start })
        } else {
            None
        };
        pallets.push((pallet.index(), name, wrapped));
    }
    Header { peer, text, pallets, arms }
}

/// Lowers `wire` and encodes its walks, report classes and pallet/arm labels in the stock codec.
pub fn encode<F: FnMut(Binding<'_>) -> Result<Aliases, AlignmentError>>(
    kind: OuterEnum,
    wire: &Wire<Tree>,
    mut aliases: F,
) -> Result<Vec<u8>, AlignmentError> {
    let mut classes: Vec<Class> = Vec::new();
    let mut graph = declared::lower(wire, &mut |site| {
        let Site::Local(binding) = site else { return Ok(None) };
        let class =
            Class { aliases: aliases(binding)?, account: matches!(binding.tree, Tree::Account) };
        if class.aliases.is_empty() && !class.account {
            return Ok(None);
        }
        if let Some(index) = classes.iter().position(|seen| seen == &class) {
            return Ok(Some(program::to_id(index)));
        }
        classes.push(class);
        Ok(Some(program::to_id(classes.len() - 1)))
    })?;
    let peer = graph
        .outers
        .iter()
        .find(|&&(_, other)| other != (kind == OuterEnum::Event))
        .map(|&(_, other)| if other { OuterEnum::Event } else { OuterEnum::Call });
    graph.classes = classes;
    Ok((encode_header(wire, peer), graph).encode())
}

/// One runtime's decoded call or event declaration, ready to link into statement programs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored(Arc<StoredWalks>);

impl Encode for Stored {
    fn encode_to<O: parity_scale_codec::Output + ?Sized>(&self, dest: &mut O) {
        self.0.wire.as_ref().encode_to(dest);
    }
}

impl Decode for Stored {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        let bytes = Vec::<u8>::decode(input)?;
        Self::read(&bytes, &mut Charge::default())
            .map_err(|_error| parity_scale_codec::Error::from("invalid stored outer"))
    }
}

impl Stored {
    /// Decodes a stored outer declaration's header and builds its UTF-8-checked label table once.
    pub fn read(bytes: &[u8], charge: &mut Charge) -> Result<Self, DecodeError> {
        let (mut rest, mut scratch) = (bytes, charge.split(0));
        let header: Header = crate::scale::decode_prefix_with(
            &mut crate::scale::Slice::new(&mut rest),
            |count| scratch.grow(count).map_err(DecodeError::Memory),
            |_error| invalid(),
        )?;
        if rest.is_empty() {
            return Err(invalid());
        }
        let Header { peer, text, pallets: raw_pallets, arms: raw_arms } = header;
        let mut labels = Vec::with_capacity(raw_pallets.len() + raw_arms.len());
        let mut arm_tags = Vec::with_capacity(raw_arms.len());
        for (tag, span) in raw_arms {
            arm_tags.push(tag);
            let _ = label_id(&text, span, &mut labels)?;
        }
        let mut pallets = Box::new(core::array::from_fn(|_| None));
        let has_pallets = !raw_pallets.is_empty();
        for (tag, name, arms) in raw_pallets {
            let slot = pallets.get_mut(usize::from(tag)).expect("tag byte fits in table");
            if slot.is_some() {
                return Err(invalid());
            }
            if let Some(span) = arms {
                let Some(slice) = span.range().and_then(|range| arm_tags.get(range)) else {
                    return Err(invalid());
                };
                if slice.array_windows::<2>().any(|&[previous, next]| next <= previous) {
                    return Err(invalid());
                }
            }
            *slot = Some((label_id(&text, name, &mut labels)?, arms));
        }
        let peer = peer.map(|other| if other { OuterEnum::Event } else { OuterEnum::Call });
        let graph_start = bytes.len() - rest.len();
        let wire = Box::<[u8]>::from(bytes);
        let held = size_of::<StoredWalks>()
            + 2 * size_of::<usize>()
            + size_of::<[PalletSlot; TAGS]>()
            + wire.len()
            + text.capacity()
            + labels.len() * size_of::<Span>()
            + arm_tags.len();
        drop(scratch);
        admission::reserve(charge, held)?;
        Ok(Self(Arc::new(StoredWalks {
            peer,
            wire,
            graph_start,
            text,
            labels: labels.into_boxed_slice(),
            arm_tags: arm_tags.into_boxed_slice(),
            pallets,
            has_pallets,
        })))
    }

    /// The other declaration needed to link this walk.
    pub fn peer(&self) -> Option<OuterEnum> {
        self.0.peer
    }

    /// Whether the root declaration carries pallet labels.
    pub fn has_pallets(&self) -> bool {
        self.0.has_pallets
    }

    /// Whether the pallet at `tag` wraps an inner variant enum.
    pub fn is_keyed(&self, tag: u8) -> bool {
        matches!(self.0.pallets.get(usize::from(tag)), Some(Some((_, Some(_)))))
    }

    /// Resolves pallet and variant label positions from an outer value's leading tag bytes.
    pub fn header(&self, input: &[u8]) -> Result<[Option<u32>; 2], DecodeError> {
        if !self.0.has_pallets {
            return Ok([None, None]);
        }
        let (&tag, rest) = input.split_first().ok_or(DecodeError::UnexpectedEnd)?;
        let entry = *self.0.pallets.get(usize::from(tag)).expect("tag byte fits in table");
        let Some((label, arms)) = entry else {
            return Err(DecodeError::UnknownVariant { index: tag });
        };
        let Some(span) = arms else { return Ok([Some(label), None]) };
        let &arm_tag = rest.first().ok_or(DecodeError::UnexpectedEnd)?;
        let position = program::find_tag(self.arm_tags(span), arm_tag)?;
        Ok([Some(label), Some(span.start + program::to_id(position))])
    }

    /// Resolves the pallet and variant tag bytes for a named arm.
    pub fn indices(&self, pallet: &str, name: &str) -> Option<[u8; 2]> {
        for (tag, &entry) in self.0.pallets.iter().enumerate() {
            let Some((label, Some(span))) = entry else { continue };
            if self.label(label) != pallet {
                continue;
            }
            for (offset, &arm) in self.arm_tags(span).iter().enumerate() {
                if self.label(span.start + program::to_id(offset)) == name {
                    return Some([u8::try_from(tag).expect("table index fits u8"), arm]);
                }
            }
        }
        None
    }

    pub(crate) fn decode_graph(&self, charge: &mut Charge) -> Result<Graph, AlignmentError> {
        crate::scale::decode_all_with(
            self.0.wire.get(self.0.graph_start..).expect("the header ends before the graph"),
            |count| charge.grow(count).map_err(AlignmentError::Memory),
            |_error| bad(),
        )
    }

    pub(crate) fn label(&self, id: u32) -> &str {
        let span = self.0.labels.get(program::to_usize(id)).expect("label id lies in table");
        let range = span.range().expect("validated label span fits usize");
        self.0.text.get(range).expect("validated label lies in text")
    }

    fn arm_tags(&self, span: Span) -> &[u8] {
        let range = span.range().expect("validated arm span fits usize");
        self.0.arm_tags.get(range).expect("validated arm span lies in tags")
    }
}
