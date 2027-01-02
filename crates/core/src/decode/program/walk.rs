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

#[derive(Debug, PartialEq, Eq, Decode, Encode)]
pub(crate) struct Class {
    pub aliases: Aliases,
    pub account: bool,
}

#[derive(Debug, PartialEq, Eq, Decode, Encode)]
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
    header: Header,
    graph: Box<[u8]>,
    by_tag: [Option<u8>; TAGS],
    length: parity_scale_codec::Compact<u32>,
}

const _: () = assert!(
    size_of::<Class>() <= 32 && size_of::<(u8, Span, Option<Span>)>() <= 24,
    "entries small"
);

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
        self.0.length.encode_to(dest);
        self.0.header.encode_to(dest);
        dest.write(&self.0.graph);
    }
}

impl Decode for Stored {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        let length = parity_scale_codec::Compact::<u32>::decode(input)?;
        let header = Header::decode(input)?;
        let bytes = program::to_usize(length.0)
            .checked_sub(header.encoded_size())
            .ok_or("invalid outer length")?;
        input.on_before_alloc_mem(Self::FIXED_BYTES)?;
        let graph = parity_scale_codec::decode_vec_with_len(input, bytes)?;
        Self::checked(header, graph.into_boxed_slice(), length)
            .map_err(|_error| parity_scale_codec::Error::from("invalid stored outer"))
    }
}

impl Stored {
    const FIXED_BYTES: usize = size_of::<StoredWalks>() + 2 * size_of::<usize>();

    /// Decodes a stored outer declaration's header and builds its UTF-8-checked label table once.
    pub fn read(bytes: &[u8], charge: &mut Charge) -> Result<Self, DecodeError> {
        let (mut rest, mut scratch) = (bytes, charge.split(0));
        let header: Header = crate::scale::decode_prefix_with(
            &mut rest,
            |count| scratch.grow(count).map_err(DecodeError::Memory),
            |_error| invalid(),
        )?;
        let held = Self::FIXED_BYTES
            + rest.len()
            + header.text.capacity()
            + header.pallets.capacity() * size_of::<(u8, Span, Option<Span>)>()
            + header.arms.capacity() * size_of::<(u8, Span)>();
        drop(scratch);
        admission::reserve(charge, held)?;
        let length =
            parity_scale_codec::Compact(u32::try_from(bytes.len()).map_err(|_error| invalid())?);
        Self::checked(header, Box::from(rest), length)
    }

    /// The other declaration needed to link this walk.
    pub fn peer(&self) -> Option<OuterEnum> {
        self.0.header.peer.map(|event| if event { OuterEnum::Event } else { OuterEnum::Call })
    }

    /// Whether the root declaration carries pallet labels.
    pub fn has_pallets(&self) -> bool {
        !self.0.header.pallets.is_empty()
    }

    /// Whether the pallet at `tag` wraps an inner variant enum.
    pub fn is_keyed(&self, tag: u8) -> bool {
        matches!(self.pallet(tag), Some((_, Some(_))))
    }

    /// Resolves pallet and variant label positions from an outer value's leading tag bytes.
    pub fn header(&self, input: &[u8]) -> Result<[Option<u32>; 2], DecodeError> {
        if !self.has_pallets() {
            return Ok([None, None]);
        }
        let (&tag, rest) = input.split_first().ok_or(DecodeError::UnexpectedEnd)?;
        let Some((label, arms)) = self.pallet(tag) else {
            return Err(DecodeError::UnknownVariant { index: tag });
        };
        let Some(span) = arms else { return Ok([Some(label), None]) };
        let &arm_tag = rest.first().ok_or(DecodeError::UnexpectedEnd)?;
        let position = program::find_tag(self.arms(span), arm_tag, |arm| arm.0)?;
        Ok([Some(label), Some(span.start + program::to_id(position))])
    }

    /// Resolves the pallet and variant tag bytes for a named arm.
    pub fn indices(&self, pallet: &str, name: &str) -> Option<[u8; 2]> {
        for &(tag, label, arms) in &self.0.header.pallets {
            let Some(span) = arms else { continue };
            if self.text(label) != pallet {
                continue;
            }
            for &(arm, variant) in self.arms(span) {
                if self.text(variant) == name {
                    return Some([tag, arm]);
                }
            }
        }
        None
    }

    /// Resolves the pallet tag and, when keyed, every variant tag of a named pallet.
    pub fn pallet_indices(&self, pallet: &str) -> Option<(u8, Option<Vec<[u8; 2]>>)> {
        for &(tag, label, arms) in &self.0.header.pallets {
            if self.text(label) != pallet {
                continue;
            }
            let tags =
                arms.map(|span| self.arms(span).iter().map(|&(arm, _)| [tag, arm]).collect());
            return Some((tag, tags));
        }
        None
    }

    pub(crate) fn decode_graph(&self, charge: &mut Charge) -> Result<Graph, AlignmentError> {
        crate::scale::decode_all_with(
            &self.0.graph,
            |count| charge.grow(count).map_err(AlignmentError::Memory),
            |_error| bad(),
        )
    }

    pub(crate) fn label(&self, id: u32) -> &str {
        let header = &self.0.header;
        let index = program::to_usize(id);
        let span = match header.arms.get(index) {
            Some((_, name)) => *name,
            None => {
                header
                    .pallets
                    .get(index - header.arms.len())
                    .expect("the label follows the variant labels")
                    .1
            }
        };
        self.text(span)
    }

    fn checked(
        header: Header,
        graph: Box<[u8]>,
        length: parity_scale_codec::Compact<u32>,
    ) -> Result<Self, DecodeError> {
        if graph.is_empty() {
            return Err(invalid());
        }
        let mut by_tag = [None; TAGS];
        for (index, &(tag, _, arms)) in header.pallets.iter().enumerate() {
            let slot = by_tag.get_mut(usize::from(tag)).expect("tag byte fits in table");
            if slot.replace(u8::try_from(index).map_err(|_error| invalid())?).is_some() {
                return Err(invalid());
            }
            if let Some(span) = arms {
                let Some(slice) = span.range().and_then(|range| header.arms.get(range)) else {
                    return Err(invalid());
                };
                if slice.array_windows::<2>().any(|[previous, next]| next.0 <= previous.0) {
                    return Err(invalid());
                }
            }
        }
        let names = header.pallets.iter().map(|(_, name, _)| name);
        for span in names.chain(header.arms.iter().map(|(_, name)| name)) {
            if span.range().and_then(|range| header.text.get(range)).is_none() {
                return Err(invalid());
            }
        }
        Ok(Self(Arc::new(StoredWalks { header, graph, by_tag, length })))
    }

    fn pallet(&self, tag: u8) -> Option<(u32, Option<Span>)> {
        let index = usize::from((*self.0.by_tag.get(usize::from(tag))?)?);
        let header = &self.0.header;
        Some((program::to_id(header.arms.len() + index), header.pallets.get(index)?.2))
    }

    fn text(&self, span: Span) -> &str {
        let range = span.range().expect("validated label span fits usize");
        self.0.header.text.get(range).expect("validated label lies in text")
    }

    fn arms(&self, span: Span) -> &[(u8, Span)] {
        let range = span.range().expect("validated arm span fits usize");
        self.0.header.arms.get(range).expect("validated arm range lies in table")
    }
}
