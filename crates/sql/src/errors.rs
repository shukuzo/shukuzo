//! Block-bound resolution of `sp_runtime::ModuleError` against captured `Kind::Error` rows.

use core::ops::RangeInclusive;
use std::sync::Arc;

use datafusion::common::DataFusionError;
use parity_scale_codec::Encode as _;
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::{self, ErrorResolver, Program, ResolvedError, ValueMode};
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::schema::alignment::{AlignmentError, FieldMode, FieldOwner, Shape};
use shukuzo_core::schema::declaration::Tree;
use shukuzo_store::code::declared::{
    Definition, ErrorArm, ErrorDeclarations, ErrorEntry, ErrorsAt, UnreadError,
};
use shukuzo_store::{StoreError, code};

use crate::boundary::{Client, Failure};

type Payload = Option<(Program, Arc<FieldOwner>)>;

struct Cached {
    states: RangeInclusive<u32>,
    declarations: ErrorDeclarations,
    compiled: Vec<([u8; 2], Payload)>,
    charge: Charge,
}

/// Which runtime state resolves `sp_runtime::ModuleError` bytes for a block.
#[derive(Clone, Copy)]
pub(crate) enum ResolutionPoint {
    /// Execution state (`code::state(block)`), used for rows of history.
    Execution,
    /// Post-state (`block`), used for `runtime_call` and `view_function`.
    Post,
}

/// Resolves SDK `ModuleError` bytes at each row's block, caching the active
/// `Kind::Error` table across blocks in the same unchanged error interval.
pub(crate) struct Errors {
    client: Arc<Client>,
    ss58: Option<shukuzo_core::ss58::Format>,
    point: ResolutionPoint,
    cached: Option<Cached>,
    charge: Charge,
}

impl Errors {
    pub(crate) fn new(client: &Arc<Client>, point: ResolutionPoint, charge: Charge) -> Self {
        Self {
            client: Arc::clone(client),
            ss58: crate::tables::format(client),
            point,
            cached: None,
            charge,
        }
    }

    pub(crate) fn as_resolver(&mut self) -> &mut dyn ErrorResolver {
        self
    }

    fn load(&mut self, block: u32) -> Result<&mut Cached, DecodeError> {
        let state = match self.point {
            ResolutionPoint::Execution => code::state(block).0,
            ResolutionPoint::Post => block,
        };
        let reload = self.cached.as_ref().is_none_or(|cached| !cached.states.contains(&state));
        if reload {
            self.cached = None;
            let mut charge = self.charge.split(0);
            let ErrorsAt { states, state: declarations } = match self.client.errors_at(state) {
                Ok(errors) => errors,
                Err(Failure::Limit) => return Err(DecodeError::Memory(MemoryError::Exhausted)),
                Err(failure) => return Err(invalid_module(block, &failure.into_error())),
            };
            charge.grow(declarations.encoded_size()).map_err(DecodeError::Memory)?;
            self.cached = Some(Cached { states, declarations, compiled: Vec::new(), charge });
        }
        Ok(self.cached.as_mut().expect("cached error table was loaded"))
    }
}

impl ErrorResolver for Errors {
    fn resolve(
        &mut self,
        block: u32,
        bytes: [u8; program::MODULE_ERROR_BYTES],
        mode: ValueMode,
        admit: &mut Charge,
    ) -> Result<ResolvedError, DecodeError> {
        let ss58 = self.ss58;
        let pair = [bytes[0], bytes[1]];
        let tail = &bytes[2..];
        let cached = self.load(block)?;
        let arm = lookup_arm(block, pair, &cached.declarations)?;
        let pallet = arm.pallet.clone();
        let name = arm.name.clone();
        let index = match cached.compiled.binary_search_by_key(&pair, |(key, _)| *key) {
            Ok(index) => index,
            Err(index) => {
                let compiled = compile_arm(arm, ss58, block, &mut cached.charge)?;
                cached.charge.reserve(&mut cached.compiled, 1).map_err(DecodeError::Memory)?;
                #[expect(clippy::disallowed_methods, reason = "binary search found this slot")]
                cached.compiled.insert(index, (pair, compiled));
                index
            }
        };
        let (_, payload) = cached.compiled.get(index).expect("the requested error was compiled");
        let program = payload.as_ref().map(|(program, _)| program);
        let value = decode_payload(program, block, &pallet, &name, tail, mode, admit)?;
        Ok(ResolvedError { pallet, name, value })
    }
}

fn lookup_arm(
    block: u32,
    pair: [u8; 2],
    declarations: &ErrorDeclarations,
) -> Result<&ErrorArm, DecodeError> {
    let ErrorDeclarations::Typed { entries, unread } = declarations else {
        return Err(DecodeError::InvalidModule {
            block,
            reason: Box::from("runtime metadata is unavailable at this block"),
        });
    };
    match entries.get(&pair) {
        Some(ErrorEntry::One(arm)) => Ok(arm),
        Some(ErrorEntry::Ambiguous(names)) => Err(DecodeError::InvalidModule {
            block,
            reason: format!(
                "ambiguous module error ({}, {}): {}",
                pair[0],
                pair[1],
                names.join(", ")
            )
            .into_boxed_str(),
        }),
        None => Err(DecodeError::InvalidModule {
            block,
            reason: unknown_reason(pair, unread).into_boxed_str(),
        }),
    }
}

fn unknown_reason(pair: [u8; 2], unread: &[UnreadError]) -> String {
    if unread.is_empty() {
        return format!("unknown module error ({}, {})", pair[0], pair[1]);
    }
    let mut details = Vec::with_capacity(unread.len());
    for entry in unread {
        if entry.member.is_empty() {
            details.push(format!("{}: {}", entry.pallet, entry.reason));
        } else {
            details.push(format!("{}.{}: {}", entry.pallet, entry.member, entry.reason));
        }
    }
    format!(
        "unknown module error ({}, {}); unread error declarations: {}",
        pair[0],
        pair[1],
        details.join("; ")
    )
}

fn decode_payload(
    program: Option<&Program>,
    block: u32,
    pallet: &str,
    name: &str,
    tail: &[u8],
    mode: ValueMode,
    admit: &mut Charge,
) -> Result<Option<String>, DecodeError> {
    let Some(program) = program else {
        if !tail.iter().all(|&byte| byte == 0) {
            return Err(DecodeError::InvalidModule {
                block,
                reason: format!("{pallet}.{name} has nonzero padding bytes {tail:02x?}")
                    .into_boxed_str(),
            });
        }
        return Ok(None);
    };
    let (decoder, remaining) = program
        .decoder(1, admit)
        .and_then(|decoder| decoder.append_with(tail, None, admit))
        .map_err(|error| payload_refusal(block, pallet, name, error))?;
    if !remaining.iter().all(|&byte| byte == 0) {
        return Err(DecodeError::InvalidModule {
            block,
            reason: format!("{pallet}.{name} has nonzero trailing bytes {remaining:02x?}")
                .into_boxed_str(),
        });
    }
    match mode {
        ValueMode::Omit => Ok(None),
        ValueMode::Include => {
            let column = decoder
                .finish(admit)
                .map_err(|error| payload_refusal(block, pallet, name, error))?;
            let text = crate::export::value_text(column.value().as_ref(), 0).map_err(|error| {
                DecodeError::InvalidModule {
                    block,
                    reason: format!("{pallet}.{name}: {error}").into_boxed_str(),
                }
            })?;
            Ok(Some(text))
        }
    }
}

fn compile_arm(
    arm: &ErrorArm,
    ss58: Option<shukuzo_core::ss58::Format>,
    block: u32,
    charge: &mut Charge,
) -> Result<Payload, DecodeError> {
    let Definition::Error(wire) = arm.resolved.definition().as_ref() else {
        return Err(DecodeError::InvalidModule {
            block,
            reason: format!("{}.{} is not an error declaration", arm.pallet, arm.name)
                .into_boxed_str(),
        });
    };
    let tree = match wire.root.fields.as_slice() {
        [] => return Ok(None),
        [(None, single)] => single.clone(),
        fields => Tree::Record(Vec::from(fields)),
    };
    let binding =
        arm.resolved.bind(&tree, &wire.definitions).map_err(|error| store_refusal(block, error))?;
    let (selection, owner) = Shape::bound("value", &tree, charge)
        .and_then(|shape| shape.finish(FieldMode::Public))
        .map_err(|error| alignment_refusal(block, &arm.pallet, &arm.name, error))?;
    let program = Program::declared(&binding, &selection.with_ss58(ss58), charge)
        .map_err(|error| alignment_refusal(block, &arm.pallet, &arm.name, error))?;
    Ok(Some((program, owner)))
}

fn invalid_module(block: u32, failure: &DataFusionError) -> DecodeError {
    DecodeError::InvalidModule {
        block,
        reason: format!("{}", crate::error::wording(failure)).into_boxed_str(),
    }
}

fn store_refusal(block: u32, error: StoreError) -> DecodeError {
    if matches!(error, StoreError::InsufficientMemory) {
        return DecodeError::Memory(MemoryError::Exhausted);
    }
    if let StoreError::MemoryAdmission(source) = error {
        return DecodeError::Memory(MemoryError::Reservation(source));
    }
    DecodeError::InvalidModule { block, reason: crate::error::store_fact(&error).into_boxed_str() }
}

fn alignment_refusal(block: u32, pallet: &str, name: &str, error: AlignmentError) -> DecodeError {
    match error {
        AlignmentError::Memory(memory) => DecodeError::Memory(memory),
        AlignmentError::Decode(decode) => payload_refusal(block, pallet, name, decode),
        AlignmentError::Arrow(_)
        | AlignmentError::Empty
        | AlignmentError::Incompatible
        | AlignmentError::IncompatibleMember(_)
        | AlignmentError::InvalidAccount { text: _, error: _, format: _ }
        | AlignmentError::MissingSs58Format
        | AlignmentError::Nesting
        | AlignmentError::OutsideDomain
        | AlignmentError::Schema(_)
        | AlignmentError::UnexpectedTrailingBytes
        | AlignmentError::UnknownDeclaration => DecodeError::InvalidModule {
            block,
            reason: format!("{pallet}.{name}: {error}").into_boxed_str(),
        },
    }
}

fn payload_refusal(block: u32, pallet: &str, name: &str, error: DecodeError) -> DecodeError {
    if matches!(error, DecodeError::Memory(_) | DecodeError::InsufficientMemory { requested: _ }) {
        return error;
    }
    DecodeError::InvalidModule {
        block,
        reason: format!("{pallet}.{name}: {error}").into_boxed_str(),
    }
}
