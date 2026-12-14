//! A read states the missing declaration over the complete interval of its runtime.

use core::ops::RangeInclusive;

use datafusion::common::{DataFusionError, Result, TableReference};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::declaration::Address;
use shukuzo_store::code::declared::{Held, Kind, Outcomes, Run, Unread};
use shukuzo_store::{ReadView, StoreError, code};

use crate::error::{self, SqlError};

#[derive(Debug)]
pub(crate) enum Subject {
    Address,
    Runtime,
}

impl Subject {
    pub(crate) fn words(&self) -> &'static str {
        match self {
            Self::Address => "the address the runtime",
            Self::Runtime => "the runtime",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Rule {
    Events,
    Account,
    Address,
    Call,
}

fn join(names: &[String], conjunction: &str) -> String {
    let (last, rest) = names.split_last().expect("several matches have a last name");
    format!("{} {conjunction} {last}", rest.join(", "))
}

impl Rule {
    pub(crate) fn read(
        self,
        view: &ReadView,
        blocks: &RangeInclusive<u32>,
        written: &str,
        charge: &mut Charge,
    ) -> Result<Vec<Run>> {
        let runs = view.runtime_runs(blocks, charge).map_err(error::external("declarations"))?;
        let mut start = *blocks.start();
        for run in &runs {
            if *run.blocks.start() > start {
                return Err(self.missing(view, start));
            }
            start = run.blocks.end().saturating_add(1);
            if run.resolution.as_ref().is_ok_and(|outcomes| self.accepts(outcomes)) {
                continue;
            }
            let mut next = None;
            view.visit_runtimes(&(start..=u32::MAX), charge, |later, _owner| {
                if later.resolution.as_ref().is_ok_and(|outcomes| self.accepts(outcomes)) {
                    next = Some(*later.blocks.start());
                    return Ok(false);
                }
                Ok(true)
            })
            .map_err(error::external("declarations"))?;
            return Err(error::converted(self.refusal(run, written, next)));
        }
        if start <= *blocks.end() {
            return Err(self.missing(view, start));
        }
        Ok(runs)
    }

    pub(crate) fn refusal(self, run: &Run, written: &str, next: Option<u32>) -> SqlError {
        let (subject, outcome) = match &run.resolution {
            Ok(outcomes) if matches!(self, Self::Address) => {
                (Subject::Address, self.reason(outcomes, next))
            }
            Ok(outcomes) => (Subject::Runtime, self.reason(outcomes, next)),
            Err(reason) => (Subject::Runtime, unread(reason, next)),
        };
        undeclared(run, written, subject, outcome)
    }

    fn accepts(self, outcomes: &Outcomes) -> bool {
        match self {
            Self::Events => outcomes.outer.events.len() == 1 && outcomes.event().is_some(),
            Self::Account => outcomes.accounts.len() == 1,
            Self::Address => outcomes.signer().is_some(),
            Self::Call => outcomes.outer.calls.len() == 1,
        }
    }

    fn reason(self, outcomes: &Outcomes, next: Option<u32>) -> String {
        let later = advice(next);
        match self {
            Self::Events if outcomes.outer.events.len() != 1 => {
                outer(outcomes.outer.events.len(), "events", &later)
            }
            Self::Events => match outcomes.events.as_deref() {
                Err(reason) => format!("storage this node cannot classify ({reason}). {later}"),
                Ok([]) => format!(
                    "no storage entry whose value is a list of records holding its event type. {later}"
                ),
                Ok(entries) => {
                    let names: Vec<_> = entries
                        .iter()
                        .map(|entry| format!("{}.{}", entry.pallet, entry.name))
                        .collect();
                    let listed = join(&names, "and");
                    format!(
                        "{} storage entries holding its event records, {listed}. Read them as the tables {listed}.",
                        names.len()
                    )
                }
            },
            Self::Account => {
                let later = match next {
                    Some(first) => {
                        format!("Start at block {first}, where its runtime declares one.")
                    }
                    None => later,
                };
                match outcomes.accounts.len() {
                    0 => format!(
                        "no sp_core::crypto::AccountId32, so no account appears in them. {later}"
                    ),
                    count => format!("{count} sp_core::crypto::AccountId32 types. {later}"),
                }
            }
            Self::Address => match &outcomes.address {
                Err(reason) => format!("cannot be read ({reason}). {later}"),
                Ok(Address::None) => {
                    String::from("holds no sp_core::crypto::AccountId32. Select address instead.")
                }
                Ok(Address::One { path: _, id: _ }) => unreachable!("a unique signer was accepted"),
                Ok(Address::Several(paths)) => match paths.as_slice() {
                    [path] => format!(
                        "holds a list of sp_core::crypto::AccountId32 values at {path}. Select address instead."
                    ),
                    _ => format!(
                        "holds sp_core::crypto::AccountId32 at {} places, {}. Select {}.",
                        paths.len(),
                        join(paths, "and"),
                        join(paths, "or")
                    ),
                },
            },
            Self::Call => outer(outcomes.outer.calls.len(), "calls", &later),
        }
    }

    fn missing(self, view: &ReadView, block: u32) -> DataFusionError {
        let operation = match self {
            Self::Events | Self::Account => "events",
            Self::Address => "signed_account",
            Self::Call => "extrinsics",
        };
        error::external(operation)(if view.head().is_some_and(|(head, _)| block <= head) {
            StoreError::MissingMetadata { block }
        } else {
            StoreError::MissingHistory { block }
        })
    }
}

fn undeclared(run: &Run, written: &str, subject: Subject, outcome: String) -> SqlError {
    SqlError::Undeclared {
        written: Box::from(written),
        first: *run.blocks.start(),
        last: *run.blocks.end(),
        spec: run.spec,
        subject,
        outcome: outcome.into_boxed_str(),
    }
}

pub(crate) fn unknown_storage(name: &TableReference) -> DataFusionError {
    DataFusionError::Plan(format!("no runtime of the chain declares the storage entry {name}"))
}

/// Where a name absent at the selected point was declared.
pub(crate) fn absent(
    name: &TableReference,
    block: u32,
    spans: impl Iterator<Item = RangeInclusive<u32>>,
) -> DataFusionError {
    let mut spans = spans.peekable();
    let mut declared = Vec::new();
    while let Some(span) = spans.next() {
        let (start, mut end) = span.into_inner();
        while let Some(next) = spans.next_if(|next| end.checked_add(1) == Some(*next.start())) {
            end = *next.end();
        }
        declared.push(format!("{start} to {end}"));
    }
    if declared.is_empty() {
        return unknown_storage(name);
    }
    let intervals = declared.join(", ");
    DataFusionError::Plan(format!(
        "{name} is not declared at block {block}. It is declared over blocks {intervals}."
    ))
}

/// Reads the runtime runs of an `extrinsics` query, checking Call, Extension (envelope), and
/// (when `signer` is set) Address in that order, with successor advice matching every required check.
pub(crate) fn read_extrinsics(
    view: &ReadView,
    blocks: &RangeInclusive<u32>,
    signer: bool,
    charge: &mut Charge,
) -> Result<Vec<Run>> {
    let runs = view.runtime_runs(blocks, charge).map_err(error::external("declarations"))?;
    let mut start = *blocks.start();
    for run in &runs {
        if *run.blocks.start() > start {
            return Err(Rule::Call.missing(view, start));
        }
        start = run.blocks.end().saturating_add(1);
        let failure = extrinsics_failure(view, run, signer, charge)?;
        let Some(failure) = failure else { continue };
        let mut next = None;
        let mut visit = charge.split(0);
        let mut step = charge.split(0);
        view.visit_runtimes(&(start..=u32::MAX), &mut visit, |later, _owner| {
            let mut inner = step.split(0);
            if extrinsics_accepts(view, &later, signer, &mut inner)? {
                next = Some(*later.blocks.start());
                return Ok(false);
            }
            Ok(true)
        })
        .map_err(error::external("declarations"))?;
        let refusal = match failure {
            ExtrinsicsFailure::Call => Rule::Call.refusal(run, "extrinsics", next),
            ExtrinsicsFailure::Envelope(reason) => {
                let outcome = match reason {
                    Some(reason) => format!(
                        "an envelope this node does not read ({}). {}",
                        reason.to_string().trim_end_matches('.'),
                        advice(next)
                    ),
                    None => format!("no portable extrinsics declaration. {}", advice(next)),
                };
                undeclared(run, "extrinsics", Subject::Runtime, outcome)
            }
            ExtrinsicsFailure::Address => Rule::Address.refusal(run, "signed_account", next),
        };
        return Err(error::converted(refusal));
    }
    if start <= *blocks.end() {
        return Err(Rule::Call.missing(view, start));
    }
    Ok(runs)
}

enum ExtrinsicsFailure {
    Call,
    Envelope(Option<Unread>),
    Address,
}

fn extension_at(
    view: &ReadView,
    block: u32,
    charge: &mut Charge,
) -> Result<Option<Held>, StoreError> {
    let (state, _) = code::state(block.max(1));
    let mut rows = view.declarations(Kind::Extension, "", "", state, charge)?;
    Ok(rows.pop().map(|(_, held)| held))
}

fn extrinsics_accepts(
    view: &ReadView,
    run: &Run,
    signer: bool,
    charge: &mut Charge,
) -> Result<bool, StoreError> {
    let Ok(outcomes) = &run.resolution else { return Ok(false) };
    if !Rule::Call.accepts(outcomes) {
        return Ok(false);
    }
    if !matches!(
        extension_at(view, *run.blocks.start(), charge)?,
        Some(Held::Typed { declared: Some(_), retained: _ })
    ) {
        return Ok(false);
    }
    Ok(!signer || Rule::Address.accepts(outcomes))
}

fn extrinsics_failure(
    view: &ReadView,
    run: &Run,
    signer: bool,
    charge: &mut Charge,
) -> Result<Option<ExtrinsicsFailure>> {
    let Ok(outcomes) = &run.resolution else {
        return Ok(Some(ExtrinsicsFailure::Call));
    };
    if !Rule::Call.accepts(outcomes) {
        return Ok(Some(ExtrinsicsFailure::Call));
    }
    let mut probe = charge.split(0);
    match extension_at(view, *run.blocks.start(), &mut probe)
        .map_err(error::external("extrinsics"))?
    {
        Some(Held::Typed { declared: Some(_), retained: _ }) => {}
        Some(held @ (Held::Unread(_) | Held::Untyped(Some(_)))) => {
            return Ok(Some(ExtrinsicsFailure::Envelope(held.reason().cloned())));
        }
        Some(Held::Typed { declared: None, retained: _ } | Held::Untyped(None)) | None => {
            return Ok(Some(ExtrinsicsFailure::Envelope(None)));
        }
    }
    if signer && !Rule::Address.accepts(outcomes) {
        return Ok(Some(ExtrinsicsFailure::Address));
    }
    Ok(None)
}

/// The stored failure at the runtime that typed the requested block.
pub(crate) fn failed(
    view: &ReadView,
    block: u32,
    written: &str,
    what: &str,
    reason: Option<&Unread>,
    charge: &mut Charge,
) -> Result<DataFusionError> {
    let Some(run) =
        view.runtime_runs(&(block..=block), charge).map_err(error::external("declarations"))?.pop()
    else {
        return Err(error::external("declarations")(StoreError::MissingMetadata { block }));
    };
    Ok(failed_run(&run, written, what, reason))
}

/// The stored failure at the post-state runtime holding at `block`.
pub(crate) fn failed_post_state(
    view: &ReadView,
    block: u32,
    written: &str,
    what: &str,
    reason: Option<&Unread>,
    charge: &mut Charge,
) -> Result<DataFusionError> {
    let Some(run) =
        view.post_state_runtime(block, charge).map_err(error::external("declarations"))?
    else {
        return Err(error::external("declarations")(StoreError::MissingMetadata { block }));
    };
    Ok(failed_run(&run, written, what, reason))
}

fn failed_run(run: &Run, written: &str, what: &str, reason: Option<&Unread>) -> DataFusionError {
    let (what, reason) = match reason {
        Some(reason) => (what, reason),
        None => {
            ("metadata", run.resolution.as_ref().expect_err("an unread runtime records its reason"))
        }
    };
    let outcome =
        format!("{what} this node does not read ({}).", reason.to_string().trim_end_matches('.'));
    error::converted(undeclared(run, written, Subject::Runtime, outcome))
}

fn outer(count: usize, what: &str, later: &str) -> String {
    match count {
        0 => format!("no type wrapping every pallet's {what}. {later}"),
        1.. => format!("{count} types wrapping every pallet's {what}. {later}"),
    }
}

fn unread(reason: &Unread, next: Option<u32>) -> String {
    format!("metadata this node does not read ({reason}). {}", advice(next))
}

fn advice(next: Option<u32>) -> String {
    match next {
        Some(first) => format!("Read blocks from {first} on."),
        None => String::from("No later runtime of this chain supplies the required declaration."),
    }
}
