//! A read states the missing declaration over the complete interval of its runtime.

use core::ops::RangeInclusive;

use arrow::datatypes::Field;
use datafusion::common::{DataFusionError, Result, TableReference};
use shukuzo_core::memory::Charge;
use shukuzo_store::StoreError;
use shukuzo_store::code::declared::{Held, Kind, Outcomes, Run, Runtime, Unread};

use crate::boundary::Client;
use crate::error::{self, SqlError};

#[derive(Clone, Copy)]
pub(crate) enum Rule {
    Events,
    Account,
    Call,
}

fn join(names: &[String], conjunction: &str) -> String {
    let (last, rest) = names.split_last().expect("several matches have a last name");
    format!("{} {conjunction} {last}", rest.join(", "))
}

impl Rule {
    pub(crate) fn resolve(
        self,
        client: &Client,
        block: u32,
        written: &dyn core::fmt::Display,
        charge: &mut Charge,
    ) -> Result<Run> {
        let Some(run) =
            client.runtime_runs(block..=block).map_err(error::remote("declarations"))?.pop()
        else {
            return Err(self.missing(client, block));
        };
        crate::table::retain(&run, charge)?;
        self.check(client, &run, written)?;
        Ok(run)
    }

    pub(crate) fn check(
        self,
        client: &Client,
        run: &Run,
        written: &dyn core::fmt::Display,
    ) -> Result<()> {
        if run.resolution.as_ref().is_ok_and(|outcomes| self.accepts(outcomes)) {
            return Ok(());
        }
        Err(self.rejected(client, run, written)?)
    }

    pub(crate) fn refusal(
        self,
        run: &Run,
        written: &dyn core::fmt::Display,
        next: Option<u32>,
    ) -> SqlError {
        let outcome = match &run.resolution {
            Ok(outcomes) => self.reason(outcomes, next),
            Err(reason) => unread(reason, next),
        };
        undeclared(run, written, outcome)
    }

    fn rejected(
        self,
        client: &Client,
        run: &Run,
        written: &dyn core::fmt::Display,
    ) -> Result<DataFusionError> {
        let start = run.blocks.end().saturating_add(1);
        let runs = client.runtime_runs(start..=u32::MAX).map_err(error::remote("declarations"))?;
        let next = runs
            .iter()
            .find(|later| later.resolution.as_ref().is_ok_and(|outcomes| self.accepts(outcomes)))
            .map(|later| *later.blocks.start());
        Ok(error::converted(self.refusal(run, written, next)))
    }

    fn accepts(self, outcomes: &Outcomes) -> bool {
        match self {
            Self::Events => outcomes.outer.events.len() == 1 && outcomes.event().is_some(),
            Self::Account => outcomes.accounts.len() == 1,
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
                    format!("{} storage entries holding its event records, {listed}.", names.len())
                }
            },
            Self::Account => {
                let later = match next {
                    Some(first) => {
                        format!("The next runtime declaring one starts at block {first}.")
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
            Self::Call => outer(outcomes.outer.calls.len(), "calls", &later),
        }
    }

    fn missing(self, client: &Client, block: u32) -> DataFusionError {
        let operation = match self {
            Self::Events | Self::Account => "events",
            Self::Call => "extrinsics",
        };
        missing_runtime(client, operation, block)
    }
}

fn missing_runtime(client: &Client, operation: &'static str, block: u32) -> DataFusionError {
    let error = match client.selection(block) {
        Ok((_, Runtime::Missing)) => StoreError::MissingMetadata { block },
        Ok((_, Runtime::Read(_) | Runtime::Unread(_))) => StoreError::RecordMismatch,
        Err(error) => return error.into_error().context(operation),
    };
    error::external(operation)(error)
}

fn undeclared(run: &Run, written: &dyn core::fmt::Display, outcome: String) -> SqlError {
    SqlError::Undeclared {
        written: format!("{written}").into_boxed_str(),
        first: *run.blocks.start(),
        last: *run.blocks.end(),
        spec: run.spec,
        outcome: outcome.into_boxed_str(),
    }
}

pub(crate) fn arity(name: &str, arity: usize) -> DataFusionError {
    let inputs = if arity == 1 { "input" } else { "inputs" };
    DataFusionError::Plan(format!(
        "{name} declares {arity} {inputs} and takes one optional named block or timestamp"
    ))
}

pub(crate) fn argument(field: &Field) -> DataFusionError {
    DataFusionError::Plan(format!(
        "argument {} cannot be encoded as {}",
        field.name(),
        field.data_type()
    ))
}

/// Where a name absent at the selected point was declared.
pub(crate) fn absent<Spans: Iterator<Item = RangeInclusive<u32>>>(
    name: &TableReference,
    block: u32,
    empty: Option<&str>,
    spans: Spans,
) -> DataFusionError {
    let mut spans = spans.peekable();
    let mut declared = Vec::new();
    // Bound: each pass consumes at least one declaration span until none remain.
    while let Some(span) = spans.next() {
        let (start, mut end) = span.into_inner();
        // Bound: each iteration consumes one overlapping declaration from the sorted list.
        while let Some(next) = spans.next_if(|next| *next.start() <= end.saturating_add(1)) {
            end = end.max(*next.end());
        }
        declared.push(format!("{start} to {end}"));
    }
    if declared.is_empty() {
        return DataFusionError::Plan(format!("no runtime of the chain declares {name}"));
    }
    let intervals = declared.join(", ");
    let reason = match empty {
        Some(kind) => format!(": the runtime's metadata there declares no {kind}"),
        None => String::new(),
    };
    DataFusionError::Plan(format!(
        "{name} is not declared at block {block}{reason}. It is declared over blocks {intervals}."
    ))
}

pub(crate) fn payload(
    name: &TableReference,
    member: &[String],
    selected: RangeInclusive<u32>,
    previous: u32,
    earlier: (u32, String),
    later: (u32, String),
) -> DataFusionError {
    let ((old, before), (new, after)) = (earlier, later);
    let path: String = member.iter().flat_map(|segment| [".", segment.as_str()]).collect();
    let first = selected.start();
    let last = selected.end();
    DataFusionError::Plan(format!(
        "{name}{path}: the declaration at block {previous} is {before} (spec {old}), incompatible with {after} (spec {new}) over blocks {first} to {last}."
    ))
}

pub(crate) fn column(
    written: &dyn core::fmt::Display,
    blocks: RangeInclusive<u32>,
    reason: core::fmt::Arguments<'_>,
    missing: &str,
    next: Option<&str>,
) -> DataFusionError {
    let first = blocks.start();
    let last = blocks.end();
    let message = match next {
        Some(next) => format!("{written}: {reason}. Blocks {first}..={last} {missing}. {next}"),
        None => format!("{written}: {reason}. Blocks {first}..={last} {missing}."),
    };
    error::converted(SqlError::ColumnBound(message.into_boxed_str()))
}

/// An unreadable envelope prevents reading its fields, but not the positions in a body.
pub(crate) fn envelope(
    client: &Client,
    block: u32,
    written: &str,
    held: &Held,
) -> Result<DataFusionError> {
    let Some(run) = client.runtime_runs(block..=block).map_err(error::remote("extrinsics"))?.pop()
    else {
        return Ok(Rule::Call.missing(client, block));
    };
    let reason = match (&run.resolution, held) {
        (Err(reason), _) => format!("metadata this node does not read ({reason})"),
        (Ok(_), Held::Unread(reason)) => format!("an envelope this node does not read ({reason})"),
        (Ok(_), Held::Typed { declared: None, retained: _ } | Held::Untyped(_)) => {
            String::from("no portable extrinsics declaration")
        }
        (Ok(_), Held::Typed { declared: Some(_), retained: _ }) => {
            unreachable!("a readable envelope has a declaration")
        }
    };
    let mut next = None;
    let start = run.blocks.end().saturating_add(1);
    let later = client.runtime_runs(start..=u32::MAX).map_err(error::remote("extrinsics"))?;
    for candidate in later {
        let first = *candidate.blocks.start();
        let rows = client
            .declaration_runs(Kind::Extension, String::new(), String::new(), first..=first)
            .map_err(error::remote("extrinsics"))?;
        if matches!(rows.last(), Some((_, Held::Typed { declared: Some(_), retained: _ }))) {
            next = Some(first);
            break;
        }
    }
    let next = next.map(|first| format!("The next readable envelope starts at block {first}."));
    Ok(column(
        &written,
        run.blocks,
        format_args!("runtime {} declares {reason}", run.spec),
        "have no readable extrinsic envelope",
        next.as_deref(),
    ))
}

/// The stored failure at the runtime that typed the requested block.
pub(crate) fn failure(
    client: &Client,
    block: u32,
    written: &dyn core::fmt::Display,
    what: &str,
    reason: Option<&Unread>,
    charge: &mut Charge,
) -> Result<DataFusionError> {
    let Some(run) =
        client.runtime_runs(block..=block).map_err(error::remote("declarations"))?.pop()
    else {
        return Err(missing_runtime(client, "declarations", block));
    };
    crate::table::retain(&run, charge)?;
    Ok(failed_run(&run, written, what, reason))
}

/// The stored failure at the post-state runtime holding at `block`.
pub(crate) fn failed_post_state(
    client: &Client,
    block: u32,
    written: &dyn core::fmt::Display,
    what: &str,
    reason: Option<&Unread>,
    charge: &mut Charge,
) -> Result<DataFusionError> {
    let Some(run) = client.post_state_runtime(block).map_err(error::remote("declarations"))? else {
        return Err(error::external("declarations")(StoreError::RecordMismatch));
    };
    crate::table::retain(&run, charge)?;
    Ok(failed_run(&run, written, what, reason))
}

pub(crate) fn failed_run(
    run: &Run,
    written: &dyn core::fmt::Display,
    what: &str,
    reason: Option<&Unread>,
) -> DataFusionError {
    let (what, reason) = match reason {
        Some(reason) => (what, reason),
        None => {
            ("metadata", run.resolution.as_ref().expect_err("an unread runtime records its reason"))
        }
    };
    let reason_text = format!("{reason}");
    let outcome =
        format!("{what} this node does not read ({}).", reason_text.trim_end_matches('.'));
    error::converted(undeclared(run, written, outcome))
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
        Some(first) => format!("The next readable runtime starts at block {first}."),
        None => String::from("No later runtime of this chain supplies the required declaration."),
    }
}
