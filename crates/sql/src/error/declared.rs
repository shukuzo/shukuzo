//! A read states the missing declaration over the complete interval of its runtime.

use core::ops::RangeInclusive;

use datafusion::common::{DataFusionError, Result};
use shukuzo_core::schema::declaration::Address;
use shukuzo_store::code::declared::{Outcomes, Run, Unread};
use shukuzo_store::{ReadView, StoreError};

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
    ) -> Result<Vec<Run>> {
        let runs = view.runtime_runs(blocks).map_err(error::external("declarations"))?;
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
            view.visit_runtimes(&(start..=u32::MAX), |later| {
                if later.resolution.as_ref().is_ok_and(|outcomes| self.accepts(outcomes)) {
                    next = Some(*later.blocks.start());
                    return false;
                }
                true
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

/// The stored failure at the runtime that typed the requested block.
pub(crate) fn failed(
    view: &ReadView,
    block: u32,
    written: &str,
    what: &str,
    reason: Option<&Unread>,
) -> Result<DataFusionError> {
    let Some(run) =
        view.runtime_runs(&(block..=block)).map_err(error::external("declarations"))?.pop()
    else {
        return Err(error::external("declarations")(StoreError::MissingMetadata { block }));
    };
    let (what, reason) = match reason {
        Some(reason) => (what, reason),
        None => {
            ("metadata", run.resolution.as_ref().expect_err("an unread runtime records its reason"))
        }
    };
    let outcome =
        format!("{what} this node does not read ({}).", reason.to_string().trim_end_matches('.'));
    Ok(error::converted(undeclared(&run, written, Subject::Runtime, outcome)))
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
