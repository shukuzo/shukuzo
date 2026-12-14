//! The statements the node holds at once, and the order in which they give way to new ones.

use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::Arc;

use arrow_flight::FlightData;
use futures::{Stream, StreamExt as _};
use parking_lot::Mutex;
use tonic::Status;

use crate::error::Refusal;

/// A result's messages, as Flight sends them.
pub(crate) type Messages = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>;

/// The node's statement slots. A statement holds one from planning until its reader has its last
/// message; one whose reader is not reading gives its slot up to a new statement.
#[derive(Default)]
pub(crate) struct Slots(Mutex<Registry>);

#[derive(Default)]
struct Registry {
    slots: [Slot; crate::flight::SLOTS],
    /// Results parked so far; a parked result ranks by the count when it parked.
    parked: u64,
}

#[derive(Default)]
struct Slot {
    /// Advances with each statement the slot holds, so a former holder finds its place taken.
    generation: u64,
    occupancy: Occupancy,
}

#[derive(Default)]
enum Occupancy {
    #[default]
    Free,
    /// Planning, or making the next message its reader asked for.
    Working,
    /// A result not yet fetched, or one whose last message was handed over and the next not
    /// asked for.
    Parked { since: u64, messages: Messages },
}

impl Occupancy {
    /// The order in which a new statement takes the slot: a free one first, then the one parked
    /// longest. A slot at work is never taken.
    const fn rank(&self) -> Option<u64> {
        match self {
            Self::Free => Some(0),
            Self::Parked { since, messages: _ } => Some(*since),
            Self::Working => None,
        }
    }
}

impl Registry {
    /// The slot `claim` holds, unless a newer statement took it.
    fn held(&mut self, claim: &Claim) -> Option<&mut Slot> {
        self.slots.get_mut(claim.index).filter(|slot| slot.generation == claim.generation)
    }
}

impl Slots {
    /// A slot for a new statement whose pool holds `bytes`. Taking a parked slot drops its
    /// result before the statement plans, so at most `crate::flight::SLOTS` pools are held at
    /// once. With every slot at work, the statement is refused.
    pub(crate) fn claim(self: &Arc<Self>, bytes: usize) -> Result<Claim, Status> {
        let mut registry = self.0.lock();
        let taken = registry
            .slots
            .iter_mut()
            .enumerate()
            .filter_map(|(index, slot)| slot.occupancy.rank().map(|rank| (rank, index, slot)))
            .min_by_key(|(rank, _, _)| *rank);
        let Some((_, index, slot)) = taken else { return Err(Status::from(Refusal::full(bytes))) };
        slot.generation += 1;
        let generation = slot.generation;
        let given_up = core::mem::replace(&mut slot.occupancy, Occupancy::Working);
        drop(registry);
        drop(given_up);
        Ok(Claim { slots: Arc::clone(self), index, generation })
    }
}

/// One slot held for one statement. Dropping it frees the slot, unless a newer statement took it.
#[clippy::has_significant_drop]
pub(crate) struct Claim {
    slots: Arc<Slots>,
    index: usize,
    generation: u64,
}

impl Claim {
    /// Leaves `messages` in the slot until their reader asks for the next one, ranked after every
    /// message handed over before.
    pub(crate) fn park(&self, messages: Messages) {
        let mut registry = self.slots.0.lock();
        registry.parked += 1;
        let since = registry.parked;
        let slot = registry.held(self).expect("a slot at work stays its holder's");
        slot.occupancy = Occupancy::Parked { since, messages };
    }

    /// The parked messages, back at work for their reader; `None` once a newer statement took
    /// the slot.
    pub(crate) fn resume(&self) -> Option<Messages> {
        let mut registry = self.slots.0.lock();
        let slot = registry.held(self)?;
        let Occupancy::Parked { since: _, messages } =
            core::mem::replace(&mut slot.occupancy, Occupancy::Working)
        else {
            unreachable!("only the holder of a parked result resumes it")
        };
        Some(messages)
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        // reason: the freed result drops after the lock is released.
        let _ = {
            let mut registry = self.slots.0.lock();
            registry.held(self).map(|slot| core::mem::replace(&mut slot.occupancy, Occupancy::Free))
        };
    }
}

/// A result being fetched. It keeps its slot at work while it makes a message and parks it once
/// the message is handed over, so a reader that stops reading is the first to give way.
pub(crate) struct Reading(Fetch);

enum Fetch {
    Parked(Claim),
    Working { claim: Claim, messages: Messages },
    Ended,
}

impl Reading {
    /// The fetch of `messages`, the result `claim` holds, resumed for its reader.
    pub(crate) const fn new(claim: Claim, messages: Messages) -> Self {
        Self(Fetch::Working { claim, messages })
    }
}

impl Stream for Reading {
    type Item = Result<FlightData, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let (claim, mut messages) = match core::mem::replace(&mut self.0, Fetch::Ended) {
            Fetch::Parked(claim) => {
                let Some(messages) = claim.resume() else {
                    return Poll::Ready(Some(Err(Status::from(Refusal::unread()))));
                };
                (claim, messages)
            }
            Fetch::Working { claim, messages } => (claim, messages),
            Fetch::Ended => return Poll::Ready(None),
        };
        let polled = messages.poll_next_unpin(cx);
        match polled {
            Poll::Ready(Some(_)) => {
                claim.park(messages);
                self.0 = Fetch::Parked(claim);
            }
            Poll::Pending => self.0 = Fetch::Working { claim, messages },
            Poll::Ready(None) => {}
        }
        polled
    }
}
