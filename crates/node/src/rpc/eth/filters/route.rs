use std::time::Instant;

use sp_blockchain::HeaderBackend as _;
use sp_core::H256;

use crate::rpc::eth::{EthError, logs};
use crate::rpc::{RpcError, RuntimeCalls};

#[derive(Clone, Copy)]
pub(crate) struct Head {
    pub number: u32,
    pub hash: H256,
}

const _: () = assert!(
    size_of::<Head>() == size_of::<u32>() + size_of::<H256>(),
    "a route head occupies only its block number and hash",
);

impl Head {
    pub(crate) fn best(calls: &RuntimeCalls) -> Self {
        let info = calls.client.info();
        Self { number: info.best_number, hash: info.best_hash }
    }

    fn parent(&self, calls: &RuntimeCalls) -> Result<Self, RpcError> {
        let Some(number) = self.number.checked_sub(1) else {
            return Err(RpcError::from(EthError::Internal(
                "log routes do not share a genesis block",
            )));
        };
        let header = calls
            .client
            .header(self.hash)
            .map_err(|source| EthError::Read {
                message: "Fetch filter route header failed",
                source: Box::new(source),
            })?
            .ok_or(EthError::MissingHeader)?;
        Ok(Self { number, hash: header.parent_hash })
    }
}

pub(crate) struct Route {
    pub retracted: Vec<Head>,
    pub enacted: Vec<Head>,
}

impl Route {
    /// Lowest height this consumer delivered on the surviving branch. A reorg below the
    /// subscription point can enact earlier heights for the first time.
    pub(crate) fn delivered(&self, previous: Option<u32>) -> Option<u32> {
        let surviving =
            previous.filter(|first| self.retracted.last().is_none_or(|head| head.number > *first));
        surviving.into_iter().chain(self.enacted.first().map(|head| head.number)).min()
    }
}

/// A lease remembers its last delivered hash. Admit each step before growing its route, including
/// a same-height reorganisation that a height difference would put at zero bytes.
pub(crate) fn to(
    calls: &RuntimeCalls,
    previous: Option<&Head>,
    next: &Head,
    floor: u32,
    maximum: usize,
    clock: fn() -> Instant,
) -> Result<Route, RpcError> {
    let mut route = Route { retracted: Vec::new(), enacted: Vec::new() };
    let start = clock();
    let mut current = previous.copied();
    let mut best = *next;
    // Bound: Each step descends at least one branch toward a common head or the floor.
    loop {
        if current.is_some_and(|head| head.hash == best.hash) {
            break;
        }
        let old = current.filter(|head| head.number >= floor && head.number >= best.number);
        let add = best.number >= floor && current.is_none_or(|head| best.number >= head.number);
        if old.is_none() && !add {
            break;
        }
        logs::timed(start, clock())?;
        let count = route.enacted.len()
            + route.retracted.len()
            + usize::from(old.is_some())
            + usize::from(add);
        if count > maximum / size_of::<Head>() {
            return Err(RpcError::from(EthError::Internal(
                "filter route exceeds the request byte limit",
            )));
        }
        if let Some(head) = old {
            route.retracted.push(head);
            current = if head.number == 0 { None } else { Some(head.parent(calls)?) };
        }
        if add {
            route.enacted.push(best);
            if best.number == 0 {
                break;
            }
            best = best.parent(calls)?;
        }
    }
    route.enacted.reverse();
    Ok(route)
}
