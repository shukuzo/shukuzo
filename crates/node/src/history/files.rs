//! Received changes files: the files of the cursor's file range and the two above it, fetched in
//! parts over history's protocol into history's `received/`, which is emptied at start.
//!
//! A range's candidates, in order: the providers whose file replayed to its range's end in this
//! run, the connected peers, reserved nodes first, and the providers the DHT names, looked up once
//! per range when no candidate is left. A range has at most one fetch by a known provider and,
//! while no other serves it, one by a peer not yet known; a provider sends one part at a time. The
//! first complete file of a range is replayed and its other fetch dropped, and a range the cursor
//! has left drops its fetches and files. A failed request is sent once more and a second failure
//! drops the fetch and the provider's standing: the provider is asked after the others and the
//! files it holds give it no standing, until the rows of a file it completes after that commit
//! its range's last block; a changed length, 0 included, drops the fetch; an answer of the wrong
//! size and a file the cursor refuses refuse their provider for the run. A peer is asked for a
//! range once. Nothing about peers outlives the run or reaches the network's reputation.

use core::error;
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::FileExt as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::{fs, io};

use futures::StreamExt as _;
use futures::future::{BoxFuture, Either};
use futures::stream::{BoxStream, FuturesUnordered};
use parity_scale_codec::Encode as _;
use sc_network::service::traits::NetworkService;
use sc_network::{
    DhtEvent, Event, IfDisconnected, KademliaKey, PeerId, ProtocolName, RequestFailure,
};

use crate::cli::logging::event::Receiving;
use crate::fetch::Latencies;
use crate::warp::WarpError;

/// The ranges with received files: the cursor's and the two above it.
const RANGES: u32 = 3;

/// The answer `peer` gave to the request for a part of `range`'s file.
struct Part {
    range: u32,
    peer: PeerId,
    response: Result<(Vec<u8>, ProtocolName), RequestFailure>,
}

/// The fetches of the ranges with received files, the providers they ask and the requests in
/// flight.
pub(crate) struct Files {
    service: Arc<dyn NetworkService>,
    protocol: ProtocolName,
    key: KademliaKey,
    directory: PathBuf,
    reserved: BTreeSet<PeerId>,
    /// The providers whose file replayed to its range's end and that have not failed since.
    known: BTreeSet<PeerId>,
    /// The providers whose request failed twice, until the rows of a file they complete after it
    /// commit its range's last block.
    failed: BTreeSet<PeerId>,
    refused: BTreeSet<PeerId>,
    /// The providers the DHT named.
    found: BTreeSet<PeerId>,
    /// The peers with a request in flight.
    sending: BTreeSet<PeerId>,
    ranges: BTreeMap<u32, Range>,
    requests: FuturesUnordered<BoxFuture<'static, Part>>,
    events: BoxStream<'static, Event>,
}

struct Range {
    asked: BTreeSet<PeerId>,
    /// The fetch by a known provider.
    known: Option<Fetching>,
    /// The fetch by a peer not yet known.
    new: Option<Fetching>,
    complete: Option<Held>,
    looked_up: bool,
}

impl Range {
    const EMPTY: Self =
        Self { asked: BTreeSet::new(), known: None, new: None, complete: None, looked_up: false };
}

/// A range's first complete file.
struct Held {
    /// The file and its provider.
    file: (PathBuf, PeerId),
    /// Whether its rows committing its range's last block give its provider standing: it
    /// completed after its provider's last second failure.
    credit: bool,
}

/// One provider's file of a range, written as its parts arrive.
struct Fetching {
    provider: PeerId,
    path: PathBuf,
    file: fs::File,
    /// The length the first answer gave.
    length: Option<u32>,
    offset: u32,
    /// Whether the request in flight is the resend of a failed one.
    resent: bool,
}

/// What follows a fetch's answer.
enum After {
    /// The request for the part from the offset.
    Send(u32),
    Drop,
    /// The second failure of a request: the fetch goes and its provider is demoted.
    Fail,
    Complete,
    Refuse(WrongSize),
}

impl Fetching {
    /// Writes the part `answer` carries, where it is the size its length and the offset make
    /// and the length is the first answer's.
    fn write(&mut self, answer: &[u8]) -> io::Result<After> {
        let Some((length, bytes)) = answer.split_first_chunk() else {
            return Ok(After::Refuse(WrongSize {
                bytes: answer.len(),
                expected: size_of::<u32>(),
            }));
        };
        let length = u32::from_le_bytes(*length);
        let count = crate::history::count(length, self.offset);
        let part = crate::cast::widen_u32_to_usize(count);
        if bytes.len() != part {
            let expected = size_of::<u32>() + part;
            return Ok(After::Refuse(WrongSize { bytes: answer.len(), expected }));
        }
        if length == 0 || self.length.is_some_and(|first| first != length) {
            return Ok(After::Drop);
        }
        self.length = Some(length);
        self.file.write_all_at(bytes, u64::from(self.offset))?;
        self.offset += count;
        self.resent = false;
        Ok(if self.offset < length { After::Send(self.offset) } else { After::Complete })
    }
}

/// An answer of `bytes` bytes where its length and offset make `expected`.
#[derive(Debug)]
struct WrongSize {
    bytes: usize,
    expected: usize,
}

impl core::fmt::Display for WrongSize {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let Self { bytes, expected } = self;
        write!(f, "an answer of {bytes} bytes where {expected} were due")
    }
}

impl error::Error for WrongSize {}

impl Files {
    /// No fetch yet of history's `protocol` through `service`, with `directory` emptied.
    pub(crate) async fn open(
        service: Arc<dyn NetworkService>,
        protocol: &ProtocolName,
        directory: PathBuf,
    ) -> Result<Self, WarpError> {
        fs::create_dir_all(&directory)?;
        for entry in fs::read_dir(&directory)? {
            fs::remove_file(entry?.path())?;
        }
        let reserved = service.reserved_peers().await.map_err(|()| WarpError::Stopped)?;
        let events = service.event_stream("history-files");
        Ok(Self {
            service,
            protocol: protocol.clone(),
            key: crate::history::key(protocol),
            directory,
            reserved: reserved.into_iter().collect(),
            known: BTreeSet::new(),
            failed: BTreeSet::new(),
            refused: BTreeSet::new(),
            found: BTreeSet::new(),
            sending: BTreeSet::new(),
            ranges: BTreeMap::new(),
            requests: FuturesUnordered::new(),
            events,
        })
    }

    /// The complete file of `range` and its provider.
    pub(crate) fn complete(&self, range: u32) -> Option<&(PathBuf, PeerId)> {
        Some(&self.ranges.get(&range)?.complete.as_ref()?.file)
    }

    /// The peers sending a part of a file.
    pub(crate) fn sending(&self) -> usize {
        self.sending.len()
    }

    /// Follows the cursor into range `cursor`, the target in range `last`: drops the ranges below
    /// it with their files, and starts the fetches the idle providers and the `connected` peers
    /// take.
    pub(crate) fn follow(
        &mut self,
        cursor: u32,
        last: u32,
        connected: &Latencies,
    ) -> io::Result<()> {
        let kept = self.ranges.split_off(&cursor);
        for left in core::mem::replace(&mut self.ranges, kept).into_values() {
            if let Some(Held { file: (path, _), credit: _ }) = left.complete {
                fs::remove_file(path)?;
            }
            for fetching in [left.known, left.new].into_iter().flatten() {
                fs::remove_file(fetching.path)?;
            }
        }
        for range in cursor..=last.min(cursor + RANGES - 1) {
            let _ = self.ranges.entry(range).or_insert(Range::EMPTY);
        }
        let idle: Vec<PeerId> = self.known.difference(&self.sending).copied().collect();
        for provider in idle {
            let open = self.ranges.iter().find(|(_, range)| {
                range.complete.is_none()
                    && range.known.is_none()
                    && !range.asked.contains(&provider)
            });
            if let Some((&range, _)) = open {
                self.start(range, &provider, |slots| &mut slots.known)?;
            }
        }
        let unserved: Vec<u32> = (self.ranges.iter())
            .filter(|(_, range)| {
                range.complete.is_none() && range.known.is_none() && range.new.is_none()
            })
            .map(|(&range, _)| range)
            .collect();
        for number in unserved {
            let asked = &self.ranges.get(&number).expect("an unserved range is followed").asked;
            let reserved = connected.keys().filter(|peer| self.reserved.contains(*peer));
            let others = connected.keys().filter(|peer| !self.reserved.contains(*peer));
            let candidate = (reserved.chain(others).chain(&self.found))
                .filter(|peer| !asked.contains(peer) && self.unasked(peer))
                .min_by_key(|peer| self.failed.contains(*peer))
                .copied();
            let range = self.ranges.get_mut(&number).expect("an unserved range is followed");
            match candidate {
                Some(peer) => self.start(number, &peer, |slots| &mut slots.new)?,
                None if !range.looked_up => {
                    range.looked_up = true;
                    self.service.get_providers(self.key.clone());
                }
                None => {}
            }
        }
        Ok(())
    }

    /// Gives `provider` standing for the run and ends its demotion, as the rows of its file of
    /// `range` committed the range's last block, where that file is still the range's and
    /// completed after the provider's last second failure.
    pub(crate) fn replayed(&mut self, range: u32, provider: &PeerId) {
        let Some(Held { file: (_, holder), credit }) =
            self.ranges.get(&range).and_then(|followed| followed.complete.as_ref())
        else {
            return;
        };
        if holder == provider && *credit {
            let _ = self.failed.remove(provider);
            let _ = self.known.insert(*provider);
        }
    }

    /// Applies the next answer to a part's request or network event; none once both have ended.
    pub(crate) async fn step(&mut self) -> Option<io::Result<()>> {
        let answers = self.requests.by_ref().map(Either::Left);
        let mut next = futures::stream::select(answers, self.events.by_ref().map(Either::Right));
        match next.next().await? {
            Either::Left(part) => Some(self.answered(part)),
            Either::Right(event) => {
                self.discovered(event);
                Some(Ok(()))
            }
        }
    }

    /// Refuses `provider` for the run over its file of `range`, for `reason`: its files and
    /// fetches go.
    pub(crate) fn refuse(
        &mut self,
        range: u32,
        provider: &PeerId,
        reason: &(dyn error::Error + 'static),
    ) -> io::Result<()> {
        Receiving::Refused { peer: &format!("{provider}"), range, reason }.emit();
        let _ = self.refused.insert(*provider);
        let _ = self.known.remove(provider);
        for followed in self.ranges.values_mut() {
            if followed.complete.as_ref().is_some_and(|held| held.file.1 == *provider)
                && let Some(Held { file: (path, _), credit: _ }) = followed.complete.take()
            {
                fs::remove_file(path)?;
            }
            for slot in [&mut followed.known, &mut followed.new] {
                if slot.as_ref().is_some_and(|fetching| fetching.provider == *provider)
                    && let Some(fetching) = slot.take()
                {
                    fs::remove_file(fetching.path)?;
                }
            }
        }
        Ok(())
    }

    /// Whether `peer` is neither a known provider, refused nor sending.
    fn unasked(&self, peer: &PeerId) -> bool {
        !self.known.contains(peer) && !self.refused.contains(peer) && !self.sending.contains(peer)
    }

    /// Notes the providers the DHT names under history's key.
    fn discovered(&mut self, event: Event) {
        if let Event::Dht(DhtEvent::ProvidersFound(key, providers)) = event
            && key == self.key
        {
            self.found.extend(providers);
        }
    }

    /// Writes the part an answer carries and asks for the next, or completes, resends or drops
    /// its fetch.
    fn answered(&mut self, part: Part) -> io::Result<()> {
        let Part { range: number, peer, response } = part;
        let _ = self.sending.remove(&peer);
        let Some(range) = self.ranges.get_mut(&number) else { return Ok(()) };
        let Some(slot) = [&mut range.known, &mut range.new]
            .into_iter()
            .find(|slot| slot.as_ref().is_some_and(|fetching| fetching.provider == peer))
        else {
            return Ok(());
        };
        let fetching = slot.as_mut().expect("the slot holds the peer's fetch");
        let after = match response {
            Ok((answer, _)) => fetching.write(&answer)?,
            Err(_) => {
                if core::mem::replace(&mut fetching.resent, true) {
                    After::Fail
                } else {
                    After::Send(fetching.offset)
                }
            }
        };
        match after {
            After::Send(offset) => self.send(number, &peer, offset),
            After::Drop => fs::remove_file(slot.take().expect("the slot holds the fetch").path)?,
            After::Fail => {
                fs::remove_file(slot.take().expect("the slot holds the fetch").path)?;
                let _ = self.known.remove(&peer);
                let _ = self.failed.insert(peer);
                for held in
                    self.ranges.values_mut().filter_map(|followed| followed.complete.as_mut())
                {
                    if held.file.1 == peer {
                        held.credit = false;
                    }
                }
            }
            After::Complete => {
                let path = slot.take().expect("the slot holds the peer's fetch").path;
                range.complete = Some(Held { file: (path, peer), credit: true });
                for other in [range.known.take(), range.new.take()].into_iter().flatten() {
                    fs::remove_file(other.path)?;
                }
            }
            After::Refuse(wrong) => self.refuse(number, &peer, &wrong)?,
        }
        Ok(())
    }

    /// Starts `provider`'s fetch of `range` in the slot `slot` selects.
    fn start<S: FnOnce(&mut Range) -> &mut Option<Fetching>>(
        &mut self,
        number: u32,
        provider: &PeerId,
        slot: S,
    ) -> io::Result<()> {
        let path = self.directory.join(format!("{number}-{provider}"));
        let file = fs::File::create_new(&path)?;
        let range = self.ranges.get_mut(&number).expect("a fetched range is followed");
        let _ = range.asked.insert(*provider);
        let fetching =
            Fetching { provider: *provider, path, file, length: None, offset: 0, resent: false };
        *slot(range) = Some(fetching);
        self.send(number, provider, 0);
        Ok(())
    }

    /// Asks `peer` for the part of `range`'s file from `offset`, dialling a peer not connected.
    fn send(&mut self, range: u32, peer: &PeerId, offset: u32) {
        let service = Arc::clone(&self.service);
        let protocol = self.protocol.clone();
        let payload = (range, offset).encode();
        let _ = self.sending.insert(*peer);
        let from = *peer;
        self.requests.push(Box::pin(async move {
            let response =
                service.request(from, protocol, payload, None, IfDisconnected::TryConnect).await;
            Part { range, peer: from, response }
        }));
    }
}

#[cfg(test)]
mod tests;
