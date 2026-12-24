//! Received changes files: the files of the cursor's file range and the two above it, fetched in
//! parts over history's protocol into history's `received/`, which is emptied at start.
//!
//! The providers are the reserved nodes and the peers the DHT names under history's key, looked up
//! at start and again while a range waits for one. A range has one provider at a time and a
//! provider sends one part at a time. The reserved nodes are asked first. A provider whose request
//! failed waits as long as a request may take and is asked after those that did not fail, the one
//! that failed first before the others; asked for the same range again, it goes on from the last
//! part it sent. A provider without the whole file of a range is not asked for that range again. An
//! answer of the wrong size and a file the cursor refuses refuse their provider for the run.
//! Nothing about a provider outlives the run or reaches the network's reputation.

use core::error;
use core::time::Duration;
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
use tokio::time::Instant;

use crate::cli::logging::event::Receiving;
use crate::history;
use crate::warp::WarpError;

/// The ranges with received files: the cursor's and the two above it.
const RANGES: u32 = 3;
/// The least time between two lookups. One takes about half of it.
const LOOKUP: Duration = Duration::from_secs(60);

/// The answer `peer` gave to the request for a part of `range`'s file.
struct Part {
    range: u32,
    peer: PeerId,
    response: Result<(Vec<u8>, ProtocolName), RequestFailure>,
}

/// The ranges with received files, the providers they are fetched from and the requests in flight.
pub(crate) struct Files {
    service: Arc<dyn NetworkService>,
    protocol: ProtocolName,
    key: KademliaKey,
    directory: PathBuf,
    /// The reserved nodes and the providers found.
    providers: BTreeMap<PeerId, Standing>,
    reserved: BTreeSet<PeerId>,
    /// When the last lookup started.
    looked_up: Instant,
    ranges: BTreeMap<u32, Range>,
    requests: FuturesUnordered<BoxFuture<'static, Part>>,
    events: BoxStream<'static, Event>,
}

/// What a provider can be asked for, the least the first to ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Standing {
    Idle,
    /// Its last request failed then.
    Failed(Instant),
    /// It was asked for a part of this range's file.
    Sending(u32),
    Refused,
}

impl Standing {
    fn ready(self) -> bool {
        match self {
            Self::Idle => true,
            Self::Failed(at) => at.elapsed() >= history::TIMEOUT,
            Self::Sending(_) | Self::Refused => false,
        }
    }
}

struct Range {
    /// The providers without its whole file.
    lacking: BTreeSet<PeerId>,
    held: Held,
}

/// What a range has of its file.
enum Held {
    Nothing,
    Parts(Fetching),
    /// The file and its provider.
    Complete((PathBuf, PeerId)),
}

impl Range {
    /// The provider of what the range has.
    fn provider(&self) -> Option<PeerId> {
        match &self.held {
            Held::Nothing => None,
            Held::Parts(fetching) => Some(fetching.provider),
            Held::Complete((_, provider)) => Some(*provider),
        }
    }

    /// Deletes what the range has.
    fn clear(&mut self) -> io::Result<()> {
        match core::mem::replace(&mut self.held, Held::Nothing) {
            Held::Nothing => Ok(()),
            Held::Parts(fetching) => fs::remove_file(fetching.path),
            Held::Complete((path, _)) => fs::remove_file(path),
        }
    }
}

/// One provider's file of a range, written as its parts arrive.
struct Fetching {
    provider: PeerId,
    path: PathBuf,
    file: fs::File,
    /// The length the first answer gave.
    length: Option<u32>,
    offset: u32,
}

/// What an answer makes of its fetch.
enum Written {
    /// The next part starts at the offset.
    Part(u32),
    Whole,
    /// The provider has no whole file, or not the one it began.
    Lacking,
    Wrong(WrongSize),
}

impl Fetching {
    /// Writes the part `answer` carries, where it is the size its length and the offset make
    /// and the length is the first answer's.
    fn write(&mut self, answer: &[u8]) -> io::Result<Written> {
        let Some((length, bytes)) = answer.split_first_chunk() else {
            return Ok(Written::Wrong(WrongSize {
                bytes: answer.len(),
                expected: size_of::<u32>(),
            }));
        };
        let length = u32::from_le_bytes(*length);
        let count = history::count(length, self.offset);
        let part = crate::cast::widen_u32_to_usize(count);
        if bytes.len() != part {
            let expected = size_of::<u32>() + part;
            return Ok(Written::Wrong(WrongSize { bytes: answer.len(), expected }));
        }
        if length == 0 || self.length.is_some_and(|first| first != length) {
            return Ok(Written::Lacking);
        }
        self.length = Some(length);
        self.file.write_all_at(bytes, u64::from(self.offset))?;
        self.offset += count;
        Ok(if self.offset < length { Written::Part(self.offset) } else { Written::Whole })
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
    /// No file yet of history's `protocol` through `service`, with `directory` emptied and the
    /// first lookup started.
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
        let mut files = Self {
            service,
            protocol: protocol.clone(),
            key: history::key(protocol),
            directory,
            providers: reserved.iter().map(|node| (*node, Standing::Idle)).collect(),
            reserved: reserved.into_iter().collect(),
            looked_up: Instant::now(),
            ranges: BTreeMap::new(),
            requests: FuturesUnordered::new(),
            events,
        };
        files.look_up();
        Ok(files)
    }

    /// The complete file of `range` and its provider.
    pub(crate) fn complete(&self, range: u32) -> Option<&(PathBuf, PeerId)> {
        match &self.ranges.get(&range)?.held {
            Held::Complete(file) => Some(file),
            Held::Nothing | Held::Parts(_) => None,
        }
    }

    /// The providers sending a part of a file.
    pub(crate) fn sending(&self) -> usize {
        self.providers.values().filter(|standing| matches!(standing, Standing::Sending(_))).count()
    }

    /// Follows the cursor into range `cursor`, the target in range `last`: drops the ranges below
    /// it with their files, and asks a provider for each range without a complete file that no
    /// provider is sending.
    pub(crate) fn follow(&mut self, cursor: u32, last: u32) -> io::Result<()> {
        let kept = self.ranges.split_off(&cursor);
        for mut left in core::mem::replace(&mut self.ranges, kept).into_values() {
            left.clear()?;
        }
        for number in cursor..=last.min(cursor + RANGES - 1) {
            let range = self
                .ranges
                .entry(number)
                .or_insert(Range { lacking: BTreeSet::new(), held: Held::Nothing });
            let sent = self.providers.values().any(|&held| held == Standing::Sending(number));
            if sent || matches!(range.held, Held::Complete(_)) {
                continue;
            }
            let next = (self.providers.iter())
                .filter(|(provider, standing)| {
                    standing.ready() && !range.lacking.contains(provider)
                })
                .min_by_key(|(provider, standing)| (**standing, !self.reserved.contains(provider)))
                .map(|(provider, _)| *provider);
            match next {
                Some(provider) => self.start(number, &provider)?,
                None if self.looked_up.elapsed() >= LOOKUP => self.look_up(),
                None => {}
            }
        }
        Ok(())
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

    /// Refuses `provider` for the run over its file of `range`, for `reason`: what the ranges have
    /// of it goes.
    pub(crate) fn refuse(
        &mut self,
        range: u32,
        provider: &PeerId,
        reason: &(dyn error::Error + 'static),
    ) -> io::Result<()> {
        Receiving::Refused { peer: &format!("{provider}"), range, reason }.emit();
        let _ = self.providers.insert(*provider, Standing::Refused);
        for followed in self.ranges.values_mut() {
            if followed.provider().as_ref() == Some(provider) {
                followed.clear()?;
            }
        }
        Ok(())
    }

    /// Asks the DHT for the providers of history's key, and for the addresses of those whose last
    /// request failed: a record may name none, or old ones.
    fn look_up(&mut self) {
        self.looked_up = Instant::now();
        self.service.get_providers(self.key.clone());
        for (provider, standing) in &self.providers {
            if matches!(standing, Standing::Failed(_)) {
                self.service.find_closest_peers(*provider);
            }
        }
    }

    /// Adds the providers the DHT names under history's key.
    fn discovered(&mut self, event: Event) {
        if let Event::Dht(DhtEvent::ProvidersFound(key, providers)) = event
            && key == self.key
        {
            for provider in providers {
                let _ = self.providers.entry(provider).or_insert(Standing::Idle);
            }
        }
    }

    /// Writes the part an answer carries and asks for the next. An answer of a provider refused
    /// since it was asked is dropped, as is one for a range the cursor has left.
    fn answered(&mut self, part: Part) -> io::Result<()> {
        let Part { range: number, peer, response } = part;
        let Some(standing) = self.providers.get_mut(&peer) else { return Ok(()) };
        if *standing != Standing::Sending(number) {
            return Ok(());
        }
        let Ok((answer, _)) = response else {
            *standing = Standing::Failed(Instant::now());
            return Ok(());
        };
        *standing = Standing::Idle;
        let Some(range) = self.ranges.get_mut(&number) else { return Ok(()) };
        let Held::Parts(fetching) = &mut range.held else { return Ok(()) };
        match fetching.write(&answer)? {
            Written::Part(offset) => self.send(number, &peer, offset),
            Written::Whole => {
                let path = core::mem::take(&mut fetching.path);
                range.held = Held::Complete((path, peer));
            }
            Written::Lacking => {
                let _ = range.lacking.insert(peer);
                range.clear()?;
            }
            Written::Wrong(wrong) => self.refuse(number, &peer, &wrong)?,
        }
        Ok(())
    }

    /// Asks `provider` for the file of range `number`, from where its last part ended if the range
    /// has parts of it.
    fn start(&mut self, number: u32, provider: &PeerId) -> io::Result<()> {
        let range = self.ranges.get_mut(&number).expect("a fetched range is followed");
        let offset = match &range.held {
            Held::Parts(fetching) if fetching.provider == *provider => fetching.offset,
            Held::Nothing | Held::Parts(_) | Held::Complete(_) => {
                range.clear()?;
                let path = self.directory.join(format!("{number}-{provider}"));
                let file = fs::File::create_new(&path)?;
                range.held = Held::Parts(Fetching {
                    provider: *provider,
                    path,
                    file,
                    length: None,
                    offset: 0,
                });
                0
            }
        };
        self.send(number, provider, offset);
        Ok(())
    }

    /// Asks `provider` for the part of `range`'s file from `offset`, dialling it if not connected.
    fn send(&mut self, range: u32, provider: &PeerId, offset: u32) {
        let peer = *provider;
        let service = Arc::clone(&self.service);
        let protocol = self.protocol.clone();
        let payload = (range, offset).encode();
        let _ = self.providers.insert(peer, Standing::Sending(range));
        self.requests.push(Box::pin(async move {
            let response =
                service.request(peer, protocol, payload, None, IfDisconnected::TryConnect).await;
            Part { range, peer, response }
        }));
    }
}

#[cfg(test)]
mod tests;
