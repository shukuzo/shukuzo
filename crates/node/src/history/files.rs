//! Received changes files: the files of the cursor's file range and the two above it, fetched in
//! parts over history's protocol into history's `received/`. A file has its range's name once it
//! is whole; the start keeps the whole files and removes everything else.
//!
//! The providers are the reserved nodes and the peers the DHT names under history's key, looked up
//! at start and again while a range, or the state a window starts from, waits for one. A range has
//! one provider at a time and a provider one range, whose first part tells the file's length and
//! whose other parts it sends in any order, as many at once as its answers have allowed: the
//! footer's and the directory's before the rest, which are asked for once the directory shows the
//! file is its range's. The reserved nodes are asked first. A provider that refuses a part beside
//! others is asked for fewer at once. One whose requests all failed waits [`RETRY`] and is asked
//! after those that did not fail, the one that failed first before the others; asked for the same
//! range again, it sends the parts still missing. A provider without the whole file of a range is
//! not asked for that range again. An answer of the wrong size and a file the cursor refuses refuse
//! their provider for the run. Nothing about a provider outlives the run or reaches the network's
//! reputation.

use core::error;
use core::ops::RangeInclusive;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::os::unix::fs::FileExt as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::{fs, io};

use futures::StreamExt as _;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, FuturesUnordered, Stream};
use parity_scale_codec::Encode as _;
use sc_network::service::traits::NetworkService;
use sc_network::{
    DhtEvent, Event, IfDisconnected, KademliaKey, PeerId, ProtocolName, RequestFailure,
};
use shukuzo_store::chain::Chain;
use shukuzo_store::replay;
use tokio::time::Instant;

use crate::cli::logging::event::Receiving;
use crate::history::{self, cursor};
use crate::warp::WarpError;

/// The ranges with received files: the cursor's and the two above it.
const RANGES: u32 = 3;
/// The least time between two lookups. One takes about half of it.
const LOOKUP: Duration = Duration::from_secs(60);
/// How long a provider whose requests failed waits.
const RETRY: Duration = Duration::from_secs(10);
/// The answer `peer` gave after `elapsed` to the request for the part of `range`'s file from
/// `offset`.
struct Part {
    range: u32,
    offset: u32,
    peer: PeerId,
    response: Result<(Vec<u8>, ProtocolName), RequestFailure>,
    elapsed: Duration,
}

/// The ranges with received files, the providers they are fetched from and the requests in flight.
pub(crate) struct Files {
    service: Arc<dyn NetworkService>,
    protocol: ProtocolName,
    key: KademliaKey,
    /// The chain the files are of.
    chain: Arc<Chain>,
    directory: PathBuf,
    /// The reserved nodes and the providers found.
    providers: BTreeMap<PeerId, Provider>,
    reserved: BTreeSet<PeerId>,
    /// When the last lookup started.
    looked_up: Instant,
    /// When a range waiting for a provider can next have one or be looked up again.
    wake: Option<Instant>,
    ranges: BTreeMap<u32, Range>,
    requests: FuturesUnordered<BoxFuture<'static, Part>>,
    events: BoxStream<'static, Event>,
}

/// A provider and what was learned of it.
struct Provider {
    standing: Standing,
    /// The parts it may be sending at once, a number that no longer grows once it was `full`.
    allowed: usize,
    full: bool,
    /// The range and offset of each part it was asked for and has not answered.
    sending: BTreeSet<(u32, u32)>,
}

impl Provider {
    /// A provider not asked yet.
    const UNASKED: Self =
        Self { standing: Standing::Idle, allowed: 1, full: false, sending: BTreeSet::new() };

    /// Whether it can be asked for `range`'s file at `now`.
    fn is_ready(&self, range: u32, now: Instant) -> bool {
        let waited = match self.standing {
            Standing::Idle => true,
            Standing::Failed(at) => now - at >= RETRY,
            Standing::Refused => false,
        };
        waited && self.sending.iter().all(|(asked, _)| *asked == range)
    }
}

/// Whether a provider can be asked, the least the first to ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Standing {
    Idle,
    /// Its last request failed then.
    Failed(Instant),
    Refused,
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
    /// The offsets of the parts still to receive, the first part's alone until it gave the length.
    missing: BTreeSet<u32>,
    asked: Asked,
}

/// The parts a fetch asks for, each only once those before it are written.
enum Asked {
    /// The first part, then those of the footer.
    Footer,
    /// Those of the directory, which starts at the offset.
    Directory(u32),
    /// All others, the directory checked.
    Rest,
}

/// What an answer makes of its fetch.
enum Written {
    Part,
    Whole,
    /// The provider has no whole file, or not the one it began.
    Lacking,
    /// An answer of the wrong size, or a file that is not its range's.
    Refused(Box<dyn error::Error>),
}

impl Written {
    /// The answer has `bytes` bytes where its length and offset make `expected`.
    fn wrong(bytes: usize, expected: usize) -> Self {
        Self::Refused(Box::new(WrongSize { bytes, expected }))
    }
}

impl Fetching {
    /// The missing parts to ask for, lowest first.
    fn wanted(&self) -> impl Iterator<Item = &u32> {
        let from = match self.asked {
            Asked::Footer => {
                self.length.map(|length| length.saturating_sub(replay::FOOTER_BYTES)).unwrap_or(0)
            }
            Asked::Directory(start) => start,
            Asked::Rest => 0,
        };
        let from = from / history::FILE_BYTES * history::FILE_BYTES;
        self.missing.iter().filter(move |offset| **offset >= from)
    }

    /// Writes the part from `offset` that `answer` carries, where it is the size its length and
    /// the offset make and the length is the first answer's. The file is checked to be `chain`'s
    /// over `blocks` once its directory is written.
    fn write(
        &mut self,
        offset: u32,
        answer: &[u8],
        blocks: &RangeInclusive<u32>,
        chain: &Chain,
    ) -> Result<Written, WarpError> {
        let Some((length, bytes)) = answer.split_first_chunk() else {
            return Ok(Written::wrong(answer.len(), size_of::<u32>()));
        };
        let length = u32::from_le_bytes(*length);
        let count = history::count(length, offset);
        let part = crate::cast::widen_u32_to_usize(count);
        if bytes.len() != part {
            return Ok(Written::wrong(answer.len(), size_of::<u32>() + part));
        }
        if length == 0 || self.length.is_some_and(|first| first != length) {
            return Ok(Written::Lacking);
        }
        self.file.write_all_at(bytes, u64::from(offset))?;
        let _ = self.missing.remove(&offset);
        if self.length.replace(length).is_none() {
            let step = crate::cast::widen_u32_to_usize(history::FILE_BYTES);
            self.missing.extend((count..length).step_by(step));
            // reason: the checks read a part not received as zeros, not past the file's end.
            self.file.set_len(u64::from(length))?;
        }
        // Bound: each pass asks for the parts after those written, and the rest are the last.
        while self.wanted().next().is_none() {
            let checked = match self.asked {
                Asked::Footer => replay::directory_start(&self.file).map(|start| {
                    Asked::Directory(u32::try_from(start).expect("it starts within the length"))
                }),
                Asked::Directory(_) => {
                    replay::check(&self.file, blocks, chain).map(|()| Asked::Rest)
                }
                Asked::Rest => return Ok(Written::Whole),
            };
            match checked {
                Ok(asked) => self.asked = asked,
                Err(unread) => return Ok(Written::Refused(Box::new(cursor::refusal(unread)?))),
            }
        }
        Ok(Written::Part)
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
    /// The whole files `directory` kept, no other yet of history's `protocol` through `service`,
    /// and the first lookup started.
    ///
    /// A kept file names this node as its provider: if it does not read, no peer is at fault.
    pub(crate) async fn open(
        service: Arc<dyn NetworkService>,
        protocol: &ProtocolName,
        chain: Arc<Chain>,
        directory: PathBuf,
    ) -> Result<Self, WarpError> {
        fs::create_dir_all(&directory)?;
        let mut ranges = BTreeMap::new();
        let kept = fs::read_dir(&directory)?;
        for entry in kept {
            let path = entry?.path();
            match path.file_name().and_then(OsStr::to_str).and_then(|name| name.parse().ok()) {
                Some(range) => {
                    let held = Held::Complete((path, service.local_peer_id()));
                    let _ = ranges.insert(range, Range { lacking: BTreeSet::new(), held });
                }
                None => fs::remove_file(path)?,
            }
        }
        let reserved = service.reserved_peers().await.map_err(|()| WarpError::Stopped)?;
        let events = service.event_stream("history-files");
        let mut files = Self {
            service,
            protocol: protocol.clone(),
            key: history::key(protocol),
            chain,
            directory,
            providers: reserved.iter().map(|node| (*node, Provider::UNASKED)).collect(),
            reserved: reserved.into_iter().collect(),
            looked_up: Instant::now(),
            wake: None,
            ranges,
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
        self.providers.values().filter(|provider| !provider.sending.is_empty()).count()
    }

    /// The providers known, then all of them each time the DHT names a new one, looked up again
    /// while the stream is polled.
    pub(crate) fn found(&mut self) -> impl Stream<Item = BTreeSet<PeerId>> {
        futures::stream::unfold((self, 0), async |(files, known)| {
            // Bound: each pass applies one network event or lookup, until a provider is new.
            while files.providers.len() == known {
                tokio::select! {
                    Some(event) = files.events.next() => files.discovered(event),
                    () = tokio::time::sleep_until(files.looked_up + LOOKUP) => files.look_up(),
                }
            }
            let found: BTreeSet<PeerId> = files.providers.keys().copied().collect();
            let count = found.len();
            Some((found, (files, count)))
        })
    }

    /// Follows the cursor into range `cursor`, the target in range `last`: drops the ranges below
    /// it with their files, and asks the provider of each range without a complete file for the
    /// parts it still misses.
    pub(crate) fn follow(&mut self, cursor: u32, last: u32) -> io::Result<()> {
        let kept = self.ranges.split_off(&cursor);
        for mut left in core::mem::replace(&mut self.ranges, kept).into_values() {
            left.clear()?;
        }
        let now = Instant::now();
        self.wake = None;
        for number in cursor..=last.min(cursor + RANGES - 1) {
            if self.requests.len() >= history::PARTS {
                // reason: the ranges are followed again after the next answer.
                break;
            }
            let range = self
                .ranges
                .entry(number)
                .or_insert(Range { lacking: BTreeSet::new(), held: Held::Nothing });
            if matches!(range.held, Held::Complete(_)) {
                continue;
            }
            let current = range.provider();
            let next = (self.providers.iter())
                .filter(|(id, provider)| {
                    provider.is_ready(number, now) && !range.lacking.contains(id)
                })
                .min_by_key(|(id, provider)| {
                    (provider.standing, current != Some(**id), !self.reserved.contains(id))
                })
                .map(|(id, _)| *id);
            match next {
                Some(provider) => self.ask(number, &provider)?,
                None => {
                    if now - self.looked_up >= LOOKUP {
                        self.look_up();
                    }
                    let retries =
                        self.providers.values().filter_map(|provider| match provider.standing {
                            Standing::Failed(at) => Some(at + RETRY).filter(|retry| *retry > now),
                            Standing::Idle | Standing::Refused => None,
                        });
                    self.wake = retries.chain([self.looked_up + LOOKUP]).min();
                }
            }
        }
        Ok(())
    }

    /// Applies the next answer to a part's request or network event, or ends where a range
    /// waiting for a provider can be followed again.
    pub(crate) async fn step(&mut self) -> Result<(), WarpError> {
        let wake = async {
            match self.wake {
                Some(at) => tokio::time::sleep_until(at).await,
                None => core::future::pending().await,
            }
        };
        tokio::select! {
            Some(part) = self.requests.next() => self.answered(part),
            Some(event) = self.events.next() => {
                self.discovered(event);
                Ok(())
            }
            () = wake => Ok(()),
        }
    }

    /// Refuses `provider` for the run over its file of `range`, for `reason`: what the ranges have
    /// of it goes. A retained local file drops only its own range and blames no peer.
    pub(crate) fn refuse(
        &mut self,
        range: u32,
        provider: &PeerId,
        reason: &(dyn error::Error + 'static),
    ) -> io::Result<()> {
        Receiving::Refused { peer: &format!("{provider}"), range, reason }.emit();
        if *provider == self.service.local_peer_id() {
            if let Some(followed) = self.ranges.get_mut(&range)
                && followed.provider().as_ref() == Some(provider)
            {
                followed.clear()?;
            }
            return Ok(());
        }
        self.providers.entry(*provider).or_insert(Provider::UNASKED).standing = Standing::Refused;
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
        for (id, provider) in &self.providers {
            if matches!(provider.standing, Standing::Failed(_)) {
                self.service.find_closest_peers(*id);
            }
        }
    }

    /// Adds the providers the DHT names under history's key, which may name this node itself.
    fn discovered(&mut self, event: Event) {
        if let Event::Dht(DhtEvent::ProvidersFound(key, providers)) = event
            && key == self.key
        {
            let own = self.service.local_peer_id();
            for provider in providers.into_iter().filter(|provider| *provider != own) {
                let _ = self.providers.entry(provider).or_insert(Provider::UNASKED);
            }
        }
    }

    /// Writes the part an answer carries. An answer of a provider refused since it was asked is
    /// dropped, as is one for a range the cursor has left or that has another provider since.
    fn answered(&mut self, part: Part) -> Result<(), WarpError> {
        let Part { range: number, offset, peer, response, elapsed } = part;
        let provider = self.providers.get_mut(&peer).expect("an asked provider is kept");
        let _ = provider.sending.remove(&(number, offset));
        if provider.standing == Standing::Refused {
            return Ok(());
        }
        let (answer, _) = match response {
            Ok(answer) => answer,
            Err(RequestFailure::Refused) if !provider.sending.is_empty() => {
                provider.allowed = provider.allowed.min(provider.sending.len());
                provider.full = true;
                return Ok(());
            }
            Err(_) => {
                provider.allowed = 1;
                provider.full = false;
                if provider.sending.is_empty() {
                    provider.standing = Standing::Failed(Instant::now());
                }
                return Ok(());
            }
        };
        if !provider.full {
            provider.allowed = crate::request::allowed(provider.allowed, elapsed, history::TIMEOUT);
        }
        let Some(range) = self.ranges.get_mut(&number) else { return Ok(()) };
        let Held::Parts(fetching) = &mut range.held else { return Ok(()) };
        if fetching.provider != peer {
            return Ok(());
        }
        let blocks =
            self.chain.changes_range(number).expect("a followed range ends below u32::MAX");
        match fetching.write(offset, &answer, &blocks, &self.chain)? {
            Written::Part => {}
            Written::Whole => {
                let path = self.directory.join(format!("{number}"));
                fs::rename(&fetching.path, &path)?;
                range.held = Held::Complete((path, peer));
            }
            Written::Lacking => {
                let _ = range.lacking.insert(peer);
                range.clear()?;
            }
            Written::Refused(reason) => self.refuse(number, &peer, &*reason)?,
        }
        Ok(())
    }

    /// Asks the provider `id` for the parts range `number` misses, as many at once as it is
    /// allowed; what the range has of another provider goes.
    fn ask(&mut self, number: u32, id: &PeerId) -> io::Result<()> {
        let range = self.ranges.get_mut(&number).expect("a fetched range is followed");
        if range.provider().as_ref() != Some(id) {
            range.clear()?;
            let path = self.directory.join(format!("{number}-{id}"));
            let file =
                fs::OpenOptions::new().read(true).write(true).create_new(true).open(&path)?;
            range.held = Held::Parts(Fetching {
                provider: *id,
                path,
                file,
                length: None,
                missing: BTreeSet::from([0]),
                asked: Asked::Footer,
            });
        }
        let Held::Parts(fetching) = &range.held else { unreachable!("a followed range has parts") };
        let provider = self.providers.get_mut(id).expect("an asked provider is kept");
        for &offset in fetching.wanted() {
            if self.requests.len() >= history::PARTS || provider.sending.len() >= provider.allowed {
                break;
            }
            if !provider.sending.insert((number, offset)) {
                continue;
            }
            provider.standing = Standing::Idle;
            let (service, protocol) = (Arc::clone(&self.service), self.protocol.clone());
            let (peer, payload) = (*id, (number, offset).encode());
            // reason: a provider the DHT named may not be connected yet.
            let connect = IfDisconnected::TryConnect;
            self.requests.push(Box::pin(async move {
                let started = Instant::now();
                let response = service.request(peer, protocol, payload, None, connect).await;
                Part { range: number, offset, peer, response, elapsed: started.elapsed() }
            }));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
