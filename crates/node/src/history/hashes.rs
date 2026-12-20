//! Hash files: the hash of each block's header from history's first block to the warp target, 32
//! bytes per block, which authenticate every block received below the target.
//!
//! `hashes-<top>` holds the records of the blocks up to `top`, the first at offset 0, so its first
//! block is `top + 1 - length / 32`. A descent writes `hashes-<top>.partial` downward from the
//! warp target: the target's hash, then the parent hash of each header fetched below it, each
//! response's first header checked against the hash recorded above it. Complete, the file is
//! synced, renamed and its directory synced. A partial file is deleted at start, and a restart
//! adds at most one file, from its new target down to the highest recorded block.
//! Each forced change appends its median and enactment after the hash trailer so a
//! resumed forward replay knows which earlier rotations the change discarded.

use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::{fs, io};

use futures::StreamExt as _;
use parity_scale_codec::{Decode as _, Encode as _};
use sc_network_common::sync::message::{BlockAttributes, Direction};
use shukuzo_core::block::Header;
use shukuzo_store::sync;
use sp_core::H256;

use crate::fetch::{Answer, Delivery, Fetch, Served, Target, Window};
use crate::history::Peers;
use crate::request::{Linked, rep};
use crate::warp::{WarpError, Warping};

/// The bytes of one record.
const RECORD: u64 = 32;
/// The byte length of [`TRAILER`].
const TRAILER_BYTES: usize = 8;
/// The 8-byte trailer magic written at the end of every complete hash run file.
const TRAILER: &[u8; TRAILER_BYTES] = b"SZHSH001";
const FORCED: &[u8; TRAILER_BYTES] = b"SZFRC001";
/// The byte length of [`TRAILER`] as a file offset.
const TRAILER_LEN: u64 = 8;
const _: () = assert!(TRAILER.len() == TRAILER_BYTES, "hash file trailer is eight bytes");
/// The name every hash file starts with.
const PREFIX: &str = "hashes-";
/// The name a partial file ends with.
const PARTIAL: &str = ".partial";

/// The complete hash files, lowest first, each with its first and last block.
pub(crate) struct Hashes {
    directory: PathBuf,
    files: Vec<(u32, u32, fs::File)>,
    forced: Vec<(u32, u32)>,
}

fn trailer_word(
    file: &fs::File,
    path: &Path,
    end: &mut u64,
) -> Result<[u8; TRAILER_BYTES], WarpError> {
    let Some(offset) = end.checked_sub(TRAILER_LEN) else {
        return Err(WarpError::Foreign { path: PathBuf::from(path) });
    };
    let mut word = [0_u8; TRAILER_BYTES];
    file.read_exact_at(&mut word, offset)?;
    *end = offset;
    Ok(word)
}

impl Hashes {
    /// The complete hash files in `directory`, a partial one deleted. Its only other entry is the
    /// received files' directory.
    pub(crate) fn open(directory: &Path) -> Result<Self, WarpError> {
        let mut files = Vec::new();
        let mut forced = Vec::new();
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let (path, name) = (entry.path(), entry.file_name());
            let Some(top) = name.to_str().and_then(|name| name.strip_prefix(PREFIX)) else {
                if name == crate::history::RECEIVED {
                    continue;
                }
                return Err(WarpError::Foreign { path });
            };
            if top.ends_with(PARTIAL) {
                fs::remove_file(&path)?;
                continue;
            }
            let Ok(top) = top.parse::<u32>() else { return Err(WarpError::Foreign { path }) };
            let file = fs::File::open(&path)?;
            let mut payload = file.metadata()?.len();
            let mut word = trailer_word(&file, &path, &mut payload)?;
            // Bound: each interval consumes two trailer words.
            while &word == FORCED {
                let pair = trailer_word(&file, &path, &mut payload)?;
                forced.push(
                    <(u32, u32)>::decode(&mut pair.as_slice())
                        .expect("a word holds two SCALE block numbers"),
                );
                word = trailer_word(&file, &path, &mut payload)?;
            }
            if &word != TRAILER || payload == 0 || !payload.is_multiple_of(RECORD) {
                return Err(WarpError::Foreign { path });
            }
            let Some(first) = (u64::from(top) + 1)
                .checked_sub(payload / RECORD)
                .and_then(|first| u32::try_from(first).ok())
            else {
                return Err(WarpError::Foreign { path });
            };
            files.push((first, top, file));
        }
        files.sort_unstable_by_key(|(_, top, _)| *top);
        Ok(Self { directory: PathBuf::from(directory), files, forced })
    }

    /// The highest recorded block.
    pub(crate) fn top(&self) -> Option<u32> {
        self.files.last().map(|(_, top, _)| *top)
    }

    /// The hash of block `number`. A block no file records is an error: a descent left it out.
    pub(crate) fn record(&self, number: u32) -> Result<H256, WarpError> {
        let Some((first, _, file)) =
            self.files.iter().find(|(first, top, _)| (*first..=*top).contains(&number))
        else {
            return Err(WarpError::Unrecorded { number });
        };
        let mut hash = H256::zero();
        file.read_exact_at(hash.as_bytes_mut(), u64::from(number - first) * RECORD)?;
        Ok(hash)
    }

    pub(crate) fn take_forced(&mut self) -> Vec<(u32, u32)> {
        core::mem::take(&mut self.forced)
    }

    /// Records the blocks from the warp target `top` down to `first` in a new file; the parent of
    /// `first` must be `below` where that is recorded.
    pub(crate) async fn descend(
        &mut self,
        peers: &mut Peers<'_>,
        top: &Header,
        first: u32,
        below: Option<&H256>,
    ) -> Result<(), WarpError> {
        let path = self.directory.join(format!("{PREFIX}{}", top.number));
        let partial = self.directory.join(format!("{PREFIX}{}{PARTIAL}", top.number));
        let mut records =
            Records { file: fs::File::create_new(&partial)?, first, forced: Vec::new() };
        records.write(top.number, &[top.hash()])?;
        records.forced.extend(shukuzo_store::finality::forced_interval(top));
        let lowest = if top.number == first {
            top.clone()
        } else {
            fetch(peers, top.number - 1, &top.parent_hash, first, &mut records).await?
        };
        if below.is_some_and(|below| *below != lowest.parent_hash) {
            return Err(WarpError::Records { number: first - 1 });
        }
        let records_count = u64::from(top.number - first) + 1;
        let mut trailer = Vec::from(*TRAILER);
        for interval in &records.forced {
            interval.encode_to(&mut trailer);
            trailer.extend_from_slice(FORCED);
        }
        records.file.write_all_at(&trailer, records_count * RECORD)?;
        self.forced.append(&mut records.forced);
        sync::file(sync::issue, &records.file, &partial);
        fs::rename(&partial, &path)?;
        sync::directory(sync::issue, &self.directory);
        self.files.push((first, top.number, records.file));
        Ok(())
    }
}

/// A partial file's records from block `first`.
struct Records {
    file: fs::File,
    first: u32,
    forced: Vec<(u32, u32)>,
}

impl Records {
    /// Writes `hashes`, the records of the blocks from `number` down.
    fn write(&self, number: u32, hashes: &[H256]) -> io::Result<()> {
        let count = u32::try_from(hashes.len()).expect("one response's blocks fit in u32");
        let lowest = number + 1 - count;
        let bytes: Vec<u8> = hashes.iter().rev().flat_map(|hash| hash.0).collect();
        self.file.write_all_at(&bytes, u64::from(lowest - self.first) * RECORD)
    }
}

/// Fetches the headers from `next`, whose hash is `hash`, down to `first`, newest first, recording
/// each block's hash in `records`, and gives the header of `first`.
///
/// The first header of each response must be the one the block above names; `Linked` holds the
/// rest to their children. A response that does not link is refused with its peer's reputation
/// change and asked of another peer.
async fn fetch(
    peers: &mut Peers<'_>,
    mut next: u32,
    hash: &H256,
    first: u32,
    records: &mut Records,
) -> Result<Header, WarpError> {
    let mut expected = *hash;
    let connected = core::mem::take(&mut peers.connected);
    let mut fetch = Fetch::<Linked>::new(
        Direction::Descending,
        peers.blocks_per_request,
        peers.timeout,
        connected,
    );
    // Bound: each pass takes one answer, sync event or lapsed hold, and the held window that
    // reaches `first` ends the descent.
    loop {
        // Bound: each pass removes the held window at `next` and moves `next` below it.
        while let Some(window) = fetch.windows.get_mut(&next)
            && matches!(window.state, Delivery::Held(_))
        {
            let Delivery::Held(linked) = core::mem::replace(&mut window.state, Delivery::Wanted)
            else {
                unreachable!("matched a held window")
            };
            let (peer, blocks) = linked.into_blocks();
            let (top, _) = blocks.first().expect("a served response holds a block");
            if top.number != next || top.hash() != expected {
                (peers.handlers.report)(peer, rep::VERIFICATION_FAIL);
                break;
            }
            let mut hashes = Vec::with_capacity(blocks.len());
            for (header, _) in &blocks {
                records.forced.extend(shukuzo_store::finality::forced_interval(header));
                hashes.push(expected);
                expected = header.parent_hash;
            }
            records.write(next, &hashes)?;
            let (lowest, _) = blocks.into_iter().last().expect("a served response holds a block");
            let held = fetch.windows.remove(&next).expect("the window was held");
            if lowest.number == first {
                peers.connected = fetch.connected;
                return Ok(lowest);
            }
            let received = next - lowest.number + 1;
            if received < held.blocks {
                let rest = Window::wanted(held.blocks - received);
                let _ = fetch.windows.insert(lowest.number - 1, rest);
            }
            next = lowest.number - 1;
        }
        let _ = peers.status.send_replace(Some(Warping::Headers { to: first, next }));
        fetch.release_expired(|_, _| {});
        fetch.plan(Some(next), next.saturating_sub(peers.ahead).max(first), |_| first);
        let mut busy = fetch.busy();
        let _ = fetch.request(peers.downloader, &mut busy, BlockAttributes::HEADER).await?;
        tokio::select! {
            Some(answer) = fetch.requests.next() => answered(&mut fetch, answer, peers),
            event = peers.events.next() => {
                let _ = fetch.connect(event)?;
            }
            () = fetch.holds.lapsed() => {}
        }
    }
}

/// Holds the linked headers an answer gave for the window it requested.
fn answered(fetch: &mut Fetch<Linked>, answer: Answer, peers: &Peers<'_>) {
    let Target::Window(key) = answer.target else { return };
    let Some(mut window) = fetch.answered(key, &answer) else { return };
    let Answer { target: _, peer, response, elapsed } = answer;
    match crate::fetch::served(
        response,
        &peer,
        window.blocks,
        BlockAttributes::HEADER,
        &peers.handlers,
    ) {
        Served::Blocks(blocks) => match Linked::try_new(&peer, blocks) {
            Ok(linked) => {
                if window.asked.contains(&peer)
                    && let Some(latency) = fetch.connected.get_mut(&peer)
                {
                    *latency = Some(elapsed);
                }
                window.state = Delivery::Held(linked);
            }
            Err(change) => (peers.handlers.report)(peer, change),
        },
        Served::Empty | Served::Failed(None) => {}
        Served::Failed(Some(change)) => (peers.handlers.report)(peer, change),
    }
    let _ = fetch.windows.insert(key, window);
}

#[cfg(test)]
mod tests;
