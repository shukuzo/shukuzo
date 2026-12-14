//! Hash files: the hash of each block's header from history's first block to the warp target, 32
//! bytes per block, which authenticate every block received below the target.
//!
//! `hashes-<top>` holds the records of the blocks up to `top`, the first at offset 0, so its first
//! block is `top + 1 - length / 32`. A descent writes `hashes-<top>.partial` downward from the
//! warp target: the target's hash, then the parent hash of each header fetched below it, each
//! response's first header checked against the hash recorded above it. Complete, the file is
//! synced, renamed and its directory synced. A partial file is deleted at start, and a restart
//! adds at most one file, from its new target down to the highest recorded block.

use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::{fs, io};

use futures::StreamExt as _;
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
/// The byte length of [`TRAILER`] as a file offset.
const TRAILER_LEN: u64 = 8;
const _: () = assert!(TRAILER.len() == TRAILER_BYTES, "hash file trailer is eight bytes");
/// The name every hash file starts with.
const PREFIX: &str = "hashes-";
/// The name a partial file ends with.
const PARTIAL: &str = ".partial";
/// The name a conversion temporary ends with.
const CONVERTING: &str = ".mig.tmp";

/// The complete hash files, lowest first, each with its first and last block.
pub(crate) struct Hashes {
    directory: PathBuf,
    files: Vec<(u32, u32, fs::File)>,
}

impl Hashes {
    /// The complete hash files in `directory`, a partial one deleted. Its only other entry is the
    /// received files' directory.
    pub(crate) fn open(directory: &Path) -> Result<Self, WarpError> {
        let mut files = Vec::new();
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
            let len = file.metadata()?.len();
            let Some(payload) = len.checked_sub(TRAILER_LEN) else {
                return Err(WarpError::Foreign { path });
            };
            if payload == 0 || !payload.is_multiple_of(RECORD) {
                return Err(WarpError::Foreign { path });
            }
            let mut magic = [0_u8; TRAILER_BYTES];
            file.read_exact_at(&mut magic, payload)?;
            if &magic != TRAILER {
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
        Ok(Self { directory: PathBuf::from(directory), files })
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
        let records = Records { file: fs::File::create_new(&partial)?, first };
        records.write(top.number, &[top.hash()])?;
        let lowest = if top.number == first {
            top.clone()
        } else {
            fetch(peers, top.number - 1, &top.parent_hash, first, &records).await?
        };
        if below.is_some_and(|below| *below != lowest.parent_hash) {
            return Err(WarpError::Records { number: first - 1 });
        }
        let records_count = u64::from(top.number - first) + 1;
        records.file.write_all_at(TRAILER, records_count * RECORD)?;
        sync::file(sync::issue, &records.file, &partial);
        fs::rename(&partial, &path)?;
        sync::directory(sync::issue, &self.directory);
        self.files.push((first, top.number, records.file));
        Ok(())
    }
}

/// Converts completed untrailed `hashes-<top>` files in `directory` (`32*N` bytes) to trailed
/// files (`32*N + 8` bytes ending in [`TRAILER`]) via fresh inodes and atomic same-directory
/// replace, leaving `received/` and `.partial` files untouched and preserving already-converted
/// files on retry. Refuses any other size or magic.
pub(crate) fn convert(
    directory: &Path,
    effects: sync::Effects,
) -> Result<(), shukuzo_store::StoreError> {
    match fs::symlink_metadata(directory) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => {
            return Err(shukuzo_store::StoreError::MistypedEntry {
                name: format!("{}", directory.display()),
            });
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(path_error(directory, error)),
    }
    let mut runs = Vec::new();
    for entry in fs::read_dir(directory).map_err(|source| path_error(directory, source))? {
        let entry = entry.map_err(|source| path_error(directory, source))?;
        let path = entry.path();
        let name = entry.file_name();
        let Some(text) = name.to_str() else {
            return Err(shukuzo_store::StoreError::UnexpectedEntry {
                name: format!("{}", path.display()),
            });
        };
        if text == crate::history::RECEIVED {
            continue;
        }
        let Some(rest) = text.strip_prefix(PREFIX) else {
            return Err(shukuzo_store::StoreError::UnexpectedEntry {
                name: format!("{}", path.display()),
            });
        };
        if rest.ends_with(CONVERTING) {
            fs::remove_file(&path).map_err(|source| path_error(&path, source))?;
            continue;
        }
        if rest.ends_with(PARTIAL) {
            continue;
        }
        let Ok(top) = rest.parse::<u32>() else {
            return Err(shukuzo_store::StoreError::UnexpectedEntry {
                name: format!("{}", path.display()),
            });
        };
        runs.push((top, path));
    }
    for (top, path) in runs {
        convert_run(directory, top, &path, effects)?;
    }
    sync::directory(effects, directory);
    Ok(())
}

fn convert_run(
    directory: &Path,
    top: u32,
    path: &Path,
    effects: sync::Effects,
) -> Result<(), shukuzo_store::StoreError> {
    let meta = fs::symlink_metadata(path).map_err(|source| path_error(path, source))?;
    if !meta.is_file() {
        return Err(shukuzo_store::StoreError::MistypedEntry {
            name: format!("{}", path.display()),
        });
    }
    let max_records = u64::from(top) + 1;
    let len = meta.len();
    if len >= TRAILER_LEN && (len - TRAILER_LEN).is_multiple_of(RECORD) {
        let payload = len - TRAILER_LEN;
        let count = payload / RECORD;
        if count == 0 || count > max_records {
            return Err(shukuzo_store::StoreError::RecordMismatch);
        }
        let file = fs::File::open(path).map_err(|source| path_error(path, source))?;
        let mut magic = [0_u8; TRAILER_BYTES];
        file.read_exact_at(&mut magic, payload).map_err(|source| path_error(path, source))?;
        if &magic != TRAILER {
            return Err(shukuzo_store::StoreError::RecordMismatch);
        }
        return Ok(());
    }
    if len == 0 || !len.is_multiple_of(RECORD) || len / RECORD > max_records {
        return Err(shukuzo_store::StoreError::RecordMismatch);
    }
    let staged = directory.join(format!("{PREFIX}{top}{CONVERTING}"));
    let mut source = fs::File::open(path).map_err(|failure| path_error(path, failure))?;
    let mut destination = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|failure| path_error(&staged, failure))?;
    let copied =
        io::copy(&mut source, &mut destination).map_err(|failure| path_error(&staged, failure))?;
    if copied != len {
        return Err(shukuzo_store::StoreError::RecordMismatch);
    }
    io::Write::write_all(&mut destination, TRAILER)
        .map_err(|failure| path_error(&staged, failure))?;
    sync::file(effects, &destination, &staged);
    drop(destination);
    drop(source);
    fs::rename(&staged, path).map_err(|failure| path_error(path, failure))?;
    Ok(())
}

fn path_error(path: &Path, source: io::Error) -> shukuzo_store::StoreError {
    shukuzo_store::StoreError::AccessPath { path: path.to_path_buf(), source }
}

/// A partial file's records from block `first`.
struct Records {
    file: fs::File,
    first: u32,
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
    records: &Records,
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
    match crate::fetch::served(response, &peer, window.blocks, &peers.handlers) {
        Served::Blocks(blocks) => match Linked::new(&peer, blocks) {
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
