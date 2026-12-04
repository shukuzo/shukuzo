use crate::StoreError;
use crate::file::raw::StorageRow;
use crate::file::{self, Kind};
use crate::import::history::point::handout::Handout as _;
use crate::import::history::point::{Catalogued, FlatPosition, Handed, NATIVE_TUPLE_LENGTH_BYTES};
use crate::state::held::{Branch, Cursor, Place, Trie};
use crate::store::{Committed, Core, MERKLE, Published, Stored};
use core::ops::Bound;
use redb::{ReadableTable as _, TableHandle as _};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Element, Entry, Key, MerkleValues, Row, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::ChildInfo;
use std::borrow::Cow;
use std::sync::Arc;
use trie_db::NodeCodec as _;

mod holding;

pub(crate) use holding::{
    FiledBody, HistoryAnchor, Holding, MerkleSource, base, bounded, flat_available, history,
    latest, merkle_source, source, start,
};

pub(crate) mod reads;

/// Records the commit a read acquired, for the tests that assert the acquired range.
fn acquired(commit: u64) {
    cfg_select! {
        test => tests::ACQUIRED.set(Some(match tests::ACQUIRED.get() {
            Some((first, last)) => (first.min(commit), last.max(commit)),
            None => (commit, commit),
        })),
        _ => {
            let _ = commit;
        }
    }
}

/// Runs the tests' hook between a read's acquiring a publication and its use of it.
fn at_returned(commit: u64) {
    cfg_select! {
        test => {
            if let Some(hook) = tests::AT_RETURN.take() {
                hook(commit);
            }
        }
        _ => {
            let _ = commit;
        }
    }
}

/// Counts one row a range read examined.
fn row_visited() {
    cfg_select! {
        test => tests::VISITED.set(tests::VISITED.get() + 1),
        _ => {}
    }
}

/// Adds the counters of one batch of reads to the tests' tally of native reads.
fn native_reads(reads: &crate::import::history::point::Reads) {
    cfg_select! {
        test => {
            for crate::import::cursor::FileReads { file: _, bytes, payloads, metadata, cached } in reads {
                let previous = tests::NATIVE_READS.get();
                tests::NATIVE_READS.set((
                    previous.0 + bytes,
                    previous.1 + payloads,
                    previous.2 + metadata,
                    previous.3 + cached,
                ));
            }
        }
        _ => {
            let _ = reads;
        }
    }
}

/// Counts one node read.
fn node_read() {
    cfg_select! {
        test => tests::NODE_READS.set(tests::NODE_READS.get() + 1),
        _ => {}
    }
}

/// Counts one exact flat get of a node read.
fn exact_probe() {
    cfg_select! {
        test => tests::FLAT_PROBES.set((tests::FLAT_PROBES.get().0 + 1, tests::FLAT_PROBES.get().1)),
        _ => {}
    }
}

/// Counts one flat range read of a node read.
fn range_probe() {
    cfg_select! {
        test => tests::FLAT_PROBES.set((tests::FLAT_PROBES.get().0, tests::FLAT_PROBES.get().1 + 1)),
        _ => {}
    }
}

/// Counts one reconstruction.
fn reconstruction() {
    cfg_select! {
        test => tests::RECONSTRUCTIONS.set(tests::RECONSTRUCTIONS.get() + 1),
        _ => {}
    }
}

/// Runs the tests' hook as a value read begins.
fn value_entered() {
    cfg_select! {
        test => {
            tests::VALUE_ENTRY.with_borrow_mut(|entry| {
                if let Some(entry) = entry.take() {
                    entry();
                }
            });
        }
        _ => {}
    }
}

/// Counts a value read.
fn value_read() {
    cfg_select! {
        test => tests::VALUE_READS.set(tests::VALUE_READS.get() + 1),
        _ => {}
    }
}

/// Counts one read of the runtime code's value.
fn code_read() {
    cfg_select! {
        test => tests::CODE_VALUES.set(tests::CODE_VALUES.get() + 1),
        _ => {}
    }
}

/// Counts one table open of a capture.
fn table_opened() {
    cfg_select! {
        test => crate::store::tests::TABLE_OPENS.set(crate::store::tests::TABLE_OPENS.get() + 1),
        _ => {}
    }
}

/// The catalogue, tables and selected transition sources one reader captured. A State owns
/// this value for its lifetime; reads never replace it with a successor publication.
pub(crate) struct Publication {
    core: Arc<Core>,
    installed: Arc<Committed>,
    /// Whose read this is and the first block it serves, checked against the captured facts.
    hold: Option<crate::store::Hold>,
    /// The file selections this reader's point reads derived, which its later reads of an entry
    /// at the same block through the same publication read again.
    selections: parking_lot::Mutex<Option<Selections>>,
    /// The account the selections and their open readers are charged to while this reader holds
    /// them: its owner's, beyond any one read's; none for the node's own work.
    budget: Option<Arc<Budget>>,
}

impl Publication {
    pub(crate) fn new(core: &Arc<Core>, installed: Arc<Committed>) -> Self {
        Self {
            core: Arc::clone(core),
            installed,
            hold: None,
            selections: parking_lot::Mutex::new(None),
            budget: None,
        }
    }

    /// A reader of `installed` under `hold` serving `serving`, whose owner every read answers to. A
    /// client's reader exists only where the publication it holds keeps the block it serves, so
    /// an answer it took through that publication, such as a cached value, needs no check of
    /// its own while it holds it.
    pub(crate) fn held(
        core: &Arc<Core>,
        installed: Arc<Committed>,
        hold: Option<crate::store::Hold>,
        serving: u32,
    ) -> Result<Self, StoreError> {
        if let Some(hold) = &hold {
            hold.check(&installed.published, serving)?;
        }
        Ok(Self {
            core: Arc::clone(core),
            installed,
            hold,
            selections: parking_lot::Mutex::new(None),
            budget: None,
        })
    }

    /// This reader with what it holds across reads charged to `budget`.
    pub(crate) fn charged(self, budget: Option<&Arc<Budget>>) -> Self {
        let Self { core, installed, hold, selections, budget: _ } = self;
        Self { core, installed, hold, selections, budget: budget.cloned() }
    }

    /// A hold at `block` of this reader's owner: the node's own work where it has none.
    pub(crate) fn hold(&self, block: u32) -> crate::store::Hold {
        match &self.hold {
            Some(hold) => hold.at(block),
            None => crate::store::Hold::Work(self.core.lease(block)),
        }
    }

    pub(crate) fn core(&self) -> &Arc<Core> {
        &self.core
    }

    /// The code identity from the transaction this reader captured, without moving it.
    pub(crate) fn code_hash(&self, block: u32) -> Result<Option<H256>, StoreError> {
        self.installed.code_hash(block)
    }

    /// The immutable publication that owns this State's tables and lineages.
    pub(crate) fn committed(&self) -> &Committed {
        &self.installed
    }

    /// The layers of the finalized state after `block`.
    pub(crate) fn layers(&self, block: u32) -> Layers<'_> {
        Layers { block, branch: self.installed.branch_at(block) }
    }

    /// The same committed value for every read through this capture.
    pub(crate) fn at(&self, block: u32) -> Result<arc_swap::Guard<Arc<Committed>>, StoreError> {
        let published = &self.installed;
        if let Some(hold) = &self.hold {
            hold.check(&published.published, block)?;
        }
        acquired(published.commit);
        at_returned(published.commit);
        Ok(arc_swap::Guard::from_inner(Arc::clone(published)))
    }
}

/// Each key's latest version, a deletion as `None`, in key order.
type Versions = Vec<(Vec<u8>, Option<StorageBytes<Vec<u8>>>)>;
/// A value with the charge its allocation follows for as long as it lives.
#[derive(Debug)]
pub(crate) struct Charged {
    /// The value.
    pub value: StorageBytes<Vec<u8>>,
    /// The charge the value's allocation follows.
    pub charge: Charge,
}
/// The main entry at the lower bound, shared by entry selection and inventory positioning.
pub(crate) fn entry_from_bounds<'bounds>(
    bounds: &(Bound<&'bounds [u8]>, Bound<&'bounds [u8]>),
) -> Option<Key<&'bounds [u8]>> {
    let &(from, _) = bounds;
    let (Bound::Included(from) | Bound::Excluded(from)) = from else { return None };
    Some(Entry::of(from))
}

/// The exclusive successor of a main prefix entry; short and maximum entries have none.
pub(crate) fn entry_end(entry: &Key<&[u8]>) -> Option<Vec<u8>> {
    let Key::Prefix(end) = *entry else { return None };
    crate::state::prefix_end(&end, Vec::from)
}

/// The one main prefix entry containing the complete bounds, when there is one.
pub(crate) fn within_entry<'bounds>(
    bounds: &(Bound<&'bounds [u8]>, Bound<&'bounds [u8]>),
) -> Option<Key<&'bounds [u8]>> {
    let entry = entry_from_bounds(bounds)?;
    if !matches!(entry, Key::Prefix(_)) {
        return None;
    }
    let contains = if let Some(end) = entry_end(&entry) {
        match bounds.1 {
            Bound::Included(to) => to < end.as_slice(),
            Bound::Excluded(to) => to <= end.as_slice(),
            Bound::Unbounded => false,
        }
    } else {
        true
    };
    if contains { Some(entry) } else { None }
}

pub(crate) enum Entries {
    /// The initial main prefix before the rest of the inventory is needed.
    First([u8; 32]),
    Listed(MerkleValues),
    Single(Key<Box<[u8]>>),
    Child(ChildInfo),
}

/// The most rows a cursor's batch reads ahead of the key it hands out. Its merge is kept between
/// batches, so a batch amortizes only its own fixed cost, and a reader that stops after a key
/// (`state_getKeysPaged` reopening per page) has stepped at most this many keys past it.
const AHEAD: usize = 64;

/// One bounded batch of a block's trie, resumed by entry and key through its captured sources.
pub(crate) struct HistoryRows<R: StorageRow> {
    publication: Arc<Publication>,
    chain: H256,
    /// The layers read, or none before the first block.
    layers: Option<(u32, Arc<Branch>)>,
    entries: Entries,
    budget: Option<Arc<Budget>>,
    from: Bound<Vec<u8>>,
    to: Bound<Vec<u8>>,
    /// The next listed entry.
    entry: usize,
    /// The main trie's held position between entries of a listed walk.
    held_cursor: Option<Cursor>,
    /// The guard for the last returned flat position, released before the next step.
    flat: Option<FlatPosition>,
    rows: Option<crate::import::history::point::Rows<'static, R>>,
    /// The first batch of the next cursor this reader opens: one row, then where the last
    /// cursor's growth reached, so a projection between keys and pairs keeps its batch size.
    batch: usize,
    page: std::vec::IntoIter<Handed<R>>,
    charge: Charge,
    /// The workspace that read the current entry and its batch; a returned row carries none, so
    /// the charge bounds the batch rather than the rows a caller keeps.
    page_charge: Charge,
    hold: Option<crate::store::Hold>,
    ended: bool,
}

/// The selected row of a walk, through its captured branch and base.
pub(crate) enum PositionedRow<V> {
    Ready { key: Vec<u8>, value: V },
    File { key: file::raw::paged::WalkedKey, value: Option<file::raw::paged::WalkedValue> },
    Flat,
    Held(Place),
}

impl<R: StorageRow> HistoryRows<R> {
    /// The selected main entries or child trie of the finalized state after the leased block,
    /// through the reader's publication.
    pub(crate) fn new(
        publication: &Arc<Publication>,
        chain: &H256,
        block: Option<u32>,
        entries: Entries,
        budget: Option<&Arc<Budget>>,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
    ) -> Result<Self, StoreError> {
        let layers = block.map(|block| publication.layers(block));
        Self::of(publication, chain, layers, entries, budget, bounds)
    }

    /// The selected main entries or child trie of the state of `layers`, through the reader's
    /// publication. Listed entries are those of the finalized state beneath the held part, which
    /// adds its own.
    pub(crate) fn of(
        publication: &Arc<Publication>,
        chain: &H256,
        layers: Option<Layers<'_>>,
        entries: Entries,
        budget: Option<&Arc<Budget>>,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
    ) -> Result<Self, StoreError> {
        let &(from, to) = bounds;
        let mut charge = crate::import::charge(
            budget,
            bound_bytes(&from)
                + bound_bytes(&to)
                + match &entries {
                    Entries::Child(child) => child.storage_key().len(),
                    Entries::First(_) | Entries::Listed(_) | Entries::Single(_) => 0,
                },
        )?;
        let entry = if let Entries::Listed(merkle) = &entries
            && let Some(entry) = entry_from_bounds(bounds)
        {
            merkle.elements().partition_point(|element| element.key() < entry.bytes())
        } else {
            0
        };
        let ended = crate::store::inverted(&from, &to)
            || match (&entries, layers) {
                (_, None) => true,
                (Entries::Child(child), Some(layers)) => {
                    !child_held(publication, chain, layers, None, child)?
                }
                (Entries::First(_) | Entries::Listed(_) | Entries::Single(_), Some(_)) => false,
            };
        let held_cursor = match (&entries, layers) {
            (Entries::First(_) | Entries::Listed(_), Some(layers))
                if !ended && layers.branch.wrote(Trie::Main) =>
            {
                charge.grow(Cursor::BYTES)?;
                Some(layers.branch.cursor(Trie::Main, &from))
            }
            _ => None,
        };
        Ok(Self {
            publication: Arc::clone(publication),
            chain: *chain,
            layers: layers.map(|layers| (layers.block, Arc::clone(layers.branch))),
            entries,
            budget: budget.cloned(),
            from: from.map(Vec::from),
            to: to.map(Vec::from),
            entry,
            held_cursor,
            flat: None,
            rows: None,
            batch: 1,
            page: Vec::new().into_iter(),
            charge,
            page_charge: Charge::default(),
            hold: layers.map(|layers| publication.hold(layers.block)),
            ended,
        })
    }

    pub(crate) fn project<S: StorageRow>(
        mut self,
        after: Option<&[u8]>,
    ) -> Result<HistoryRows<S>, StoreError> {
        self.page = Vec::new().into_iter();
        if let Some(rows) = self.rows.take() {
            self.batch = rows.batch();
        }
        self.page_charge = Charge::default();
        if let Some(key) = after {
            self.charge.grow(key.len())?;
            let from = Bound::Excluded(Vec::from(key));
            let old = match &self.from {
                Bound::Included(held) | Bound::Excluded(held) => held.len(),
                Bound::Unbounded => 0,
            };
            self.from = from;
            self.charge.shrink(old);
        }
        let entry = if let Entries::Listed(merkle) = &self.entries
            && let Some(entry) = entry_from_bounds(&(
                self.from.as_ref().map(Vec::as_slice),
                self.to.as_ref().map(Vec::as_slice),
            )) {
            merkle.elements().partition_point(|element| element.key() < entry.bytes())
        } else {
            0
        };
        let held_cursor = match (&self.entries, &self.layers) {
            (Entries::First(_) | Entries::Listed(_), Some((_, branch)))
                if !self.ended && branch.wrote(Trie::Main) =>
            {
                Some(branch.cursor(Trie::Main, &self.from.as_ref().map(Vec::as_slice)))
            }
            _ => None,
        };
        Ok(HistoryRows {
            publication: self.publication,
            chain: self.chain,
            layers: self.layers,
            entries: self.entries,
            budget: self.budget,
            from: self.from,
            to: self.to,
            entry,
            held_cursor,
            flat: None,
            rows: None,
            batch: self.batch,
            page: Vec::new().into_iter(),
            charge: self.charge,
            page_charge: self.page_charge,
            hold: self.hold,
            ended: self.ended,
        })
    }

    /// Gives back a value this cursor handed out and its reader did not keep, for the next.
    pub(crate) fn recycle(&mut self, value: Vec<u8>) {
        if let Some(rows) = &mut self.rows {
            rows.recycle(value);
        }
    }

    pub(crate) fn buffered(&mut self) -> Option<<Self as Iterator>::Item> {
        self.buffered_position().map(|row| row.and_then(|row| self.pair(row)))
    }

    /// The selected row's key in this cursor's capture.
    pub(crate) fn position_key<'row>(&'row self, row: &'row PositionedRow<R::Value>) -> &'row [u8] {
        match row {
            PositionedRow::Ready { key, value: _ } => key,
            PositionedRow::File { key, value: _ } => key.key(),
            PositionedRow::Flat => self.flat_position().key(),
            PositionedRow::Held(place) => self.held_changes(*place).storage_key(place.item()),
        }
    }

    /// The value of a held row this cursor returned. Each returned position is present.
    pub(crate) fn held_value(&self, place: Place) -> StorageBytes<&[u8]> {
        crate::generation::value(self.held_changes(place), place.item())
            .expect("a returned held place names a present row")
    }

    /// The value of the head row at the current position.
    pub(crate) fn flat_value(&self) -> Result<crate::state::flat::Value<'_>, StoreError> {
        self.flat_position().value()
    }

    fn flat_position(&self) -> &FlatPosition {
        self.flat.as_ref().expect("the current flat position has a guard")
    }

    fn held_changes(&self, place: Place) -> &crate::changes::Changes {
        let (_, branch) = self.layers.as_ref().expect("a held place has a branch");
        branch.changes(place)
    }

    fn pair(&self, row: PositionedRow<R::Value>) -> Result<(Vec<u8>, R::Value), StoreError> {
        Ok(match row {
            PositionedRow::Ready { key, value } => (key, value),
            PositionedRow::File { key, value } => {
                let stored = match value {
                    Some(value) => value.into_value(),
                    None => StorageBytes::default(),
                };
                (Vec::from(key.key()), R::value(stored))
            }
            PositionedRow::Flat => {
                let position = self.flat_position();
                let value = if R::VALUES {
                    Self::owned_value(&position.value()?.get())
                } else {
                    Self::no_value()
                };
                (Vec::from(position.key()), value)
            }
            PositionedRow::Held(place) => {
                let key = Vec::from(self.position_key(&row));
                let value = if R::VALUES {
                    Self::owned_value(&self.held_value(place))
                } else {
                    Self::no_value()
                };
                (key, value)
            }
        })
    }

    /// The owned copy of a value.
    fn owned_value(value: &StorageBytes<&[u8]>) -> R::Value {
        R::value(StorageBytes { hashed: value.hashed, bytes: Vec::from(value.bytes) })
    }

    /// The value of a key projection, which reads none.
    fn no_value() -> R::Value {
        R::value(StorageBytes::inline(Vec::new()))
    }

    fn buffered_position(&mut self) -> Option<Result<PositionedRow<R::Value>, StoreError>> {
        self.flat = None;
        if self.ended {
            return None;
        }
        let (_, branch) = self.layers.as_ref()?;
        let result = (|| {
            for row in self.page.by_ref() {
                row_visited();
                let current = row.key(branch);
                if match &self.from {
                    Bound::Included(from) => current < from.as_slice(),
                    Bound::Excluded(from) => current <= from.as_slice(),
                    Bound::Unbounded => false,
                } {
                    continue;
                }
                if beyond(current, &self.to) {
                    self.ended = true;
                    return Ok(None);
                }
                let (source, walked) = match row {
                    Handed::Row(row) => match row.into_value()? {
                        Some((key, value)) => return Ok(Some(PositionedRow::Ready { key, value })),
                        None => continue,
                    },
                    Handed::Flat { row: position, bytes: _ } => {
                        self.flat = Some(position);
                        return Ok(Some(PositionedRow::Flat));
                    }
                    Handed::Held { place, bytes: _ } => {
                        if crate::generation::value(branch.changes(place), place.item()).is_some() {
                            return Ok(Some(PositionedRow::Held(place)));
                        }
                        continue;
                    }
                    Handed::Walked { source, run: walked } => (source, walked),
                };
                // reason: a handed run chose a version.
                let (_, payload) = walked.chosen().expect("a handed run's version");
                // reason: a key projection reads no value; a deletion's payload is its tag byte.
                if R::VALUES {
                    // reason: a page hands runs only while its batch's cursor is open.
                    let rows = self.rows.as_mut().expect("the handed batch's cursor");
                    if let Some(value) = rows.value(source, &walked)? {
                        return Ok(Some(PositionedRow::File {
                            key: walked.into_key(),
                            value: Some(value),
                        }));
                    }
                } else if payload != 1 {
                    return Ok(Some(PositionedRow::File { key: walked.into_key(), value: None }));
                }
            }
            Ok(None)
        })();
        if self.ended || result.is_err() {
            self.ended = true;
            self.page = Vec::new().into_iter();
            self.rows = None;
            self.held_cursor = None;
        }
        result.transpose()
    }

    /// The held cursor's first in-range entry when it precedes the next listed one.
    fn unlisted(&self, listed: Option<&[u8]>) -> Option<Key<&[u8]>> {
        let (key, _) = self.held_cursor.as_ref()?.write()?;
        let entry = Entry::of(key);
        if beyond(key, &self.to) || listed.is_some_and(|listed| entry.bytes() >= listed) {
            None
        } else {
            Some(entry)
        }
    }

    /// The page of a short entry, which is its one key: its value is the held part's write,
    /// otherwise what `get` answers from the block's merkle values or authenticated history.
    fn short_page(
        &self,
        key: &[u8],
        element: Option<&Element>,
        layers: Layers<'_>,
        place: Option<Place>,
        merkle: Option<&MerkleValues>,
    ) -> Result<(Vec<Handed<R>>, Charge), StoreError> {
        let Layers { block, branch } = layers;
        if let Some(place) = place {
            let value = crate::generation::value(branch.changes(place), place.item());
            if value.is_none() {
                return Ok((Vec::new(), Charge::default()));
            }
            let bytes = key.len() + R::payload_bytes(value);
            let added =
                bytes.checked_add(size_of::<Handed<R>>()).ok_or(StoreError::SizeOverflow)?;
            let charge = crate::import::charge(self.budget.as_ref(), added)?;
            let mut page = Vec::new();
            let Ok(()) = page.try_reserve_exact(1) else { return Err(StoreError::OutOfMemory) };
            page.push(Handed::Held { place, bytes });
            return Ok((page, charge));
        }
        if !R::VALUES {
            let value = element.expect("an unwritten entry is listed").value();
            return self.short_row(key, block, &value);
        }
        // reason: the cursor already proved that no held write hides this listed row.
        let base = self.publication.committed().published.held.drained();
        value_of(
            &self.publication,
            &self.chain,
            Layers { block, branch: base },
            merkle,
            &Target { child: None, key },
            &mut Charge::default(),
            &mut |found| {
                let Some(value) = found else { return Ok((Vec::new(), Charge::default())) };
                self.short_row(key, block, &value.as_slice())
            },
        )
    }

    /// The one present row of a short entry's base.
    fn short_row(
        &self,
        key: &[u8],
        block: u32,
        value: &StorageBytes<&[u8]>,
    ) -> Result<(Vec<Handed<R>>, Charge), StoreError> {
        let bytes = key.len() + R::payload_bytes(Some(*value));
        let added = bytes.checked_add(size_of::<Handed<R>>()).ok_or(StoreError::SizeOverflow)?;
        let mut page = Vec::new();
        let charge = crate::import::charge(self.budget.as_ref(), added)?;
        // reason: a short entry has at most one row.
        if page.try_reserve_exact(1).is_err() {
            return Err(StoreError::OutOfMemory);
        }
        page.push(Handed::Row(R::storage(key, block, Some(*value), bytes)?));
        Ok((page, charge))
    }

    fn open(&mut self) -> Result<bool, StoreError> {
        // reason: the previous entry's workspace and batch are dropped.
        self.page_charge = Charge::default();
        let child = match &self.entries {
            Entries::Child(child) => Some(child),
            Entries::First(_) | Entries::Listed(_) | Entries::Single(_) => None,
        };
        let merkle = match &self.entries {
            Entries::Listed(merkle) => Some(merkle),
            Entries::First(_) | Entries::Single(_) | Entries::Child(_) => None,
        };
        let Some((block, branch)) = &self.layers else { return Ok(false) };
        let layers = Layers { block: *block, branch };
        let unlisted;
        let (key, element) = match &self.entries {
            Entries::Child(trie) if self.entry == 0 => (trie.storage_key(), None),
            Entries::Single(key) if self.entry == 0 => (key.bytes(), None),
            Entries::First(prefix) => (prefix.as_slice(), None),
            Entries::Child(_) | Entries::Single(_) => return Ok(false),
            Entries::Listed(listed) => {
                let element = listed.elements().get(self.entry);
                unlisted = self.unlisted(element.map(Element::key));
                match (&unlisted, element) {
                    (Some(entry), _) => (entry.bytes(), None),
                    (None, Some(element)) => (element.key(), Some(element)),
                    (None, None) => return Ok(false),
                }
            }
        };
        if child.is_none() && beyond(key, &self.to) {
            return Ok(false);
        }
        let listed = element.is_some() || merkle.is_none();
        if merkle.is_some() && matches!(Entry::of(key), Key::Short(_)) {
            if !matches!(&self.from, Bound::Excluded(from) if key == from.as_slice()) {
                let place = self
                    .held_cursor
                    .as_ref()
                    .and_then(Cursor::write)
                    .filter(|(current, _)| *current == key)
                    .map(|(_, place)| place);
                let (page, charge) = self.short_page(key, element, layers, place, merkle)?;
                if place.is_some()
                    && let Some(cursor) = &mut self.held_cursor
                {
                    cursor.advance();
                }
                self.page_charge = charge;
                self.page = page.into_iter();
            }
        } else {
            let mut rows = self.batch_of(key, layers, child)?;
            rows.continue_held(self.held_cursor.take());
            self.rows = Some(rows);
        }
        self.entry += usize::from(listed);
        Ok(true)
    }

    /// The cursor over the history of the entry named by `key`, seeked to the bounds.
    fn batch_of(
        &self,
        key: &[u8],
        layers: Layers<'_>,
        child: Option<&ChildInfo>,
    ) -> Result<crate::import::history::point::Rows<'static, R>, StoreError> {
        let Layers { block, branch } = layers;
        let admit =
            crate::import::charge(self.budget.as_ref(), 2 * key.len() + size_of::<Entry>())?;
        let entry = match child {
            Some(_) => Entry::Child(Box::from(key)),
            None => Entry::Main(Entry::of(key).into_owned()),
        };
        let prefix = if child.is_none() { Vec::from(key) } else { Vec::new() };
        let from = match self.from.as_ref().map(Vec::as_slice) {
            Bound::Included(from) | Bound::Excluded(from) if child.is_none() && from < key => {
                Bound::Unbounded
            }
            Bound::Included(from) => Bound::Included(from),
            Bound::Excluded(from) => Bound::Excluded(from),
            Bound::Unbounded => Bound::Unbounded,
        };
        let mut rows = crate::import::history::point::Rows::<R>::new(
            Arc::clone(self.publication.core()),
            &self.chain,
            crate::import::history::point::Request {
                entry,
                block,
                prefix,
                limit: crate::import::history::point::Limit {
                    rows: AHEAD,
                    bytes: file::PAGE_BYTES,
                },
                absent: crate::import::history::point::Absent::Baseline,
                provenance: crate::import::history::point::Provenance::Applied,
                admit,
            },
            self.publication.hold(block),
        )
        .with_layers(Arc::clone(&self.publication), Arc::clone(branch))
        .growing(self.batch);
        rows.seek(&from, &self.to.as_ref().map(Vec::as_slice))?;
        Ok(rows)
    }

    /// Steps to the next present row of a walk with its entries already selected.
    pub(crate) fn next_position(&mut self) -> Option<Result<PositionedRow<R::Value>, StoreError>> {
        self.next_position_with(|| unreachable!("a deferred walk supplies its inventory"))
    }

    /// Steps to the next row, loading the remaining inventory when the first prefix ends.
    pub(crate) fn next_position_with(
        &mut self,
        inventory: impl FnOnce() -> Result<MerkleValues, StoreError>,
    ) -> Option<Result<PositionedRow<R::Value>, StoreError>> {
        let mut inventory = Some(inventory);
        if self.ended {
            return None;
        }
        let result = (|| loop {
            if let Some(row) = self.buffered_position() {
                return row.map(Some);
            }
            if self.ended {
                return Ok(None);
            }
            if self.rows.is_none() {
                self.list_after_first(&mut inventory)?;
                if !self.open()? {
                    return Ok(None);
                }
                if self.rows.is_none() {
                    continue;
                }
            }
            self.page = Vec::new().into_iter();
            let Some((rows, reads)) =
                self.rows.as_mut().expect("the open entry installed its cursor").handed()
            else {
                if let Some(mut rows) = self.rows.take() {
                    self.batch = rows.batch();
                    self.held_cursor = rows.take_held();
                }
                continue;
            };
            native_reads(&reads);
            drop(reads);
            self.page = rows?.into_iter();
        })();
        if !matches!(&result, Ok(Some(_))) {
            self.ended = true;
            self.page = Vec::new().into_iter();
            self.rows = None;
            self.held_cursor = None;
        }
        result.transpose()
    }

    /// Continues past the first prefix with the held cursor already at the following key.
    fn list_after_first(
        &mut self,
        inventory: &mut Option<impl FnOnce() -> Result<MerkleValues, StoreError>>,
    ) -> Result<(), StoreError> {
        if self.entry != 0
            && let Entries::First(prefix) = &self.entries
        {
            let load = inventory.take().expect("a deferred walk loads its inventory once");
            let merkle = load()?;
            self.entry =
                merkle.elements().partition_point(|element| element.key() <= prefix.as_slice());
            self.entries = Entries::Listed(merkle);
        }
        Ok(())
    }
}

impl<R: StorageRow> Iterator for HistoryRows<R> {
    type Item = Result<(Vec<u8>, R::Value), StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_position().map(|row| row.and_then(|row| self.pair(row)))
    }
}

/// Whether the inclusive or exclusive upper bound excludes this key.
fn beyond(key: &[u8], to: &Bound<Vec<u8>>) -> bool {
    match to {
        Bound::Included(to) => key > to.as_slice(),
        Bound::Excluded(to) => key >= to.as_slice(),
        Bound::Unbounded => false,
    }
}

/// The bytes a range bound holds.
fn bound_bytes(bound: &Bound<&[u8]>) -> usize {
    match bound {
        Bound::Included(key) | Bound::Excluded(key) => key.len(),
        Bound::Unbounded => 0,
    }
}

/// Whether the state of `layers` holds the root of `child`.
pub(crate) fn child_held(
    publication: &Publication,
    chain: &H256,
    layers: Layers<'_>,
    merkle: Option<&MerkleValues>,
    child: &ChildInfo,
) -> Result<bool, StoreError> {
    let key = child.prefixed_storage_key();
    value_of(
        publication,
        chain,
        layers,
        merkle,
        &Target { child: None, key: key.as_slice() },
        &mut Charge::default(),
        &mut |value| Ok(value.is_some()),
    )
}

/// The value at `key` after `block`, which the caller holds leased. Held `merkle` values answer an
/// absent main entry without a read; otherwise `value` answers it from the flat tables or from
/// history, whose absences `proof` proves.
pub(crate) fn get(
    publication: &Publication,
    chain: &H256,
    block: Option<u32>,
    merkle: Option<&MerkleValues>,
    budget: Option<&Arc<Budget>>,
    child: Option<&ChildInfo>,
    key: &[u8],
) -> Result<Option<Charged>, StoreError> {
    let Some(block) = block else { return Ok(None) };
    let mut charge = crate::import::charge(budget, 0)?;
    let value = value(
        publication,
        chain,
        block,
        merkle,
        &Target { child, key },
        &mut Charge::default(),
        &mut |found| {
            let Some(StorageBytes { hashed, bytes }) = found else { return Ok(None) };
            charge.grow(match &bytes {
                Cow::Borrowed(bytes) => bytes.len(),
                Cow::Owned(bytes) => bytes.capacity(),
            })?;
            Ok(Some(StorageBytes { hashed, bytes: bytes.into_owned() }))
        },
    )?;
    Ok(value.map(|value| Charged { value, charge }))
}

/// The node at `hash` and `prefix` in the base of `block`, the finalized block a State reads
/// beneath any held chain: its flat rows and branch nodes, or its historical reconstruction. The
/// journals above DRAINED are the held index's, which the caller probes first with the same
/// prefixed `key`. The SDK alone turns
/// a missing covered node into `InvalidStateRoot` at the root and `IncompleteDatabase` below it.
pub(crate) fn node(
    publication: &Publication,
    block: Option<u32>,
    key: &[u8],
    hash: &H256,
    prefix: &hash_db::Prefix<'_>,
    cache: &crate::nodes::SharedCache,
    historical: impl FnOnce() -> Result<Option<Vec<u8>>, StoreError>,
) -> Result<Option<Vec<u8>>, StoreError> {
    node_read();
    let Some(block) = block else { return Ok(None) };
    let tables = publication.at(block)?;
    if !flat_available(&tables.published, block) {
        return historical();
    }
    // reason: below the held journals, the node files of the drained generations after the
    // applied range hold the nodes their updates inserted; the flat rows and branch rows hold
    // the applied state's.
    if let Some(node) = crate::nodes::file::node(&tables.published.nodes, key)? {
        cache.insert_copy(hash, &node);
        return Ok(Some(node));
    }
    if let Some(row) = tables.branches()?.get(key)? {
        let node = Vec::from(row.value().1);
        cache.insert_copy(hash, &node);
        return Ok(Some(node));
    }
    if prefix.1.is_none() {
        exact_probe();
    }
    let view = &tables.published.view;
    if prefix.1.is_none()
        && let Some(row) = view.head()?.get(prefix.0)?
        && let Some(node) =
            leaf(hash, prefix, prefix.0, &row.value(), view.values()?, &prefix.0, cache)?
    {
        return Ok(Some(node));
    }
    let (from, to) = super::node_bounds(prefix);
    range_probe();
    let mut main = view.head()?.range::<&[u8]>((
        Bound::Included(from.as_slice()),
        match &to {
            Bound::Included(end) => Bound::Included(end.as_slice()),
            Bound::Excluded(end) => Bound::Excluded(end.as_slice()),
            Bound::Unbounded => Bound::Unbounded,
        },
    ))?;
    if let Some((found, row)) = main.next().transpose()?
        && let found = found.value()
        && let Some(node) = leaf(hash, prefix, found, &row.value(), view.values()?, &found, cache)?
    {
        return Ok(Some(node));
    }
    child_node(&tables, hash, prefix, cache)
}

/// The node at `hash` and `prefix` below a child trie. The SDK concatenates a child keyspace and
/// its node prefix without a delimiter, so every split naming a present child root is a
/// candidate; the requested hash selects its bytes.
fn child_node(
    tables: &Committed,
    hash: &H256,
    prefix: &hash_db::Prefix<'_>,
    cache: &crate::nodes::SharedCache,
) -> Result<Option<Vec<u8>>, StoreError> {
    let root_prefix = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
    let view = &tables.published.view;
    let roots = view.head()?;
    let mut child = [root_prefix, prefix.0].concat();
    for length in (0..=prefix.0.len()).rev() {
        child.truncate(root_prefix.len() + length);
        exact_probe();
        if roots.get(child.as_slice())?.is_none() {
            continue;
        }
        let child = child.as_slice();
        let rest = prefix.0.get(length..).expect("the split length stays within the prefix");
        let position = (rest, prefix.1);
        let (child_from, child_to) = super::node_bounds(&position);
        let upper = match &child_to {
            Bound::Included(end) => Bound::Included((child, end.as_slice())),
            Bound::Excluded(end) => Bound::Excluded((child, end.as_slice())),
            Bound::Unbounded => Bound::Unbounded,
        };
        range_probe();
        let mut rows = view
            .child_head()?
            .range::<(&[u8], &[u8])>((Bound::Included((child, child_from.as_slice())), upper))?;
        if let Some((found, row)) = rows.next().transpose()?
            && let key = found.value()
            && key.0 == child
            && let Some(node) =
                leaf(hash, &position, key.1, &row.value(), view.child_values()?, &key, cache)?
        {
            return Ok(Some(node));
        }
    }
    Ok(None)
}

/// The node at `hash` that `key`'s head row `row`, stored at `stored`, makes at `prefix`: its
/// value node where `hash` is the value's, else its leaf. The leaf is the row's: a long hashed
/// value's hash is in the row, so only a value node, or a long value the trie keeps inline,
/// reads `values`.
fn leaf<K: redb::Key + 'static>(
    hash: &H256,
    prefix: &hash_db::Prefix<'_>,
    key: &[u8],
    row: &crate::state::flat::Row<'_>,
    values: &redb::ReadOnlyTable<K, &'static [u8]>,
    stored: &K::SelfType<'_>,
    cache: &crate::nodes::SharedCache,
) -> Result<Option<Vec<u8>>, StoreError> {
    use crate::state::flat::Held;
    let value_hash = match row.held {
        Held::Out(out) if row.hashed => Some(H256(*out)),
        Held::Inline(value) if row.hashed => Some(BlakeTwo256::hash(value)),
        Held::Out(_) | Held::Inline(_) => None,
    };
    if prefix.1.is_none() && key == prefix.0 && value_hash == Some(*hash) {
        let value = crate::state::flat::value(values, stored, row)?;
        return Ok(Some(Vec::from(value.get().bytes)));
    }
    let partial = trie_db::NibbleSlice::new_offset(key, super::nibbles(prefix));
    let long;
    let value = match (&value_hash, row.held) {
        (Some(value_hash), _) => trie_db::node::Value::Node(value_hash.as_bytes()),
        (None, Held::Inline(value)) => trie_db::node::Value::Inline(value),
        (None, Held::Out(_)) => {
            long = crate::state::flat::value(values, stored, row)?;
            trie_db::node::Value::Inline(long.get().bytes)
        }
    };
    let node =
        sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(partial.right_iter(), partial.len(), value);
    if BlakeTwo256::hash(&node) != *hash {
        return Ok(None);
    }
    cache.insert_copy(hash, &node);
    Ok(Some(node))
}

/// The merkle values after `block`, reconstructed and checked against its header's `root`.
pub(crate) fn reconstructed(
    publication: &Publication,
    chain: &H256,
    block: u32,
    root: &H256,
) -> Result<MerkleValues, StoreError> {
    reconstruction();
    let (values, _) = merkle(publication, block, None, chain)?;
    if values.root() != *root {
        return Err(StoreError::RecordMismatch);
    }
    Ok(values)
}

/// A copy of `value`, charged to `charge`.
fn owned(
    value: Option<&StorageBytes<&[u8]>>,
    charge: &mut Charge,
) -> Result<Option<StorageBytes<Vec<u8>>>, StoreError> {
    let Some(&StorageBytes { hashed, bytes }) = value else { return Ok(None) };
    charge.grow(bytes.len())?;
    Ok(Some(StorageBytes { hashed, bytes: Vec::from(bytes) }))
}

/// The two layers of a block's state: the files at `block`, under what `branch` wrote.
#[derive(Clone, Copy)]
pub(crate) struct Layers<'layers> {
    /// The finalized block whose files are read, at or above the base of `branch`.
    pub block: u32,
    /// The held part of the state, whose writes hide what the files hold.
    pub branch: &'layers Arc<Branch>,
}

/// The key a read targets: its bytes in the main trie or in one child trie.
#[derive(Clone, Copy)]
pub(crate) struct Target<'target> {
    /// The child trie, or none for the main trie.
    pub child: Option<&'target ChildInfo>,
    /// The key within its trie.
    pub key: &'target [u8],
}

/// [`value_of`] the finalized state after `block`.
pub(crate) fn value<T>(
    publication: &Publication,
    chain: &H256,
    block: u32,
    merkle: Option<&MerkleValues>,
    target: &Target<'_>,
    admit: &mut Charge,
    receive: &mut impl FnMut(Option<StorageBytes<Cow<'_, [u8]>>>) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    value_of(publication, chain, publication.layers(block), merkle, target, admit, receive)
}

/// Supplies a value of the state of `layers` only for the duration of `receive`: from its held
/// part, then from the flat tables where they hold its block, otherwise from the history files it
/// selects, whose reader workspace and payload `admit` admits before they are allocated.
pub(crate) fn value_of<T>(
    publication: &Publication,
    chain: &H256,
    layers: Layers<'_>,
    merkle: Option<&MerkleValues>,
    target: &Target<'_>,
    admit: &mut Charge,
    receive: &mut impl FnMut(Option<StorageBytes<Cow<'_, [u8]>>>) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    let Target { child, key } = *target;
    let Layers { block, branch } = layers;
    value_entered();
    value_read();
    if child.is_none() && key == sp_storage::well_known_keys::CODE {
        code_read();
    }
    let entry = match child {
        None => Entry::of(key),
        Some(_) => Key::ChildRoots,
    };
    let absent = merkle.is_some_and(|merkle| merkle.position(entry.bytes()).is_none());
    if child.is_none() && absent {
        return receive(None);
    }
    let row = {
        let published = publication.at(block)?;
        if absent && block >= published.published.drained() {
            return receive(None);
        }
        if let Some(place) = branch.get(Trie::of(child.map(ChildInfo::storage_key)), key) {
            let value = crate::generation::value(branch.changes(place), place.item());
            return receive(value.map(|value| StorageBytes {
                hashed: value.hashed,
                bytes: Cow::Borrowed(value.bytes),
            }));
        }
        let finalized_merkle = published.published.finalized.is_some_and(|(head, _)| head == block)
            && !published.published.merkle.elements().is_empty();
        if merkle.is_none()
            && finalized_merkle
            && published.published.merkle.position(entry.bytes()).is_none()
        {
            return receive(None);
        }
        let flat = flat_available(&published.published, block);
        let indexed = flat
            && !published.published.indexes.is_empty()
            && indexes_hold(publication, &published, block, target)?;
        if !flat || indexed {
            let mut selections = publication.selections.lock();
            Selections::of(&mut selections, &published, block, target, publication.budget.as_ref())
                .and_then(|(selected, selection)| {
                    crate::import::history::point::select_files(
                        publication.core(),
                        chain,
                        published,
                        &crate::import::history::point::EntryKey { entry: selected, key },
                        block,
                        selection.baseline(),
                        crate::import::history::point::Absent::Baseline,
                        crate::availability::Provenance::Applied,
                        admit,
                        None,
                        Some(selection),
                    )
                })
        } else {
            return flat_value(publication, &published, block, target, admit, receive);
        }
    };
    match row? {
        Some(row) => receive(row.into_stored()?.map(|StorageBytes { hashed, bytes: value }| {
            StorageBytes { hashed, bytes: Cow::Owned(value) }
        })),
        None => receive(None),
    }
}

/// The answer of the flat tables at `block` for `target`, where the block is above no index and
/// no file selection is needed.
fn flat_value<T>(
    publication: &Publication,
    published: &Arc<Committed>,
    block: u32,
    target: &Target<'_>,
    admit: &mut Charge,
    receive: &mut impl FnMut(Option<StorageBytes<Cow<'_, [u8]>>>) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    let Target { child, key } = *target;
    let row = match child {
        None => {
            reads::record(|counts| counts.flat_probes += 1);
            let view = &published.published.view;
            crate::state::flat::live(view.head()?, view.values()?, &key)?
        }
        Some(_) => {
            let mut selections = publication.selections.lock();
            let (selected, selection) = Selections::of(
                &mut selections,
                published,
                block,
                target,
                publication.budget.as_ref(),
            )?;
            selection.flat(published, selected, key, admit)?
        }
    };
    reads::record(|counts| counts.flat_answers += 1);
    let found = row.as_ref().and_then(crate::state::flat::Found::value);
    receive(
        found.map(|value| StorageBytes { hashed: value.hashed, bytes: Cow::Borrowed(value.bytes) }),
    )
}

/// Whether the published indexes hold `target`'s entry at `block`.
fn indexes_hold(
    publication: &Publication,
    published: &Arc<Committed>,
    block: u32,
    target: &Target<'_>,
) -> Result<bool, StoreError> {
    let Target { child, key } = *target;
    if child.is_none() {
        let entry = Entry::Main(Entry::of(key).into_owned());
        return Ok(crate::state::index::holds(&published.published.indexes, &entry, key, block));
    }
    let mut selections = publication.selections.lock();
    let (entry, _) =
        Selections::of(&mut selections, published, block, target, publication.budget.as_ref())?;
    Ok(crate::state::index::holds(&published.published.indexes, entry, key, block))
}

/// The block after which history holds every write of `entry` at `block`. The store keeps every
/// block's whole change set from the start of the interval holding `block`, [`start`], where every
/// entry is snapshotted, so an entry without a snapshot at or before `block` was empty there; its
/// kept history records each key a child trie's deletion removes.
pub(crate) fn baseline(published: &Published, block: u32, entry: &Entry) -> Option<u32> {
    if block >= published.drained() {
        return None;
    }
    proven(published, block, latest(&published.catalogue, entry, block))
}

/// [`baseline`], given the entry's latest snapshot at or before `block`.
fn proven(published: &Published, block: u32, latest: Option<Catalogued<'_>>) -> Option<u32> {
    if block >= published.drained() || bounded(published, latest, block, None).snapshot().is_some()
    {
        return None;
    }
    start(published, block)
}

/// The file selections one reader derived at one block from one publication: each entry's,
/// derived by the entry's first point read there and held for its later keys. A read at another
/// block derives them again. Their owning Publication fixes the committed inputs for their life.
pub(crate) struct Selections {
    block: u32,
    /// Each entry's selection, in entry order.
    entries: Vec<(Entry, Selection)>,
    /// The entries' capacity.
    charge: Charge,
}

impl Selections {
    /// The storage entry and its selection at `block`, owned together by `held` after their
    /// first read from `published`.
    fn of<'held>(
        held: &'held mut Option<Self>,
        published: &Arc<Committed>,
        block: u32,
        target: &Target<'_>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<(&'held Entry, &'held mut Selection), StoreError> {
        let Target { child, key } = *target;
        if held.as_ref().is_some_and(|held| held.block != block) {
            *held = None;
        }
        let selections = match held.take() {
            Some(selections) => held.insert(selections),
            None => held.insert(Self {
                block,
                entries: Vec::new(),
                charge: crate::import::charge(budget, 0)?,
            }),
        };
        let at = match selections.entries.binary_search_by(|(listed, _)| match (listed, child) {
            (Entry::Main(main), None) => match main {
                Key::Prefix(prefix) => Key::Prefix(*prefix),
                Key::Short(short) => Key::Short(short.as_ref()),
                Key::ChildRoots => Key::ChildRoots,
            }
            .cmp(&Entry::of(key)),
            (Entry::Child(name), Some(child)) => name.as_ref().cmp(child.storage_key()),
            (Entry::Main(_), Some(_)) => core::cmp::Ordering::Less,
            (Entry::Child(_), None) | (Entry::Extrinsics | Entry::Index(_), _) => {
                core::cmp::Ordering::Greater
            }
        }) {
            Ok(at) => at,
            Err(at) => {
                reads::record(|counts| counts.selections += 1);
                let entry = match child {
                    Some(child) => Entry::Child(Box::from(child.storage_key())),
                    None => Entry::Main(Entry::of(key).into_owned()),
                };
                let selection = Selection::new(published, block, &entry, key.len(), budget)?;
                selections.charge.reserve(&mut selections.entries, 1)?;
                // reason: the entry's key bytes are held with its selection.
                selections.charge.grow(parity_scale_codec::Encode::encoded_size(&entry))?;
                #[expect(
                    clippy::disallowed_methods,
                    reason = "binary_search reports an insertion position of at most the length"
                )]
                selections.entries.insert(at, (entry, selection));
                at
            }
        };
        let (entry, selection) = selections
            .entries
            .get_mut(at)
            .expect("the entry was found or just inserted at this position");
        Ok((entry, selection))
    }
}

/// A child trie table read by encoded key.
type ChildTable<V> = redb::ReadOnlyTable<Stored<crate::state::flat::ChildKey>, V>;

/// A child entry's flat tables, `values` and `graves` opened by the first read that needs them,
/// and the encoded key of its last read: its prefixed child storage key and the key.
struct ChildFlat {
    head: ChildTable<crate::state::flat::Row<'static>>,
    values: Option<ChildTable<&'static [u8]>>,
    graves: Option<ChildTable<crate::state::flat::History<'static>>>,
    encoded: Vec<u8>,
    /// The length of the encoded prefixed child storage key.
    prefix: usize,
}

/// `table` of the child tries, read by encoded key.
fn child_table<V: redb::Value + 'static>(
    published: &Committed,
    table: redb::TableDefinition<'_, crate::state::flat::ChildKey, V>,
) -> Result<ChildTable<V>, StoreError> {
    let table = redb::TableDefinition::<Stored<crate::state::flat::ChildKey>, V>::new(table.name());
    Ok(published.published.view.read.open_table(table)?)
}

/// One entry's sources at a block: the inventory's proof of its absence, its boundary and
/// snapshot, and its changes files of each file range a read selected from, each with the reader
/// a read opened, kept open for the entry's next key.
pub(crate) struct Selection {
    absent: Option<u32>,
    boundary: Option<u32>,
    /// The snapshot and the block it holds the entry's values at.
    snapshot: Option<(u32, Opened)>,
    /// The entry's changes files starting in each file range, oldest first.
    ranges: Vec<(u32, Vec<Opened>)>,
    child: Option<ChildFlat>,
    /// What the selection holds besides its open readers, each of which holds its own.
    charge: Charge,
}

impl Selection {
    /// The selection of `entry` at `block` from `published`: one catalogue lookup.
    fn new(
        published: &Committed,
        block: u32,
        entry: &Entry,
        key_bytes: usize,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Self, StoreError> {
        let latest = latest(&published.published.catalogue, entry, block);
        let absent = proven(&published.published, block, latest);
        let sources = bounded(&published.published, latest, block, absent);
        let mut charge = crate::import::charge(budget, 0)?;
        let snapshot = match sources.snapshot() {
            Some(Catalogued { key: row, held: kept }) => {
                charge.grow(
                    size_of::<crate::pin::RangeFile>()
                        + parity_scale_codec::Encode::encoded_size(entry),
                )?;
                Some((
                    row.1,
                    Opened::held(
                        Arc::new(crate::pin::RangeFile::new(row.clone(), kept.clone())),
                        budget,
                    ),
                ))
            }
            None => None,
        };
        let child = match entry {
            Entry::Child(child) => {
                let prefix = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
                let Some(length) = prefix.len().checked_add(child.len()) else {
                    return Err(StoreError::SizeOverflow);
                };
                let _working_guard = crate::import::charge(budget, length)?;
                let prefixed = [prefix, child.as_ref()].concat();
                let Some(capacity) = length.checked_add(NATIVE_TUPLE_LENGTH_BYTES) else {
                    return Err(StoreError::SizeOverflow);
                };
                charge.grow(capacity)?;
                let mut encoded = <(&'static [u8], &'static [u8]) as redb::Value>::as_bytes(&(
                    prefixed.as_slice(),
                    &[][..],
                ));
                let stem = encoded.len();
                charge.reserve(&mut encoded, key_bytes)?;
                let tables = crate::state::flat::CHILDREN;
                charge.grow(
                    tables.head.name().len()
                        + tables.values.name().len()
                        + tables.graves.name().len(),
                )?;
                let head = child_table(published, tables.head)?;
                Some(ChildFlat { head, values: None, graves: None, encoded, prefix: stem })
            }
            Entry::Main(_) | Entry::Extrinsics | Entry::Index(_) => None,
        };
        Ok(Self {
            absent,
            boundary: sources.boundary(),
            snapshot,
            ranges: Vec::new(),
            child,
            charge,
        })
    }

    /// `key`'s flat state in the entry: its live row, or else its grave.
    pub(crate) fn flat(
        &mut self,
        published: &Committed,
        entry: &Entry,
        key: &[u8],
        admit: &mut Charge,
    ) -> Result<Option<crate::import::history::point::FlatRow>, StoreError> {
        match &mut self.child {
            Some(child) => {
                reads::record(|counts| counts.flat_probes += 1);
                crate::history::point_got();
                child.encoded.truncate(child.prefix);
                self.charge.reserve(&mut child.encoded, key.len())?;
                child.encoded.extend_from_slice(key);
                let tables = crate::state::flat::CHILDREN;
                let values = match child.values.take() {
                    Some(values) => values,
                    None => child_table(published, tables.values)?,
                };
                let values = child.values.insert(values);
                let encoded = child.encoded.as_slice();
                if let Some(found) = crate::state::flat::live(&child.head, values, &encoded)? {
                    return Ok(Some(found));
                }
                let graves = match child.graves.take() {
                    Some(graves) => graves,
                    None => child_table(published, tables.graves)?,
                };
                let graves = child.graves.insert(graves);
                Ok(graves.get(encoded)?.map(crate::state::flat::Found::dead))
            }
            None => {
                let point = crate::import::history::point::EntryKey { entry, key };
                crate::import::history::point::flat(published, &point, admit)
            }
        }
    }

    /// The empty baseline from the component with no preceding snapshot.
    pub(crate) fn baseline(&self) -> Option<u32> {
        self.absent
    }

    /// [`holding::HistoryAnchor::boundary`] of the selection's sources.
    pub(crate) fn boundary(&self) -> Option<u32> {
        self.boundary
    }

    /// The block the entry's snapshot holds its values at, where it has one.
    pub(crate) fn snapshot(&self) -> Option<u32> {
        self.snapshot.as_ref().map(|(from, _)| *from)
    }

    /// The entry's snapshot and the block it holds the values at.
    pub(crate) fn snapshot_file(&mut self) -> Option<(u32, &mut Opened)> {
        self.snapshot.as_mut().map(|(from, opened)| (*from, opened))
    }

    /// The position of file range `range` here and the entry's changes files starting in it,
    /// oldest first, taken from `ranges` by the range's first read.
    pub(crate) fn files(
        &mut self,
        catalogue: &crate::store::Catalogue,
        entry: &Entry,
        range: u32,
    ) -> Result<(usize, &mut [Opened]), StoreError> {
        let found = self.ranges.iter().position(|(held, _)| *held == range);
        let at = match found {
            Some(at) => at,
            None => {
                let files = crate::import::history::point::sources(catalogue, entry, range);
                let budget = self.charge.budget().cloned();
                let mut opened = Vec::new();
                for file in files {
                    if opened.len() == opened.capacity() {
                        let more = opened.len().max(1);
                        self.charge.reserve(&mut opened, more)?;
                    }
                    opened.push(Opened::held(Arc::clone(file), budget.as_ref()));
                }
                self.charge.reserve(&mut self.ranges, 1)?;
                self.ranges.push((range, opened));
                self.ranges.len() - 1
            }
        };
        let (_, opened) =
            self.ranges.get_mut(at).expect("the range position was found or just pushed");
        Ok((at, opened))
    }

    /// The changes file at `index` of the file range at `at` that [`Self::files`] returned.
    pub(crate) fn file(&mut self, at: usize, index: usize) -> &mut Opened {
        let (_, opened) =
            self.ranges.get_mut(at).expect("the position came from Self::files of this selection");
        opened.get_mut(index).expect("the index came from the files Self::files returned")
    }
}

/// A file of a selection and, once a read opened it, its region and reader.
pub(crate) struct Opened {
    file: Arc<crate::pin::RangeFile>,
    /// The account the reader's workspace is charged to while it is held open.
    budget: Option<Arc<Budget>>,
    open: Option<(Arc<crate::pin::CheckedRegion>, file::raw::paged::Pages<'static>, Charge)>,
}

impl Opened {
    /// The catalogue row `row` of a file held by `kept`, unopened; its reader's workspace is the
    /// node's own work.
    pub(crate) fn new(row: (Kind, u32), kept: crate::pin::Kept) -> Self {
        Self::held(Arc::new(crate::pin::RangeFile::new(row, kept)), None)
    }

    /// `file`, unopened, its reader's workspace charged to `budget` while open.
    fn held(file: Arc<crate::pin::RangeFile>, budget: Option<&Arc<Budget>>) -> Self {
        Self { file, budget: budget.cloned(), open: None }
    }

    /// The file's catalogue row.
    pub(crate) fn row(&self) -> (&(Kind, u32), &crate::pin::Kept) {
        self.file.row()
    }

    /// The file's region and reader, found and opened by the file's first read, which charges
    /// the reader's workspace with its counter record to the holder's account before either is
    /// allocated, for as long as the reader is held.
    pub(crate) fn open(
        &mut self,
        core: &Core,
    ) -> Result<(&crate::pin::CheckedRegion, &mut file::raw::paged::Pages<'static>), StoreError>
    {
        // reason: an unconditional opening accepts every region.
        Ok(self
            .open_if(core, |_, _| Ok(true))?
            .expect("an unconditional opening yields its reader"))
    }

    /// Constructs and charges an unopened reader only if `accept` accepts its region. The
    /// predicate receives discovery counts, or an already-open reader's pending counts.
    pub(crate) fn open_if(
        &mut self,
        core: &Core,
        accept: impl FnOnce(
            &crate::pin::CheckedRegion,
            &mut file::raw::Reads,
        ) -> Result<bool, StoreError>,
    ) -> Result<
        Option<(&crate::pin::CheckedRegion, &mut file::raw::paged::Pages<'static>)>,
        StoreError,
    > {
        let (region, reader, _) = match &mut self.open {
            Some(open) => {
                if !accept(&open.0, open.1.reads_mut())? {
                    return Ok(None);
                }
                open
            }
            slot @ None => {
                let chain = core.chain.genesis_hash();
                let ((kind, _), kept) = self.file.row();
                let (region, mut opening) = match self.file.region() {
                    Some(region) => (Arc::clone(region), file::raw::Reads::default()),
                    None => self.file.find(&chain)?,
                };
                if !accept(&region, &mut opening)? {
                    return Ok(None);
                }
                let pin = kept.held(&chain, kind).owned();
                let bytes = pin.region_bytes(&region)?;
                let Some(workspace) =
                    bytes.checked_add(size_of::<crate::import::cursor::FileReads>())
                else {
                    return Err(StoreError::SizeOverflow);
                };
                let charge = crate::import::charge(self.budget.as_ref(), workspace)?;
                let reader = pin.into_region(&region, opening, bytes)?;
                reads::record(|counts| counts.reader_opens += 1);
                slot.insert((region, reader, charge))
            }
        };
        Ok(Some((region, reader)))
    }
}

/// Reconstructs one captured commitment from the current flat boundary or native history.
pub(crate) fn merkle(
    publication: &Publication,
    at: u32,
    budget: Option<&Arc<Budget>>,
    chain: &H256,
) -> Result<(MerkleValues, Charge), StoreError> {
    let guard = publication.at(at)?;
    let published = &*guard;
    let mut charge = crate::import::charge(budget, 0)?;
    let mut base = Vec::new();
    let mut values = Vec::new();
    let Some(source) = merkle_source(&published.published, at) else {
        return Err(StoreError::MissingHistory { block: at });
    };
    if let MerkleSource::File(record) = source {
        let kind = Kind::Chain(file::Chain::Merkle);
        let boundary = file::domain(&kind, &record.record().range).first;
        let pin = record.held(chain, &kind);
        read_merkle(&pin, boundary, None, &mut base, &mut charge)?;
        read_merkle(&pin, at, Some(boundary), &mut values, &mut charge)?;
    } else {
        table_opened();
        let table_guard = published.read.open_table(MERKLE)?;
        let range = table_guard.iter()?;
        for row in range {
            let (key, value) = row?;
            replace(&mut base, key.value(), Some(&value.value()), &mut charge)?;
        }
        drop(table_guard);
        for (_, span, journal) in &published.sources {
            if *span.start() > at {
                break;
            }
            let changed = journal.payloads.iter().take_while(|changes| changes.number() <= at);
            for crate::changes::MerkleRow { key, value } in
                changed.flat_map(|changes| changes.merkle_rows())
            {
                replace(&mut values, key, value.as_ref(), &mut charge)?;
            }
        }
    }
    merkle_values(base, values, charge)
}

/// The merkle values of `base`, the canonical snapshot, with `values`' changes applied, charged
/// to `charge`.
fn merkle_values(
    base: Versions,
    values: Versions,
    mut charge: Charge,
) -> Result<(MerkleValues, Charge), StoreError> {
    charge.grow(base.len() * size_of::<(Key<Vec<u8>>, bool, Vec<u8>)>())?;
    let mut rows = Vec::with_capacity(base.len());
    for (key, value) in base {
        let Some(datum) = value else { return Err(StoreError::MalformedPage) };
        charge.grow(key.len())?;
        let entry = Entry::of(&key).into_owned();
        rows.push(Row { entry, value: datum });
    }
    let canonical = crate::verify::canonical(rows, &mut charge)?;
    charge.grow(values.len() * size_of::<(Key<Vec<u8>>, Option<StorageBytes<Vec<u8>>>)>())?;
    let mut changes = Vec::with_capacity(values.len());
    for (key, value) in values {
        charge.grow(key.len())?;
        changes.push((Entry::of(&key).into_owned(), value));
    }
    let merkle_values = crate::verify::apply(&canonical, changes, &mut charge)?;
    drop(canonical);
    let _ = crate::verify::root(&merkle_values, &mut charge)?;
    let retained = crate::verify::retained(merkle_values.elements())?;
    if retained > charge.bytes() {
        charge.grow(retained - charge.bytes())?;
    } else {
        charge.shrink(charge.bytes() - retained);
    }
    Ok((merkle_values, charge))
}

fn replace(
    values: &mut Versions,
    key: &[u8],
    value: Option<&StorageBytes<&[u8]>>,
    charge: &mut Charge,
) -> Result<(), StoreError> {
    let found = values.binary_search_by(|(found, _)| found.as_slice().cmp(key));
    match found {
        Ok(index) => {
            let value = owned(value, charge)?;
            let (_, slot) =
                values.get_mut(index).expect("binary_search found this index in the versions");
            let old = core::mem::replace(slot, value);
            if let Some(previous) = old {
                charge.shrink(previous.bytes.capacity());
            }
        }
        Err(index) => {
            let more = if values.len() == values.capacity() { values.capacity().max(1) } else { 0 };
            let slots = more
                .checked_mul(size_of::<(Vec<u8>, Option<StorageBytes<Vec<u8>>>)>())
                .ok_or(StoreError::SizeOverflow)?;
            let bytes = slots.checked_add(key.len()).ok_or(StoreError::SizeOverflow)?;
            let before = charge.bytes();
            charge.grow(bytes)?;
            let value = match owned(value, charge) {
                Ok(value) => value,
                Err(error) => {
                    charge.shrink(bytes);
                    return Err(error);
                }
            };
            if more > 0 && values.try_reserve_exact(more).is_err() {
                drop(value);
                charge.shrink(charge.bytes() - before);
                return Err(StoreError::OutOfMemory);
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "binary_search reports an insertion position of at most the length"
            )]
            values.insert(index, (key.to_vec(), value));
        }
    }
    Ok(())
}

/// Each entry's merkle value at `at` and after `after`, from the merkle chain file `pin` holds.
fn read_merkle(
    pin: &crate::pin::Pin<'_>,
    at: u32,
    after: Option<u32>,
    values: &mut Versions,
    charge: &mut Charge,
) -> Result<(), StoreError> {
    let workspace = pin.read_bytes()?;
    let _working_guard = crate::import::charge(charge.budget(), workspace)?;
    let mut rows = pin.scan_keys(workspace, 0..=at, None)?;
    rows.latest();
    while let Some(required) = rows.required()? {
        let _row_guard = crate::import::charge(charge.budget(), required)?;
        for row in rows.read(required)?.into_iter().flatten() {
            if after.is_none_or(|after| row.block > after) {
                let value = file::storage(row.payload())?;
                replace(values, row.key(), value.as_ref(), charge)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::changes::Changes;
    use crate::generation::{Generation, KeyRef};
    use core::sync::atomic::Ordering;
    use core::time::Duration;
    use frame_decode::storage::encode_storage_key_prefix;
    use sc_client_api::Backend as _;
    use sc_client_api::backend::NewBlockState;
    use sp_blockchain::HeaderBackend as _;
    use sp_state_machine::backend::AsTrieBackend as _;
    use sp_state_machine::{Backend as _, IterArgs, StorageIterator as _};
    use std::collections::BTreeMap;
    // claim(imports): the test module is its own module, so this declaration cannot join the file's own
    use std::sync::mpsc;

    type AtReturn = Box<dyn FnOnce(u64)>;

    thread_local! {
        #[expect(clippy::disallowed_types, reason = "a one-shot hook the code tests set through with_borrow_mut")]
        pub(crate) static VALUE_ENTRY: core::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { core::cell::RefCell::new(None) };
        /// Point reads that reached a source: a held block's change or `value`.
        #[expect(clippy::disallowed_types, reason = "a counter of one thread")]
        pub(crate) static VALUE_READS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
        #[expect(clippy::disallowed_types, reason = "a counter of one thread")]
        pub(crate) static RECONSTRUCTIONS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
        #[expect(clippy::disallowed_types, reason = "a counter of one thread")]
        pub(crate) static CODE_VALUES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
        /// Exact gets and range reads of flat tables on this thread.
        #[expect(clippy::disallowed_types, reason = "a counter pair of one thread")]
        pub(crate) static FLAT_PROBES: core::cell::Cell<(usize, usize)> = const { core::cell::Cell::new((0, 0)) };
        #[expect(clippy::disallowed_types, reason = "a counter of one thread")]
        pub(crate) static NODE_READS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
        #[expect(clippy::disallowed_types, reason = "a counter of one thread")]
        pub(crate) static VISITED: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
        #[expect(clippy::disallowed_types, reason = "counters of one thread")]
        pub(crate) static NATIVE_READS: core::cell::Cell<(u64, u64, u64, u64)> = const { core::cell::Cell::new((0, 0, 0, 0)) };
        /// The least and greatest commit actually acquired since the last reset.
        #[expect(clippy::disallowed_types, reason = "a Copy range of one thread")]
        pub(crate) static ACQUIRED: core::cell::Cell<Option<(u64, u64)>> = const { core::cell::Cell::new(None) };
        /// Catalogue lookups of an entry's latest snapshot on this thread.
        #[expect(clippy::disallowed_types, reason = "a counter of one thread")]
        pub(crate) static SNAPSHOT_LOOKUPS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
        /// Runs as `Publication::at` returns a publication, before its caller reads through it.
        #[expect(clippy::disallowed_types, reason = "a one-shot hook of one thread, taken and set whole")]
        pub(crate) static AT_RETURN: core::cell::Cell<Option<AtReturn>> = const { core::cell::Cell::new(None) };
    }

    impl Publication {
        /// A per-call reader's, starting at the current publication.
        pub(crate) fn current(core: &Arc<Core>) -> Self {
            Self::new(core, core.published.load_full())
        }
    }

    fn state(store: &crate::Store, number: u32) -> crate::BlockTrie<crate::state::FlatStorage> {
        let hash = store.hash(number).unwrap().unwrap();
        store.state_at(hash, sc_client_api::TrieCacheContext::Untrusted).unwrap()
    }

    fn assert_acquired(state: &crate::BlockTrie<crate::state::FlatStorage>) {
        if let Some(commits) = ACQUIRED.get() {
            let commit = state.flat().publication.installed.commit;
            assert_eq!(commits, (commit, commit), "every acquired commit is captured");
        }
    }

    fn next(
        store: &crate::Store,
        number: u32,
        state: &crate::BlockTrie<crate::state::FlatStorage>,
        from: Bound<&[u8]>,
    ) -> Option<(Vec<u8>, StorageBytes<Vec<u8>>)> {
        HistoryRows::<file::Row>::new(
            &Arc::new(Publication::current(store.core())),
            &store.chain().genesis_hash(),
            Some(number),
            Entries::Listed(state.merkle().unwrap().clone()),
            None,
            &(from, Bound::Unbounded),
        )
        .unwrap()
        .next()
        .transpose()
        .unwrap()
    }

    fn get(
        store: &crate::Store,
        number: u32,
        state: &crate::BlockTrie<crate::state::FlatStorage>,
        key: &[u8],
    ) -> Option<StorageBytes<Vec<u8>>> {
        super::get(
            &Publication::current(store.core()),
            &store.chain().genesis_hash(),
            Some(number),
            Some(state.merkle().unwrap()),
            None,
            None,
            key,
        )
        .unwrap()
        .map(|Charged { value, charge: _charge }| value)
    }

    fn rows(
        store: &crate::Store,
        number: u32,
        state: &crate::BlockTrie<crate::state::FlatStorage>,
    ) -> BTreeMap<Vec<u8>, StorageBytes<Vec<u8>>> {
        let mut rows = BTreeMap::new();
        let mut after = Bound::Unbounded;
        while let Some((key, value)) = next(store, number, state, after.as_ref().map(Vec::as_slice))
        {
            assert!(rows.insert(key.clone(), value).is_none());
            after = Bound::Excluded(key);
        }
        rows
    }

    #[test]
    fn captured_head_keeps_its_merkle_after_a_new_overlay() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let merkle = MerkleValues::new(vec![Row {
            entry: Entry::of(b"retained").into_owned(),
            value: StorageBytes::inline(vec![7; 4096]),
        }])
        .unwrap();
        let root = merkle.root();
        crate::store::tests::overlay(&store, merkle);
        let captured = store.state().unwrap();
        let empty = MerkleValues::new(Vec::new()).unwrap();
        let replaced = empty.root();
        crate::store::tests::overlay(&store, empty);
        assert_eq!(captured.merkle().unwrap().root(), root);
        assert_eq!(store.state().unwrap().merkle().unwrap().root(), replaced);
    }

    #[test]
    fn uninitialized_flat_state_does_not_prove_historical_absence() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        // reason: a hashed short value is not its merkle value, so no held history answers it.
        let merkle = MerkleValues::new(vec![Row {
            entry: Entry::of(b"present").into_owned(),
            value: StorageBytes::hashed(vec![7; 32]),
        }])
        .unwrap();
        let genesis = store.chain().genesis_hash();
        let get = |block: Option<u32>, child: Option<&ChildInfo>, key: &[u8]| {
            super::get(
                &Publication::current(store.core()),
                &genesis,
                block,
                Some(&merkle),
                None,
                child,
                key,
            )
        };
        let next = |block: Option<u32>, child: Option<&ChildInfo>| {
            HistoryRows::<file::Row>::new(
                &Arc::new(Publication::current(store.core())),
                &genesis,
                block,
                match child {
                    Some(child) => Entries::Child(child.clone()),
                    None => Entries::Listed(merkle.clone()),
                },
                None,
                &(Bound::Unbounded, Bound::Unbounded),
            )?
            .next()
            .transpose()
        };
        let rows = |upper: Bound<&[u8]>| {
            HistoryRows::<file::Row>::new(
                &Arc::new(Publication::current(store.core())),
                &genesis,
                Some(100),
                Entries::Listed(merkle.clone()),
                None,
                &(Bound::Unbounded, upper),
            )
            .unwrap()
        };
        let error = get(Some(100), None, b"present").unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Unavailable);
        assert!(matches!(error, StoreError::MissingHistory { block: 100 }), "{error:?}");
        assert!(get(Some(100), None, b"absent").unwrap().is_none());
        assert_eq!(next(Some(100), None).unwrap_err().kind(), crate::ErrorKind::Unavailable);
        for upper in [Bound::Excluded(b"present".as_slice()), Bound::Included(b"pre".as_slice())] {
            assert!(rows(upper).next().is_none());
        }
        let mut cursor = rows(Bound::Unbounded);
        assert_eq!(cursor.next().unwrap().unwrap_err().kind(), crate::ErrorKind::Unavailable);
        assert!(cursor.next().is_none());
        assert!(cursor.page.as_slice().is_empty());
        assert!(cursor.rows.is_none());
        drop(cursor);
        let child = ChildInfo::new_default(b"absent-child");
        assert!(get(Some(100), Some(&child), b"key").unwrap().is_none());
        // reason: a scan of a child asks history whether the block holds the child, as the SDK
        // backend's iteration does; a point read answers from the merkle values it holds.
        assert_eq!(
            next(Some(100), Some(&child)).unwrap_err().kind(),
            crate::ErrorKind::Unavailable
        );
        assert!(get(None, None, b"present").unwrap().is_none());
        assert!(next(None, None).unwrap().is_none());
    }

    #[test]
    fn child_membership_without_historical_inventory_is_unavailable() {
        let directory = shukuzo_test_utils::directory::scratch();
        let pairs = vec![
            (sp_storage::well_known_keys::CODE.to_vec(), crate::store::tests::runtime_code()),
            (b"a".to_vec(), vec![1]),
        ];
        let root = BlakeTwo256::trie_root(pairs.clone(), sp_storage::StateVersion::V1);
        let headers = shukuzo_test_support::history::chain(101, H256::zero(), [root]);
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::fork(0, (headers[0].hash(), 101))],
        );
        let finalized = store.chain().authority_set().advance(&headers, None).unwrap().unwrap();
        {
            let _import = store.import_lock().write();
            let _ = store
                .bootstrap(
                    pairs.into_iter().map(|(key, value)| {
                        let hashed = value.len() >= 33;
                        Ok(crate::Row {
                            child: None,
                            key,
                            value: StorageBytes { hashed, bytes: value },
                        })
                    }),
                    &finalized,
                    None,
                )
                .unwrap();
        }
        let head = store.state().unwrap();
        let child = ChildInfo::new_default(b"absent-child");
        assert!(100 < store.core().published.load().published.drained());
        let error = super::get(
            &Publication::current(store.core()),
            &store.chain().genesis_hash(),
            Some(100),
            Some(head.merkle().unwrap()),
            None,
            Some(&child),
            b"key",
        )
        .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Unavailable);
    }

    /// A short value whose history the store does not hold answers unavailable whether its merkle
    /// value is the value or its hash, although the flat state holds a value with that hash: one
    /// record, history, answers a historical block.
    #[test]
    fn value_below_history_start_is_unavailable() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let (code, inline) = (vec![5; 64], vec![7]);
        let write = store.core().state.begin_write().unwrap();
        {
            let mut state =
                crate::state::flat::Trie::open(&write, &crate::state::flat::MAIN).unwrap();
            crate::state::flat::tests::set(
                &mut state,
                &b"hashed".as_slice(),
                Some(StorageBytes::hashed(code.as_slice())),
                crate::state::flat::History::at(0),
            );
            crate::state::flat::tests::set(
                &mut state,
                &b"inline".as_slice(),
                Some(StorageBytes::inline(inline.as_slice())),
                crate::state::flat::History::at(0),
            );
        }
        write.commit().unwrap();
        let merkle = MerkleValues::new(vec![
            Row {
                entry: Entry::of(b"hashed").into_owned(),
                value: StorageBytes::hashed(BlakeTwo256::hash(&code).as_bytes().to_vec()),
            },
            Row {
                entry: Entry::of(b"inline").into_owned(),
                value: StorageBytes::inline(inline.clone()),
            },
            Row {
                entry: Entry::of(b"other").into_owned(),
                value: StorageBytes::hashed(vec![9; 32]),
            },
        ])
        .unwrap();
        let get = |key: &[u8]| {
            super::get(
                &Publication::current(store.core()),
                &store.chain().genesis_hash(),
                Some(100),
                Some(&merkle),
                None,
                None,
                key,
            )
            .map(|found| found.map(|Charged { value, charge: _charge }| value))
            .map_err(|error| error.kind())
        };
        for key in [b"hashed".as_slice(), b"inline", b"other"] {
            assert_eq!(
                get(key),
                Err(crate::ErrorKind::Unavailable),
                "{:?}",
                String::from_utf8_lossy(key)
            );
        }
        assert_eq!(get(b"absent"), Ok(None));
    }

    #[test]
    fn merkle_point_skips_oversized_earlier_values() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let large = vec![7; 4 << 20];
        crate::close::tests::segment_rows(
            &store,
            [(1, large.as_slice()), (2, b"later".as_slice())]
                .into_iter()
                .map(|(block, value)| {
                    crate::close::tests::change(
                        KeyRef::Merkle(b"a"),
                        block,
                        Some(StorageBytes::inline(value)),
                    )
                    .unwrap()
                })
                .collect(),
        )
        .unwrap();
        let held = || {
            let _files = store.core().files.read();
            let published = store.core().published.load();
            let merkle = Kind::Chain(file::Chain::Merkle);
            crate::pin::open_row(
                store.core(),
                &store.chain().genesis_hash(),
                &merkle,
                1,
                published.published.catalogue.get(&(merkle.clone(), 1)).unwrap().record(),
            )
            .unwrap()
        };
        // reason: a paged region's workspace holds its largest value, which a reader assembles
        // from its pages; `read_merkle` charges the region's workspace and its rows' reader, each
        // bounded by it, and the earlier value is skipped when it is not kept beyond them.
        let workspace = held().read_bytes().unwrap();
        let budget = Arc::new(Budget::new(2 * workspace + file::READ_BYTES).unwrap());
        let mut charge = budget.charge(0).unwrap();
        let mut values = Vec::new();
        read_merkle(&held(), 2, Some(0), &mut values, &mut charge).unwrap();
        assert_eq!(values, vec![(b"a".to_vec(), Some(StorageBytes::inline(b"later".to_vec())))]);
    }

    #[test]
    fn merkle_capture_applies_suffix_deltas_and_tombstones() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let prefix = [0x10; 32];
        let leaf = |depth, value| {
            let partial = trie_db::NibbleSlice::new_offset(&prefix, depth);
            sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
                partial.right_iter(),
                partial.len(),
                trie_db::node::Value::Inline(&[value]),
            )
        };
        let base = MerkleValues::new(vec![
            Row { entry: Entry::of(&prefix).into_owned(), value: StorageBytes::inline(leaf(1, 1)) },
            Row { entry: Entry::of(b"z").into_owned(), value: StorageBytes::inline(vec![9]) },
        ])
        .unwrap();
        let write = store.core().db.begin_write().unwrap();
        {
            let mut table = write.open_table(MERKLE).unwrap();
            for element in base.elements() {
                let _ = table.insert(element.key(), element.value()).unwrap();
            }
        }
        let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (2, [2; 32])).unwrap();
        write.commit().unwrap();
        let generation = Generation::new(Arc::new(event_listener::Event::new()));
        generation
            .append(&[
                Arc::new(
                    Changes::new(
                        1,
                        sp_storage::StateVersion::V1,
                        Vec::new(),
                        Vec::new(),
                        vec![
                            (
                                Entry::of(&prefix).into_owned(),
                                Some(StorageBytes::inline(leaf(64, 2))),
                            ),
                            (Entry::of(b"z").into_owned(), None),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Changes::new(
                        2,
                        sp_storage::StateVersion::V1,
                        Vec::new(),
                        Vec::new(),
                        vec![
                            (
                                Entry::of(&prefix).into_owned(),
                                Some(StorageBytes::inline(leaf(64, 3))),
                            ),
                            (Entry::of(b"b").into_owned(), Some(StorageBytes::inline(vec![4]))),
                        ],
                    )
                    .unwrap(),
                ),
            ])
            .unwrap();
        let mut published = store.core().facts();
        published.finalized = Some((2, H256([2; 32])));
        published.generations =
            Arc::new(vec![crate::store::LiveGeneration { ordinal: 0, blocks: 1..=2, generation }]);
        store.core().install(store.core().opened(published).unwrap());
        let published = store.core().published.load_full();
        for (at, entries) in [
            (0, vec![(prefix.to_vec(), vec![1]), (b"z".to_vec(), vec![9])]),
            (1, vec![(prefix.to_vec(), vec![2])]),
            (2, vec![(prefix.to_vec(), vec![3]), (b"b".to_vec(), vec![4])]),
        ] {
            let (actual, _) = merkle(
                &Publication::new(store.core(), Arc::clone(&published)),
                at,
                None,
                &store.chain().genesis_hash(),
            )
            .unwrap();
            assert_eq!(
                actual.root(),
                BlakeTwo256::trie_root(entries, sp_storage::StateVersion::V1),
                "block {at}"
            );
        }
    }

    #[test]
    fn borrowed_values_and_generation_cursor_admit_only_materialized_output() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let large = vec![7; 400 << 10];
        crate::store::tests::stated(&store, |write| {
            crate::state::flat::tests::insert(
                write,
                crate::state::flat::MAIN,
                b"flat".as_slice(),
                Some(StorageBytes::inline(large.as_slice())),
                1,
            );
        });
        let write = store.core().db.begin_write().unwrap();
        let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (1, [1; 32])).unwrap();
        write.commit().unwrap();
        let generation = Generation::new(Arc::new(event_listener::Event::new()));
        let changes = [Arc::new(
            Changes::new(
                1,
                sp_storage::StateVersion::V1,
                vec![(b"changed".to_vec(), Some(vec![3])), (b"gone".to_vec(), None)],
                Vec::new(),
                Vec::new(),
            )
            .unwrap(),
        )];
        generation.append(&changes).unwrap();
        let mut published = store.core().facts();
        published.finalized = Some((1, H256([1; 32])));
        published.held =
            crate::state::held::tests::undrained(0, published.finalized.as_ref(), &changes);
        published.generations =
            Arc::new(vec![crate::store::LiveGeneration { ordinal: 0, blocks: 1..=1, generation }]);
        store.core().install(store.core().opened(published).unwrap());
        for (key, expected) in [
            (b"flat".as_slice(), Some(large.as_slice())),
            (b"changed".as_slice(), Some([3].as_slice())),
            (b"gone".as_slice(), None),
            (b"absent".as_slice(), None),
        ] {
            value(
                &Publication::current(store.core()),
                &store.chain().genesis_hash(),
                1,
                None,
                &Target { child: None, key },
                &mut Charge::default(),
                &mut |found| {
                    assert_eq!(
                        found,
                        expected.map(|value| StorageBytes::inline(Cow::Borrowed(value)))
                    );
                    Ok(())
                },
            )
            .unwrap();
        }
        let mut no_workspace = crate::tests::observed_charge(|_: usize| -> bool {
            panic!("borrowed live values and generation cursors need no payload workspace")
        });
        let mut rows = crate::import::cursor::Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(b"changed").into_owned()))),
            1..=1,
            crate::store::Hold::Work(store.core().lease(*(1..=1).start())),
        )
        .unwrap();
        let refuse = |_: usize| Err(StoreError::InsufficientMemory);
        assert_eq!(
            rows.read_with(&mut no_workspace, &refuse, None).unwrap_err().kind(),
            crate::ErrorKind::Exhausted
        );
        let admitted = core::sync::atomic::AtomicUsize::new(0);
        let reserve = |bytes| {
            assert!(bytes < 1024);
            admitted.store(bytes, Ordering::Relaxed);
            Ok(())
        };
        let page = rows.read_with(&mut no_workspace, &reserve, None).unwrap().unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].key(), b"changed");
        assert_eq!(
            file::storage(page[0].payload()).unwrap(),
            Some(StorageBytes::inline([3].as_slice()))
        );
        assert!(admitted.load(Ordering::Relaxed) >= page[0].key().len() + page[0].payload().len());
        assert!(rows.read_with(&mut no_workspace, &reserve, None).unwrap().is_none());
    }

    #[test]
    fn point_reads_match_iteration() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        {
            let _closing = store.import_lock().upgradable_read();
            assert!(store.close().unwrap().is_some());
        }
        for number in 4091..4095 {
            let hash = store.hash(number).unwrap().unwrap();
            let root = store.header(hash).unwrap().unwrap().state_root;
            let kept = state(&store, number);
            let expected = rows(&store, number, &kept);
            assert_eq!(kept.merkle().unwrap().root(), root);
            for (key, value) in &expected {
                assert_eq!(get(&store, number, &kept, key).as_ref(), Some(value));
            }
            for account in 0..5 {
                for name in ["Written", "Second"] {
                    let key = [encode_storage_key_prefix("Kept", name).as_slice(), &[account; 32]]
                        .concat();
                    assert_eq!(
                        get(&store, number, &kept, &key),
                        expected.get(&key).cloned(),
                        "{number}"
                    );
                }
            }
            assert!(crate::store::tests::only_published(&store));
        }
    }

    /// A scan releases each entry's workspace before it opens the next: once every row is read,
    /// the scan holds none of its budget.
    #[test]
    fn scans_release_each_entry_workspace() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        {
            let _closing = store.import_lock().upgradable_read();
            assert!(store.close().unwrap().is_some());
        }
        let kept = state(&store, 4094);
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let mut rows = HistoryRows::<file::Row>::new(
            &Arc::new(Publication::current(store.core())),
            &store.chain().genesis_hash(),
            Some(4094),
            Entries::Listed(kept.merkle().unwrap().clone()),
            Some(&budget),
            &(Bound::Unbounded, Bound::Unbounded),
        )
        .unwrap();
        let mut read = 0;
        for row in rows.by_ref() {
            drop(row.unwrap());
            read += 1;
        }
        assert!(read > 1);
        assert_eq!(budget.remaining_shared(), budget.limit(), "after {read} rows");
        drop(rows);
    }

    #[test]
    fn point_get_moves_its_payload() {
        let code = crate::import::tests::kept::runtime_with_padding();
        let (_directory, store, _) = crate::import::tests::kept::history([
            code.clone(),
            code.clone(),
            code.clone(),
            code.clone(),
        ]);
        {
            let _closing = store.import_lock().upgradable_read();
            assert!(store.close().unwrap().is_some());
        }
        let number = 4094;
        let kept = state(&store, number);
        let key = sp_storage::well_known_keys::CODE;
        let value = code;
        let get = || {
            super::get(
                &Publication::current(store.core()),
                &store.chain().genesis_hash(),
                Some(number),
                Some(kept.merkle().unwrap()),
                None,
                None,
                key,
            )
            .unwrap()
            .unwrap()
        };
        let (Charged { value: found, charge }, first_bytes) = crate::tests::allocated_bytes(get);
        let (Charged { value: warmed, charge: warmed_charge }, warm_peak) =
            crate::tests::allocated(get);
        assert_eq!(found.bytes, *value);
        assert_eq!(warmed.bytes, *value);
        assert!(
            first_bytes < 5 * value.len() + key.len(),
            "first point read allocated {first_bytes} bytes for {} value bytes",
            value.len()
        );
        assert!(
            warm_peak < 2 * value.len() + key.len(),
            "point reads allocated {first_bytes} bytes first and {warm_peak} warmed beside its {} byte payload and {} byte key",
            value.len(),
            key.len()
        );
        assert!(charge.bytes() >= found.bytes.capacity());
        assert!(warmed_charge.bytes() >= warmed.bytes.capacity());
        drop(((found, charge), (warmed, warmed_charge)));
    }

    #[test]
    fn absent_child_needs_no_older_child_changes() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        {
            let _closing = store.import_lock().upgradable_read();
            assert!(store.close().unwrap().is_some());
        }
        let child = ChildInfo::new_default(b"kept");
        let entry = Entry::Child(child.storage_key().into());
        let mut published = store.core().facts();
        let keys: Vec<_> = published
            .catalogue
            .iter()
            .filter_map(|(key, _)| {
                if matches!(&key.0, Kind::Storage(file::Storage::Changes(found)) if *found == entry)
                {
                    Some(key.clone())
                } else {
                    None
                }
            })
            .collect();
        assert_ne!(keys, []);
        let write = store.core().db.begin_write().unwrap();
        {
            let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
            for key in keys {
                let _ = files.remove(key.clone()).unwrap();
                published.remove(&key);
            }
        }
        store.commit_flushed(write, published).unwrap();
        let state = state(&store, 4094);
        assert_eq!(state.child_storage(&child, b"key").unwrap(), None);
        assert_eq!(state.child_storage_hash(&child, b"key").unwrap(), None);
        assert!(!state.exists_child_storage(&child, b"key").unwrap());
        assert!(
            super::get(
                &Publication::current(store.core()),
                &store.chain().genesis_hash(),
                Some(4094),
                None,
                None,
                Some(&child),
                b"key"
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn historical_states_read_points_without_merkle_values() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        {
            let _closing = store.import_lock().upgradable_read();
            assert!(store.close().unwrap().is_some());
        }
        let child = ChildInfo::new_default(b"kept");
        let absent = [encode_storage_key_prefix("Absent", "Item").as_slice(), &[1; 32]].concat();
        for number in 4091..4095 {
            let hash = store.hash(number).unwrap().unwrap();
            let root = store.header(hash).unwrap().unwrap().state_root;
            let expected = rows(&store, number, &state(&store, number));
            let state = state(&store, number);
            for (key, StorageBytes { hashed: _, bytes: value }) in &expected {
                assert_eq!(state.storage(key).unwrap().as_ref(), Some(value), "{number}");
            }
            for account in 0..5 {
                for name in ["Written", "Second"] {
                    let key = [encode_storage_key_prefix("Kept", name).as_slice(), &[account; 32]]
                        .concat();
                    assert_eq!(
                        state.storage(&key).unwrap(),
                        expected.get(&key).map(|value| value.bytes.clone()),
                        "{number}"
                    );
                }
            }
            assert_eq!(state.storage(&absent).unwrap(), None, "{number}");
            assert_eq!(
                state.storage_hash(b"raw").unwrap(),
                expected.get(b"raw".as_slice()).map(|value| BlakeTwo256::hash(&value.bytes)),
                "{number}"
            );
            assert_eq!(
                state.child_storage(&child, b"key").unwrap(),
                (number <= 4093).then(|| vec![number.saturating_sub(4092) as u8; 64]),
                "{number}"
            );
            assert_eq!(
                state.storage_root(core::iter::empty(), sp_storage::StateVersion::V1).0,
                root,
                "{number}"
            );
        }
    }

    #[test]
    fn historical_pages_open_without_rebuilding_unrelated_merkle_entries() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        let written = encode_storage_key_prefix("Kept", "Written");
        for phase in ["held", "open", "closed"] {
            for number in 4091_u32..=4095 {
                let key = [written.as_slice(), &[number.saturating_sub(4092) as u8; 32]].concat();
                let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
                sdk.insert(vec![(None, vec![(key, Some(vec![1]))])], sp_storage::StateVersion::V1);
                let selected = state(&store, number);
                let captured = selected.flat().merkle.get().is_some();
                assert_eq!(
                    selected.next_storage_key(&written).unwrap(),
                    sdk.next_storage_key(&written).unwrap()
                );
                assert_eq!(
                    selected.flat().merkle.get().is_some(),
                    captured,
                    "{phase} {number}: next-key rebuilt unrelated Merkle entries"
                );
                for prefix in [written, [0xFF; 32]] {
                    let mut after = prefix.to_vec();
                    for page in 0..2 {
                        let state = state(&store, number);
                        let mut args = IterArgs::default();
                        args.prefix = Some(&prefix);
                        args.start_at = Some(&after);
                        args.start_at_exclusive = true;
                        let result = state.raw_iter(args);
                        assert!(
                            result.is_ok(),
                            "page {page} at {number} rebuilt unrelated Merkle entries: {:?}",
                            result.as_ref().err()
                        );
                        let mut cursor = result.unwrap();
                        let next = cursor.next_pair(&state).transpose().unwrap();
                        if page == 0 && prefix != [0xFF; 32] {
                            let (key, value) = next.unwrap();
                            let account = number.saturating_sub(4092) as u8;
                            assert_eq!(key, [prefix.as_slice(), &[account; 32]].concat());
                            assert_eq!(value, u32::from(account).to_le_bytes());
                            after = key;
                        } else {
                            assert!(next.is_none());
                        }
                    }
                }
            }
            if phase == "held" {
                let closing = store.closing().lock();
                while store.drain(&closing, None).unwrap() {}
                assert!(
                    store
                        .core()
                        .published
                        .load()
                        .published
                        .catalogue
                        .keys()
                        .any(|(kind, from)| crate::close::tests::segment(&store, kind, *from))
                );
            } else if phase == "open" {
                let _closing = store.import_lock().upgradable_read();
                while store.close().unwrap().is_some() {}
            }
        }
    }

    #[test]
    fn captured_states_resolve_files_after_closing() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        let kept: Vec<_> = (4092..4095).map(|number| (number, state(&store, number))).collect();
        let expected: Vec<_> =
            kept.iter().map(|(number, kept)| rows(&store, *number, kept)).collect();
        let mut cursors: Vec<_> = kept
            .iter()
            .map(|(number, kept)| next(&store, *number, kept, Bound::Unbounded))
            .collect();
        let mut changes = crate::import::cursor::Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(b"raw").into_owned()))),
            4092..=4095,
            crate::store::Hold::Work(store.core().lease(*(4092..=4095).start())),
        )
        .unwrap();
        let accept = |_: usize| Ok(());
        let mut changed =
            changes.read_with(&mut Charge::default(), &accept, None).unwrap().unwrap();
        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].block, 4093);
        {
            let _closing = store.import_lock().upgradable_read();
            assert!(store.close().unwrap().is_some());
        }
        while let Some(page) = changes.read_with(&mut Charge::default(), &accept, None).unwrap() {
            changed.extend(page);
        }
        assert_eq!(changed.iter().map(|row| row.block).collect::<Vec<_>>(), vec![4093, 4094, 4095]);
        for (row, value) in changed.iter().zip(1..=3) {
            assert_eq!(row.key(), b"raw");
            assert_eq!(
                file::storage(row.payload()).unwrap(),
                Some(StorageBytes::hashed([value; 64].as_slice()))
            );
        }
        for (((number, kept), expected), cursor) in kept.iter().zip(expected).zip(&mut cursors) {
            assert_eq!(rows(&store, *number, kept), expected);
            let mut resumed = BTreeMap::new();
            while let Some((key, value)) = cursor.take() {
                *cursor = next(&store, *number, kept, Bound::Excluded(&key));
                let _ = resumed.insert(key, value);
            }
            assert_eq!(resumed, expected);
            for (key, value) in &expected {
                assert_eq!(get(&store, *number, kept, key).as_ref(), Some(value));
            }
        }
        assert!(crate::store::tests::only_published(&store));
    }

    /// A Signed store with one imported block over its bootstrap per write, each writing one
    /// key; none is finalized.
    fn imported(
        writes: &[(Vec<u8>, Vec<u8>)],
    ) -> (
        shukuzo_test_utils::directory::Scratch,
        crate::store::tests::Signed,
        Arc<crate::Store>,
        Vec<shukuzo_core::block::Header>,
    ) {
        pruned(writes, None)
    }

    /// `imported` under `--state-pruning` of `pruning` blocks.
    fn pruned(
        writes: &[(Vec<u8>, Vec<u8>)],
        pruning: Option<u32>,
    ) -> (
        shukuzo_test_utils::directory::Scratch,
        crate::store::tests::Signed,
        Arc<crate::Store>,
        Vec<shukuzo_core::block::Header>,
    ) {
        let chain = crate::store::tests::Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), pruning);
        let mut headers = vec![chain.headers[0].clone()];
        for (key, value) in writes {
            let (header, changes) =
                chain.child(&store, headers.last().unwrap(), (key, value.clone()), &[]);
            crate::store::tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best)
                .unwrap();
            headers.push(header);
        }
        (directory, chain, store, headers)
    }

    /// Finalizes `headers` in one finality commit.
    fn finalize(
        store: &crate::Store,
        chain: &crate::store::tests::Signed,
        headers: &[shukuzo_core::block::Header],
    ) {
        let last = headers.last().unwrap();
        crate::store::tests::finalize(
            store,
            &headers.iter().collect::<Vec<_>>(),
            chain.justify(last),
            Vec::new(),
        )
        .unwrap();
    }

    /// With the node cache disabled, captured journal ownership answers a node before any value
    /// read, even after the writer drains the generation.
    #[test]
    fn captured_nodes_keep_their_journals_through_drain() {
        let key = |byte: u8| [&[0x71; 32][..], &[byte; 8]].concat();
        let (_directory, chain, store, headers) =
            imported(&[(key(1), vec![1; 40]), (key(2), vec![2; 40])]);
        // reason: both blocks finalize into one generation, which ends at its file range's end.
        finalize(&store, &chain, &headers[1..]);
        let block = &headers[1];
        let mut captured = state(&store, block.number);
        captured.trie.backend_storage_mut().cache =
            Arc::new(crate::nodes::SharedCache::new(0, crate::SeedableRandomState::fixed()));
        let expected = state(&store, block.number).closest_merkle_value(&key(1)).unwrap();
        assert!(expected.is_some());
        crate::store::tests::drain(&store);
        assert!(store.core().published.load().published.drained() > block.number);
        let root = sp_trie::prefixed_key::<BlakeTwo256>(&block.state_root, hash_db::EMPTY_PREFIX);
        assert!(
            crate::store::tests::journal_node(&store, &root).is_some(),
            "the captured source keeps the drained block's journal indexed"
        );
        crate::nodes::tests::clear(store.nodes());
        ACQUIRED.set(None);
        assert_eq!(captured.closest_merkle_value(&key(1)).unwrap(), expected);
        assert_acquired(&captured);
    }

    #[test]
    fn captured_point_keeps_its_unread_source_through_drain() {
        let key = |byte: u8| [[0x71; 32].as_slice(), &[byte; 8]].concat();
        let (_directory, chain, store, headers) =
            imported(&[(key(1), vec![1; 40]), (key(2), vec![2; 40])]);
        finalize(&store, &chain, &headers[1..]);
        let block = &headers[1];
        let captured = state(&store, block.number);
        let commit = captured.flat().publication.installed.commit;
        crate::store::tests::drain(&store);
        assert!(store.core().published.load().published.drained() > block.number);
        assert_ne!(store.core().published.load().commit, commit);
        store.core().values.clear();
        AT_RETURN.set(Some(Box::new(move |used| {
            assert_eq!(used, commit, "the point read uses its captured commit");
        })));
        assert_eq!(captured.storage(&key(1)).unwrap(), Some(vec![1; 40]));
        assert!(AT_RETURN.take().is_none(), "the uncached point read acquired its publication");
        assert_eq!(captured.storage(&key(2)).unwrap(), None);
    }

    #[test]
    fn captured_held_state_keeps_its_base_and_payloads_through_drain() {
        let writes = [(vec![0x71; 40], vec![1; 40]), (vec![0x72; 40], vec![2; 40])];
        let (_directory, chain, store, headers) = imported(&writes);
        let captured = state(&store, headers[2].number);
        let (base, payloads) = captured.flat().resolved();
        assert_eq!(base, Some(headers[0].number));
        let blocks: Vec<_> = payloads.iter().map(|changes| changes.number()).collect();
        assert_eq!(blocks, [headers[1].number, headers[2].number]);
        drop(payloads);

        finalize(&store, &chain, &headers[1..]);
        crate::store::tests::drain(&store);
        assert_eq!(store.core().published.load().published.drained(), headers[2].number);
        let (after, payloads) = captured.flat().resolved();
        assert_eq!(after, base, "finality and drain never move a captured base");
        assert_eq!(
            payloads.iter().map(|changes| changes.number()).collect::<Vec<_>>(),
            blocks,
            "the capture owns every selected transition after drain"
        );
        store.core().values.clear();
        ACQUIRED.set(None);
        for (key, value) in &writes {
            assert_eq!(captured.storage(key).unwrap().as_ref(), Some(value));
        }
        assert_acquired(&captured);
    }

    #[test]
    fn captured_held_cursor_keeps_its_merge_through_drain() {
        let writes = [(vec![0x71; 40], vec![1; 40]), (vec![0x72; 40], vec![2; 40])];
        let (_directory, chain, store, headers) = imported(&writes);
        let captured = state(&store, headers[2].number);
        let mut rows = captured
            .flat()
            .owned_rows(None, &(Bound::Included(&writes[0].0), Bound::Excluded(&[0x73])))
            .unwrap();
        assert_eq!(
            rows.next().unwrap().unwrap(),
            (writes[0].0.clone(), StorageBytes::hashed(writes[0].1.clone()))
        );

        finalize(&store, &chain, &headers[1..]);
        crate::store::tests::drain(&store);
        ACQUIRED.set(None);
        assert_eq!(
            rows.next().unwrap().unwrap(),
            (writes[1].0.clone(), StorageBytes::hashed(writes[1].1.clone()))
        );
        assert!(rows.next().is_none());
        assert_acquired(&captured);
    }

    #[test]
    fn captured_finalized_cursor_keeps_its_sources_through_drain() {
        let writes: Vec<_> = (1..=3_u8)
            .map(|byte| ([[0x71; 32].as_slice(), &[byte]].concat(), vec![byte; 40]))
            .collect();
        let (_directory, chain, store, headers) = imported(&writes);
        finalize(&store, &chain, &headers[1..]);
        let top = headers.last().unwrap();
        let captured = state(&store, top.number);
        let mut rows = captured
            .flat()
            .owned_rows(None, &(Bound::Included(&[0x71; 32]), Bound::Excluded(&[0x72])))
            .unwrap();
        assert_eq!(
            rows.next().unwrap().unwrap(),
            (writes[0].0.clone(), StorageBytes::hashed(writes[0].1.clone()))
        );
        while store.core().published.load().published.drained() < top.number {
            crate::store::tests::drain(&store);
        }
        ACQUIRED.set(None);
        assert_eq!(
            rows.collect::<Result<Vec<_>, _>>().unwrap(),
            writes[1..]
                .iter()
                .map(|(key, value)| (key.clone(), StorageBytes::hashed(value.clone())))
                .collect::<Vec<_>>()
        );
        assert_acquired(&captured);
    }

    #[test]
    fn captured_finalized_merkle_keeps_its_unread_inputs_through_drain() {
        let writes = [(vec![0x71; 40], vec![1; 40]), (vec![0x72; 40], vec![2; 40])];
        let (_directory, chain, store, headers) = imported(&writes);
        finalize(&store, &chain, &headers[1..]);
        let captured = state(&store, headers[1].number);
        assert!(captured.flat().held_merkle().is_none());
        while store.core().published.load().published.drained() < headers[2].number {
            crate::store::tests::drain(&store);
        }
        ACQUIRED.set(None);
        assert_eq!(captured.merkle().unwrap().root(), headers[1].state_root);
        assert_acquired(&captured);
    }

    #[test]
    fn row_source_conversion_keeps_the_capture_without_allocation() {
        let writes = [(vec![0x71; 40], vec![1; 40]), (vec![0x72; 40], vec![2; 40])];
        let (_directory, chain, store, headers) = imported(&writes);
        finalize(&store, &chain, &headers[1..]);
        let captured = state(&store, headers[1].number);
        let original = Arc::downgrade(&captured.flat().publication.installed);
        crate::store::tests::drain(&store);
        assert_ne!(store.core().published.load().commit, original.upgrade().unwrap().commit);
        ACQUIRED.set(None);
        let ((source, bytes), work) =
            reads::tests::measure(|| crate::tests::allocated_bytes(|| captured.into_row_source()));
        assert_eq!(crate::tests::calls(), 0);
        assert_eq!(bytes, 0);
        assert_eq!(work.selections, 0);
        assert_eq!(work.reader_opens, 0);
        assert_eq!(ACQUIRED.get(), None);
        assert!(Arc::ptr_eq(&source.state.publication.installed, &original.upgrade().unwrap()));
        let _: &(dyn Send + Sync) = &source;
        drop(source);
        assert!(original.upgrade().is_none());
    }

    #[test]
    fn row_source_passes_and_owned_cursors_keep_the_captured_state() {
        let key = |suffix: &[u8]| [[0x71; 32].as_slice(), suffix].concat();
        let child = ChildInfo::new_default(b"rows");
        let chain = crate::store::tests::Signed::bootstrapped(vec![
            (None, vec![(key(b"base"), Some(vec![3; 40]))]),
            (
                Some(child.clone()),
                vec![(b"a".to_vec(), Some(vec![4; 40])), (b"z".to_vec(), Some(vec![5; 40]))],
            ),
        ]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(2));
        let mut headers = vec![chain.headers[0].clone()];
        for (suffix, value) in [(b"a", 1), (b"z", 2)] {
            let (header, changes) =
                chain.child(&store, headers.last().unwrap(), (&key(suffix), vec![value; 40]), &[]);
            crate::store::tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best)
                .unwrap();
            headers.push(header);
        }
        let captured = state(&store, headers[2].number);
        let original = Arc::downgrade(&captured.flat().publication.installed);
        let commit = original.upgrade().unwrap().commit;
        let payloads: Vec<_> = captured
            .flat()
            .unfinalized
            .as_ref()
            .unwrap()
            .source
            .payloads()
            .iter()
            .map(Arc::downgrade)
            .collect();
        let source = captured.into_row_source();
        let bounds = (Bound::Included([0x71; 32].as_slice()), Bound::Excluded([0x72].as_slice()));
        let expected = vec![
            (key(b"a"), StorageBytes::hashed(vec![1; 40])),
            (key(b"base"), StorageBytes::hashed(vec![3; 40])),
            (key(b"z"), StorageBytes::hashed(vec![2; 40])),
        ];
        let mut first = source.rows(None, &bounds).unwrap();
        assert_eq!(first.next().unwrap().unwrap(), expected[0]);
        finalize(&store, &chain, &headers[1..]);
        crate::store::tests::drain(&store);
        store.close_all().unwrap();
        let (later, changes) = chain.child(&store, &headers[2], (&key(b"a"), vec![9; 40]), &[]);
        crate::store::tests::import(&store, &later, changes, Vec::new(), NewBlockState::Final)
            .unwrap();
        crate::store::tests::drain(&store);
        store.close_all().unwrap();
        let _ = store.prune().unwrap();
        ACQUIRED.set(None);
        assert_eq!(
            source.rows(None, &bounds).unwrap().collect::<Result<Vec<_>, _>>().unwrap(),
            expected
        );
        let children = {
            let child = ChildInfo::new_default(b"rows");
            let lower = b"a".to_vec();
            let upper = b"z".to_vec();
            source.rows(Some(&child), &(Bound::Included(&lower), Bound::Included(&upper))).unwrap()
        };
        assert_eq!(ACQUIRED.get(), Some((commit, commit)));
        drop(source);
        assert!(original.upgrade().is_some());
        assert_eq!(first.collect::<Result<Vec<_>, _>>().unwrap(), expected[1..]);
        assert!(original.upgrade().is_some(), "the child cursor still owns its inputs");
        assert_eq!(
            children.collect::<Result<Vec<_>, _>>().unwrap(),
            [
                (b"a".to_vec(), StorageBytes::hashed(vec![4; 40])),
                (b"z".to_vec(), StorageBytes::hashed(vec![5; 40]))
            ]
        );
        assert!(original.upgrade().is_none());
        assert!(payloads.iter().all(|payload| payload.upgrade().is_none()));
    }

    #[test]
    fn released_capture_returns_to_the_no_reader_resource_control() {
        #[derive(Debug, PartialEq, Eq)]
        struct Retained {
            generations: (usize, usize, usize),
            publications: u64,
            identities: usize,
            identity_owners: usize,
            database_pages: [u64; 2],
            charged_bytes: usize,
        }

        fn retained(store: &crate::Store, budget: &Arc<Budget>) -> Retained {
            let pages = [&store.core().db, &store.core().state].map(|database| {
                let write = database.begin_write().unwrap();
                let pages = write.stats().unwrap().allocated_pages();
                write.abort().unwrap();
                pages
            });
            let pins = store.core().pins.lock();
            Retained {
                generations: store.overlay().read().statuses(),
                publications: store.core().publications.load(Ordering::Relaxed),
                identities: pins.values().filter(|pin| pin.strong_count() != 0).count(),
                identity_owners: pins.values().map(std::sync::Weak::strong_count).sum(),
                database_pages: pages,
                charged_bytes: budget.limit() - budget.remaining_shared(),
            }
        }

        fn append(
            chain: &crate::store::tests::Signed,
            store: &crate::Store,
            parent: &shukuzo_core::block::Header,
            index: u8,
        ) -> shukuzo_core::block::Header {
            let (header, changes) = chain.child(store, parent, (b"k", vec![index; 40]), &[]);
            crate::store::tests::import(store, &header, changes, Vec::new(), NewBlockState::Final)
                .unwrap();
            header
        }

        let child = ChildInfo::new_default(b"retained");
        let chain = crate::store::tests::Signed::bootstrapped(vec![(
            Some(child.clone()),
            vec![(b"a".to_vec(), Some(vec![7; 40])), (b"z".to_vec(), Some(vec![8; 40]))],
        )]);
        let directories =
            [shukuzo_test_utils::directory::scratch(), shukuzo_test_utils::directory::scratch()];
        let stores = directories.each_ref().map(|directory| chain.open(directory.path(), Some(2)));
        let budgets = [0, 1].map(|_| Arc::new(Budget::new(1 << 20).unwrap()));
        let mut heads = stores.each_ref().map(|store| append(&chain, store, &chain.headers[0], 1));
        let mut readers = stores.each_ref().map(|store| state(store, heads[0].number));
        for (reader, budget) in readers.iter_mut().zip(&budgets) {
            let flat = reader.trie.backend_storage_mut();
            Arc::get_mut(&mut flat.publication).unwrap().budget = Some(Arc::clone(budget));
            assert_eq!(reader.storage(b"k").unwrap(), Some(vec![1; 40]));
            assert_eq!(reader.child_storage(&child, b"a").unwrap(), Some(vec![7; 40]));
            assert!(budget.remaining_shared() < budget.limit());
        }
        let [held, control] = readers;
        drop(control);
        let payloads: Vec<_> = held
            .flat()
            .publication
            .installed
            .sources
            .iter()
            .flat_map(|(_, _, source)| source.payloads())
            .map(|payload| Arc::downgrade(&payload))
            .collect();
        assert!(!payloads.is_empty());
        let mut cursor =
            held.flat().owned_rows(Some(&child), &(Bound::Unbounded, Bound::Unbounded)).unwrap();
        assert_eq!(cursor.next().unwrap().unwrap().0, b"a");
        for store in &stores {
            crate::store::tests::drain(store);
            store.close_all().unwrap();
        }
        for index in 2..=12 {
            for (store, head) in stores.iter().zip(&mut heads) {
                *head = append(&chain, store, head, index);
                crate::store::tests::drain(store);
                store.close_all().unwrap();
                let _ = store.prune().unwrap();
            }
        }
        let holding = retained(&stores[0], &budgets[0]);
        let control = retained(&stores[1], &budgets[1]);
        assert_eq!(holding.generations, control.generations);
        assert!(holding.publications > control.publications);
        assert!(
            holding.identities > control.identities,
            "holding={holding:?}, control={control:?}"
        );
        assert!(holding.identity_owners > control.identity_owners);
        assert!(
            holding.database_pages[0] > control.database_pages[0],
            "holding={holding:?}, control={control:?}"
        );
        assert!(
            holding.database_pages[1] >= control.database_pages[1],
            "holding={holding:?}, control={control:?}"
        );
        assert!(holding.charged_bytes > 0);
        assert_eq!(control.charged_bytes, 0);
        assert!(payloads.iter().all(|payload| payload.upgrade().is_some()));
        stores[0].core().values.clear();
        assert_eq!(held.storage(b"k").unwrap(), Some(vec![1; 40]));
        drop(held);
        assert!(
            budgets[0].remaining_shared() < budgets[0].limit(),
            "the cursor still owns the capture's selections"
        );
        assert_eq!(cursor.next().unwrap().unwrap().0, b"z");
        drop(cursor);
        assert!(payloads.iter().all(|payload| payload.upgrade().is_none()));
        for index in 13..=14 {
            for (store, head) in stores.iter().zip(&mut heads) {
                let _ = store.prune().unwrap();
                *head = append(&chain, store, head, index);
                crate::store::tests::drain(store);
                store.close_all().unwrap();
                let _ = store.prune().unwrap();
                // Both databases need a commit after the old reader releases their pages.
                crate::store::tests::stated(store, |_| {});
            }
        }
        assert_eq!(retained(&stores[0], &budgets[0]), retained(&stores[1], &budgets[1]));
    }

    #[test]
    fn finality_captures_prepared_sources() {
        let writes: Vec<_> = (0..3_u8).map(|block| (vec![0x43, block], vec![block; 40])).collect();
        let (_directory, chain, store, headers) = imported(&writes);
        finalize(&store, &chain, &headers[1..2]);
        let first = Arc::clone(&store.core().published.load().sources[0].2);
        for header in &headers[2..] {
            finalize(&store, &chain, core::slice::from_ref(header));
            let published = store.core().published.load_full();
            for (_, range, source) in &published.sources {
                assert_eq!(
                    source
                        .blocks
                        .iter()
                        .map(crate::state::BlockOverlay::number)
                        .collect::<Vec<_>>(),
                    range.clone().collect::<Vec<_>>(),
                    "the commit captures its prepared successor, before writer installation"
                );
            }
        }
        assert_eq!(first.blocks.len(), 1, "later finality extends no capture");
        assert!(
            crate::generation::lineage_next(
                first.changes(),
                Some(&Entry::Main(Entry::of(&writes[1].0).into_owned())),
                Some(&writes[1].0),
                headers[2].number..=headers[2].number,
                None,
                crate::generation::Direction::Forward,
                |_, _, _| Ok(()),
            )
            .unwrap()
            .is_none(),
            "later blocks never enter the selected lineage"
        );
    }

    /// Finality reuses the original held handles and payloads in its generations.
    #[test]
    fn finality_reuses_held_handles_and_payloads() {
        let writes: Vec<_> = (0..4_u8).map(|block| (vec![0x43, block], vec![block; 40])).collect();
        let (_directory, chain, store, headers) = imported(&writes);
        let read = || {
            headers[1..]
                .iter()
                .map(|header| {
                    let state = state(&store, header.number);
                    writes.iter().map(|(key, _)| state.storage(key).unwrap()).collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        let held = read();
        let handles = headers[1..]
            .iter()
            .map(|header| {
                let tree = store.tree().read();
                let block = tree.unfinalized(&header.hash()).unwrap();
                let (materialized, _) = block.state.as_ref().unwrap();
                materialized.overlay.clone()
            })
            .collect::<Vec<_>>();
        let changes = handles
            .iter()
            .map(|handle| (handle.number(), handle.payload().unwrap()))
            .collect::<Vec<_>>();
        finalize(&store, &chain, &headers[1..]);
        assert_eq!(read(), held);
        let published = store.core().published.load();
        assert!(!published.published.generations.is_empty());
        let finalized = published
            .published
            .generations
            .iter()
            .flat_map(|crate::store::LiveGeneration { ordinal: _, blocks: _, generation }| {
                generation.handles()
            })
            .collect::<Vec<_>>();
        assert_eq!(finalized.len(), handles.len());
        assert!(
            finalized.iter().zip(&handles).all(|(finalized, held)| finalized.same(held)),
            "each generation keeps the block's own held handle"
        );
        for crate::store::LiveGeneration { ordinal: _, blocks: range, generation } in
            published.published.generations.iter()
        {
            let owned: Vec<_> = changes
                .iter()
                .filter(|(number, _)| range.contains(number))
                .map(|(_, changes)| changes)
                .collect();
            let payloads = generation.payloads().unwrap();
            assert!(
                payloads.len() == owned.len()
                    && payloads.iter().zip(owned).all(|(held, owned)| Arc::ptr_eq(held, owned)),
                "generation {range:?} owns its blocks' payloads"
            );
        }
    }

    /// A State at B keeps answering through its capture across every drain, including the
    /// drain of a later generation, without adopting another publication.
    #[test]
    fn captured_values_stay_fixed_across_successive_drains() {
        let writes: Vec<_> = (0..4_u8).map(|block| (vec![0x42, block], vec![block; 40])).collect();
        let (_directory, chain, store, headers) = imported(&writes);
        // reason: block 30 freezes alone; blocks 31 and 32 finalize together, split at the file
        // range's end after 31, so three generations lie at or below block 32 and 33 above it.
        finalize(&store, &chain, &headers[1..2]);
        crate::store::tests::freeze(&store);
        finalize(&store, &chain, &headers[2..4]);
        let block = headers[3].number;
        assert_eq!(
            store
                .core()
                .published
                .load()
                .published
                .generations
                .iter()
                .map(|crate::store::LiveGeneration { ordinal: _, blocks: range, generation: _ }| {
                    range.clone()
                })
                .collect::<Vec<_>>(),
            [block - 2..=block - 2, block - 1..=block - 1, block..=block]
        );
        let captured = state(&store, block);
        let expected: Vec<_> = writes
            .iter()
            .enumerate()
            .map(|(at, (_, value))| if at < 3 { Some(value.clone()) } else { None })
            .collect();
        let read = || {
            // Read the source rather than a cached answer.
            store.core().values.clear();
            ACQUIRED.set(None);
            for ((key, _), expected) in writes.iter().zip(&expected) {
                assert_eq!(&captured.storage(key).unwrap(), expected);
            }
            assert_acquired(&captured);
        };
        read();
        for drained in &headers[1..] {
            if drained.number > block {
                finalize(&store, &chain, core::slice::from_ref(drained));
            }
            crate::store::tests::drain(&store);
            assert_eq!(store.core().published.load().published.drained(), drained.number);
            read();
            read();
        }
        let fresh = state(&store, block);
        for ((key, _), expected) in writes.iter().zip(&expected) {
            assert_eq!(&fresh.storage(key).unwrap(), expected);
        }
    }

    /// Readers sharing a capture retain the same commit when they resume concurrently after
    /// several drains, rather than adopting the live store's newer publication.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test joins both concurrent readers of one capture"
    )]
    fn concurrent_readers_keep_the_same_publication() {
        let writes: Vec<_> = (0..4_u8).map(|block| (vec![0x42, block], vec![block; 40])).collect();
        let (_directory, chain, store, headers) = imported(&writes);
        finalize(&store, &chain, &headers[1..2]);
        crate::store::tests::freeze(&store);
        finalize(&store, &chain, &headers[2..4]);
        let block = headers[3].number;
        let publication = Publication::current(store.core());
        let sharing = Publication::current(store.core());
        let captured = Arc::clone(&publication.installed);
        assert!(Arc::ptr_eq(&publication.installed, &sharing.installed));
        for _ in 0..3 {
            crate::store::tests::drain(&store);
        }
        assert!(!Arc::ptr_eq(&captured, &store.core().published.load()));
        let barrier = std::sync::Barrier::new(2);
        let retained = std::thread::scope(|scope| {
            let readers = [&publication, &sharing].map(|reader| {
                let barrier = &barrier;
                scope.spawn(move || {
                    let _ = barrier.wait();
                    arc_swap::Guard::into_inner(reader.at(block).unwrap())
                })
            });
            readers.map(|reader| reader.join().unwrap())
        });
        for published in retained {
            assert!(Arc::ptr_eq(&published, &captured));
        }
    }

    /// The child of `parent` deleting `key`, imported as the best block.
    fn deleted(
        store: &crate::Store,
        parent: &shukuzo_core::block::Header,
        key: &[u8],
    ) -> shukuzo_core::block::Header {
        let changes = vec![(key.to_vec(), None)];
        let root = store
            .state_at(parent.hash(), sc_client_api::TrieCacheContext::Untrusted)
            .unwrap()
            .storage_root(core::iter::once((key, None)), sp_runtime::StateVersion::V1)
            .0;
        let header = shukuzo_core::block::Header {
            number: parent.number + 1,
            parent_hash: parent.hash(),
            state_root: root,
            extrinsics_root: BlakeTwo256::ordered_trie_root(
                Vec::new(),
                sp_runtime::StateVersion::V0,
            ),
            digest: Default::default(),
        };
        crate::store::tests::import(store, &header, changes, Vec::new(), NewBlockState::Best)
            .unwrap();
        header
    }

    /// States at two blocks share their capture and retain their own answers through overwrite,
    /// deletion and every drain, without either reader advancing the other's publication.
    #[test]
    fn readers_share_one_capture_without_advancing_each_other() {
        let (key, other) = (vec![0x42, 0], vec![0x42, 1]);
        let (_directory, chain, store, mut headers) =
            imported(&[(key.clone(), vec![1; 40]), (key.clone(), vec![2; 40])]);
        let deletion = deleted(&store, headers.last().unwrap(), &key);
        headers.push(deletion);
        let (header, changes) =
            chain.child(&store, headers.last().unwrap(), (&other, vec![3; 40]), &[]);
        crate::store::tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best)
            .unwrap();
        headers.push(header);
        // reason: block 30 freezes alone; 31, 32 and 33 finalize together, split at the file
        // range's end after 31, so both States are below the head (no held merkle values answer
        // their absent keys) and every generation starts at or below block 32.
        finalize(&store, &chain, &headers[1..2]);
        crate::store::tests::freeze(&store);
        finalize(&store, &chain, &headers[2..5]);
        let (lower, higher) = (headers[2].number, headers[3].number);
        assert_eq!(
            store
                .core()
                .published
                .load()
                .published
                .generations
                .iter()
                .map(|crate::store::LiveGeneration { ordinal: _, blocks: range, generation: _ }| {
                    range.clone()
                })
                .collect::<Vec<_>>(),
            [lower - 1..=lower - 1, lower..=lower, higher..=higher + 1]
        );
        let (low, high) = (state(&store, lower), state(&store, higher));
        let commit = low.flat().publication.installed.commit;
        assert!(Arc::ptr_eq(&low.flat().publication.installed, &high.flat().publication.installed));
        let answers = |state: &crate::BlockTrie<crate::state::FlatStorage>| {
            // Read the source rather than a cached answer.
            store.core().values.clear();
            [state.storage(&key).unwrap(), state.storage(&other).unwrap()]
        };
        let low_answers = [Some(vec![2; 40]), None];
        let high_answers = [None, None];
        assert_eq!(answers(&low), low_answers);
        assert_eq!(answers(&high), high_answers);
        for generation in 0..3 {
            crate::store::tests::drain(&store);
            ACQUIRED.set(None);
            assert_eq!(answers(&high), high_answers, "after drain {generation}");
            assert_acquired(&high);
            ACQUIRED.set(None);
            assert_eq!(answers(&low), low_answers, "after drain {generation}");
            assert_acquired(&low);
            assert_eq!(low.flat().publication.installed.commit, commit);
            assert_eq!(high.flat().publication.installed.commit, commit);
        }
        assert_eq!(store.core().published.load().published.drained(), higher + 1);
        assert_eq!(answers(&state(&store, lower)), low_answers);
        assert_eq!(answers(&state(&store, higher)), high_answers);
    }

    /// A State retains only its original publication as newer publications are installed and
    /// read. Releasing it drops that publication, and none of the intervening ones remain held.
    #[test]
    fn kept_state_owns_one_capture_and_no_later_publications() {
        let writes: Vec<_> = (0..4_u8).map(|block| (vec![0x42, block], vec![block; 40])).collect();
        let (_directory, chain, store, headers) = imported(&writes);
        finalize(&store, &chain, &headers[1..2]);
        crate::store::tests::freeze(&store);
        finalize(&store, &chain, &headers[2..4]);
        let block = headers[3].number;
        let kept = state(&store, block);
        let captured = Arc::downgrade(&kept.flat().publication.installed);
        let mut later = Vec::new();
        for _ in &headers[1..4] {
            crate::store::tests::drain(&store);
            let newer = state(&store, block);
            assert_eq!(newer.storage(&writes[0].0).unwrap(), Some(writes[0].1.clone()));
            later.push(Arc::downgrade(&newer.flat().publication.installed));
            drop(newer);
            store.core().values.clear();
            assert_eq!(kept.storage(&writes[0].0).unwrap(), Some(writes[0].1.clone()));
            assert!(Arc::ptr_eq(&captured.upgrade().unwrap(), &kept.flat().publication.installed));
            assert!(!Arc::ptr_eq(
                &kept.flat().publication.installed,
                &store.core().published.load()
            ));
        }
        // Advance the live owner beyond the last of the intervening publications as well.
        finalize(&store, &chain, &headers[4..]);
        assert!(
            later.iter().all(|published| published.upgrade().is_none()),
            "the capture owns no later publication"
        );
        assert!(captured.upgrade().is_some());
        drop(kept);
        assert!(captured.upgrade().is_none(), "release drops the original publication");
    }

    /// A drain after the read acquires its publication cannot change the answer or force a
    /// reload. Repeating the interleaving after another drain retains the same capture.
    #[test]
    fn captured_read_survives_drains_at_its_return_boundary() {
        let writes: Vec<_> = (0..4_u8).map(|block| (vec![0x42, block], vec![block; 40])).collect();
        let (_directory, chain, store, headers) = imported(&writes);
        finalize(&store, &chain, &headers[1..2]);
        crate::store::tests::freeze(&store);
        finalize(&store, &chain, &headers[2..4]);
        let block = headers[3].number;
        let captured = state(&store, block);
        let publication = Arc::clone(&captured.flat().publication.installed);
        let expected: Vec<_> = writes
            .iter()
            .enumerate()
            .map(|(at, (_, value))| if at < 3 { Some(value.clone()) } else { None })
            .collect();
        for (at, ((key, _), value)) in writes.iter().zip(&expected).take(2).enumerate() {
            if at != 0 {
                crate::store::tests::drain(&store);
            }
            store.core().values.clear();
            let draining = Arc::clone(&store);
            let commit = publication.commit;
            AT_RETURN.set(Some(Box::new(move |used| {
                assert_eq!(used, commit, "the read acquired its original commit");
                crate::store::tests::drain(&draining)
            })));
            ACQUIRED.set(None);
            assert_eq!(captured.storage(key).unwrap(), *value);
            assert!(AT_RETURN.take().is_none(), "the drain ran inside the read");
            assert_acquired(&captured);
            assert!(Arc::ptr_eq(&publication, &captured.flat().publication.installed));
        }
        assert_eq!(store.core().published.load().published.drained(), block);
        let fresh = state(&store, block);
        for ((key, _), expected) in writes.iter().zip(&expected) {
            assert_eq!(&captured.storage(key).unwrap(), expected);
            assert_eq!(&fresh.storage(key).unwrap(), expected);
        }
    }

    /// Reads through an existing head State and a fresh head `state_at` complete while a drain,
    /// a closing and a pruning, none of which removes what a lease protects, are parked inside
    /// their flushed commits.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the threads that commit and read while the commit is parked"
    )]
    fn head_read_waits_for_no_drain() {
        let mut waited = Vec::new();
        for writer in ["drain", "closing", "pruning"] {
            // reason: closing needs one complete file range, and pruning closed ranges below its
            // window. Finalizing a range's last block waits for the range before it to close,
            // which the pruning case closes as it goes.
            let (blocks, pruning) = match writer {
                "drain" => (1, None),
                "closing" => (4, None),
                _ => (72, Some(1)),
            };
            let writes: Vec<_> =
                (0..blocks).map(|block| (vec![0x42, block], vec![block; 40])).collect();
            let (_directory, chain, store, headers) = pruned(&writes, pruning);
            for header in &headers[1..] {
                finalize(&store, &chain, core::slice::from_ref(header));
                crate::store::tests::freeze(&store);
                if writer != "drain" {
                    let closing = store.closing().lock();
                    assert!(store.drain(&closing, None).unwrap());
                }
                if writer == "pruning" {
                    let _import = store.import_lock().upgradable_read();
                    while store.close().unwrap().is_some() {}
                }
            }
            let head = headers.last().unwrap();
            let (key, value) = writes.last().unwrap();
            let held = store.state().unwrap();
            let path = store.core().directory.join("store.redb");
            let (entered, entering) = mpsc::sync_channel(1);
            let (resume, resumed) = mpsc::sync_channel(1);
            let resumed = parking_lot::Mutex::new(resumed);
            let once = core::sync::atomic::AtomicBool::new(false);
            let observer: crate::sync::testing::Observer = Arc::new(move |_, syncing, _| {
                if syncing == path && !once.swap(true, Ordering::SeqCst) {
                    entered.send(()).unwrap();
                    resumed.lock().recv().unwrap();
                }
            });
            let observing = crate::sync::testing::observe(&store.core().directory, observer);
            let (answered, answer) = mpsc::sync_channel(2);
            std::thread::scope(|scope| {
                let writing = scope.spawn(|| match writer {
                    "drain" => store.drain(&store.closing().lock(), None),
                    "closing" => store.close().map(|closed| closed.is_some()),
                    _ => store.prune().map(|start| start.is_some()),
                });
                entering
                    .recv_timeout(Duration::from_secs(10))
                    .expect("the commit parks in its flush");
                let reading = scope.spawn(|| {
                    answered.send(held.storage(key).unwrap()).unwrap();
                    let fresh = store
                        .state_at(head.hash(), sc_client_api::TrieCacheContext::Untrusted)
                        .unwrap();
                    answered.send(fresh.storage(key).unwrap()).unwrap();
                });
                let answers = [
                    answer.recv_timeout(Duration::from_secs(5)),
                    answer.recv_timeout(Duration::from_secs(5)),
                ];
                resume.send(()).unwrap();
                assert!(writing.join().unwrap().unwrap());
                reading.join().unwrap();
                drop(observing);
                for (read, answer) in ["existing", "fresh"].into_iter().zip(answers) {
                    match answer {
                        Ok(answer) => assert_eq!(answer, Some(value.clone())),
                        Err(_) => waited.push(format!("{read} ({writer})")),
                    }
                }
            });
        }
        assert!(waited.is_empty(), "head reads waited for the parked commit: {waited:?}");
    }

    /// The identity registry: each live identity's file and the identity it names.
    fn registry(store: &crate::Store) -> BTreeMap<H256, *const crate::pin::Identity> {
        store.core().pins.lock().iter().map(|(hash, identity)| (*hash, identity.as_ptr())).collect()
    }

    /// The kept history test store with every finalized block closed into files.
    fn closed() -> (shukuzo_test_utils::directory::Scratch, Arc<crate::Store>, Vec<u8>) {
        let code = crate::import::tests::kept::runtime(false);
        let (directory, store, document) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        {
            let _closing = store.import_lock().upgradable_read();
            while store.close().unwrap().is_some() {}
        }
        (directory, store, document)
    }

    /// Every catalogue record names a live identity of its own file, one per distinct file, and
    /// nothing else is live: after closing and after the store reopens over its FILES rows.
    #[test]
    fn publication_owns_one_identity_per_record() {
        let assert_owned = |store: &crate::Store| {
            let published = store.core().published.load_full();
            let files: std::collections::BTreeSet<_> = published
                .published
                .catalogue
                .values()
                .map(|record| record.record().file.hash())
                .collect();
            assert!(!files.is_empty(), "the test store keeps files");
            let pins = store.core().pins.lock();
            for ((kind, from), record) in published.published.catalogue.iter() {
                assert!(
                    pins.get(&record.record().file.hash())
                        .is_some_and(|identity| identity.strong_count() != 0),
                    "{kind:?} at {from} names no live identity"
                );
            }
            assert_eq!(
                pins.iter()
                    .filter(|(_, identity)| identity.strong_count() != 0)
                    .map(|(hash, _)| *hash)
                    .collect::<std::collections::BTreeSet<_>>(),
                files
            );
            drop(pins);
            assert_eq!(store.footprint(), files.len());
        };
        let (directory, store, document) = closed();
        assert_owned(&store);
        drop(store);
        let chain = crate::chain::Request::new(
            &document,
            &crate::chain::tests::executor(),
            core::num::NonZeroU32::new(32),
        )
        .unwrap()
        .0;
        let store = crate::Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(crate::pruning::Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: Arc::new(
                        rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                    ),
                    closing: Arc::new(
                        rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                    ),
                    sync: crate::sync::testing::observed,
                },
                budgets: crate::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::store::tests::OPEN_FILES,
                },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        assert_owned(&store);
    }

    /// Value, node and iteration reads of closed history mint no identity: they complete while
    /// the test holds the identity registry, which minting takes, and leave the registry and the
    /// footprint as they found them, also while an iteration is held. A State's first read of an
    /// entry shares each file its selection holds once, a later key shares none, and the shares
    /// end with the State.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the thread that reads while it holds the identity registry."
    )]
    fn a_state_shares_an_entrys_files_once_and_mints_no_identity() {
        let (_directory, store, _) = closed();
        let (before, footprint) = (registry(&store), store.footprint());
        // reason: a temporary clone leaves the registry and counts unchanged once it drops, so the
        // store counts each clone as it is made. A State's first point read of an entry shares the
        // identities of the files it keeps open for the entry's later reads, which share none; a
        // scan's sources share theirs, as they outlive a batch's publication.
        let read = || {
            let mut first = Vec::new();
            for number in 4092..=4094 {
                let state = state(&store, number);
                let raw = Some(vec![(number - 4092) as u8; 64]);
                let clones = store.identity_clones();
                assert_eq!(state.storage(b"raw").unwrap(), raw);
                first.push(store.identity_clones() - clones);
                store.core().values.clear();
                let clones = store.identity_clones();
                assert_eq!(state.storage(b"raw").unwrap(), raw);
                assert_eq!(
                    store.identity_clones(),
                    clones,
                    "a held entry's later reads share no identity"
                );
                let keys: Vec<_> =
                    state.keys(IterArgs::default()).unwrap().map(Result::unwrap).collect();
                assert!(keys.iter().any(|key| key == b"raw"));
                let proof =
                    sp_state_machine::prove_read_on_trie_backend(state.as_trie_backend(), &keys)
                        .unwrap();
                assert!(!proof.is_empty());
            }
            // reason: each block's first read shares the entry's snapshot, which its selection
            // holds, and the file whose reader the read opens and keeps.
            assert_eq!(first, [2, 2, 2], "the files each entry's selection holds");
        };
        // reason: the receiver outlives the scope's join, so a reader released after the timeout
        // still delivers its result.
        let (sent, received) = mpsc::sync_channel(1);
        std::thread::scope(|scope| {
            // reason: the guard lives inside the scope, so a timed-out reader is released by the
            // unwinding guard before the scope joins it.
            let guard = store.core().pins.lock();
            let _ = scope.spawn(move || {
                read();
                sent.send(()).unwrap();
            });
            let read = received.recv_timeout(Duration::from_secs(10));
            drop(guard);
            read
        })
        .expect("reads complete while the identity registry is held");
        assert_eq!(registry(&store), before);
        assert_eq!(store.footprint(), footprint);
        // reason: the registry holds each identity weakly, so its strong count is its owners.
        let owners = |store: &crate::Store| {
            store.core().pins.lock().values().map(std::sync::Weak::strong_count).sum::<usize>()
        };
        let owned = owners(&store);
        for number in 4092..=4094 {
            let state = state(&store, number);
            store.core().values.clear();
            let _ = state.storage(b"raw").unwrap();
            assert!(owners(&store) > owned, "the State holds its entry's files at {number}");
            drop(state);
            assert_eq!(owners(&store), owned, "the State's shares end with it at {number}");
        }
        for number in 4092..=4094 {
            let state = state(&store, number);
            let mut pairs = state.pairs(IterArgs::default()).unwrap();
            let _ = pairs.next().unwrap().unwrap();
            assert_eq!(registry(&store), before, "a held iteration at {number}");
            assert_eq!(store.footprint(), footprint);
            let _ = pairs.next().unwrap().unwrap();
        }
        // reason: the iterations' sources shared their identities and released them above.
        let clones = store.identity_clones();
        let head = store.authority_set().head().unwrap().clone();
        let kind = Kind::Chain(file::Chain::Block);
        let selected = store
            .core()
            .published
            .load()
            .published
            .catalogue
            .range((kind.clone(), 0)..=(kind, 4094))
            .filter(|(_, kept)| *kept.record().range.blocks().end() >= 1)
            .count();
        assert!(selected > 0);
        let bodies = store
            .core()
            .published
            .load()
            .published
            .catalogue
            .iter()
            .filter(|((kind, _), kept)| {
                matches!(
                    kind,
                    Kind::Storage(
                        file::Storage::Changes(Entry::Extrinsics)
                            | file::Storage::Snapshot(Entry::Extrinsics)
                    )
                ) && {
                    let blocks = kept.record().range.blocks();
                    *blocks.start() <= 4094 && *blocks.end() >= 1
                }
            })
            .count();
        let merkle = Kind::Chain(file::Chain::Merkle);
        let timestamps = store
            .core()
            .published
            .load()
            .published
            .catalogue
            .range((merkle.clone(), 0)..=(merkle, 4094))
            .filter(|(_, kept)| *kept.record().range.blocks().end() >= 1)
            .count();
        let timestamp_files =
            if store.chain().extension().timestamp().is_some() { timestamps } else { 0 };
        assert!(bodies + selected + timestamp_files > 0);
        let captured = store.blocks(&head, 1..=4094, None).unwrap();
        assert_eq!(store.identity_clones(), clones);
        assert_eq!(owners(&store), owned);
        let read = || {
            captured
                .headers(
                    4092..=4094,
                    crate::import::Direction::Forward,
                    &mut Charge::default(),
                    None,
                )
                .map(Result::unwrap)
                .count()
        };
        let headers = read();
        assert!(headers > 0, "the capture reads kept headers");
        assert_eq!(read(), headers);
        assert_eq!(store.identity_clones(), clones, "closed-header reads clone no identity");
        assert_eq!(owners(&store), owned, "repeated reads keep no new direct owners");
        drop(captured);
        assert_eq!(owners(&store), owned);
        assert_eq!(registry(&store), before);
        assert_eq!(store.footprint(), footprint);
    }

    /// A store whose file range of `sources` x SEGMENT_BLOCKS blocks is held as that many
    /// unmerged segments, each written by `rows` over its own blocks.
    pub(crate) fn segments(
        directory: &std::path::Path,
        sources: u32,
        bootstrap: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        mut rows: impl FnMut(u32, u32) -> Vec<crate::close::tests::Change>,
    ) -> Arc<crate::Store> {
        let interval = crate::store::SEGMENT_BLOCKS;
        let blocks = sources * interval;
        let mut chain = crate::store::tests::Signed::bootstrapped(vec![(None, bootstrap)]);
        chain.blocks_per_file = blocks;
        chain.headers[0].number = blocks - 1;
        let store = chain.open(directory, None);
        for source in 0..sources {
            let first = blocks + source * interval;
            let mut rows = rows(source, first);
            // reason: each segment covers its own interval, its last block included.
            rows.push(
                crate::close::tests::change(
                    KeyRef::Storage { child: None, key: b"segment end" },
                    first + interval - 1,
                    Some(StorageBytes::inline(&[])),
                )
                .unwrap(),
            );
            crate::close::tests::segment_rows(&store, rows).unwrap();
        }
        let mut published = store.core().facts();
        published.finalized = Some((2 * blocks - 1, H256::zero()));
        published.held = crate::state::held::tests::over(2 * blocks - 1);
        store.core().install(store.core().opened(published).unwrap());
        let merkle = Kind::Chain(file::Chain::Merkle);
        assert_eq!(
            store
                .core()
                .published
                .load()
                .published
                .catalogue
                .range((merkle.clone(), blocks)..=(merkle, u32::MAX))
                .count(),
            sources as usize
        );
        store
    }

    /// A key written at every block of a file range held as N/32 unmerged segments: a point
    /// read takes its key index's place and reads one segment, admitting the same bytes wherever
    /// its segment sits among the others.
    #[test]
    fn dense_hot_key_points_read_one_segment_whatever_precedes_it() {
        let sources = 16;
        let interval = crate::store::SEGMENT_BLOCKS;
        let blocks = sources * interval;
        let key = [[0x2A; 32].as_slice(), b"hot"].concat();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = segments(
            directory.path(),
            sources,
            vec![(key.clone(), Some(vec![0; 4]))],
            |_, first| {
                (first..first + interval)
                    .map(|block| {
                        crate::close::tests::change(
                            KeyRef::Storage { child: None, key: &key },
                            block,
                            Some(StorageBytes::inline(&block.to_le_bytes())),
                        )
                        .unwrap()
                    })
                    .collect()
            },
        );
        let entry = Entry::Main(Entry::of(&key).into_owned());
        let mut admitted = std::collections::BTreeSet::new();
        for block in [blocks + 5, blocks + sources / 2 * interval + 7, 2 * blocks - 1] {
            let mut charge = Charge::default();
            crate::history::tests::POINT_GETS.set(0);
            let (row, reads) = crate::import::history::point::tests::exact(
                store.core(),
                &store.chain().genesis_hash(),
                &entry,
                &key,
                block,
                &crate::store::Hold::Work(store.core().lease(block)),
                crate::import::history::point::Absent::Captured(None),
                crate::import::history::point::Provenance::Reported,
                &mut charge,
            );
            let row = row.unwrap().unwrap();
            assert_eq!(row.block, block);
            assert_eq!(
                file::storage(row.payload()).unwrap(),
                Some(StorageBytes::inline(block.to_le_bytes().as_slice()))
            );
            assert_eq!(
                crate::history::tests::POINT_GETS.get(),
                0,
                "{block}: the key index answers"
            );
            assert_eq!(reads.len(), 1, "one segment read at {block}");
            let _ = admitted.insert(charge.bytes());
        }
        assert_eq!(admitted.len(), 1, "admitted bytes {admitted:?}");
    }

    #[test]
    fn positioned_points_reuse_the_captured_segment_reader() {
        let interval = crate::store::SEGMENT_BLOCKS;
        let key = [[0x2A; 32].as_slice(), b"hot"].concat();
        let directory = shukuzo_test_utils::directory::scratch();
        let store =
            segments(directory.path(), 2, vec![(key.clone(), Some(vec![0; 4]))], |_, first| {
                (first..first + interval)
                    .map(|block| {
                        crate::close::tests::change(
                            KeyRef::Storage { child: None, key: &key },
                            block,
                            Some(StorageBytes::inline(&block.to_le_bytes())),
                        )
                        .unwrap()
                    })
                    .collect()
            });
        for block in [2 * interval + 5, 3 * interval + 7] {
            let publication = Publication::current(store.core());
            let read = || {
                value(
                    &publication,
                    &store.chain().genesis_hash(),
                    block,
                    None,
                    &Target { child: None, key: &key },
                    &mut Charge::default(),
                    &mut |found| Ok(found.map(|value| value.bytes.into_owned())),
                )
                .unwrap()
            };
            let (actual, first) = reads::tests::measure(read);
            assert_eq!(actual, Some(block.to_le_bytes().to_vec()));
            assert_eq!(first.positioned, 1);
            assert_eq!(first.reader_opens, 1);
            let ((actual, bytes), repeated) =
                reads::tests::measure(|| crate::tests::allocated_bytes(read));
            let allocations = crate::tests::calls();
            assert_eq!(actual.as_deref(), Some(block.to_le_bytes().as_slice()));
            assert_eq!(repeated.positioned, 1, "the same direct segment position");
            assert_eq!(repeated.selections, 0);
            assert_eq!(repeated.reader_opens, 0, "the captured reader is reused");
            assert_eq!(repeated.unit_decodes, 0);
            assert_eq!(allocations, 1);
            assert_eq!(bytes, actual.unwrap().capacity());
        }
    }

    /// The files of `store`'s catalogue that any reader opened since the last count reset.
    /// A history over `SEGMENT_BLOCKS`-block file ranges whose second block writes 16 keys of
    /// one entry, closed through the end of that range, and the keys.
    fn entry_history() -> (crate::store::drain::tests::History, Vec<Vec<u8>>) {
        let segment = crate::store::SEGMENT_BLOCKS;
        let keys: Vec<_> = (0..16_u8).map(|key| [[0x5E; 32].as_slice(), &[key]].concat()).collect();
        let mut history = crate::store::drain::tests::History::new(segment, Vec::new());
        for number in segment..2 * segment {
            let writes = match number == segment + 1 {
                true => keys.iter().map(|key| (key.clone(), Some(vec![key[32]; 8]))).collect(),
                false => Vec::new(),
            };
            let _ = history.commit(writes, Vec::new());
            crate::store::drain::tests::drain_frozen(&history.store);
        }
        history.store.close_all().unwrap();
        (history, keys)
    }

    #[test]
    fn child_selection_keys_match_redb_tuple_encoding() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let child_lengths = [0, 1, 230, 231, 232, 65_512, 65_513, 65_514];
        let key_lengths = [0, 1, 253, 254, 65_535, 65_536];
        crate::store::tests::stated(&store, |write| {
            let mut table =
                crate::state::flat::Trie::open(write, &crate::state::flat::CHILDREN).unwrap();
            for child_length in child_lengths {
                let child = ChildInfo::new_default(&vec![7; child_length]);
                let prefixed = child.prefixed_storage_key();
                for key_length in key_lengths {
                    let key = vec![9; key_length];
                    crate::state::flat::tests::set(
                        &mut table,
                        &(prefixed.as_slice(), key.as_slice()),
                        Some(StorageBytes::inline(b"value")),
                        crate::state::flat::History::at(1),
                    );
                }
            }
        });
        let published = store.core().published.load_full();
        for child_length in child_lengths {
            let child = ChildInfo::new_default(&vec![7; child_length]);
            let prefixed = child.prefixed_storage_key();
            let entry = Entry::Child(child.storage_key().into());
            let mut selection = Selection::new(&published, 0, &entry, 0, None).unwrap();
            for key_length in key_lengths {
                let key = vec![9; key_length];
                let expected = <(&'static [u8], &'static [u8]) as redb::Value>::as_bytes(&(
                    prefixed.as_slice(),
                    key.as_slice(),
                ));
                let actual = selection
                    .flat(&published, &entry, &key, &mut Charge::default())
                    .unwrap()
                    .unwrap();
                let encoded = &selection.child.as_ref().unwrap().encoded;
                assert_eq!(*encoded, expected, "child={child_length} key={key_length}");
                assert_eq!(actual.value(), Some(StorageBytes::inline(b"value".as_slice())));
                assert_eq!(actual.history().block, 1);
            }
        }
    }

    #[test]
    fn child_selection_key_growth_is_charged_and_reused() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let published = store.core().published.load_full();
        let entry = Entry::Child(b"later".as_slice().into());
        let budget = Arc::new(Budget::new(1024).unwrap());
        let available = budget.remaining_shared();
        let mut selection = Selection::new(&published, 0, &entry, 4, Some(&budget)).unwrap();
        let capacity = selection.child.as_ref().unwrap().encoded.capacity();
        let remaining = budget.remaining_shared();
        let longer = vec![9; 256];
        assert!(
            selection.flat(&published, &entry, &longer, &mut Charge::default()).unwrap().is_none()
        );
        let grown = selection.child.as_ref().unwrap().encoded.capacity();
        assert!(grown > capacity);
        assert_eq!(remaining - budget.remaining_shared(), grown - capacity);
        for key in [longer.as_slice(), &[9; 4]] {
            let (row, bytes) = crate::tests::allocated_bytes(|| {
                selection.flat(&published, &entry, key, &mut Charge::default())
            });
            assert!(row.unwrap().is_none());
            assert_eq!(crate::tests::calls(), 0);
            assert_eq!(bytes, 0);
        }
        let remaining = budget.remaining_shared();
        let oversized = vec![9; available];
        let error = selection
            .flat(&published, &entry, &oversized, &mut Charge::default())
            .map(|row| row.is_some())
            .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Exhausted);
        assert_eq!(selection.child.as_ref().unwrap().encoded.capacity(), grown);
        assert_eq!(budget.remaining_shared(), remaining);
        drop(selection);
        assert_eq!(budget.remaining_shared(), available);
    }

    /// Distinct keys of one entry read through one State at a closed block select the entry's
    /// sources once: one catalogue lookup of its snapshot and one open of the closed range's
    /// changes file holding their versions, whose reader every later key reads again.
    #[test]
    fn a_state_selects_an_entrys_files_once() {
        let (history, keys) = entry_history();
        let store = &history.store;
        let block = crate::store::SEGMENT_BLOCKS + 8;
        assert!(store.core().published.load().published.drained() > block);
        let state = state(store, block);
        file::raw::tests::reads::reset(
            [crate::store::tests::pool(store), store.closing_pool()],
            64,
        );
        SNAPSHOT_LOOKUPS.set(0);
        for key in &keys {
            assert_eq!(state.storage(key).unwrap(), Some(vec![key[32]; 8]));
        }
        assert_eq!(SNAPSHOT_LOOKUPS.get(), 1, "catalogue lookups");
        let opens: Vec<_> = store
            .capture()
            .unwrap()
            .records()
            .map(|crate::testing::RecordEntry { kind, from, record }| {
                let opens = file::raw::tests::reads::of(record.file.hash()).opens;
                (kind.clone(), from, opens)
            })
            .filter(|(_, _, opens)| *opens > 0)
            .collect();
        assert!(
            matches!(opens.as_slice(), [(Kind::Storage(file::Storage::Changes(_)), _, 1)]),
            "{opens:?}"
        );
    }

    #[test]
    fn a_state_opens_no_reader_for_a_key_excluded_by_kept_fences() {
        let (history, keys) = entry_history();
        let store = &history.store;
        let block = crate::store::SEGMENT_BLOCKS + 8;
        let warm = state(store, block);
        assert_eq!(warm.storage(&keys[0]).unwrap(), Some(vec![0; 8]));
        drop(warm);
        let key = [[0x5E; 32].as_slice(), &[255]].concat();
        let entry = Entry::Main(Entry::of(&key).into_owned());
        let kind = Kind::Storage(file::Storage::Changes(entry));
        let published = store.core().published.load_full();
        let (_, kept) =
            published.published.catalogue.iter().find(|((held, _), _)| *held == kind).unwrap();
        let region = kept.held(&store.chain().genesis_hash(), &kind).region().unwrap().0;
        assert!(region.excludes(&key), "the kept fences prove absence");
        let expected = history
            .states
            .iter()
            .find(|(header, _)| header.number == block)
            .unwrap()
            .1
            .storage(&key)
            .unwrap();
        assert!(expected.is_none());
        let fresh = state(store, block);
        file::raw::tests::reads::reset(
            [crate::store::tests::pool(store), store.closing_pool()],
            64,
        );
        assert_eq!(fresh.storage(&key).unwrap(), expected);
        assert_eq!(
            file::raw::tests::reads::of(kept.record().file.hash()).opens,
            0,
            "a fence-excluded file needs no reader or workspace"
        );
    }

    /// A publication owns its selections. Another block replaces that publication's selections;
    /// another publication derives its own without invalidating the first reader's entries.
    #[test]
    fn selections_belong_to_their_capture_and_block() {
        let (mut history, keys) = entry_history();
        let block = crate::store::SEGMENT_BLOCKS + 8;
        let lookups = |publication: &Publication, block: u32| {
            SNAPSHOT_LOOKUPS.set(0);
            let published = publication.at(block).unwrap();
            let _ = Selections::of(
                &mut publication.selections.lock(),
                &published,
                block,
                &Target { child: None, key: &keys[0] },
                None,
            )
            .unwrap();
            SNAPSHOT_LOOKUPS.get()
        };
        let first = Publication::current(history.store.core());
        assert_eq!(lookups(&first, block), 1);
        assert_eq!(lookups(&first, block), 0, "the held selection");
        assert_eq!(lookups(&first, block + 1), 1, "another block");
        let _ = history.commit(Vec::new(), Vec::new());
        let second = Publication::current(history.store.core());
        assert!(!Arc::ptr_eq(&first.installed, &second.installed));
        assert_eq!(lookups(&second, block + 1), 1, "another publication");
        assert_eq!(lookups(&second, block + 1), 0, "the held selection");
        assert_eq!(lookups(&first, block + 1), 0, "the first reader kept its selection");
    }

    fn opened(store: &crate::Store) -> Vec<(Kind, u32)> {
        store
            .capture()
            .unwrap()
            .records()
            .filter(|crate::testing::RecordEntry { kind: _, from: _, record }| {
                file::raw::tests::reads::of(record.file.hash()).opens > 0
            })
            .map(|crate::testing::RecordEntry { kind, from, record: _ }| (kind.clone(), from))
            .collect()
    }

    /// Merkle values below the drained state inside an earlier small close read that close's one
    /// Merkle segment, whose full parent inventory makes every earlier file unnecessary.
    #[test]
    fn segment_merkle_values_read_one_file() {
        let start = 128_u32;
        let key = [[0x4D_u8; 32].as_slice(), b"k"].concat();
        let mut history = crate::store::drain::tests::History::new(start, Vec::new());
        let chain = history.store.chain().genesis_hash();
        let mut expected = None;
        for number in start..start + 6 {
            let _ = history
                .commit(vec![(key.clone(), Some(number.to_le_bytes().repeat(10)))], Vec::new());
            if number == start + 2 {
                let publication = Publication::current(history.store.core());
                expected = Some(merkle(&publication, start + 2, None, &chain).unwrap().0);
            }
            if number % 2 == 1 {
                crate::store::tests::drain(&history.store);
            }
        }
        let store = &history.store;
        assert_eq!(store.core().published.load().published.drained(), start + 5);
        store.core().cache.clear();
        file::raw::tests::reads::reset(
            [crate::store::tests::pool(store), store.closing_pool()],
            64,
        );
        let publication = Publication::current(store.core());
        let (actual, _) = merkle(&publication, start + 2, None, &chain).unwrap();
        assert_eq!(actual, expected.unwrap());
        assert_eq!(opened(store), vec![(Kind::Chain(file::Chain::Merkle), start + 2)]);
    }

    fn recent_point_reads(segments: u32) -> (usize, usize) {
        let start = 128;
        let key = [[0x6E_u8; 32].as_slice(), b"hot"].concat();
        let mut history = crate::store::drain::tests::History::new(start, Vec::new());
        for number in start..start + segments {
            let _ = history
                .commit(vec![(key.clone(), Some(number.to_le_bytes().repeat(10)))], Vec::new());
            crate::store::tests::drain(&history.store);
        }
        let block = start + segments - 1;
        let _ = history.commit(Vec::new(), Vec::new());
        crate::store::tests::drain(&history.store);
        let store = &history.store;
        let entry = Entry::Main(Entry::of(&key).into_owned());
        crate::history::tests::POINT_GETS.set(0);
        let (row, reads) = crate::import::history::point::tests::exact(
            store.core(),
            &store.chain().genesis_hash(),
            &entry,
            &key,
            block,
            &crate::store::Hold::Work(store.core().lease(block)),
            crate::import::history::point::Absent::Captured(None),
            crate::import::history::point::Provenance::Reported,
            &mut Charge::default(),
        );
        let row = row.unwrap().unwrap();
        assert_eq!(row.block, block);
        (usize::try_from(crate::history::tests::POINT_GETS.get()).unwrap(), reads.len())
    }

    /// A recent point read below the drained state takes no flat row get, its range's key
    /// index naming its segment, and one source read whether one or 127 small closes precede it
    /// in its file range.
    #[test]
    fn recent_point_reads_do_not_depend_on_segment_count() {
        assert_eq!(recent_point_reads(1), (0, 1));
        assert_eq!(recent_point_reads(127), (0, 1));
    }

    /// The charge of an entry's merge over `sources` segments of one indexed file range, the
    /// heap its iteration allocated at its peak beyond what the page cache charged itself, and
    /// its rows.
    fn merged(sources: u32) -> (usize, usize, usize) {
        let interval = crate::store::SEGMENT_BLOCKS;
        let prefix = [0x5E_u8; 32];
        let key = |index: u32| [prefix.as_slice(), &index.to_be_bytes()].concat();
        let directory = shukuzo_test_utils::directory::scratch();
        let store =
            segments(directory.path(), sources, vec![(key(0), Some(vec![0; 4]))], |_, first| {
                (0..8)
                    .flat_map(|index| {
                        (first..first + interval).step_by(4).map(move |block| (index, block))
                    })
                    .map(|(index, block)| {
                        crate::close::tests::change(
                            KeyRef::Storage { child: None, key: &key(index) },
                            block,
                            Some(StorageBytes::inline(&[index as u8; 64])),
                        )
                        .unwrap()
                    })
                    // A long value, written in every segment.
                    .chain(core::iter::once(
                        crate::close::tests::change(
                            KeyRef::Storage { child: None, key: &key(8) },
                            first + 1,
                            Some(StorageBytes::inline(&vec![first as u8; 1 << 20])),
                        )
                        .unwrap(),
                    ))
                    .collect()
            });
        let start = sources * interval;
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let published = store.core().published.load_full();
        assert!(published.published.indexes.contains_key(&start));
        let budget = Arc::new(Budget::new(1 << 30).unwrap());
        let (mut merge, charge) = crate::close::merge::Merge::entry(
            &store.chain().genesis_hash(),
            &entry,
            None,
            start..=2 * start - 1,
            crate::close::merge::Selection::new(&published, crate::pin::Pin::owned),
            Some(&budget),
        )
        .unwrap();
        // The page cache keeps the pages a read decodes within the bytes it charges itself. It
        // only grows while a row is built and is emptied after each, so a row's peak is held to
        // the merge's charge beside the cache's charge once the row is built, and the rest is the
        // merge's share.
        store.core().cache.clear();
        let (mut peak, mut share) = (0, 0);
        let (rows, _) = crate::tests::allocated(|| {
            merge
                .by_ref()
                .map(Result::unwrap)
                .inspect(|_| {
                    let (row, cached) =
                        (crate::tests::peak(), store.core().cache.payload() as usize);
                    assert!(
                        row <= charge.bytes() + cached,
                        "{row} > {} charged by the merge and {cached} by the page cache",
                        charge.bytes()
                    );
                    (peak, share) = (peak.max(row), share.max(row.saturating_sub(cached)));
                    store.core().cache.clear();
                    crate::tests::reset_peak();
                })
                .filter(|row| row.key().starts_with(&prefix))
                .count()
        });
        assert!(peak > share, "the page cache kept the pages a row decoded");
        (charge.bytes(), share, rows)
    }

    /// A merge reads an indexed range's segments as one input: its charge is the same at 1, 32
    /// and 127 segments, each writing a key's 1 MiB value, and covers what its iteration
    /// allocates.
    #[test]
    fn merge_workspace_is_independent_of_segment_count() {
        let (charge, peak, rows) = merged(1);
        assert_eq!(rows, 8 * 8 + 1);
        assert!(peak <= charge, "{peak} > {charge}");
        for sources in [32, 127] {
            let (held, peak, rows) = merged(sources);
            assert_eq!(rows, (8 * 8 + 1) * sources as usize);
            assert_eq!(held, charge, "{sources} segments");
            assert!(peak <= held, "{sources} segments: {peak} > {held}");
        }
    }

    /// An indexed range's input returns rows within the charge it took for one segment's reader
    /// and row: four incompressible 1 MiB versions of one key in one segment merge within it.
    #[test]
    fn indexed_merge_rows_fit_their_charge() {
        let interval = crate::store::SEGMENT_BLOCKS;
        let prefix = [0x6B_u8; 32];
        let key = [prefix.as_slice(), b"large"].concat();
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut incompressible = move || {
            (0..1 << 20)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state as u8
                })
                .collect::<Vec<u8>>()
        };
        let directory = shukuzo_test_utils::directory::scratch();
        let store =
            segments(directory.path(), 1, vec![(key.clone(), Some(vec![0; 4]))], |_, first| {
                (0..4)
                    .map(|version| {
                        crate::close::tests::change(
                            KeyRef::Storage { child: None, key: &key },
                            first + 2 * version + 1,
                            Some(StorageBytes::inline(&incompressible())),
                        )
                        .unwrap()
                    })
                    .collect()
            });
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let published = store.core().published.load_full();
        assert!(published.published.indexes.contains_key(&interval));
        let budget = Arc::new(Budget::new(1 << 30).unwrap());
        let (mut merge, charge) = crate::close::merge::Merge::entry(
            &store.chain().genesis_hash(),
            &entry,
            None,
            interval..=2 * interval - 1,
            crate::close::merge::Selection::new(&published, crate::pin::Pin::owned),
            Some(&budget),
        )
        .unwrap();
        store.core().cache.clear();
        let (rows, peak) = crate::tests::allocated(|| {
            merge
                .by_ref()
                .map(Result::unwrap)
                .inspect(|_| store.core().cache.clear())
                .filter(|row| row.key() == key.as_slice())
                .count()
        });
        assert_eq!(rows, 4);
        let charge = charge.bytes();
        assert!(peak <= charge, "{peak} > {charge}");
    }
}
