use crate::error::external;
use crate::tables::IDENTITY_LEN;
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result, TableReference};
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_store::code::declared::{Held, Kind};
use shukuzo_store::schema::Storage;
use shukuzo_store::{ReadView, Store, code};
use std::sync::Arc;

/// One declaration of a name: every runtime from its first block to the name's next declaration
/// decodes and types the rows as its storage does.
pub(crate) struct Declaration {
    /// The first block whose rows it types.
    pub first: u32,
    pub spec: u32,
    pub entry: Entry,
    /// The code whose metadata supplies this storage decoder.
    pub code: [u8; IDENTITY_LEN],
    pub storage: Arc<Storage>,
}

impl Declaration {
    /// The identity of the metadata that decodes the rows this declaration types.
    pub(crate) fn identity(&self, store: &Store) -> Result<[u8; IDENTITY_LEN]> {
        let (identity, _) = store.declaring(&self.code).map_err(external("declarations"))?;
        Ok(identity)
    }
}

/// The blocks of a range whose rows one declaration types.
pub(crate) struct Run {
    pub span: RangeInclusive<u32>,
    pub declared: Arc<Declaration>,
    /// The name of a prefix no runtime of the span declares, which keeps only clean-up deletes.
    pub removed: Option<Arc<str>>,
}

/// What the runtimes selected from one source state on declare under the name.
enum Row {
    Typed {
        declared: Option<Arc<Declaration>>,
        /// The name's earlier prefixes that no runtime declares.
        retained: Vec<Entry>,
    },
    Unread(Arc<DataFusionError>),
    /// The runtimes have no metadata this node reads.
    Untyped,
}

/// A name's rows of the declaration history through a head, each by the source state it holds
/// from; the first holds from state 0.
pub(crate) struct Rows<T>(Vec<(u32, T)>);

impl Rows<Held> {
    /// The rows of the `kind` name `pallet`.`member` as the runtimes typing the blocks through
    /// `head` declare it.
    pub(crate) fn read(
        view: &ReadView,
        kind: Kind,
        pallet: &str,
        member: &str,
        head: u32,
    ) -> Result<Self> {
        let (through, _) = code::state(head);
        let held = view.declarations(kind, pallet, member).map_err(external("declarations"))?;
        let mut rows = Vec::with_capacity(held.len().saturating_add(1));
        if held.first().is_none_or(|(state, _)| *state > 0) {
            rows.push((0, Held::Untyped(None)));
        }
        rows.extend(held.into_iter().take_while(|(state, _)| *state <= through));
        Ok(Self(rows))
    }
}

impl<T> Rows<T> {
    /// The blocks of `blocks` each row types, with the row's position, in block order.
    pub(crate) fn typed(
        &self,
        blocks: &RangeInclusive<u32>,
    ) -> impl Iterator<Item = (usize, RangeInclusive<u32>, &T)> {
        let ends = self
            .0
            .iter()
            .skip(1)
            .map(|(next, _)| next.saturating_sub(1))
            .chain(core::iter::once(u32::MAX));
        // reason: every row has its end, the state before the next row or the last state.
        let states = self
            .0
            .iter()
            .zip(ends)
            .enumerate()
            .map(|(index, ((state, row), end))| (*state..=end, (index, row)));
        code::typing(states, blocks).map(|typed| (typed.value.0, typed.blocks, typed.value.1))
    }
}

/// A storage name's rows of the declaration history, each declaration loaded.
pub(crate) struct Declared {
    rows: Rows<Row>,
}

impl Declared {
    /// The history of `name` as the runtimes typing the blocks through `head` declare it.
    pub(crate) fn read(
        view: &ReadView,
        store: &Store,
        name: &TableReference,
        head: u32,
    ) -> Result<Self> {
        let held = match name.schema() {
            Some(pallet) => Rows::read(view, Kind::Storage, pallet, name.table(), head)?,
            None => Rows(vec![(0, Held::Untyped(None))]),
        };
        let mut rows = Vec::with_capacity(held.0.len());
        for (state, row) in held.0 {
            let (declared, retained) = match row {
                Held::Typed { declared, retained } => (declared, retained),
                Held::Untyped(None) => {
                    rows.push((state, Row::Untyped));
                    continue;
                }
                Held::Unread(_) | Held::Untyped(Some(_)) => {
                    let failure = crate::error::declared::failed(
                        view,
                        first(state),
                        &name.to_string(),
                        "a storage entry",
                        row.reason(),
                    )?;
                    rows.push((state, Row::Unread(Arc::new(failure))));
                    continue;
                }
            };
            let declared = match declared {
                Some((prefix, code)) => {
                    let entry = Entry::Main(Key::Prefix(
                        prefix.expect("a storage declaration owns a prefix"),
                    ));
                    let Some((spec, storage)) =
                        store.declared(&code, &entry).map_err(external("declarations"))?
                    else {
                        return Err(DataFusionError::Internal(format!(
                            "the code recorded as declaring {name} from state {state} declares no such entry"
                        )));
                    };
                    Some(Arc::new(Declaration { first: first(state), spec, entry, code, storage }))
                }
                None => None,
            };
            let retained =
                retained.into_iter().map(|prefix| Entry::Main(Key::Prefix(prefix))).collect();
            rows.push((state, Row::Typed { declared, retained }));
        }
        Ok(Self { rows: Rows(rows) })
    }

    /// Every declaration of the name in block order, and the last of them; refused where no
    /// runtime declares it.
    pub(crate) fn chain(
        &self,
        name: &TableReference,
        requested: &RangeInclusive<u32>,
    ) -> Result<(Vec<Arc<Declaration>>, Arc<Declaration>)> {
        let mut chain = Vec::new();
        for (_, row) in &self.rows.0 {
            if let Row::Typed { declared: Some(declared), retained: _ } = row {
                chain.push(Arc::clone(declared));
            }
        }
        if let Some(last) = chain.last().cloned() {
            return Ok((chain, last));
        }
        for (_, _, row) in self.rows.typed(requested) {
            if let Row::Unread(error) = row {
                return Err(DataFusionError::Shared(Arc::clone(error)));
            }
        }
        Err(DataFusionError::Plan(format!(
            "no runtime of the chain declares the storage entry {name}"
        )))
    }

    /// The declaration typing `name` at `block`; none where its runtime declares no such name.
    pub(crate) fn at(&self, name: &TableReference, block: u32) -> Result<Option<Arc<Declaration>>> {
        match self.rows.typed(&(block..=block)).next() {
            Some((_, _, Row::Typed { declared, retained: _ })) => Ok(declared.clone()),
            Some((_, _, Row::Unread(error))) => Err(DataFusionError::Shared(Arc::clone(error))),
            Some((_, _, Row::Untyped)) | None => Err(unknown(name, block)),
        }
    }

    /// The runs reading the name's rows over `blocks`: each declaration with the blocks it
    /// types, and with them the owner of each prefix the name retains there.
    pub(crate) fn runs(
        &self,
        name: &TableReference,
        blocks: &RangeInclusive<u32>,
    ) -> Result<Vec<Run>> {
        let mut runs = Vec::new();
        for (index, span, row) in self.rows.typed(blocks) {
            if let Row::Unread(error) = row {
                return Err(DataFusionError::Shared(Arc::clone(error)));
            }
            let Row::Typed { declared, retained } = row else {
                return Err(unknown(name, *span.start()));
            };
            if let Some(declared) = declared {
                runs.push(Run {
                    span: span.clone(),
                    declared: Arc::clone(declared),
                    removed: None,
                });
            }
            for prefix in retained {
                let removed = Some(Arc::from(format!("{name}")));
                runs.push(Run {
                    span: span.clone(),
                    declared: self.owner(name, index, prefix)?,
                    removed,
                });
            }
        }
        Ok(runs)
    }

    /// The declaration that last had `prefix` before the row at `index` retained it.
    fn owner(
        &self,
        name: &TableReference,
        index: usize,
        prefix: &Entry,
    ) -> Result<Arc<Declaration>> {
        for (state, row) in self.rows.0.iter().take(index).rev() {
            match row {
                Row::Unread(error) => {
                    return Err(DataFusionError::Shared(Arc::clone(error))
                        .context("cannot establish the last owner of a retained storage prefix"));
                }
                Row::Untyped => {
                    return Err(DataFusionError::Plan(format!(
                        "cannot read {name}: runtime metadata at block {} is unavailable, so the last owner of a retained storage prefix cannot be established",
                        first(*state)
                    )));
                }
                Row::Typed { declared: Some(declared), retained: _ }
                    if declared.entry == *prefix =>
                {
                    return Ok(Arc::clone(declared));
                }
                Row::Typed { declared: _, retained: _ } => {}
            }
        }
        Err(DataFusionError::Internal(format!("no declaration of {name} had a prefix it retains")))
    }
}

/// The first block the code at source state `state` types.
fn first(state: u32) -> u32 {
    code::typing([(state..=state, ())], &(0..=u32::MAX))
        .next()
        .map(|typed| *typed.blocks.start())
        .unwrap_or(state)
}

fn unknown(name: &TableReference, block: u32) -> DataFusionError {
    DataFusionError::Plan(format!(
        "cannot read {name} at block {block}: runtime metadata is unavailable"
    ))
}
