use core::ops::RangeInclusive;
use std::sync::Arc;

use datafusion::common::{DataFusionError, Result, TableReference};
use frame_decode::storage::StorageHasher;
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::declaration::Tree;
use shukuzo_store::code::declared::{Definition, Held, Kind, Resolved, Storage, Unread};
use shukuzo_store::{ReadView, Store, code};

use crate::error;

/// The length of a runtime code hash, in bytes.
const CODE_HASH_BYTES: usize = 32;

/// One declaration of a name: every runtime from its first block to the name's next declaration
/// decodes and types the rows as its storage declaration does.
pub(crate) struct Declaration {
    pub name: TableReference,
    /// The first block whose rows it types.
    pub first: u32,
    pub code: [u8; CODE_HASH_BYTES],
    pub store: Arc<Store>,
    pub entry: Entry,
    pub resolved: Arc<Resolved>,
}

impl Declaration {
    pub(crate) fn spec(&self) -> Result<u32> {
        Ok(self
            .store
            .runtime_version(&self.code)
            .map_err(error::external("declarations"))?
            .spec_version)
    }

    pub(crate) fn storage(&self) -> &Storage {
        &self.resolved.storage().root
    }

    pub(crate) fn hasher_count(&self) -> usize {
        self.storage().hashers.len()
    }

    pub(crate) fn hashers(&self) -> Vec<StorageHasher> {
        self.storage().hashers().collect()
    }

    pub(crate) fn binding<'tree>(&'tree self, tree: &'tree Tree) -> Result<Binding<'tree>> {
        self.resolved
            .bind(tree, &self.resolved.storage().definitions)
            .map_err(error::external("declarations"))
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
    Unread(Option<Unread>),
    /// The runtimes have no metadata this node reads.
    Untyped,
}

/// A name's declarations, each from its first block through the block before the next.
pub(crate) struct Rows<T>(Vec<(u32, T)>);

impl Rows<Held> {
    pub(crate) const fn post_state(kind: Kind) -> bool {
        matches!(kind, Kind::Api | Kind::View)
    }

    pub(crate) fn through(kind: Kind, head: u32) -> u32 {
        if Self::post_state(kind) { head } else { code::state(head).0 }
    }

    /// First block executed under the code selected at this state.
    pub(crate) fn first_block(state: u32) -> u32 {
        *code::typing([(state..=state, ())], &(0..=u32::MAX))
            .next()
            .expect("an execution selection types a block")
            .blocks
            .start()
    }

    /// The rows of the `kind` name `pallet`.`member` as the runtimes typing the blocks through
    /// `head` declare it.
    pub(crate) fn read(
        view: &ReadView,
        kind: Kind,
        pallet: &str,
        member: &str,
        head: u32,
        charge: &mut Charge,
    ) -> Result<Self> {
        let mut rows = view
            .declarations(kind, pallet, member, Self::through(kind, head), charge)
            .map_err(error::external("declarations"))?;
        if !Self::post_state(kind) {
            for (state, _) in &mut rows {
                *state = Self::first_block(*state);
            }
        }
        Ok(Self(rows))
    }
}

impl<T> Rows<T> {
    /// The blocks of `blocks` each row types, with the row's position, in block order.
    pub(crate) fn typed(
        &self,
        blocks: &RangeInclusive<u32>,
    ) -> impl DoubleEndedIterator<Item = (usize, RangeInclusive<u32>, &T)> {
        self.0.iter().enumerate().filter_map(move |(index, (_, row))| {
            crate::preparation::overlap(self.interval(index), blocks).map(|span| (index, span, row))
        })
    }

    /// The complete interval typed by row `index`.
    pub(crate) fn interval(&self, index: usize) -> RangeInclusive<u32> {
        let (first, _) = self.0.get(index).expect("the index names a declaration row");
        let end = self.0.get(index + 1).map(|(next, _)| *next - 1).unwrap_or(u32::MAX);
        *first..=end
    }
}

/// A storage name's rows of the declaration history, each declaration loaded.
pub(crate) struct Declared {
    view: ReadView,
    session_head: u32,
    rows: Rows<Row>,
}

impl Declared {
    /// The history of `name` as the runtimes typing the blocks through `head` declare it.
    pub(crate) fn read(
        view: &ReadView,
        name: &TableReference,
        head: u32,
        mut charge: Charge,
    ) -> Result<Self> {
        let store = view.store();
        let held = match name.schema() {
            Some(pallet) => {
                Rows::read(view, Kind::Storage, pallet, name.table(), head, &mut charge)?
            }
            None => Rows(vec![(0, Held::Untyped(None))]),
        };
        let mut rows = Vec::with_capacity(held.0.len());
        for (first, row) in held.0 {
            let (declared, retained) = match row {
                Held::Typed { declared, retained } => (declared, retained),
                Held::Untyped(None) => {
                    rows.push((first, Row::Untyped));
                    continue;
                }
                Held::Unread(_) | Held::Untyped(Some(_)) => {
                    rows.push((first, Row::Unread(row.reason().cloned())));
                    continue;
                }
            };
            let declared = match declared {
                Some((definition, code)) => {
                    let Definition::Storage { prefix, entry: _ } = definition.definition().as_ref()
                    else {
                        unreachable!("a storage name holds a storage declaration")
                    };
                    let entry = Entry::Main(Key::Prefix(*prefix));
                    Some(Arc::new(Declaration {
                        name: name.clone(),
                        first,
                        code,
                        store: Arc::clone(store),
                        entry,
                        resolved: Arc::new(definition),
                    }))
                }
                None => None,
            };
            let retained =
                retained.into_iter().map(|prior| Entry::Main(Key::Prefix(prior.prefix))).collect();
            rows.push((first, Row::Typed { declared, retained }));
        }
        Ok(Self { view: view.clone(), session_head: head, rows: Rows(rows) })
    }

    /// The history through the selected block and the declaration that types that block.
    pub(crate) fn point(
        &self,
        name: &TableReference,
        block: u32,
        charge: &mut Charge,
    ) -> Result<(Vec<Arc<Declaration>>, Arc<Declaration>)> {
        let Some(own) = self.at(name, block, charge)? else {
            let Some(pallet) = name.schema() else {
                return Err(error::declared::absent(name, block, core::iter::empty()));
            };
            let head = self.session_head;
            let held = Rows::read(&self.view, Kind::Storage, pallet, name.table(), head, charge)?;
            let through = 0..=head;
            let spans = held.typed(&through).filter_map(span);
            return Err(error::declared::absent(name, block, spans));
        };
        Ok((self.declarations().cloned().collect(), own))
    }

    pub(crate) fn declarations(&self) -> impl Iterator<Item = &Arc<Declaration>> {
        self.rows.0.iter().filter_map(|(_, row)| match row {
            Row::Typed { declared, retained: _ } => declared.as_ref(),
            Row::Unread(_) | Row::Untyped => None,
        })
    }

    /// The declaration typing `name` at `block`; none where its runtime declares no such name.
    pub(crate) fn at(
        &self,
        name: &TableReference,
        block: u32,
        charge: &mut Charge,
    ) -> Result<Option<Arc<Declaration>>> {
        match self.rows.typed(&(block..=block)).next() {
            Some((_, _, Row::Typed { declared, retained: _ })) => Ok(declared.clone()),
            Some((_, _, Row::Unread(reason))) => {
                Err(self.unread(name, block, reason.as_ref(), charge)?)
            }
            Some((_, _, Row::Untyped)) | None => Err(unknown(name, block)),
        }
    }

    /// The runs reading the name's rows over `blocks`: each declaration with the blocks it
    /// types, and with them the owner of each prefix the name retains there.
    pub(crate) fn runs(
        &self,
        name: &TableReference,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<Vec<Run>> {
        let mut runs = Vec::new();
        for (index, span, row) in self.rows.typed(blocks) {
            if let Row::Unread(reason) = row {
                return Err(self.unread(name, *span.start(), reason.as_ref(), charge)?);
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
                    declared: self.owner(name, index, prefix, charge)?,
                    removed,
                });
            }
        }
        Ok(runs)
    }

    pub(crate) const fn with_session_head(mut self, head: u32) -> Self {
        self.session_head = head;
        self
    }

    fn unread(
        &self,
        name: &TableReference,
        block: u32,
        reason: Option<&Unread>,
        charge: &mut Charge,
    ) -> Result<DataFusionError> {
        error::declared::failed(
            &self.view,
            block,
            &format!("{name}"),
            "a storage entry",
            reason,
            charge,
        )
    }

    /// The declaration that last had `prefix` before the row at `index` retained it.
    fn owner(
        &self,
        name: &TableReference,
        index: usize,
        prefix: &Entry,
        charge: &mut Charge,
    ) -> Result<Arc<Declaration>> {
        for (first, row) in self.rows.0.iter().take(index).rev() {
            match row {
                Row::Unread(reason) => {
                    return Err(self
                        .unread(name, *first, reason.as_ref(), charge)?
                        .context("cannot establish the last owner of a retained storage prefix"));
                }
                Row::Untyped => {
                    return Err(DataFusionError::Plan(format!(
                        "cannot read {name}: runtime metadata at block {first} is unavailable, so the last owner of a retained storage prefix cannot be established"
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

fn span(typed: (usize, RangeInclusive<u32>, &Held)) -> Option<RangeInclusive<u32>> {
    let (_, range, row) = typed;
    if matches!(row, Held::Typed { declared: Some(_), retained: _ }) { Some(range) } else { None }
}

pub(crate) fn unknown(name: &TableReference, block: u32) -> DataFusionError {
    DataFusionError::Plan(format!(
        "cannot read {name} at block {block}: runtime metadata is unavailable"
    ))
}
