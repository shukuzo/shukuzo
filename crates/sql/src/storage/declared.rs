use core::ops::RangeInclusive;
use std::sync::Arc;

use datafusion::common::{DataFusionError, Result, TableReference};
use frame_decode::storage::StorageHasher;
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::declaration::{Tree, Wire};
use shukuzo_store::code;
use shukuzo_store::code::declared::{Definition, Held, Kind, References, Runtime, Storage, Unread};

use crate::boundary::Client;
use crate::error;

/// One change of a storage name, before binding the executing runtime's outers.
pub(crate) struct Declaration {
    pub name: TableReference,
    pub first: u32,
    pub entry: Entry,
    pub row: code::declared::Row,
    #[expect(dead_code, reason = "holds the charge for the name's change points")]
    pub charge: Arc<Charge>,
}

impl Declaration {
    pub(crate) fn definition(&self) -> &Arc<Definition> {
        let Ok(Some(definition)) = self.row.definition() else {
            unreachable!("a storage declaration holds a definition")
        };
        definition
    }

    pub(crate) fn wire(&self) -> &Wire<Storage> {
        let Definition::Storage { entry, prefix: _ } = self.definition().as_ref() else {
            unreachable!("a storage name holds an entry")
        };
        entry
    }

    pub(crate) fn storage(&self) -> &Storage {
        &self.wire().root
    }

    pub(crate) fn hasher_count(&self) -> usize {
        self.storage().hashers.len()
    }

    pub(crate) fn hashers(&self) -> Vec<StorageHasher> {
        self.storage().hashers().collect()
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
    pub(crate) fn declarations(
        client: &Client,
        kind: Kind,
        pallet: &str,
        member: &str,
        head: u32,
        charge: &mut Charge,
    ) -> Result<Self> {
        let mut rows = client
            .declarations(
                kind,
                String::from(pallet),
                String::from(member),
                Self::through(kind, head),
            )
            .map_err(error::remote("declarations"))?;
        crate::table::retain(&rows, charge)?;
        if !Self::post_state(kind) {
            for (state, _) in &mut rows {
                *state = Self::first_block(*state);
            }
        }
        Ok(Self(rows))
    }
}

impl Rows<code::declared::Row> {
    /// The newest stretch of blocks without a readable runtime, including a missing prefix.
    pub(crate) fn missing(
        client: &Client,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<Option<RangeInclusive<u32>>> {
        let mut scratch = charge.split(0);
        let sources = Self::changes(client, Kind::Sources, "", "", blocks, &mut scratch)?;
        let mut end = *blocks.end();
        for (_, span, row) in sources.typed(blocks).rev() {
            if !matches!(row.definition(), Ok(Some(_))) {
                return Ok(Some(span));
            }
            if span.start() == blocks.start() {
                return Ok(None);
            }
            end = *span.start() - 1;
        }
        Ok(Some(*blocks.start()..=end))
    }

    pub(crate) fn changes(
        client: &Client,
        kind: Kind,
        pallet: &str,
        member: &str,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<Self> {
        let changes = client
            .timeline(kind, String::from(pallet), String::from(member), blocks.clone())
            .map_err(error::remote("declarations"))?;
        crate::table::retain(&changes, charge)?;
        let mut rows = Vec::new();
        charge.reserve(&mut rows, changes.len()).map_err(error::external("declarations"))?;
        for change in changes {
            rows.push((Rows::first_block(change.state()), change));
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
        let first = self.0.partition_point(|(start, _)| start <= blocks.start()).saturating_sub(1);
        let end = self.0.partition_point(|(start, _)| start <= blocks.end());
        self.0.iter().enumerate().take(end).skip(first).filter_map(move |(index, (_, row))| {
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

impl Row {
    fn from_change(
        name: &TableReference,
        first: u32,
        row: code::declared::Row,
        charge: &Arc<Charge>,
    ) -> Self {
        let retained =
            row.retained().iter().map(|prefix| Entry::Main(Key::Prefix(*prefix))).collect();
        let declared = match row.definition() {
            Ok(Some(definition)) => {
                let Definition::Storage { prefix, entry: _ } = definition.as_ref() else {
                    unreachable!("a storage name holds a storage declaration")
                };
                let entry = Entry::Main(Key::Prefix(*prefix));
                Some(Arc::new(Declaration {
                    name: name.clone(),
                    first,
                    entry,
                    row,
                    charge: Arc::clone(charge),
                }))
            }
            Ok(None) => None,
            Err(reason) => return Self::Unread(Some((**reason).clone())),
        };
        Self::Typed { declared, retained }
    }
}

/// A storage name's rows of the declaration history, each declaration loaded.
pub(crate) struct Declared {
    client: Arc<Client>,
    session_head: u32,
    rows: Rows<Row>,
}

impl Declared {
    /// The history of `name` as the runtimes typing the blocks through `head` declare it.
    pub(crate) fn load(
        client: Arc<Client>,
        name: &TableReference,
        head: u32,
        mut charge: Charge,
    ) -> Result<Self> {
        let mut rows = Vec::new();
        if let Some(pallet) = name.schema() {
            let changes = client
                .timeline(Kind::Storage, String::from(pallet), String::from(name.table()), 0..=head)
                .map_err(error::remote("declarations"))?;
            crate::table::retain(&changes, &mut charge)?;
            charge
                .reserve(&mut rows, changes.len() + 1)
                .map_err(error::external("declarations"))?;
            let charge = Arc::new(charge);
            if changes.first().is_none_or(|row| row.state() != 0) {
                rows.push((0, Row::Typed { declared: None, retained: Vec::new() }));
            }
            for row in changes {
                let first = Rows::first_block(row.state());
                let value = Row::from_change(name, first, row, &charge);
                rows.push((first, value));
            }
        } else {
            rows.push((0, Row::Untyped));
        }
        Ok(Self { client, session_head: head, rows: Rows(rows) })
    }

    pub(crate) const fn client(&self) -> &Arc<Client> {
        &self.client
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
                return Err(error::declared::absent(name, block, None, core::iter::empty()));
            };
            let through = 0..=self.session_head;
            let held =
                Rows::changes(&self.client, Kind::Storage, pallet, name.table(), &through, charge)?;
            let spans = held
                .typed(&through)
                .filter(|(_, _, row)| matches!(row.definition(), Ok(Some(_))))
                .map(|(_, span, _)| span);
            return Err(error::declared::absent(name, block, None, spans));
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
        let _ = selection(&self.client, name, block, charge)?;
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
        error::declared::failure(&self.client, block, name, "a storage entry", reason, charge)
    }

    /// The declaration that last had `prefix` before the row at `index` retained it.
    fn owner(
        &self,
        name: &TableReference,
        index: usize,
        prefix: &Entry,
        charge: &mut Charge,
    ) -> Result<Arc<Declaration>> {
        let context = "cannot establish the last owner of a retained storage prefix";
        for (position, (first, row)) in self.rows.0.iter().enumerate().take(index).rev() {
            let declared = match row {
                Row::Unread(reason) => {
                    return Err(self
                        .unread(name, *first, reason.as_ref(), charge)?
                        .context(context));
                }
                Row::Untyped => return Err(missing_owner(name, *first)),
                Row::Typed { declared: Some(declared), retained: _ }
                    if declared.entry == *prefix =>
                {
                    declared
                }
                Row::Typed { declared: _, retained: _ } => continue,
            };
            let through = *self.rows.interval(index).start() - 1;
            let last = *self.rows.interval(position).end();
            let missing = Rows::missing(&self.client, &(last..=through), charge)?;
            if let Some(gap) = missing {
                let (blocks, runtime) =
                    self.client.selection(*gap.end()).map_err(error::remote("declarations"))?;
                if matches!(runtime, Runtime::Missing) {
                    return Err(missing_owner(name, *blocks.start()));
                }
                return Err(self.unread(name, *gap.end(), None, charge)?.context(context));
            }
            return Ok(Arc::clone(declared));
        }
        Err(DataFusionError::Internal(format!("no declaration of {name} had a prefix it retains")))
    }
}

fn missing_owner(name: &TableReference, first: u32) -> DataFusionError {
    DataFusionError::Plan(format!(
        "cannot read {name}: runtime metadata at block {first} is unavailable, so the last owner of a retained storage prefix cannot be established"
    ))
}

type Outer = Option<Stored>;

/// Reads only the outer declarations reachable from `trees` at source state `state`.
pub(crate) fn load_outers(
    client: &Client,
    state: u32,
    trees: &[&Tree],
    definitions: &[Tree],
    operation: &'static str,
    charge: &mut Charge,
) -> Result<(RangeInclusive<u32>, [Outer; 2])> {
    let needed = References::required(trees, definitions);
    let result = client.outers_at(state, needed).map_err(error::remote(operation))?;
    crate::table::retain(&result.1, charge)?;
    Ok(result)
}

pub(crate) fn selection(
    client: &Client,
    name: &TableReference,
    block: u32,
    charge: &mut Charge,
) -> Result<RangeInclusive<u32>> {
    let (blocks, runtime) = client.selection(block).map_err(error::remote("declarations"))?;
    match runtime {
        Runtime::Read(_) => Ok(blocks),
        Runtime::Missing => Err(unknown(name, block)),
        Runtime::Unread(_) => {
            Err(error::declared::failure(client, block, name, "a storage entry", None, charge)?)
        }
    }
}

pub(crate) fn unknown(name: &TableReference, block: u32) -> DataFusionError {
    DataFusionError::Plan(format!(
        "cannot read {name} at block {block}: runtime metadata is unavailable"
    ))
}
