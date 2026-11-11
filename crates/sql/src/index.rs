use crate::error::external;
use crate::session::control::StatementControl;
use crate::tables::Statement;
use crate::{arguments, history, status, tables};
use arrow::array::{Array as _, ArrayRef, AsArray as _, BinaryBuilder, Scalar, StructArray};
use arrow::compute::kernels::comparison::starts_with;
use arrow::datatypes::{DataType, Field, Fields};
use datafusion::catalog::view::ViewTable;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryReservation};
use datafusion::functions::core::expr_fn::get_field;
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlanBuilder, ScalarUDF, Volatility, create_udf,
};
use datafusion::prelude::{col, lit};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use scale_info::Path;
use scale_info::form::PortableForm;

use core::ops::RangeInclusive;
use core::sync::atomic::{AtomicBool, Ordering};
use shukuzo_core::encode;
use shukuzo_core::memory::{Budget, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::Schema;
use shukuzo_store::StoreError;
use shukuzo_store::runtime::Facts;
use sp_core::traits::CallContext;
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) fn argument(
    statement: &Statement,
    path: &Path<PortableForm>,
    index: &Path<PortableForm>,
    value: &ScalarValue,
    blocks: RangeInclusive<u32>,
) -> Result<Vec<u8>> {
    let preparation = statement.preparation()?;

    let runs = preparation.read(blocks).map_err(external("index"))?;
    let mut selected: Option<Schema> = None;
    for range in runs {
        let block = *range.start();
        let metadata = statement.metadata(block, CallContext::Offchain)?;
        let facts = tables::facts(&statement.tables.store, &metadata)?;
        let (memory, query) = candidate_budget(statement)?;
        let (indices, _indices_charge) = statement
            .tables
            .store
            .indices(&metadata, Some(&BTreeSet::from([Entry::Index(index.clone())])), Some(&query))
            .map_err(external("index"))?;
        let sources = indices.iter().find_map(|(entry, sources)| match entry {
            Entry::Index(candidate) if candidate == index => Some(sources),
            Entry::Index(_) | Entry::Main(_) | Entry::Child(_) | Entry::Extrinsics => None,
        });
        let mut count = 0_usize;
        for positions in sources.into_iter().flat_map(|sources| sources.values()) {
            let Some(total) = positions
                .len()
                .checked_mul(size_of::<u32>())
                .and_then(|bytes| count.checked_add(bytes))
            else {
                return Err(DataFusionError::ResourcesExhausted(String::from(
                    "index key types exceed address space",
                )));
            };
            count = total;
        }
        let copies = memory.new_empty();
        copies.try_grow(count)?;
        let mut ids = Vec::with_capacity(count / size_of::<u32>());
        for (entry, positions) in sources.into_iter().flatten() {
            if positions.is_empty() {
                continue;
            }
            key_ids(&facts, entry, positions, path, &mut ids)?;
        }
        if ids.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "index type {} is not an indexed key at block {block}",
                path.segments.join("::")
            )));
        }
        ids.sort_unstable();
        ids.dedup();
        merge_domains(&facts, ids, &mut selected, path, block)?;
    }
    // reason: a captured nonempty code range has a run, and every accepted run supplied a key domain.
    let selected = selected.expect("a nonempty range has a run with a key domain");
    // reason: the key domain of an index has one column holding the value.
    let (_, field) = selected.columns().first().expect("an index key domain has a value column");
    let array = arguments::array(value, field)?;
    let bytes = encode::rows(&selected, 0, array.as_ref())
        .and_then(|encode| encode.row(0))
        .map_err(external("index"))?;

    Ok(bytes)
}

/// The query account for index candidates and the reservation it mirrors.
fn candidate_budget(statement: &Statement) -> Result<(Arc<MemoryReservation>, Arc<Budget>)> {
    let memory = Arc::new(MemoryConsumer::new("index candidates").register(&statement.pool));
    let allocation = Arc::clone(&memory);
    let MemoryLimit::Finite(limit) = statement.pool.memory_limit() else {
        return Err(DataFusionError::ResourcesExhausted(String::from(
            "Index candidates require a finite query memory limit",
        )));
    };
    let query = Budget::with_reservation(limit, move |bytes| {
        allocation.try_resize(bytes).map_err(|error| MemoryError::Reservation(Box::new(error)))
    })
    .map_err(StoreError::from)
    .map_err(external("index"))?;
    Ok((memory, Arc::new(query)))
}

/// Checks that the key domains of the types `ids` are compatible with `selected`, which the
/// first of them sets.
fn merge_domains(
    facts: &Facts,
    ids: Vec<u32>,
    selected: &mut Option<Schema>,
    path: &Path<PortableForm>,
    block: u32,
) -> Result<()> {
    for id in ids {
        let current = facts.types().select(&[("value", id)]).map_err(external("index"))?;
        let Some(known) = &*selected else {
            *selected = Some(current);
            continue;
        };
        if !known.compatible(&current) {
            return Err(DataFusionError::Plan(format!(
                "incompatible index key domains at block {block} for {}",
                path.segments.join("::")
            )));
        }
    }
    Ok(())
}

/// Adds to `ids` the key types, at `positions` of the storage `entry`, whose path is `path`.
fn key_ids<'positions>(
    facts: &Facts,
    entry: &Entry,
    positions: impl IntoIterator<Item = &'positions usize>,
    path: &Path<PortableForm>,
    ids: &mut Vec<u32>,
) -> Result<()> {
    // reason: index candidates come from these facts' storage declarations.
    let (_, _, info) = facts
        .pallets()
        .map_err(external("index"))?
        .iter()
        .find_map(|pallet| pallet.entries().find(|(_, current, _)| *current == entry))
        .expect("candidate storage source is declared by the facts");
    for &position in positions {
        // reason: positions come from the entry's own key declarations.
        let id = info.keys.get(position).expect("candidate position indexes the entry keys").key_id;
        // reason: `pruning::indices` resolved this reversible key's portable type before returning its position.
        let ty = facts.registry().resolve(id).expect("candidate key type is in the registry");
        if ty.path == *path {
            ids.push(id);
        }
    }
    Ok(())
}

pub(crate) fn prepare(
    statement: &Statement,
    entry: Entry,
    blocks: RangeInclusive<u32>,
) -> Result<shukuzo_store::import::Index> {
    let limit = match statement.pool.memory_limit() {
        MemoryLimit::Finite(limit) => limit,
        MemoryLimit::Infinite | MemoryLimit::Unknown => {
            return Err(DataFusionError::ResourcesExhausted(String::from(
                "Index preparation requires a finite query memory limit",
            )));
        }
    };
    let memory = MemoryConsumer::new("index preparation").register(&statement.pool);
    #[expect(
        clippy::disallowed_types,
        reason = "the admission callback reads the flag while preparation clears it after construction"
    )]
    let building = Arc::new(AtomicBool::new(true));
    let constructing = Arc::clone(&building);
    let control = Arc::clone(statement.control.authority());
    let budget = Budget::with_reservation(limit, move |bytes| {
        admit(&constructing, &control, &memory, bytes)
            .map_err(|error| MemoryError::Reservation(Box::new(error)))
    })
    .map_err(StoreError::from)
    .map_err(external("index"))?;
    let budget = Arc::new(budget);
    let complete = statement
        .tables
        .store
        .prepare_index(statement.captured(), entry, blocks, &budget, &|| {
            statement.control.authority().check().is_ok()
        })
        .map_err(external("index"))?;
    // reason: the flag only stops cancellation checks; no other memory depends on it.
    building.store(false, Ordering::Relaxed);
    Ok(complete)
}

#[expect(
    clippy::disallowed_types,
    reason = "the flag that `prepare` declares is shared with the admission callback"
)]
fn admit(
    constructing: &AtomicBool,
    control: &StatementControl,
    memory: &MemoryReservation,
    bytes: usize,
) -> Result<(), DataFusionError> {
    // reason: the flag only stops cancellation checks; no other memory depends on it.
    if bytes > memory.size() && constructing.load(Ordering::Relaxed) {
        control.check()?;
    }
    memory.try_resize(bytes)
}

pub(crate) fn table(
    statement: &Statement,
    path: Path<PortableForm>,
    value: &[u8],
    blocks: RangeInclusive<u32>,
) -> Result<(RangeInclusive<u32>, ViewTable)> {
    let entry = Entry::Index(path);
    let prefix_memory =
        Arc::new(MemoryConsumer::new("index value prefix").register(&statement.pool));
    prefix_memory.try_grow(value.encoded_size())?;
    let prefix = value.encode();
    let fields =
        ["value", "entry", "key_suffix"].map(|name| Field::new(name, DataType::Binary, false));
    let fields: Fields = fields.into_iter().collect();

    let matches = member_predicate(prefix_memory);
    let complete = prepare(statement, entry.clone(), blocks.clone())?;
    let (_, plan) = history::index(
        statement,
        complete,
        *blocks.start(),
        &history::Relation::Index(matches.clone()),
    )?;
    let parts = key_parts(&fields);
    let plan = LogicalPlanBuilder::from(plan)
        .filter(matches.call(vec![col("suffix"), lit(ScalarValue::BinaryView(Some(prefix)))]))?
        .project([
            parts.call(vec![col("suffix")]).alias("key"),
            col("block"),
            col("hashed").is_not_null().alias("present"),
        ])?
        .project([
            get_field(col("key"), "value").alias("value"),
            get_field(col("key"), "entry").alias("entry"),
            get_field(col("key"), "key_suffix").alias("key_suffix"),
            col("block"),
            col("present"),
        ])?
        .build()?;
    let table = status::table(statement, plan, Some(BTreeSet::from([entry])), blocks.clone())?;
    Ok((blocks, table))
}

/// The predicate that a canonical index key starts with a value prefix, holding its scalars in
/// `prefix_memory`.
fn member_predicate(prefix_memory: Arc<MemoryReservation>) -> ScalarUDF {
    create_udf(
        "index_value",
        vec![DataType::BinaryView, DataType::BinaryView],
        DataType::Boolean,
        Volatility::Immutable,
        Arc::new(move |arguments| {
            let memory = prefix_memory.new_empty();
            for argument in arguments {
                if let ColumnarValue::Scalar(scalar) = argument {
                    memory.try_grow(scalar.size())?;
                }
            }
            let [first, second] = arguments else {
                return Err(DataFusionError::Internal(String::from(
                    "index_value takes two arguments",
                )));
            };
            let left = first.to_array(1)?;
            let right = second.to_array(1)?;
            let selected = match (first, second) {
                (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_)) => {
                    starts_with(&Scalar::new(left), &Scalar::new(right))?
                }
                (ColumnarValue::Scalar(_), ColumnarValue::Array(_)) => {
                    starts_with(&Scalar::new(left), &right)?
                }
                (ColumnarValue::Array(_), ColumnarValue::Scalar(_)) => {
                    starts_with(&left, &Scalar::new(right))?
                }
                (ColumnarValue::Array(_), ColumnarValue::Array(_)) => starts_with(&left, &right)?,
            };
            Ok(ColumnarValue::Array(Arc::new(selected)))
        }),
    )
}

/// The function that splits a canonical index key into the struct `fields` of its parts.
fn key_parts(fields: &Fields) -> ScalarUDF {
    let fields = fields.clone();
    create_udf(
        "index_key",
        vec![DataType::BinaryView],
        DataType::Struct(fields.clone()),
        Volatility::Immutable,
        Arc::new(move |arguments| {
            let arrays = ColumnarValue::values_to_arrays(arguments)?;
            let [suffixes] = arrays.as_slice() else {
                return Err(DataFusionError::Internal(String::from(
                    "index_key takes one argument",
                )));
            };
            let suffixes = suffixes.as_binary_view();

            let mut values = BinaryBuilder::new();
            let mut entries = BinaryBuilder::new();
            let mut key_suffixes = BinaryBuilder::new();
            for row in 0..suffixes.len() {
                let [key_value, key_entry, key_suffix] =
                    parts(suffixes.value(row)).map_err(external("index"))?;
                values.append_value(key_value);
                entries.append_value(key_entry);
                key_suffixes.append_value(key_suffix);
            }
            let columns: Vec<ArrayRef> = vec![
                Arc::new(values.finish()),
                Arc::new(entries.finish()),
                Arc::new(key_suffixes.finish()),
            ];
            Ok(ColumnarValue::Array(Arc::new(StructArray::try_new(fields.clone(), columns, None)?)))
        }),
    )
}

/// The canonical value prefix of the index member predicate.
pub(crate) fn prefix<'filter>(
    filter: &'filter Expr,
    predicate: &ScalarUDF,
) -> Option<&'filter [u8]> {
    let Expr::ScalarFunction(function) = filter else { return None };
    let [Expr::Column(column), Expr::Literal(ScalarValue::BinaryView(Some(prefix)), _)] =
        function.args.as_slice()
    else {
        return None;
    };
    if function.func.as_ref() == predicate && column.name == "suffix" {
        Some(prefix.as_slice())
    } else {
        None
    }
}

/// The parts of an index key: its value, its entry and its key suffix.
const KEY_PARTS: usize = 3;

fn parts(mut input: &[u8]) -> core::result::Result<[&[u8]; KEY_PARTS], parity_scale_codec::Error> {
    fn bytes<'input>(
        input: &mut &'input [u8],
    ) -> core::result::Result<&'input [u8], parity_scale_codec::Error> {
        let Ok(length) = usize::try_from(Compact::<u32>::decode(input)?.0) else {
            return Err(parity_scale_codec::Error::from(
                "index key length exceeds the address space",
            ));
        };
        let (value, remaining) = input.split_at_checked(length).ok_or("index key exceeds input")?;
        *input = remaining;
        Ok(value)
    }
    let value = bytes(&mut input)?;
    let entry = input;
    Entry::skip(&mut input)?;
    // reason: `input` is what remains of `entry`, so the skipped prefix is inside it.
    let entry = entry.get(..entry.len() - input.len()).expect("skipping consumes a prefix");
    let key = bytes(&mut input)?;
    Ok([value, entry, key])
}

#[cfg(test)]
mod tests {
    use crate::index::parts;
    use parity_scale_codec::Encode as _;
    use scale_info::Path;
    use shukuzo_core::merkle::{Entry, Key};

    #[test]
    fn index_member_parts_borrow_the_canonical_input() {
        for entry in [
            Entry::Main(Key::Prefix([7; 32])),
            Entry::Main(Key::Short(vec![1, 2].into_boxed_slice())),
            Entry::Main(Key::ChildRoots),
            Entry::Child(vec![3; 64].into_boxed_slice()),
            Entry::Extrinsics,
            Entry::Index(Path { segments: ["pallet", "Account"].map(String::from).into() }),
        ] {
            for length in [0, 1, 63, 64, 16_383, 16_384] {
                let value = vec![4; length];
                let key = vec![5; length];
                let encoded = (&value, &entry, &key).encode();
                let [actual_value, actual_entry, actual_key] = parts(&encoded).unwrap();
                assert_eq!(actual_value, value);
                assert_eq!(actual_entry, entry.encode());
                assert_eq!(actual_key, key);
                let range = encoded.as_ptr_range();
                for part in [actual_value, actual_entry, actual_key] {
                    assert!(range.start <= part.as_ptr() && part.as_ptr() <= range.end);
                }
                for cut in [0, encoded.len() / 2, encoded.len() - 1] {
                    let _ = parts(&encoded[..cut]).unwrap_err();
                }
            }
        }
    }
}
