use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, DictionaryArray,
    FixedSizeListArray, Int32Array, Int64Array, LargeBinaryArray, ListArray, RecordBatch,
    StringArray, StringViewArray, StructArray, UInt8Array, UInt32Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Int32Type};
use arrow_buffer::MemoryReservation as _;
use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, MemoryError};

use crate::StoreError;
use crate::schema::output::{self, Grant, Share};

/// A grant that records how much its claims took against what was admitted.
#[derive(Debug)]
struct Ledger {
    bytes: usize,
    taken: Arc<AtomicUsize>,
}

impl Grant for Ledger {
    fn admit(&mut self, bytes: usize) -> Result<(), StoreError> {
        self.bytes = bytes;
        Ok(())
    }

    fn take(&mut self, bytes: usize) -> Self {
        self.bytes = self.bytes.checked_sub(bytes).expect("a share fits in the admitted pot");
        let _ = self.taken.fetch_add(bytes, Ordering::Relaxed);
        Self { bytes, taken: Arc::clone(&self.taken) }
    }

    fn held(&self) -> usize {
        self.bytes
    }

    fn settle(&mut self, bytes: usize) {
        self.bytes = bytes;
    }
}

fn long(index: u8) -> String {
    format!("a value longer than a view's inline twelve bytes, number {index}")
}

/// One column of each layout the store and SQL decoders build, with nulls where a layout has them.
fn columns() -> Vec<ArrayRef> {
    let strings: Vec<Option<String>> =
        (0..20).map(|index| if index % 3 != 0 { Some(long(index)) } else { None }).collect();
    let bytes: Vec<Option<&[u8]>> =
        strings.iter().map(|value| value.as_deref().map(str::as_bytes)).collect();
    let integers =
        Int32Array::from_iter((0..60).map(|index| if index % 5 != 0 { Some(index) } else { None }));
    let list = ListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        OffsetBuffer::from_lengths([3, 0, 7, 10, 40]),
        Arc::new(integers.clone()),
        Some(NullBuffer::from(vec![true, false, true, true, true])),
    );
    let fixed = FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::UInt8, false)),
        4,
        Arc::new(UInt8Array::from_iter_values(0..20)),
        Some(NullBuffer::from(vec![true, true, false, true, true])),
    );
    let names: ArrayRef = Arc::new(StringViewArray::from_iter(strings.iter().take(5).cloned()));
    let record = StructArray::new(
        vec![
            Arc::new(Field::new("name", DataType::Utf8View, true)),
            Arc::new(Field::new("index", DataType::UInt32, false)),
        ]
        .into(),
        vec![Arc::clone(&names), Arc::new(UInt32Array::from(vec![1, 2, 3, 4, 5]))],
        Some(NullBuffer::from(vec![true, false, true, true, false])),
    );
    let dictionary: DictionaryArray<Int32Type> =
        strings.iter().take(5).map(|value| value.as_deref().unwrap_or("none")).collect();
    vec![
        Arc::new(Int64Array::from_iter((0..5).map(|index| (index != 2).then_some(index)))),
        Arc::new(BooleanArray::from(vec![Some(true), None, Some(false), Some(true), None])),
        Arc::new(StringArray::from_iter(strings.iter().take(5).cloned())),
        Arc::new(BinaryArray::from_opt_vec(bytes.iter().take(5).copied().collect())),
        Arc::new(LargeBinaryArray::from_opt_vec(bytes.iter().take(5).copied().collect())),
        Arc::clone(&names),
        Arc::new(BinaryViewArray::from_iter(bytes.iter().take(5).copied())),
        Arc::new(list),
        Arc::new(fixed),
        Arc::new(record),
        Arc::new(dictionary),
    ]
}

fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
    RecordBatch::try_from_iter(
        columns.into_iter().enumerate().map(|(index, column)| (format!("c{index}"), column)),
    )
    .unwrap()
}

/// Every layout, whole and sliced, and a batch whose columns share buffers.
fn batches() -> Vec<RecordBatch> {
    let whole = batch(columns());
    let sliced = whole.slice(1, 3);
    let shared = {
        let all = columns();
        let (first, second) = (all[5].slice(0, 2), all[5].slice(2, 2));
        batch(vec![first, second, all[9].slice(1, 2), all[9].slice(3, 2)])
    };
    let mut batches = vec![whole, sliced, shared];
    batches.extend(columns().into_iter().map(|column| batch(vec![column])));
    batches.extend(columns().into_iter().map(|column| batch(vec![column.slice(1, 2)])));
    batches
}

#[test]
fn a_claim_takes_no_more_than_the_admitted_size_of_any_layout() {
    for batch in batches() {
        let admitted = batch.get_array_memory_size();
        let taken = Arc::new(AtomicUsize::new(0));
        let batch = output::owned(batch, Ledger { bytes: 0, taken: Arc::clone(&taken) }).unwrap();
        let taken = taken.load(Ordering::Relaxed);
        assert!(taken <= admitted, "{taken} taken of {admitted} admitted for {:?}", batch.schema());
        assert!(taken > 0);
    }
    for column in columns() {
        let admitted = column.get_array_memory_size();
        let taken = Arc::new(AtomicUsize::new(0));
        let _ = output::array(&column, Ledger { bytes: 0, taken: Arc::clone(&taken) }).unwrap();
        assert!(taken.load(Ordering::Relaxed) <= admitted);
    }
}

#[test]
fn a_budget_of_exactly_the_admitted_size_charges_every_layout() {
    // reason: each batch is built alone, so no other holds its buffers once it drops.
    for index in 0..batches().len() {
        let batch = batches().swap_remove(index);
        let admitted = batch.get_array_memory_size();
        let budget = Arc::new(Budget::try_new(admitted).unwrap());
        let charged = output::owned(batch, budget.charge(0).unwrap()).unwrap();
        assert!(budget.remaining() < budget.limit());
        drop(charged);
        assert_eq!(budget.remaining(), budget.limit());
    }
}

#[test]
fn a_buffer_kept_after_its_batch_stays_charged_until_it_drops() {
    let strings = StringViewArray::from_iter((0..8).map(|index| Some(long(index))));
    let payload = strings.data_buffers()[0].clone();
    let capacity = payload.capacity();
    drop(payload);
    let integers: ArrayRef = Arc::new(UInt32Array::from_iter_values(0..8));
    let batch = batch(vec![Arc::new(strings), Arc::clone(&integers)]);
    drop(integers);
    let budget = Arc::new(Budget::try_new(64 << 10).unwrap());
    let batch = output::owned(batch, budget.charge(0).unwrap()).unwrap();
    let held = budget.limit() - budget.remaining();
    assert!(held < batch.get_array_memory_size());

    let column = Arc::clone(batch.column(0));
    let escaped = column.to_data().buffers()[1].clone();
    let sliced = batch.column(1).slice(3, 2);
    drop((batch, column));
    let kept = budget.limit() - budget.remaining();
    assert!(kept >= capacity + size_of::<[u32; 8]>());
    assert!(kept < held);

    drop(sliced);
    assert_eq!(budget.limit() - budget.remaining(), escaped.capacity());
    drop(escaped);
    assert_eq!(budget.remaining(), budget.limit());
}

#[test]
fn a_refused_admission_charges_nothing() {
    let batch = batch(columns());
    let budget = Arc::new(Budget::try_new(batch.get_array_memory_size() - 1).unwrap());
    let error = output::owned(batch, budget.charge(0).unwrap()).unwrap_err();
    assert!(matches!(error, StoreError::InsufficientMemory), "{error:?}");
    assert_eq!(budget.remaining(), budget.limit());
}

#[test]
fn settle_records_over_limit_growth_through_partial_shrink_and_release() {
    let mirrored = Arc::new(Mutex::new(0));
    let admit_pool = Arc::clone(&mirrored);
    let record_pool = Arc::clone(&mirrored);
    let budget = Arc::new(
        Budget::with_account(
            64,
            move |bytes| {
                if bytes > 64 {
                    return Err(MemoryError::Exhausted);
                }
                *admit_pool.lock() = bytes;
                Ok(())
            },
            move |bytes| {
                *record_pool.lock() = bytes;
            },
        )
        .unwrap(),
    );
    let mut share = Share(budget.charge(48).unwrap());
    assert_eq!(*mirrored.lock(), 48);

    // Arrow settles an already-reallocated buffer past the pool limit.
    share.resize(96);
    assert_eq!(share.size(), 96);
    assert_eq!(*mirrored.lock(), 96);
    assert_eq!(budget.remaining(), 0);
    assert!(matches!(budget.charge(1), Err(MemoryError::Exhausted)));

    // Partial shrink while still above the limit succeeds and keeps the account exact.
    share.resize(80);
    assert_eq!(share.size(), 80);
    assert_eq!(*mirrored.lock(), 80);
    assert_eq!(budget.remaining(), 0);
    assert!(matches!(budget.charge(1), Err(MemoryError::Exhausted)));

    drop(share);
    assert_eq!(*mirrored.lock(), 0);
    assert_eq!(budget.remaining(), 64);
}
